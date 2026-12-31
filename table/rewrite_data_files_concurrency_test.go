// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package table_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newGroupConcurrencyFixture builds a table with four partitions and eight
// groups, two per partition. The first group is the largest, so with
// concurrency it tends to finish last. Both groups of p0 and p2 have a file
// with a file-scoped position delete of row 0.
func newGroupConcurrencyFixture(t *testing.T) (*table.Table, *partialProgressCatalog, []table.CompactionTaskGroup) {
	t.Helper()

	base := newPartialProgressPartitionedTable(t)
	cat := &partialProgressCatalog{metadata: base.Metadata()}
	tbl := table.New(base.Identifier(), base.Metadata(), base.MetadataLocation(),
		func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, cat)
	var id int64
	for p, files := range []int{5, 3, 3, 3} {
		for f := range files {
			name, partition := fmt.Sprintf("p%d-%d", p, f), fmt.Sprintf("p%d", p)
			tbl = addPartitionedRowsOnRef(t, tbl, table.MainBranch, name, partition, id+1, id+2, id+3)
			id += 3
		}
	}

	txn := tbl.NewTransaction()
	delta := txn.NewRowDelta(nil)
	deleted := []string{"p0-0", "p0-4", "p2-0", "p2-2"}
	for _, name := range deleted {
		target, path := tbl.Location()+"/data/"+name+".parquet", tbl.Location()+"/data/del-"+name+".parquet"
		writeParquetFile(t, path, table.PositionalDeleteArrowSchema, fmt.Sprintf(`[{"file_path": %q, "pos": 0}]`, target))
		builder, err := iceberg.NewDataFileBuilder(tbl.Spec(), iceberg.EntryContentPosDeletes, path,
			iceberg.ParquetFile, map[int]any{1000: name[:2]}, nil, nil, 1, 128)
		require.NoError(t, err)
		bound := map[int][]byte{iceberg.DeleteFilePathFieldID: []byte(target)}
		delta.AddDeletes(builder.LowerBoundValues(bound).UpperBoundValues(bound).Build())
	}
	require.NoError(t, delta.Commit(t.Context()))
	tbl, err := txn.Commit(t.Context())
	require.NoError(t, err)

	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	for _, task := range tasks {
		name := strings.TrimSuffix(filepath.Base(task.File.FilePath()), ".parquet")
		require.Equal(t, slices.Contains(deleted, name), len(task.DeleteFiles) == 1, name)
	}
	slices.SortFunc(tasks, func(a, b table.FileScanTask) int { return strings.Compare(a.File.FilePath(), b.File.FilePath()) })
	var groups []table.CompactionTaskGroup
	for p := range 4 {
		part := slices.DeleteFunc(slices.Clone(tasks), func(task table.FileScanTask) bool {
			return !strings.HasPrefix(filepath.Base(task.File.FilePath()), fmt.Sprintf("p%d-", p))
		})
		last := len(part) - 1
		groups = append(groups,
			table.CompactionTaskGroup{PartitionKey: fmt.Sprintf("p%d/a", p), Tasks: part[:last]},
			table.CompactionTaskGroup{PartitionKey: fmt.Sprintf("p%d/b", p), Tasks: part[last:]})
	}

	return tbl, cat, groups
}

// groupGateFS holds each data-file Create until n groups have reached it,
// so a concurrent rewrite must overlap and peak shows the bound held.
type groupGateFS struct {
	iceio.LocalFS
	mu                    sync.Mutex
	n, active, peak, seen int
}

func (g *groupGateFS) Create(ctx context.Context, name string) (iceio.FileWriter, error) {
	if strings.Contains(name, "/data/") {
		g.mu.Lock()
		g.active++
		g.seen++
		g.peak = max(g.peak, g.active)
		g.mu.Unlock()
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline) && ctx.Err() == nil; {
			g.mu.Lock()
			done := g.peak >= g.n
			g.mu.Unlock()
			if done {
				break
			}
			time.Sleep(time.Millisecond)
		}
		time.Sleep(20 * time.Millisecond)
		g.mu.Lock()
		g.active--
		g.mu.Unlock()
	}

	return g.LocalFS.Create(ctx, name)
}

type rewriteOutcome struct {
	Rows          []int64
	Result        table.RewriteResult
	CompletedKeys []string
	Snapshots     []string
}

// observeRewrite records the rows, counters, group order and per-snapshot
// added and removed files that a rewrite committed on top of before.
func observeRewrite(t *testing.T, before *table.Table, result *table.RewriteResult) rewriteOutcome {
	t.Helper()

	tbl := result.Table
	fs, err := tbl.FS(t.Context())
	require.NoError(t, err)

	out := rewriteOutcome{Rows: idsOnRef(t, tbl, table.MainBranch), Result: *result}
	out.Result.Table, out.Result.CompletedGroups = nil, nil
	for _, gr := range result.CompletedGroups {
		out.CompletedKeys = append(out.CompletedKeys, gr.PartitionKey)
	}

	for _, snap := range tbl.Metadata().Snapshots()[len(before.Metadata().Snapshots()):] {
		var added, deleted []string
		manifests, err := snap.Manifests(t.Context(), fs)
		require.NoError(t, err)
		for _, m := range manifests {
			for entry, err := range m.Entries(t.Context(), fs, false) {
				require.NoError(t, err)
				df := entry.DataFile()
				switch {
				case entry.SnapshotID() != snap.SnapshotID:
				case entry.Status() == iceberg.EntryStatusADDED:
					added = append(added, fmt.Sprintf("%v:%d", df.Partition(), df.Count()))
				case entry.Status() == iceberg.EntryStatusDELETED:
					deleted = append(deleted, strings.TrimPrefix(df.FilePath(), tbl.Location()))
				}
			}
		}
		props := snap.Summary.Properties
		out.Snapshots = append(out.Snapshots, fmt.Sprintf("%s +%s -%s added=%v deleted=%v", snap.Summary.Operation,
			props["added-data-files"], props["deleted-data-files"], added, deleted))
	}

	return out
}

func allParquetFiles(t testing.TB, location string) []string {
	t.Helper()

	var paths []string
	require.NoError(t, filepath.WalkDir(location, func(path string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.HasSuffix(path, ".parquet") {
			paths = append(paths, path)
		}

		return err
	}))

	return paths
}

func TestRewriteDataFiles_GroupConcurrencyMatchesSerial(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts table.RewriteDataFilesOptions
	}{
		{name: "atomic"},
		{name: "partial", opts: table.RewriteDataFilesOptions{PartialProgress: true, MaxCommits: 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := func(n int) rewriteOutcome {
				tbl, cat, groups := newGroupConcurrencyFixture(t)
				gate := &groupGateFS{n: n}
				tbl = table.New(tbl.Identifier(), tbl.Metadata(), tbl.MetadataLocation(),
					func(context.Context) (iceio.IO, error) { return gate, nil }, cat)
				opts := tc.opts
				opts.MaxConcurrentFileGroupRewrites = n
				result, err := tbl.RewriteDataFiles(t.Context(), groups, opts)
				require.NoError(t, err)
				assert.Equal(t, 8, gate.seen, "one output file per group")
				assert.Equal(t, n, gate.peak, "groups in flight at once")

				return observeRewrite(t, tbl, result)
			}

			serial := run(1)
			require.Len(t, serial.Rows, 38)
			require.Equal(t, 8, serial.Result.RewrittenGroups)
			require.Equal(t, 4, serial.Result.RemovedPositionDeleteFiles)
			if tc.opts.PartialProgress {
				require.Len(t, serial.Snapshots, 2)
				require.Equal(t, []string{"p0/a", "p0/b", "p1/a", "p1/b", "p2/a", "p2/b", "p3/a", "p3/b"}, serial.CompletedKeys)
			} else {
				require.Len(t, serial.Snapshots, 1)
			}

			assert.Equal(t, serial, run(4))
		})
	}
}

func TestRewriteDataFiles_GroupConcurrencyFirstErrorCleansUp(t *testing.T) {
	for _, partial := range []bool{false, true} {
		for _, missing := range []bool{false, true} {
			t.Run(fmt.Sprintf("partial=%t/missing=%t", partial, missing), func(t *testing.T) {
				tbl, cat, groups := newGroupConcurrencyFixture(t)
				// A duplicate task fails at once; a missing file fails while reading.
				want := table.ErrInvalidOperation
				if missing {
					want = os.ErrNotExist
					require.NoError(t, os.Remove(groups[5].Tasks[0].File.FilePath()))
				} else {
					groups[1].Tasks = append(groups[1].Tasks, groups[1].Tasks[0])
				}
				before, commits := allParquetFiles(t, tbl.Location()), cat.calls

				_, err := tbl.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
					PartialProgress:                partial,
					MaxCommits:                     1,
					MaxConcurrentFileGroupRewrites: 4,
				})
				require.ErrorIs(t, err, want)
				assert.Equal(t, commits, cat.calls, "no snapshot may be committed")
				assert.ElementsMatch(t, before, allParquetFiles(t, tbl.Location()),
					"every output written before the failure must be removed")
			})
		}
	}
}

func TestRewriteDataFiles_NegativeGroupConcurrencyRejected(t *testing.T) {
	for _, partial := range []bool{false, true} {
		t.Run(fmt.Sprintf("partial=%t", partial), func(t *testing.T) {
			tbl := newRewriteTestTable(t)
			_, err := tbl.NewTransaction().RewriteDataFiles(t.Context(), nil, table.RewriteDataFilesOptions{
				PartialProgress:                partial,
				MaxConcurrentFileGroupRewrites: -1,
			})
			require.ErrorIs(t, err, table.ErrInvalidOperation)
		})
	}
}

func TestPartialRetryFileConflict(t *testing.T) {
	for _, kind := range []absorbedDeleteKind{absorbedPositionDelete, absorbedDeletionVector} {
		t.Run(fmt.Sprint(kind), func(t *testing.T) {
			tbl, cat, groups, deletes := newAbsorbedDeleteFixture(t, kind, 4, 0)
			before := parquetFiles(t, tbl.Location())
			var all table.CompactionTaskGroup
			for _, group := range groups {
				all.Tasks = append(all.Tasks, group.Tasks...)
			}
			result, err := tbl.RewriteDataFiles(t.Context(), []table.CompactionTaskGroup{all}, table.RewriteDataFilesOptions{
				PartialProgress: true, MaxCommits: 1, MaxConflictRetries: 1,
			})
			require.NoError(t, err)
			require.Nil(t, cat.beforeCommit)
			require.Len(t, result.CompletedGroups, 1)
			require.Equal(t, 3, result.RemovedDataFiles)
			require.Len(t, result.FailedGroups, 1)
			failure := result.FailedGroups[0].Err
			require.ErrorIs(t, failure, table.ErrConflictingDeleteFiles)
			require.ErrorIs(t, failure, table.ErrCommitFailed)
			var conflict *table.ConflictingDeleteFilesError
			require.ErrorAs(t, failure, &conflict)
			require.Equal(t, []string{all.Tasks[0].File.FilePath()}, conflict.DataFilePaths)
			require.False(t, conflict.PartitionWide)
			require.ElementsMatch(t, []int64{2, 3, 4, 5, 6, 7, 8}, scanIDs(t, result.Table))
			require.True(t, snapshotContainsDeleteFile(t, result.Table, deletes[0]))
			if kind == absorbedPositionDelete {
				before = append(before, deletes...)
			}
			for _, df := range result.CompletedGroups[0].NewDataFiles {
				before = append(before, df.FilePath())
			}
			require.ElementsMatch(t, before, parquetFiles(t, tbl.Location()))
			requireNoAbandonedManifests(t, result.Table)
		})
	}
}

func TestPartialRetryPartitionConflict(t *testing.T) {
	for _, limit := range []int{1, 2} {
		t.Run(strconv.Itoa(limit), func(t *testing.T) {
			tbl, cat, groups, deletes := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 4, 0)
			var all table.CompactionTaskGroup
			for _, group := range groups {
				all.Tasks = append(all.Tasks, group.Tasks...)
			}
			before := parquetFiles(t, tbl.Location())
			cat.beforeCommit = func() {
				writeParquetFile(t, deletes[0], table.PositionalDeleteArrowSchema,
					fmt.Sprintf(`[{"file_path":%q,"pos":0}]`, all.Tasks[0].File.FilePath()))
				builder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
					deletes[0], iceberg.ParquetFile, nil, nil, nil, 1, 128)
				require.NoError(t, err)
				tx := tbl.NewTransaction()
				require.NoError(t, tx.NewRowDelta(nil).AddDeletes(builder.Build()).Commit(t.Context()))
				_, err = tx.Commit(t.Context())
				require.NoError(t, err)
			}
			result, err := tbl.RewriteDataFiles(t.Context(), []table.CompactionTaskGroup{all}, table.RewriteDataFilesOptions{
				PartialProgress: true, MaxCommits: 2, MaxConflictRetries: limit,
			})
			require.NoError(t, err)
			require.Len(t, result.CompletedGroups, limit)
			require.Len(t, result.FailedGroups, 2-limit)
			if limit == 1 {
				var conflict *table.ConflictingDeleteFilesError
				require.ErrorAs(t, result.FailedGroups[0].Err, &conflict)
				require.True(t, conflict.PartitionWide)
				require.Empty(t, conflict.DataFilePaths)
			}
			require.Equal(t, 2*limit, result.RemovedDataFiles)
			require.ElementsMatch(t, []int64{2, 3, 4, 5, 6, 7, 8}, scanIDs(t, result.Table))
			before = append(before, deletes...)
			for _, group := range result.CompletedGroups {
				for _, file := range group.NewDataFiles {
					before = append(before, file.FilePath())
				}
			}
			require.ElementsMatch(t, before, parquetFiles(t, tbl.Location()))
			requireNoAbandonedManifests(t, result.Table)
		})
	}
}

type landedBatchCatalog struct {
	*concurrentTestCatalog
}

func (c landedBatchCatalog) CommitTable(ctx context.Context, id table.Identifier, reqs []table.Requirement, updates []table.Update) (table.Metadata, string, error) {
	_, _, err := c.concurrentTestCatalog.CommitTable(ctx, id, reqs, updates)
	if err != nil {
		return nil, "", err
	}

	return nil, "", table.ErrCommitFailed
}

func TestPartialRetryKeepsLandedBatch(t *testing.T) {
	base, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2)
	cat.beforeCommit = nil
	tbl := table.New(base.Identifier(), base.Metadata(), base.MetadataLocation(), base.FS, landedBatchCatalog{cat})
	_, err := tbl.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
		PartialProgress: true, MaxCommits: 1, MaxConflictRetries: 1,
	})
	final, loadErr := cat.LoadTable(t.Context(), base.Identifier())
	require.NoError(t, loadErr)
	require.ElementsMatch(t, []int64{1, 2, 3, 4}, scanIDs(t, final))
	require.ErrorIs(t, err, table.ErrCommitLanded)
}

func TestPartialRetryKeepsUnknownBatch(t *testing.T) {
	tbl, cat, groups := setupTwoGroupPartialProgressTable(t)
	cat.unknownOn = cat.calls + 1
	_, err := tbl.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
		PartialProgress: true, MaxCommits: 1, MaxConflictRetries: 2,
	})
	require.ErrorContains(t, err, "unknown commit state")
	final, err := cat.LoadTable(t.Context(), tbl.Identifier())
	require.NoError(t, err)
	require.ElementsMatch(t, []int64{1, 2, 3, 4}, scanIDs(t, final))
}

// A new unscoped position delete races both the original batch and its
// first half. The second half still gets the remaining retry.
func TestPartialRetryColdSiblingProgress(t *testing.T) {
	tbl, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 4)
	before := parquetFiles(t, tbl.Location())
	var attempts int
	var conflict func()
	conflict = func() {
		peer, err := cat.LoadTable(t.Context(), tbl.Identifier())
		require.NoError(t, err)
		path := fmt.Sprintf("%s/data/delete-%d.parquet", tbl.Location(), attempts)
		before = append(before, path)
		writeParquetFile(t, path, table.PositionalDeleteArrowSchema,
			fmt.Sprintf(`[{"file_path":%q,"pos":0}]`, groups[attempts].Tasks[0].File.FilePath()))
		builder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
			path, iceberg.ParquetFile, nil, nil, nil, 1, 128)
		require.NoError(t, err)
		tx := peer.NewTransaction()
		require.NoError(t, tx.NewRowDelta(nil).AddDeletes(builder.Build()).Commit(t.Context()))
		_, err = tx.Commit(t.Context())
		require.NoError(t, err)
		attempts++
		if attempts < 2 {
			cat.beforeCommit = conflict
		}
	}
	cat.beforeCommit = conflict
	result, err := tbl.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
		PartialProgress: true, MaxCommits: 1, MaxConflictRetries: 2,
	})
	require.NoError(t, err)
	require.Equal(t, 2, attempts)
	require.Len(t, result.CompletedGroups, 2)
	require.Len(t, result.FailedGroups, 2)
	require.Equal(t, groups[2].PartitionKey, result.CompletedGroups[0].PartitionKey)
	require.Equal(t, groups[3].PartitionKey, result.CompletedGroups[1].PartitionKey)
	require.ElementsMatch(t, []int64{2, 4, 5, 6, 7, 8}, scanIDs(t, result.Table))
	require.Equal(t, len(tbl.Metadata().Snapshots())+3, len(result.Table.Metadata().Snapshots()))
	for _, gr := range result.CompletedGroups {
		for _, file := range gr.NewDataFiles {
			before = append(before, file.FilePath())
		}
	}
	require.ElementsMatch(t, before, parquetFiles(t, tbl.Location()))
	requireNoAbandonedManifests(t, result.Table)
}

func TestPartialRetryPreflight(t *testing.T) {
	for _, minimum := range []int{1, 2} {
		t.Run(strconv.Itoa(minimum), func(t *testing.T) {
			tbl, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedDeletionVector, 3, 1)
			groups[1].Tasks = append(groups[1].Tasks, groups[2].Tasks...)
			result, err := tbl.RewriteDataFiles(t.Context(), groups[:2], table.RewriteDataFilesOptions{
				PartialProgress: true, MaxCommits: 2, MaxConflictRetries: 1, MinInputFilesOnRetry: minimum,
			})
			require.NoError(t, err)
			require.Nil(t, cat.beforeCommit)
			require.Len(t, result.CompletedGroups, 3-minimum)
			require.Len(t, result.FailedGroups, 1)
			require.ErrorIs(t, result.FailedGroups[0].Err, table.ErrConflictingDeleteFiles)
			require.ElementsMatch(t, []int64{1, 2, 4, 5, 6}, scanIDs(t, result.Table))
		})
	}
}

func TestPartialRetryNoCatalogReplay(t *testing.T) {
	tbl, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 3, 1)
	hook := cat.beforeCommit
	cat.beforeCommit = nil
	tx := tbl.NewTransaction()
	require.NoError(t, tx.SetProperties(iceberg.Properties{table.CommitNumRetriesKey: "0"}))
	tbl, err := tx.Commit(t.Context())
	require.NoError(t, err)
	cat.beforeCommit = hook
	result, err := tbl.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
		PartialProgress: true, MaxCommits: 1, MaxConflictRetries: 1,
	})
	require.NoError(t, err)
	require.Nil(t, cat.beforeCommit)
	require.Len(t, result.CompletedGroups, 2)
	require.Len(t, result.FailedGroups, 1)
	require.ErrorIs(t, result.FailedGroups[0].Err, table.ErrConflictingDeleteFiles)
	require.ElementsMatch(t, []int64{1, 2, 4, 5, 6}, scanIDs(t, result.Table))
}

func requireNoAbandonedManifests(t *testing.T, tbl *table.Table) {
	t.Helper()
	live := map[string]bool{}
	for _, snap := range tbl.Metadata().Snapshots() {
		live[snap.ManifestList] = true
		files, err := snap.Manifests(t.Context(), iceio.LocalFS{})
		require.NoError(t, err)
		for _, m := range files {
			live[m.FilePath()] = true
		}
	}
	actual, err := filepath.Glob(filepath.Join(tbl.Location(), "metadata", "*.avro"))
	require.NoError(t, err)
	require.NotEmpty(t, actual)
	for _, path := range actual {
		require.Contains(t, live, path, "abandoned manifest or list")
	}
	for path := range live {
		require.FileExists(t, path)
	}
}

type failPartialListFS struct{ iceio.LocalFS }

func (f failPartialListFS) Create(ctx context.Context, path string) (iceio.FileWriter, error) {
	if strings.HasPrefix(filepath.Base(path), "snap-") {
		return nil, fs.ErrPermission
	}

	return f.LocalFS.Create(ctx, path)
}

func TestPartialRetryFailedStaging(t *testing.T) {
	for _, retries := range []int{0, 2} {
		t.Run(fmt.Sprintf("retries=%d", retries), func(t *testing.T) {
			base, cat, groups := setupTwoGroupPartialProgressTable(t)
			tbl := table.New(base.Identifier(), base.Metadata(), base.MetadataLocation(),
				func(context.Context) (iceio.IO, error) { return failPartialListFS{}, nil }, cat)
			before := parquetFiles(t, tbl.Location())
			commits := cat.calls
			result, err := tbl.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
				PartialProgress: true, MaxCommits: 1, MaxConflictRetries: retries,
			})
			require.ErrorIs(t, err, fs.ErrPermission)
			require.ErrorContains(t, err, "stage partial rewrite batch")
			require.Equal(t, commits, cat.calls, "staging failed before catalog submission")
			require.NotNil(t, result)
			require.Empty(t, result.FailedGroups)
			require.Empty(t, result.CompletedGroups)
			require.ElementsMatch(t, before, parquetFiles(t, tbl.Location()))
			requireNoAbandonedManifests(t, base)
			require.ElementsMatch(t, []int64{1, 2, 3, 4}, scanIDs(t, base))
		})
	}
}

func TestPartialRetrySplitChecksOldSpecEqualityDelete(t *testing.T) {
	tbl, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 4)
	cat.beforeCommit = nil
	evolve := tbl.NewTransaction()
	require.NoError(t, evolve.UpdateSpec(true).AddIdentity("id").Commit())
	tbl, err := evolve.Commit(t.Context())
	require.NoError(t, err)

	want := []int64{2, 3, 4, 5, 6, 7, 8}
	cat.beforeCommit = func() {
		// This equality delete cannot mask id 3 in its old unpartitioned
		// file, but it would apply after moving that row into the new spec.
		schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true})
		sc, err := table.SchemaToArrowSchema(schema, nil, true, false)
		require.NoError(t, err)
		path := tbl.Location() + "/data/eq.parquet"
		writeParquetFile(t, path, sc, `[{"id":3}]`)
		spec := tbl.Spec()
		eq, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentEqDeletes, path, iceberg.ParquetFile,
			map[int]any{spec.Field(0).FieldID: int64(3)}, nil, nil, 1, 256)
		require.NoError(t, err)
		tx := tbl.NewTransaction()
		require.NoError(t, tx.NewRowDelta(nil).AddDeletes(eq.EqualityFieldIDs([]int{1}).Build()).Commit(t.Context()))
		peer, err := tx.Commit(t.Context())
		require.NoError(t, err)
		peer = appendUnscopedDelete(t, peer, groups[0].Tasks[0].File.FilePath(), "pos")

		require.ElementsMatch(t, want, scanIDs(t, peer))
	}
	result, err := tbl.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
		PartialProgress: true, MaxCommits: 1, MaxConflictRetries: 2,
	})
	require.NoError(t, err)
	final, err := cat.LoadTable(t.Context(), tbl.Identifier())
	require.NoError(t, err)
	require.ElementsMatch(t, want, scanIDs(t, final))
	require.Empty(t, result.CompletedGroups)
	require.Len(t, result.FailedGroups, 4)
	for _, failed := range result.FailedGroups {
		require.ErrorContains(t, failed.Err, "equality delete")
	}
}

func appendUnscopedDelete(t *testing.T, tbl *table.Table, target, name string) *table.Table {
	t.Helper()
	path := tbl.Location() + "/data/" + name + ".parquet"
	writeParquetFile(t, path, table.PositionalDeleteArrowSchema, fmt.Sprintf(`[{"file_path":%q,"pos":0}]`, target))
	pos, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes, path, iceberg.ParquetFile, nil, nil, nil, 1, 128)
	require.NoError(t, err)
	tx := tbl.NewTransaction()
	require.NoError(t, tx.NewRowDelta(nil).AddDeletes(pos.Build()).Commit(t.Context()))
	out, err := tx.Commit(t.Context())
	require.NoError(t, err)

	return out
}

func TestPartialRetryAllKnownTargets(t *testing.T) {
	tbl, _, groups, _ := newAbsorbedDeleteFixture(t, absorbedDeletionVector, 5, 0, 1, 2)
	var all table.CompactionTaskGroup
	for _, g := range groups {
		all.Tasks = append(all.Tasks, g.Tasks...)
	}
	result, err := tbl.RewriteDataFiles(t.Context(), []table.CompactionTaskGroup{all}, table.RewriteDataFilesOptions{
		PartialProgress: true, MaxCommits: 1, MaxConflictRetries: 1,
	})
	require.NoError(t, err)
	require.Len(t, result.CompletedGroups, 1)
	require.Equal(t, 2, result.RemovedDataFiles)
	require.Len(t, result.FailedGroups, 1)
	var conflict *table.ConflictingDeleteFilesError
	require.ErrorAs(t, result.FailedGroups[0].Err, &conflict)
	require.ElementsMatch(t, []string{all.Tasks[0].File.FilePath(), all.Tasks[1].File.FilePath(), all.Tasks[2].File.FilePath()}, conflict.DataFilePaths)
	require.ElementsMatch(t, []int64{2, 4, 6, 7, 8, 9, 10}, scanIDs(t, result.Table))
}

func TestPartialRetrySplitFailureLimit(t *testing.T) {
	tbl, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 4)
	cat.beforeCommit = func() {
		peer := appendUnscopedDelete(t, tbl, groups[0].Tasks[0].File.FilePath(), "pos")
		cat.beforeCommit = func() {
			appendUnscopedDelete(t, peer, groups[1].Tasks[0].File.FilePath(), "pos2")
		}
	}
	result, err := tbl.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
		PartialProgress: true, MaxCommits: 1, MaxConflictRetries: 2, MaxFailedCommits: 1,
	})
	require.ErrorIs(t, err, table.ErrConflictingDeleteFiles)
	require.Len(t, result.FailedGroups, 4)
	require.Empty(t, result.CompletedGroups)
}

func TestPartialRetryV1KeepsNormalReplay(t *testing.T) {
	tbl, cat := newConcurrentRewriteTestTableVersion(t, 1)
	tbl = appendRows(t, tbl, `[{"id":1}]`)
	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	cat.beforeCommit = func() { appendRows(t, tbl, `[{"id":2}]`) }
	result, err := tbl.RewriteDataFiles(t.Context(), []table.CompactionTaskGroup{{Tasks: tasks}}, table.RewriteDataFilesOptions{
		PartialProgress: true, MaxConflictRetries: 1,
	})
	require.NoError(t, err)
	require.Len(t, result.CompletedGroups, 1)
	require.ElementsMatch(t, []int64{1, 2}, scanIDs(t, result.Table))
}

func TestPartialRetryMissingSiblingSource(t *testing.T) {
	tbl, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 4)
	cat.beforeCommit = func() {
		peer := appendUnscopedDelete(t, tbl, groups[0].Tasks[0].File.FilePath(), "pos")
		cat.beforeCommit = func() {
			tx := peer.NewTransaction()
			require.NoError(t, tx.Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("id"), int64(7)), nil))
			_, err := tx.Commit(t.Context())
			require.NoError(t, err)
		}
	}
	var all table.CompactionTaskGroup
	for _, group := range groups {
		all.Tasks = append(all.Tasks, group.Tasks...)
	}
	result, err := tbl.RewriteDataFiles(t.Context(), []table.CompactionTaskGroup{all}, table.RewriteDataFilesOptions{
		PartialProgress: true, MaxCommits: 2, MaxConflictRetries: 2,
	})
	require.NoError(t, err)
	require.Len(t, result.CompletedGroups, 1)
	require.Len(t, result.FailedGroups, 1)
	require.ErrorContains(t, result.FailedGroups[len(result.FailedGroups)-1].Err, "removed")
	final, err := cat.LoadTable(t.Context(), tbl.Identifier())
	require.NoError(t, err)
	require.ElementsMatch(t, []int64{2, 3, 4, 5, 6, 8}, scanIDs(t, final))
}

func TestPartialRetryVerifiesWithFullHistory(t *testing.T) {
	base, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedDeletionVector, 3, 0)
	history := &compactionHistoryCatalog{concurrentTestCatalog: cat}
	tbl, err := history.LoadTable(t.Context(), base.Identifier())
	require.NoError(t, err)
	peerCommit := cat.beforeCommit
	cat.beforeCommit = func() {
		peerCommit()
		latest, err := cat.LoadTable(t.Context(), base.Identifier())
		require.NoError(t, err)
		appendRows(t, latest, `[{"id":7}]`)
	}
	result, err := tbl.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
		PartialProgress: true, MaxCommits: 1, MaxConflictRetries: 1,
	})
	require.NoError(t, err)
	require.Positive(t, history.fullLoads)
	require.Len(t, result.CompletedGroups, 2)
	require.Len(t, result.FailedGroups, 1)
	require.ElementsMatch(t, []int64{2, 3, 4, 5, 6, 7}, scanIDs(t, result.Table))
}

func TestPartialRetryReadFailureReportsActiveHalf(t *testing.T) {
	tbl, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 4)
	cat.beforeCommit = func() {
		appendUnscopedDelete(t, tbl, groups[0].Tasks[0].File.FilePath(), "pos")
		require.NoError(t, os.Remove(groups[0].Tasks[0].File.FilePath()))
	}
	result, err := tbl.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
		PartialProgress: true, MaxCommits: 1, MaxConflictRetries: 2,
	})
	require.ErrorIs(t, err, fs.ErrNotExist)
	require.Empty(t, result.CompletedGroups)
	require.Len(t, result.FailedGroups, 4)
	for _, failure := range result.FailedGroups {
		require.ErrorIs(t, failure.Err, table.ErrConflictingDeleteFiles)
	}
}

func TestPartialRetryPreflightRefreshIncludesRetryLineage(t *testing.T) {
	base, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 4, 0)
	peer := cat.beforeCommit
	cat.beforeCommit = nil
	peer()
	history := &compactionHistoryCatalog{concurrentTestCatalog: cat}
	limited, err := history.LoadTable(t.Context(), base.Identifier())
	require.NoError(t, err)
	current, err := cat.LoadTable(t.Context(), base.Identifier())
	require.NoError(t, err)
	tx := current.NewTransaction()
	require.NoError(t, tx.UpgradeFormatVersion(3))
	upgraded, err := tx.Commit(t.Context())
	require.NoError(t, err)
	assigned := appendRowsOnRef(t, upgraded, table.MainBranch, 9, 10)
	want := readRowIDsByID(t, t.Context(), assigned)
	result, err := limited.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
		PartialProgress: true, MaxCommits: 2, MaxConflictRetries: 1,
	})
	require.NoError(t, err)
	require.Len(t, result.CompletedGroups, 3)
	require.Len(t, result.FailedGroups, 1)
	require.Equal(t, want, readRowIDsByID(t, t.Context(), result.Table))
}

type unverifiableBatchCatalog struct {
	landedBatchCatalog
	load func(context.Context, table.Identifier) (*table.Table, error)
}

func (c unverifiableBatchCatalog) LoadTable(ctx context.Context, id table.Identifier) (*table.Table, error) {
	return c.load(ctx, id)
}

func TestPartialRetryUnverifiableSubmission(t *testing.T) {
	for _, mode := range []string{"cannot verify", "unknown outcome"} {
		t.Run(mode, func(t *testing.T) {
			base, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2)
			cat.beforeCommit = nil
			catalog := unverifiableBatchCatalog{landedBatchCatalog{cat}, func(ctx context.Context, id table.Identifier) (*table.Table, error) {
				if mode == "cannot verify" {
					return nil, fs.ErrPermission
				}
				// A second writer hides the landed snapshot from a refs-only
				// catalog that cannot load the full history.
				current, err := cat.LoadTable(ctx, id)
				require.NoError(t, err)
				appendRows(t, current, `[{"id":5}]`)
				limited := &compactionHistoryCatalog{concurrentTestCatalog: cat}

				return limited.LoadTable(ctx, id)
			}}
			tbl := table.New(base.Identifier(), base.Metadata(), base.MetadataLocation(), base.FS, catalog)
			result, err := tbl.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
				PartialProgress: true, MaxCommits: 1, MaxConflictRetries: 1,
			})
			require.ErrorContains(t, err, mode)
			require.Empty(t, result.CompletedGroups)
			require.Empty(t, result.FailedGroups)
			final, err := cat.LoadTable(t.Context(), base.Identifier())
			require.NoError(t, err)
			want := []int64{1, 2, 3, 4}
			if mode == "unknown outcome" {
				want = append(want, 5)
			}
			require.ElementsMatch(t, want, scanIDs(t, final))
			requireNoAbandonedManifests(t, final)
		})
	}
}

type rejectedRetryCatalog struct{ *concurrentTestCatalog }

func (c rejectedRetryCatalog) CommitTable(context.Context, table.Identifier, []table.Requirement, []table.Update) (table.Metadata, string, error) {
	return nil, "", table.ErrCommitRejected
}

func TestPartialRetryRejectedAfterPreflight(t *testing.T) {
	base, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 3, 0)
	peer := cat.beforeCommit
	cat.beforeCommit = nil
	peer()
	tbl := table.New(base.Identifier(), cat.metadata, cat.location, base.FS, rejectedRetryCatalog{cat})
	before := parquetFiles(t, tbl.Location())
	result, err := tbl.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
		PartialProgress: true, MaxCommits: 1, MaxConflictRetries: 1,
	})
	require.ErrorIs(t, err, table.ErrCommitRejected)
	require.ElementsMatch(t, before, parquetFiles(t, tbl.Location()))
	requireNoAbandonedManifests(t, tbl)
	require.Empty(t, result.CompletedGroups)
	require.Len(t, result.FailedGroups, 3)
	require.ErrorIs(t, result.FailedGroups[0].Err, table.ErrConflictingDeleteFiles)
	for _, failed := range result.FailedGroups[1:] {
		require.ErrorIs(t, failed.Err, table.ErrCommitRejected)
		require.ErrorIs(t, failed.Err, table.ErrConflictingDeleteFiles)
	}
}

// The first load verifies the rejected submission. Fail only the later
// refresh used to classify a conflict or prepare a subsequent batch.
type failRetryRefreshCatalog struct {
	*partialProgressCatalog
	loads      int
	persistent bool
}

func (c *failRetryRefreshCatalog) LoadTable(ctx context.Context, id table.Identifier) (*table.Table, error) {
	c.loads++
	if c.loads == 2 || (c.persistent && c.loads > 2) {
		return nil, fs.ErrPermission
	}

	return c.partialProgressCatalog.LoadTable(ctx, id)
}

func TestPartialRetryRefreshFailureKeepsColdBatch(t *testing.T) {
	base, cat, groups := setupTwoGroupPartialProgressTable(t)
	cat.failOn = cat.calls + 1
	fault := &failRetryRefreshCatalog{partialProgressCatalog: cat}
	tbl := table.New(base.Identifier(), base.Metadata(), base.MetadataLocation(), base.FS, fault)
	result, err := tbl.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
		PartialProgress: true, MaxCommits: 2, MaxConflictRetries: 1,
	})
	require.NoError(t, err)
	require.Len(t, result.FailedGroups, 1)
	require.ErrorIs(t, result.FailedGroups[0].Err, fs.ErrPermission)
	require.ErrorIs(t, result.FailedGroups[0].Err, table.ErrCommitFailed)
	require.Len(t, result.CompletedGroups, 1)
	require.Equal(t, groups[1].PartitionKey, result.CompletedGroups[0].PartitionKey)
	require.ElementsMatch(t, []int64{1, 2, 3, 4}, scanIDs(t, result.Table))
}

func TestPartialRetryPersistentRefreshFailureLimit(t *testing.T) {
	base, cat, groups := setupTwoGroupPartialProgressTable(t)
	cat.failOn = cat.calls + 1
	fault := &failRetryRefreshCatalog{partialProgressCatalog: cat, persistent: true}
	tbl := table.New(base.Identifier(), base.Metadata(), base.MetadataLocation(), base.FS, fault)
	result, err := tbl.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
		PartialProgress: true, MaxCommits: 2, MaxConflictRetries: 1, MaxFailedCommits: 1,
	})
	require.ErrorIs(t, err, fs.ErrPermission)
	require.ErrorContains(t, err, "maximum failed commits reached")
	require.Len(t, result.FailedGroups, 2)
	require.Empty(t, result.CompletedGroups)
	for _, failure := range result.FailedGroups {
		require.ErrorIs(t, failure.Err, fs.ErrPermission)
	}
}

func TestPartialRetryNoRefreshAfterBudget(t *testing.T) {
	base, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2, 0)
	peer := cat.beforeCommit
	cat.beforeCommit = nil
	peer()
	current, err := cat.LoadTable(t.Context(), base.Identifier())
	require.NoError(t, err)
	tx := current.NewTransaction()
	require.NoError(t, tx.SetProperties(iceberg.Properties{table.CommitNumRetriesKey: "0"}))
	current, err = tx.Commit(t.Context())
	require.NoError(t, err)
	fault := &failRetryRefreshCatalog{partialProgressCatalog: &partialProgressCatalog{metadata: current.Metadata(), failOn: 1}}
	tbl := table.New(current.Identifier(), current.Metadata(), current.MetadataLocation(), current.FS, fault)
	result, err := tbl.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
		PartialProgress: true, MaxCommits: 1, MaxConflictRetries: 1,
	})
	require.NoError(t, err)
	require.Equal(t, 1, fault.loads, "only the mandatory submission check")
	require.Len(t, result.FailedGroups, 2)
	require.ErrorIs(t, result.FailedGroups[1].Err, table.ErrCommitFailed)
	requireNoAbandonedManifests(t, tbl)
}

type failOneManifestFS struct {
	iceio.LocalFS
	mu       sync.Mutex
	path     string
	failures int
}

func (f *failOneManifestFS) Open(ctx context.Context, name string) (iceio.File, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if name == f.path && f.failures > 0 {
		f.failures--

		return nil, fs.ErrPermission
	}

	return f.LocalFS.Open(ctx, name)
}

func TestPartialRetryReplanFailureKeepsColdPartition(t *testing.T) {
	testPartialRetryReplanFailure(t, 0)
}

func TestPartialRetryReplanFailureLimit(t *testing.T) {
	testPartialRetryReplanFailure(t, 1)
}

func testPartialRetryReplanFailure(t *testing.T, limit int) {
	t.Helper()
	base := newPartialProgressPartitionedTable(t)
	for i := range 6 {
		part := "hot"
		if i >= 4 {
			part = "cold"
		}
		base = addPartitionedRowsOnRef(t, base, table.MainBranch, fmt.Sprint("input-", i), part, int64(2*i+1), int64(2*i+2))
	}
	tasks, err := base.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	groups := []table.CompactionTaskGroup{{PartitionKey: "hot"}, {PartitionKey: "cold"}}
	for _, task := range tasks {
		idx := 0
		if task.File.Partition()[1000] == "cold" {
			idx = 1
		}
		groups[idx].Tasks = append(groups[idx].Tasks, task)
	}
	require.Len(t, groups[0].Tasks, 4)
	require.Len(t, groups[1].Tasks, 2)
	path := base.Location() + "/data/peer.parquet"
	target := groups[0].Tasks[0].File.FilePath()
	writeParquetFile(t, path, table.PositionalDeleteArrowSchema, fmt.Sprintf(`[{"file_path":%q,"pos":0}]`, target))
	del, err := iceberg.NewDataFileBuilder(base.Spec(), iceberg.EntryContentPosDeletes, path, iceberg.ParquetFile, map[int]any{1000: "hot"}, nil, nil, 1, 128)
	require.NoError(t, err)
	tx := base.NewTransaction()
	require.NoError(t, tx.NewRowDelta(nil).AddDeletes(del.Build()).Commit(t.Context()))
	peer, err := tx.Commit(t.Context())
	require.NoError(t, err)
	want := scanIDs(t, peer)
	manifests, err := base.CurrentSnapshot().Manifests(t.Context(), iceio.LocalFS{})
	require.NoError(t, err)
	// Fail both the projected read and its fallback during the first replan.
	fault := &failOneManifestFS{path: manifests[0].FilePath(), failures: 2}
	tbl := table.New(peer.Identifier(), peer.Metadata(), peer.MetadataLocation(),
		func(context.Context) (iceio.IO, error) { return fault, nil }, &partialProgressCatalog{metadata: peer.Metadata()})
	result, err := tbl.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
		PartialProgress: true, MaxCommits: 2, MaxConflictRetries: 2, MaxFailedCommits: limit,
	})
	if limit > 0 {
		require.ErrorIs(t, err, fs.ErrPermission)
		require.ErrorIs(t, err, table.ErrConflictingDeleteFiles)
		require.ErrorContains(t, err, "maximum failed commits reached")
		require.Len(t, result.FailedGroups, 2)
		require.Empty(t, result.CompletedGroups)

		return
	}
	require.NoError(t, err)
	require.Len(t, result.FailedGroups, 1)
	require.Equal(t, "hot", result.FailedGroups[0].PartitionKey)
	require.ErrorIs(t, result.FailedGroups[0].Err, fs.ErrPermission)
	require.ErrorIs(t, result.FailedGroups[0].Err, table.ErrConflictingDeleteFiles)
	require.Len(t, result.CompletedGroups, 2)
	require.Equal(t, "cold", result.CompletedGroups[1].PartitionKey)
	require.ElementsMatch(t, want, scanIDs(t, result.Table))
}

type targetedRetryCatalog struct {
	*concurrentTestCatalog
	target string
}

func (c targetedRetryCatalog) CommitTable(ctx context.Context, id table.Identifier, reqs []table.Requirement, updates []table.Update) (table.Metadata, string, error) {
	meta, loc, err := c.concurrentTestCatalog.CommitTable(ctx, id, reqs, updates)
	if errors.Is(err, table.ErrCommitFailed) {
		return nil, "", &table.ConflictingDeleteFilesError{DataFilePaths: []string{c.target}}
	}

	return meta, loc, err
}

func TestPartialRetryPostConflictCheckReportsReadError(t *testing.T) {
	for _, mode := range []string{"bare", "targeted"} {
		t.Run(mode, func(t *testing.T) {
			base, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2, 0)
			peer := cat.beforeCommit
			cat.beforeCommit = nil
			tx := base.NewTransaction()
			require.NoError(t, tx.SetProperties(iceberg.Properties{table.CommitNumRetriesKey: "0"}))
			base, err := tx.Commit(t.Context())
			require.NoError(t, err)
			fault := &failOneManifestFS{failures: 1}
			cat.beforeCommit = func() {
				peer()
				fault.path = cat.metadata.CurrentSnapshot().ManifestList
			}
			fsF := func(context.Context) (iceio.IO, error) { return fault, nil }
			tbl := table.New(base.Identifier(), base.Metadata(), base.MetadataLocation(), fsF, cat)
			if mode == "targeted" {
				tbl = table.New(base.Identifier(), base.Metadata(), base.MetadataLocation(), fsF, targetedRetryCatalog{cat, groups[0].Tasks[0].File.FilePath()})
			}
			result, err := tbl.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
				PartialProgress: true, MaxCommits: 1, MaxConflictRetries: 1,
			})
			require.NoError(t, err)
			if mode == "targeted" {
				require.Len(t, result.CompletedGroups, 1)
				require.Equal(t, groups[1].PartitionKey, result.CompletedGroups[0].PartitionKey)
				require.ElementsMatch(t, []int64{2, 3, 4}, scanIDs(t, result.Table))
				require.Len(t, result.FailedGroups, 1)
				require.Equal(t, groups[0].PartitionKey, result.FailedGroups[0].PartitionKey)
			} else {
				require.Len(t, result.FailedGroups, 2)
				require.Empty(t, result.CompletedGroups)
			}
			for _, failure := range result.FailedGroups {
				require.ErrorIs(t, failure.Err, table.ErrCommitFailed)
				require.ErrorIs(t, failure.Err, fs.ErrPermission)
				if mode == "targeted" {
					require.ErrorIs(t, failure.Err, table.ErrConflictingDeleteFiles)
				}
			}
		})
	}
}
