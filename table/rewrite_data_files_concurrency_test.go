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
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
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
