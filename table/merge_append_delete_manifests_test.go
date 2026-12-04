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
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

type liveDeleteEntry struct {
	snapshotID int64
	dataSeq    int64
	fileSeq    int64
	content    iceberg.ManifestEntryContent
	eqIDs      string
	refFile    string
	offset     int64
	size       int64
}

func newMergeDeletesTable(tb testing.TB, formatVersion string, merge bool) *table.Table {
	tb.Helper()
	tbl, _ := newMergeDeletesTableCatalog(tb, formatVersion, merge)

	return tbl
}

func newMergeDeletesTableCatalog(tb testing.TB, formatVersion string, merge bool) (*table.Table, *concurrentTestCatalog) {
	tb.Helper()

	location := filepath.ToSlash(tb.TempDir())
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String, Required: false},
	)
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, location,
		iceberg.Properties{
			table.PropertyFormatVersion:    formatVersion,
			table.WriteDeleteModeKey:       table.WriteModeMergeOnRead,
			table.ManifestMergeEnabledKey:  strconv.FormatBool(merge),
			table.ManifestMinMergeCountKey: "2",
		})
	require.NoError(tb, err)

	metaLoc := location + "/metadata/v1.metadata.json"
	fsF := func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }
	cat := &concurrentTestCatalog{metadata: meta, location: metaLoc, fsF: fsF}

	return table.New(table.Identifier{"db", "merge_deletes_test"}, meta, metaLoc, fsF, cat), cat
}

// appendIDRange appends one file with ids from..to.
func appendIDRange(tb testing.TB, tbl *table.Table, from, to int64) *table.Table {
	tb.Helper()

	var rows []string
	for id := from; id <= to; id++ {
		rows = append(rows, fmt.Sprintf(`{"id":%d,"data":"v%d"}`, id, id))
	}
	sc := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "data", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	data, err := array.TableFromJSON(memory.DefaultAllocator, sc, []string{"[" + strings.Join(rows, ",") + "]"})
	require.NoError(tb, err)
	defer data.Release()

	tbl, err = tbl.Append(context.Background(), array.NewTableReader(data, -1), nil)
	require.NoError(tb, err)

	return tbl
}

// deleteManifestState returns the current snapshot's delete manifest paths and
// its live delete entries by file path.
func deleteManifestState(t *testing.T, tbl *table.Table) ([]string, map[string]liveDeleteEntry) {
	t.Helper()

	fs, err := tbl.FS(t.Context())
	require.NoError(t, err)
	manifests, err := tbl.CurrentSnapshot().Manifests(t.Context(), fs)
	require.NoError(t, err)

	var paths []string
	live := make(map[string]liveDeleteEntry)
	for _, m := range manifests {
		if m.ManifestContent() != iceberg.ManifestContentDeletes {
			continue
		}
		paths = append(paths, m.FilePath())
		for entry, err := range m.Entries(t.Context(), fs, true) {
			require.NoError(t, err)
			df := entry.DataFile()
			require.Contains(t, []iceberg.ManifestEntryContent{iceberg.EntryContentPosDeletes, iceberg.EntryContentEqDeletes}, df.ContentType())
			e := liveDeleteEntry{
				snapshotID: entry.SnapshotID(),
				dataSeq:    entry.DataSequenceNumber(),
				fileSeq:    *entry.FileSequenceNumber(),
				content:    df.ContentType(),
				eqIDs:      fmt.Sprint(df.EqualityFieldIDs()),
			}
			if ref := df.ReferencedDataFile(); ref != nil {
				e.refFile = *ref
			}
			if off := df.ContentOffset(); off != nil {
				e.offset = *off
			}
			if size := df.ContentSizeInBytes(); size != nil {
				e.size = *size
			}
			live[df.FilePath()] = e
		}
	}

	return paths, live
}

func TestMergeAppendDeleteManifests(t *testing.T) {
	for _, tc := range []struct {
		name          string
		formatVersion string
	}{
		{name: "v2 position deletes", formatVersion: "2"},
		{name: "v3 deletion vectors", formatVersion: "3"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			deleteID := func(tbl *table.Table, id int64) *table.Table {
				tbl, err := tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), id), nil)
				require.NoError(t, err)

				return tbl
			}
			// Two data files, so each delete writes a live delete file for a different file.
			tbl := appendIDRange(t, newMergeDeletesTable(t, tc.formatVersion, true), 1, 5)
			tbl = appendIDRange(t, tbl, 6, 10)
			tbl = deleteID(deleteID(tbl, 2), 7)
			before, liveBefore := deleteManifestState(t, tbl)
			require.Len(t, before, 2, "delete commits must not merge delete manifests")
			require.Len(t, liveBefore, 2)

			tbl = appendIDRange(t, tbl, 11, 12)

			after, liveAfter := deleteManifestState(t, tbl)
			require.Len(t, after, 1)
			require.Equal(t, liveBefore, liveAfter)
			require.Equal(t, []int64{1, 3, 4, 5, 6, 8, 9, 10, 11, 12}, idsInTable(t, tbl))

			// A delete after the merge replaces the DV for the first file in v3.
			tbl = deleteID(tbl, 4)
			require.Equal(t, []int64{1, 3, 5, 6, 8, 9, 10, 11, 12}, idsInTable(t, tbl))
			if tc.formatVersion == "3" {
				require.Equal(t, 2, liveDVCount(t, tbl))
			}
		})
	}

	t.Run("equality delete sequence", func(t *testing.T) {
		eqDelete := func(tbl *table.Table, id int64) *table.Table {
			records, release := makeEqDeleteRecords(t, idKeyArrowSchema(t), fmt.Sprintf(`[{"id": %d}]`, id))
			defer release()
			tx := tbl.NewTransaction()
			require.NoError(t, tx.CommitEqualityDeletes(t.Context(), []int{1}, records, nil))
			tbl, err := tx.Commit(t.Context())
			require.NoError(t, err)

			return tbl
		}
		tbl := appendIDRange(t, newMergeDeletesTable(t, "2", true), 1, 5)
		tbl = eqDelete(tbl, 3)
		// The new id=3 is newer than the delete and must survive the merge.
		tbl = appendIDRange(t, tbl, 3, 3)
		tbl = eqDelete(tbl, 1)
		before, liveBefore := deleteManifestState(t, tbl)
		require.Len(t, before, 2, "row-delta commits must not merge delete manifests")

		tbl = appendIDRange(t, tbl, 6, 6)

		after, liveAfter := deleteManifestState(t, tbl)
		require.Len(t, after, 1)
		require.Equal(t, liveBefore, liveAfter)
		require.Equal(t, []int64{2, 3, 4, 5, 6}, idsInTable(t, tbl))
	})

	t.Run("merge disabled", func(t *testing.T) {
		tbl := appendIDRange(t, newMergeDeletesTable(t, "2", false), 1, 5)
		for _, id := range []int64{2, 4} {
			var err error
			tbl, err = tbl.Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("id"), id), nil)
			require.NoError(t, err)
		}
		before, _ := deleteManifestState(t, tbl)

		tbl = appendIDRange(t, tbl, 6, 6)

		after, _ := deleteManifestState(t, tbl)
		require.Len(t, before, 2)
		require.Equal(t, before, after)
	})
}

func TestMergeAppendDeleteManifestsRetry(t *testing.T) {
	for _, formatVersion := range []string{"2", "3"} {
		t.Run("v"+formatVersion+" merge append retries over a concurrent delete", func(t *testing.T) {
			ctx := t.Context()
			tbl, cat := newMergeDeletesTableCatalog(t, formatVersion, true)
			tbl = appendIDRange(t, tbl, 1, 5)
			tbl = appendIDRange(t, tbl, 6, 10)
			for _, id := range []int64{2, 7} {
				var err error
				tbl, err = tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), id), nil)
				require.NoError(t, err)
			}
			cat.beforeCommit = func() {
				peer, err := cat.LoadTable(ctx, tbl.Identifier())
				require.NoError(t, err)
				_, err = peer.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(9)), nil)
				require.NoError(t, err)
			}
			attempts := cat.attempts.Load()

			tbl = appendIDRange(t, tbl, 11, 11)

			require.Greater(t, cat.attempts.Load()-attempts, int32(2), "the append must retry")
			paths, _ := deleteManifestState(t, tbl)
			require.Len(t, paths, 1)
			require.Equal(t, []int64{1, 3, 4, 5, 6, 8, 10, 11}, idsInTable(t, tbl))
			report, err := tbl.ValidateSnapshot(ctx, tbl.CurrentSnapshot().SnapshotID)
			require.NoError(t, err)
			require.Truef(t, report.Valid(), "issues: %+v", report.Issues)

			// The merged delete manifest of the first attempt must not be left behind.
			fs, err := tbl.FS(ctx)
			require.NoError(t, err)
			referenced := map[string]bool{}
			for _, snap := range tbl.Metadata().Snapshots() {
				referenced[filepath.Base(snap.ManifestList)] = true
				manifests, err := snap.Manifests(ctx, fs)
				require.NoError(t, err)
				for _, m := range manifests {
					referenced[filepath.Base(m.FilePath())] = true
				}
			}
			files, err := filepath.Glob(tbl.Location() + "/metadata/*.avro")
			require.NoError(t, err)
			for _, f := range files {
				require.Truef(t, referenced[filepath.Base(f)], "orphan manifest %s", f)
			}
		})
	}
}
