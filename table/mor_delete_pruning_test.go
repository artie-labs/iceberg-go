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
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestMergeOnReadDeleteAcrossPrunedRowGroups guards the row-group pruning hazard
// in generated position deletes: a merge-on-read DELETE whose filter prunes a
// leading row group must still delete the right physical rows. enrichRecords-
// WithPosDeleteFields stamps each surviving row's position from a rowPositionCursor
// seeded with the surviving row groups, so a pruned group's rows are still counted
// and the survivors keep their original file positions.
//
// The file has two row groups (ids 1..5, then 6..10). Deleting id == 7 matches
// only the second group, so the first is pruned by stats; a dense position
// count would target physical position 1 (id=2) instead of 6 (id=7).
func TestMergeOnReadDeleteAcrossPrunedRowGroups(t *testing.T) {
	ctx := context.Background()
	tbl := newMergeOnReadTestTable(t)

	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "data", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	data, err := array.TableFromJSON(memory.DefaultAllocator, arrowSchema, []string{
		`[{"id":1,"data":"a"},{"id":2,"data":"b"},{"id":3,"data":"c"},{"id":4,"data":"d"},` +
			`{"id":5,"data":"e"},{"id":6,"data":"f"},{"id":7,"data":"g"},{"id":8,"data":"h"},` +
			`{"id":9,"data":"i"},{"id":10,"data":"j"}]`,
	})
	require.NoError(t, err)
	defer data.Release()

	tbl, err = tbl.Append(ctx, array.NewTableReader(data, -1), nil)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, idsInTable(t, tbl))

	tbl, err = tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(7)), nil)
	require.NoError(t, err)

	assert.Equal(t, []int64{1, 2, 3, 4, 5, 6, 8, 9, 10}, idsInTable(t, tbl),
		"only id=7 must be deleted; a pruned leading row group must not shift positions")
}

// newMergeOnReadTestTable builds a v2 table that deletes via merge-on-read and
// caps row groups at 5 rows so a 10-row append spans two of them.
func newMergeOnReadTestTable(t *testing.T) *table.Table {
	t.Helper()

	return newMergeOnReadTestTableVersion(t, "2")
}

// newMergeOnReadTestTableVersion builds a merge-on-read table at the given
// format version, capping row groups at 5 rows so a 10-row append spans two.
func newMergeOnReadTestTableVersion(t testing.TB, formatVersion string) *table.Table {
	t.Helper()

	location := filepath.ToSlash(t.TempDir())
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String, Required: false},
	)
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, location,
		iceberg.Properties{
			table.PropertyFormatVersion:   formatVersion,
			table.WriteDeleteModeKey:      table.WriteModeMergeOnRead,
			table.ParquetRowGroupLimitKey: "5",
		})
	require.NoError(t, err)

	metaLoc := location + "/metadata/v1.metadata.json"
	fsF := func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }
	cat := &concurrentTestCatalog{metadata: meta, location: metaLoc, fsF: fsF}

	return table.New(table.Identifier{"db", "mor_delete_test"}, meta, metaLoc, fsF, cat)
}

// TestV3MergeOnReadDoubleDeleteMergesDeletionVector guards against a second
// merge-on-read DELETE on a data file that already has a deletion vector
// writing a second live DV. The spec permits at most one DV per data file, so
// the new deletes must merge into the existing DV (which is then superseded),
// not accumulate as a parallel one. A second live DV corrupts the table:
// buildDVIndex rejects it at scan time with "can't index multiple deletion
// vectors". See issue #1372.
func TestV3MergeOnReadDoubleDeleteMergesDeletionVector(t *testing.T) {
	ctx := context.Background()
	tbl := newMergeOnReadTestTableVersion(t, "3")

	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "data", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	data, err := array.TableFromJSON(memory.DefaultAllocator, arrowSchema, []string{
		`[{"id":1,"data":"a"},{"id":2,"data":"b"},{"id":3,"data":"c"},{"id":4,"data":"d"},{"id":5,"data":"e"}]`,
	})
	require.NoError(t, err)
	defer data.Release()

	tbl, err = tbl.Append(ctx, array.NewTableReader(data, -1), nil)
	require.NoError(t, err)

	// First delete writes DV #1 against the single data file.
	tbl, err = tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 3, 4, 5}, idsInTable(t, tbl))
	require.Equal(t, 1, liveDVCount(t, tbl), "first delete must write exactly one DV")

	// Second delete on the same data file must merge into DV #1, not add a
	// second live DV.
	tbl, err = tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(4)), nil)
	require.NoError(t, err)

	require.Equal(t, 1, liveDVCount(t, tbl),
		"the two deletes must collapse into a single merged deletion vector")
	assert.Equal(t, []int64{1, 3, 5}, idsInTable(t, tbl),
		"both id=2 and id=4 must be deleted and no previously deleted row may resurrect")
}

// TestV3MergeOnReadTripleDeleteMergesDeletionVector extends the double-delete
// guard to a third delete. The second delete supersedes DV #1, leaving it as a
// DELETED-status entry in the deleted-files manifest against the same data file.
// The third delete's readPlanningDeletes must skip that ghost entry; otherwise it
// seeds the merged DV from the stale first bitmap (resurrecting id=4, removed by
// the second delete) and tries to remove a DV that no longer exists. See #1372.
func TestV3MergeOnReadTripleDeleteMergesDeletionVector(t *testing.T) {
	ctx := context.Background()
	tbl := newMergeOnReadTestTableVersion(t, "3")

	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "data", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	data, err := array.TableFromJSON(memory.DefaultAllocator, arrowSchema, []string{
		`[{"id":1,"data":"a"},{"id":2,"data":"b"},{"id":3,"data":"c"},{"id":4,"data":"d"},{"id":5,"data":"e"}]`,
	})
	require.NoError(t, err)
	defer data.Release()

	tbl, err = tbl.Append(ctx, array.NewTableReader(data, -1), nil)
	require.NoError(t, err)

	tbl, err = tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil)
	require.NoError(t, err)
	require.Equal(t, 1, liveDVCount(t, tbl), "first delete must write exactly one DV")

	tbl, err = tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(4)), nil)
	require.NoError(t, err)
	require.Equal(t, 1, liveDVCount(t, tbl), "second delete must merge into the single DV")

	// Third delete: DV #1 is now a superseded DELETED entry. readPlanningDeletes
	// must ignore it and seed only from the live merged DV.
	tbl, err = tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(1)), nil)
	require.NoError(t, err)

	require.Equal(t, 1, liveDVCount(t, tbl),
		"the three deletes must collapse into a single merged deletion vector")
	assert.Equal(t, []int64{3, 5}, idsInTable(t, tbl),
		"id=1, id=2 and id=4 must all be deleted and none may resurrect")
}

// TestV3MergeOnReadDoubleDeletePartitionedMergesDeletionVectors runs the merge
// on a partitioned table where a single delete touches two data files that each
// already carry a DV. It exercises the per-file partition-context capture in the
// DV seed loop, which the single unpartitioned data file does not.
func TestV3MergeOnReadDoubleDeletePartitionedMergesDeletionVectors(t *testing.T) {
	ctx := context.Background()
	tbl := newPartitionedMergeOnReadTestTable(t)

	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "category", Type: arrow.BinaryTypes.String, Nullable: false},
	}, nil)
	// Two partitions ("x", "y") produce two data files.
	data, err := array.TableFromJSON(memory.DefaultAllocator, arrowSchema, []string{
		`[{"id":1,"category":"x"},{"id":2,"category":"x"},{"id":3,"category":"x"},` +
			`{"id":4,"category":"y"},{"id":5,"category":"y"},{"id":6,"category":"y"}]`,
	})
	require.NoError(t, err)
	defer data.Release()

	tbl, err = tbl.Append(ctx, array.NewTableReader(data, -1), nil)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2, 3, 4, 5, 6}, idsInTable(t, tbl))

	// Seed a DV on each partition's data file.
	tbl, err = tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil)
	require.NoError(t, err)
	tbl, err = tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(5)), nil)
	require.NoError(t, err)
	require.Equal(t, 2, liveDVCount(t, tbl), "one live DV per partition data file")

	// A single delete touching both partitions must merge into each existing DV
	// rather than add parallel ones — seeding both from their own partition ctx.
	tbl, err = tbl.Delete(ctx, iceberg.NewOr(
		iceberg.EqualTo(iceberg.Reference("id"), int64(1)),
		iceberg.EqualTo(iceberg.Reference("id"), int64(4)),
	), nil)
	require.NoError(t, err)

	require.Equal(t, 2, liveDVCount(t, tbl),
		"each partition data file must keep exactly one merged DV")
	assert.Equal(t, []int64{3, 6}, idsInTable(t, tbl),
		"ids 1,2 (x) and 4,5 (y) must be deleted and none may resurrect")
}

// newPartitionedMergeOnReadTestTable builds a v3 merge-on-read table partitioned
// by identity(category) so distinct category values land in distinct data files.
func newPartitionedMergeOnReadTestTable(t *testing.T) *table.Table {
	t.Helper()

	return newPartitionedMergeOnReadTestTableVersion(t, "3")
}

func newPartitionedMergeOnReadTestTableVersion(t *testing.T, formatVersion string) *table.Table {
	t.Helper()

	location := filepath.ToSlash(t.TempDir())
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "category", Type: iceberg.PrimitiveTypes.String, Required: true},
	)
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{2},
		FieldID:   1000,
		Transform: iceberg.IdentityTransform{},
		Name:      "category",
	})
	meta, err := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, location,
		iceberg.Properties{
			table.PropertyFormatVersion: formatVersion,
			table.WriteDeleteModeKey:    table.WriteModeMergeOnRead,
		})
	require.NoError(t, err)

	metaLoc := location + "/metadata/v1.metadata.json"
	fsF := func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }
	cat := &concurrentTestCatalog{metadata: meta, location: metaLoc, fsF: fsF}

	return table.New(table.Identifier{"db", "mor_delete_partitioned_test"}, meta, metaLoc, fsF, cat)
}

// liveDVCount returns the number of live deletion-vector entries in the table's
// current snapshot, which is main's head.
func liveDVCount(t *testing.T, tbl *table.Table) int {
	t.Helper()

	return liveDVCountOnRef(t, tbl, table.MainBranch)
}

// idsInTable scans the table and returns the surviving id values, sorted.
func idsInTable(t *testing.T, tbl *table.Table) []int64 {
	t.Helper()

	_, itr, err := tbl.Scan().ToArrowRecords(context.Background())
	require.NoError(t, err)

	var ids []int64
	for rec, err := range itr {
		require.NoError(t, err)
		idIdx := rec.Schema().FieldIndices("id")
		require.NotEmpty(t, idIdx)
		col := rec.Column(idIdx[0]).(*array.Int64)
		for i := range int(rec.NumRows()) {
			ids = append(ids, col.Value(i))
		}
		rec.Release()
	}
	slices.Sort(ids)

	return ids
}

// TestMergeOnReadDeleteSkipsRowsAlreadyDeleted checks that a v2 merge-on-read
// delete doesn't write position deletes for rows an earlier delete removed.
// Such deletes change nothing, but they grow the delete files on every update
// and make the snapshot's total-position-deletes overcount.
func TestMergeOnReadDeleteSkipsRowsAlreadyDeleted(t *testing.T) {
	ctx := context.Background()
	tbl := newMergeOnReadTestTable(t)

	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "data", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	data, err := array.TableFromJSON(memory.DefaultAllocator, arrowSchema, []string{
		`[{"id":1,"data":"a"},{"id":2,"data":"b"},{"id":3,"data":"c"}]`,
	})
	require.NoError(t, err)
	defer data.Release()

	tbl, err = tbl.Append(ctx, array.NewTableReader(data, -1), nil)
	require.NoError(t, err)

	tbl, err = tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(1)), nil)
	require.NoError(t, err)

	tbl, err = tbl.Delete(ctx, iceberg.IsIn(iceberg.Reference("id"), int64(1), int64(2)), nil)
	require.NoError(t, err)

	assert.Equal(t, []int64{3}, idsInTable(t, tbl))
	summary := tbl.CurrentSnapshot().Summary.Properties
	assert.Equal(t, "1", summary["added-position-deletes"], "id=1 was already deleted")
	assert.Equal(t, "2", summary["total-position-deletes"])

	t.Run("branch", func(t *testing.T) {
		const branch = "audit"
		tbl := newMergeOnReadTestTable(t)
		tbl, err := tbl.Append(ctx, array.NewTableReader(data, -1), nil)
		require.NoError(t, err)

		// The branch forks from main here, before main deletes id=1.
		extra, err := array.TableFromJSON(memory.DefaultAllocator, arrowSchema, []string{`[{"id":4,"data":"d"}]`})
		require.NoError(t, err)
		defer extra.Release()
		txn, err := tbl.NewTransactionOnBranch(branch)
		require.NoError(t, err)
		require.NoError(t, txn.Append(ctx, array.NewTableReader(extra, -1), nil))
		tbl, err = txn.Commit(ctx)
		require.NoError(t, err)

		tbl, err = tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(1)), nil)
		require.NoError(t, err)

		txn, err = tbl.NewTransactionOnBranch(branch)
		require.NoError(t, err)
		require.NoError(t, txn.Delete(ctx, iceberg.IsIn(iceberg.Reference("id"), int64(1), int64(2)), nil))
		tbl, err = txn.Commit(ctx)
		require.NoError(t, err)

		assert.Equal(t, []int64{2, 3}, idsInTable(t, tbl), "main only deleted id=1")
		scan, err := tbl.Scan().UseRef(branch)
		require.NoError(t, err)
		_, itr, err := scan.ToArrowRecords(ctx)
		require.NoError(t, err)
		var ids []int64
		for rec, err := range itr {
			require.NoError(t, err)
			col := rec.Column(rec.Schema().FieldIndices("id")[0]).(*array.Int64)
			ids = append(ids, col.Int64Values()...)
			rec.Release()
		}
		slices.Sort(ids)
		assert.Equal(t, []int64{3, 4}, ids, "main's delete of id=1 doesn't count on the branch")
	})
}

// A merge-on-read delete must not write a position delete or DV bit for a row an equality delete already removed.
func TestMergeOnReadDeleteSkipsEqualityDeletedRows(t *testing.T) {
	eqDelete := func(t *testing.T, tbl *table.Table, fieldIDs []int, sc *arrow.Schema, rows string) *table.Table {
		t.Helper()
		records, release := makeEqDeleteRecords(t, sc, rows)
		defer release()
		tx := tbl.NewTransaction()
		require.NoError(t, tx.CommitEqualityDeletes(t.Context(), fieldIDs, records, nil))
		tbl, err := tx.Commit(t.Context())
		require.NoError(t, err)

		return tbl
	}
	deleteIDs := func(t *testing.T, tbl *table.Table, ids ...int64) (*table.Table, string) {
		t.Helper()
		tbl, err := tbl.Delete(t.Context(), iceberg.IsIn(iceberg.Reference("id"), ids...), nil)
		require.NoError(t, err)

		return tbl, tbl.CurrentSnapshot().Summary.Properties["added-position-deletes"]
	}
	run := func(t *testing.T, tbl *table.Table, preDelete bool, wantTotal string) {
		tbl = setDeleteMode(t, tbl, table.WriteModeMergeOnRead)
		tbl = appendIDs(t, tbl, `[{"id": 1, "data": "a"}, {"id": 2, "data": "b"}, {"id": 3, "data": "c"}, {"id": 4, "data": "d"}, {"id": 5, "data": "e"}]`)
		if preDelete {
			tbl, _ = deleteIDs(t, tbl, 5)
		}
		tbl = eqDelete(t, tbl, []int{1}, idKeyArrowSchema(t), `[{"id": 2}]`)
		tbl, added := deleteIDs(t, tbl, 2, 3)

		want := []int64{1, 4, 5}
		if preDelete {
			want = []int64{1, 4}
		}
		assert.Equal(t, want, sortedIDs(t, tbl))
		assert.Equal(t, wantTotal, tbl.CurrentSnapshot().Summary.Properties["total-position-deletes"])
		if !preDelete {
			assert.Equal(t, "1", added, "id=2 was already deleted")
		}
	}

	t.Run("v2", func(t *testing.T) {
		run(t, newV2RowLineageTestTable(t), false, "1")
	})
	t.Run("v3", func(t *testing.T) {
		run(t, newV3RowLineageTestTable(t), false, "1")
	})
	t.Run("v3 with existing DV", func(t *testing.T) {
		run(t, newV3RowLineageTestTable(t), true, "2")
	})

	const tenRows = `[{"id": 1, "data": "a"}, {"id": 2, "data": "b"}, {"id": 3, "data": "c"}, {"id": 4, "data": "d"}, {"id": 5, "data": "e"},
		{"id": 6, "data": "f"}, {"id": 7, "data": "g"}, {"id": 8, "data": "h"}, {"id": 9, "data": "i"}, {"id": 10, "data": "j"}]`

	for _, v := range []string{"2", "3"} {
		t.Run("key re-inserted after the equality delete v"+v, func(t *testing.T) {
			tbl := newMergeOnReadTestTableVersion(t, v)
			tbl = appendIDs(t, tbl, `[{"id": 1, "data": "a"}, {"id": 2, "data": "b"}, {"id": 3, "data": "c"}]`)
			tbl = eqDelete(t, tbl, []int{1}, idKeyArrowSchema(t), `[{"id": 2}]`)
			tbl = appendIDs(t, tbl, `[{"id": 2, "data": "B"}, {"id": 4, "data": "d"}]`)
			require.Equal(t, []int64{1, 2, 3, 4}, sortedIDs(t, tbl))

			tbl, added := deleteIDs(t, tbl, 2, 3)
			assert.Equal(t, []int64{1, 4}, sortedIDs(t, tbl))
			assert.Equal(t, "2", added, "the re-inserted id=2 is live and needs its own delete")
		})

		t.Run("equality delete scoped to another partition v"+v, func(t *testing.T) {
			location := filepath.ToSlash(t.TempDir())
			schema := iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
				iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String, Required: false},
			)
			spec := iceberg.NewPartitionSpec(iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1000, Name: "data", Transform: iceberg.IdentityTransform{}})
			meta, err := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, location, iceberg.Properties{
				table.PropertyFormatVersion: v,
				table.WriteDeleteModeKey:    table.WriteModeMergeOnRead,
			})
			require.NoError(t, err)
			metaLoc := location + "/metadata/v1.metadata.json"
			fsF := func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }
			tbl := table.New(table.Identifier{"db", "mor_delete_partitioned"}, meta, metaLoc, fsF,
				&concurrentTestCatalog{metadata: meta, location: metaLoc, fsF: fsF})

			tbl = appendIDs(t, tbl, `[{"id": 1, "data": "a"}, {"id": 2, "data": "a"}, {"id": 2, "data": "b"}, {"id": 3, "data": "b"}, {"id": 4, "data": "b"}]`)
			key, err := table.SchemaToArrowSchema(schema, nil, true, false)
			require.NoError(t, err)
			tbl = eqDelete(t, tbl, []int{1}, key, `[{"id": 2, "data": "a"}]`)
			require.Equal(t, []int64{1, 2, 3, 4}, sortedIDs(t, tbl), "the equality delete covers partition a only")

			tbl, added := deleteIDs(t, tbl, 2, 3)
			assert.Equal(t, []int64{1, 4}, sortedIDs(t, tbl), "id=2 in partition b is live and must be deleted")
			assert.Equal(t, "2", added)
		})

		t.Run("equality field dropped from the schema v"+v, func(t *testing.T) {
			tbl := newMergeOnReadTestTableVersion(t, v)
			tbl = appendIDs(t, tbl, `[{"id": 1, "data": "a"}, {"id": 2, "data": "b"}, {"id": 3, "data": "c"}]`)
			dataKey := arrow.NewSchema([]arrow.Field{{
				Name: "data", Type: arrow.BinaryTypes.String, Nullable: true,
				Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{"2"}),
			}}, nil)
			tbl = eqDelete(t, tbl, []int{2}, dataKey, `[{"data": "b"}]`)
			txn := tbl.NewTransaction()
			require.NoError(t, txn.UpdateSchema(true, true).DeleteColumn([]string{"data"}).Commit())
			tbl, err := txn.Commit(t.Context())
			require.NoError(t, err)
			require.Equal(t, []int64{1, 3}, sortedIDs(t, tbl))

			tbl, added := deleteIDs(t, tbl, 2, 3)
			assert.Equal(t, []int64{1}, sortedIDs(t, tbl))
			assert.Equal(t, "1", added)
		})

		for _, tc := range []struct {
			name, key, wantAdded string
			before, after        []int64
		}{
			{"non-matching key", `[{"id": 2, "k": 7}]`, "4", []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, []int64{1, 4, 5, 6, 7, 10}},
			{"null key", `[{"id": 2, "k": null}, {"id": 9, "k": null}]`, "2", []int64{1, 3, 4, 5, 6, 7, 8, 10}, []int64{1, 4, 5, 6, 7, 10}},
		} {
			t.Run("equality field added after the data file, "+tc.name+" v"+v, func(t *testing.T) {
				tbl := appendIDs(t, newMergeOnReadTestTableVersion(t, v), tenRows)
				txn := tbl.NewTransaction()
				require.NoError(t, txn.UpdateSchema(true, false).AddColumn([]string{"k"}, iceberg.PrimitiveTypes.Int64, "", false, nil).Commit())
				tbl, err := txn.Commit(t.Context())
				require.NoError(t, err)
				kField, ok := tbl.Schema().FindFieldByName("k")
				require.True(t, ok)
				key, err := table.SchemaToArrowSchema(iceberg.NewSchema(0,
					iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
					kField), nil, true, false)
				require.NoError(t, err)
				tbl = eqDelete(t, tbl, []int{1, kField.ID}, key, tc.key)
				require.Equal(t, tc.before, sortedIDs(t, tbl))

				tbl, added := deleteIDs(t, tbl, 2, 3, 8, 9)
				assert.Equal(t, tc.after, sortedIDs(t, tbl))
				assert.Equal(t, tc.wantAdded, added)
			})
		}
	}
}

func TestMergeOnReadDeleteOnColumnAddedLater(t *testing.T) {
	ctx := context.Background()
	tbl := newMergeOnReadTestTable(t)

	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "data", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	data, err := array.TableFromJSON(memory.DefaultAllocator, arrowSchema, []string{
		`[{"id":1,"data":"a"},{"id":2,"data":"b"},{"id":3,"data":"c"}]`,
	})
	require.NoError(t, err)
	defer data.Release()
	tbl, err = tbl.Append(ctx, array.NewTableReader(data, -1), nil)
	require.NoError(t, err)

	txn := tbl.NewTransaction()
	require.NoError(t, txn.UpdateSchema(true, false).AddColumn([]string{"extra"}, iceberg.PrimitiveTypes.String, "", false, nil).Commit())
	tbl, err = txn.Commit(ctx)
	require.NoError(t, err)

	tbl, err = tbl.Delete(ctx, iceberg.NotNull(iceberg.Reference("extra")), nil)
	require.NoError(t, err)
	assert.Equal(t, []int64{1, 2, 3}, idsInTable(t, tbl), "no row has extra set")

	tbl, err = tbl.Delete(ctx, iceberg.IsNull(iceberg.Reference("extra")), nil)
	require.NoError(t, err)
	assert.Empty(t, idsInTable(t, tbl))
}

func newMergeOnReadTestTableProps(t *testing.T, props iceberg.Properties) *table.Table {
	t.Helper()

	location := filepath.ToSlash(t.TempDir())
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String, Required: false},
	)
	props[table.WriteDeleteModeKey] = table.WriteModeMergeOnRead
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, location, props)
	require.NoError(t, err)

	metaLoc := location + "/metadata/v1.metadata.json"
	fsF := func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }
	cat := &concurrentTestCatalog{metadata: meta, location: metaLoc, fsF: fsF}

	return table.New(table.Identifier{"db", "mor_delete_test"}, meta, metaLoc, fsF, cat)
}

// TestMergeOnReadDeleteV3StatsCountEachDeletedRowOnce guards the snapshot totals of v3 merge-on-read deletes. A
// deletion vector that absorbs a file's legacy Parquet position deletes replaces them, so they stop counting, and a
// delete that removes no new row writes no new vector.
func TestMergeOnReadDeleteV3StatsCountEachDeletedRowOnce(t *testing.T) {
	ctx := context.Background()
	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "data", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	appendRows := func(tbl *table.Table) *table.Table {
		data, err := array.TableFromJSON(memory.DefaultAllocator, arrowSchema, []string{
			`[{"id":1,"data":"a"},{"id":2,"data":"b"},{"id":3,"data":"c"},{"id":4,"data":"d"},{"id":5,"data":"e"}]`,
		})
		require.NoError(t, err)
		defer data.Release()
		tbl, err = tbl.Append(ctx, array.NewTableReader(data, -1), nil)
		require.NoError(t, err)

		return tbl
	}
	// upgraded returns a table that deleted ids 1 and 2 as v2 and was then upgraded to v3. With fileScoped, the legacy
	// position delete file records full file_path bounds (as artie-labs/base's merge sets).
	upgraded := func(fileScoped bool) *table.Table {
		props := iceberg.Properties{table.PropertyFormatVersion: "2"}
		if fileScoped {
			props[table.MetricsModeColumnConfPrefix+".file_path"] = "full"
		}
		tbl := appendRows(newMergeOnReadTestTableProps(t, props))
		tbl, err := tbl.Delete(ctx, iceberg.LessThanEqual(iceberg.Reference("id"), int64(2)), nil)
		require.NoError(t, err)
		txn := tbl.NewTransaction()
		require.NoError(t, txn.UpgradeFormatVersion(3))
		tbl, err = txn.Commit(ctx)
		require.NoError(t, err)

		return tbl
	}
	totals := func(tbl *table.Table) (string, string) {
		summary := tbl.CurrentSnapshot().Summary.Properties

		return summary["total-position-deletes"], summary["total-delete-files"]
	}

	t.Run("absorbs a file-scoped legacy delete", func(t *testing.T) {
		// The new vector holds ids 1-3 and replaces the legacy file of ids 1 and 2.
		tbl, err := upgraded(true).Delete(ctx, iceberg.LessThanEqual(iceberg.Reference("id"), int64(3)), nil)
		require.NoError(t, err)
		assert.Equal(t, []int64{4, 5}, idsInTable(t, tbl))
		deletes, files := totals(tbl)
		assert.Equal(t, "3", deletes)
		assert.Equal(t, "1", files)
	})
	t.Run("keeps a legacy delete with nothing new", func(t *testing.T) {
		// Rows the legacy file already deleted: nothing new to write.
		tbl, err := upgraded(true).Delete(ctx, iceberg.LessThanEqual(iceberg.Reference("id"), int64(2)), nil)
		require.NoError(t, err)
		assert.Equal(t, []int64{3, 4, 5}, idsInTable(t, tbl))
		deletes, files := totals(tbl)
		assert.Equal(t, "2", deletes)
		assert.Equal(t, "1", files)
	})
	t.Run("keeps an unchanged vector", func(t *testing.T) {
		// Rows a deletion vector already deleted: the vector stays as it is.
		tbl := appendRows(newMergeOnReadTestTableVersion(t, "3"))
		tbl, err := tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil)
		require.NoError(t, err)
		tbl, err = tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil)
		require.NoError(t, err)
		assert.Equal(t, []int64{1, 3, 4, 5}, idsInTable(t, tbl))
		deletes, files := totals(tbl)
		assert.Equal(t, "1", deletes)
		assert.Equal(t, "1", files)
		summary := tbl.CurrentSnapshot().Summary.Properties
		assert.Empty(t, summary["added-delete-files"], "an unchanged vector must not be rewritten")
		assert.Empty(t, summary["removed-delete-files"], "an unchanged vector must not be superseded")
	})
}

// TestMergeOnReadDeleteV3ReplacesOnlyChangedFilesDeletes covers one v3 delete across two data files: file A gets a new
// deleted row and file B only re-matches a row it already deleted. A's earlier deletes are replaced by its new vector;
// B's stay as they are.
func TestMergeOnReadDeleteV3ReplacesOnlyChangedFilesDeletes(t *testing.T) {
	ctx := context.Background()
	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "data", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	// appendFile appends ids from..from+4 as one data file.
	appendFile := func(tbl *table.Table, from int64) *table.Table {
		rows := make([]string, 0, 5)
		for id := from; id < from+5; id++ {
			rows = append(rows, fmt.Sprintf(`{"id":%d,"data":"x"}`, id))
		}
		data, err := array.TableFromJSON(memory.DefaultAllocator, arrowSchema, []string{"[" + strings.Join(rows, ",") + "]"})
		require.NoError(t, err)
		defer data.Release()
		tbl, err = tbl.Append(ctx, array.NewTableReader(data, -1), nil)
		require.NoError(t, err)

		return tbl
	}
	// twoFiles returns a table with file A (ids 1-5) and file B (ids 6-10), and ids 2 and 7 deleted one at a time.
	twoFiles := func(props iceberg.Properties) *table.Table {
		tbl := appendFile(appendFile(newMergeOnReadTestTableProps(t, props), 1), 6)
		for _, id := range []int64{2, 7} {
			var err error
			tbl, err = tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), id), nil)
			require.NoError(t, err)
		}

		return tbl
	}
	// Re-matches 2 and 7, and newly deletes 3 in file A.
	filter := iceberg.IsIn(iceberg.Reference("id"), int64(2), int64(3), int64(7))

	t.Run("deletion vectors", func(t *testing.T) {
		// Deletion vectors: A's is rewritten as {2, 3}, B's {7} stays.
		tbl, err := twoFiles(iceberg.Properties{table.PropertyFormatVersion: "3"}).Delete(ctx, filter, nil)
		require.NoError(t, err)
		assert.Equal(t, []int64{1, 4, 5, 6, 8, 9, 10}, idsInTable(t, tbl))
		summary := tbl.CurrentSnapshot().Summary.Properties
		assert.Equal(t, "1", summary["added-delete-files"])
		assert.Equal(t, "1", summary["removed-delete-files"])
		assert.Equal(t, "3", summary["total-position-deletes"])
		assert.Equal(t, "2", summary["total-delete-files"])
	})
	t.Run("legacy deletes after upgrade", func(t *testing.T) {
		// File-scoped legacy Parquet deletes after a v2 to v3 upgrade: A's is absorbed and removed, B's stays.
		tbl := twoFiles(iceberg.Properties{
			table.PropertyFormatVersion:                      "2",
			table.MetricsModeColumnConfPrefix + ".file_path": "full",
		})
		txn := tbl.NewTransaction()
		require.NoError(t, txn.UpgradeFormatVersion(3))
		tbl, err := txn.Commit(ctx)
		require.NoError(t, err)

		tbl, err = tbl.Delete(ctx, filter, nil)
		require.NoError(t, err)
		assert.Equal(t, []int64{1, 4, 5, 6, 8, 9, 10}, idsInTable(t, tbl))
		summary := tbl.CurrentSnapshot().Summary.Properties
		assert.Equal(t, "1", summary["added-delete-files"])
		assert.Equal(t, "1", summary["removed-delete-files"])
		assert.Equal(t, "3", summary["total-position-deletes"])
		assert.Equal(t, "2", summary["total-delete-files"])
	})
}

// TestScanWithDeleteBitmapCache checks that scans sharing a cache apply the
// same deletes as uncached scans, and that a full scan merges the bitmaps that
// narrower scans cached.
func TestScanWithDeleteBitmapCache(t *testing.T) {
	newTable := func(t *testing.T) (*table.Table, string) {
		tbl := newMergeOnReadTestTableVersion(t, "2")
		tbl = appendRows(t, tbl, `[{"id":1,"data":"a"},{"id":2,"data":"b"}]`)
		tbl = appendRows(t, tbl, `[{"id":3,"data":"c"},{"id":4,"data":"d"}]`)
		tbl, err := tbl.Delete(t.Context(), iceberg.IsIn(iceberg.Reference("id"), int64(1), int64(3)), nil)
		require.NoError(t, err)
		tasks, err := tbl.Scan().PlanFiles(t.Context())
		require.NoError(t, err)
		require.Len(t, tasks, 2)
		require.Len(t, tasks[0].DeleteFiles, 1)

		return tbl, tasks[0].DeleteFiles[0].FilePath()
	}
	below3 := table.WithRowFilter(iceberg.LessThan(iceberg.Reference("id"), int64(3)))
	from3 := table.WithRowFilter(iceberg.GreaterThanEqual(iceberg.Reference("id"), int64(3)))

	t.Run("full scan uses bitmaps merged from narrower scans", func(t *testing.T) {
		tbl, deletePath := newTable(t)
		withCache := table.WithDeleteBitmapCache(table.NewDeleteBitmapCache(1 << 20))
		require.Equal(t, []int64{2}, idsMatchingFilter(t, tbl, withCache, below3))
		require.Equal(t, []int64{4}, idsMatchingFilter(t, tbl, withCache, from3))

		require.NoError(t, os.Remove(deletePath))
		require.Equal(t, []int64{2, 4}, idsMatchingFilter(t, tbl, withCache))
	})

	t.Run("concurrent scans share one cache", func(t *testing.T) {
		tbl, _ := newTable(t)
		withCache := table.WithDeleteBitmapCache(table.NewDeleteBitmapCache(1 << 20))
		for i := range 8 {
			t.Run(fmt.Sprintf("scan %d", i), func(t *testing.T) {
				t.Parallel()
				switch i % 3 {
				case 0:
					require.Equal(t, []int64{2}, idsMatchingFilter(t, tbl, withCache, below3))
				case 1:
					require.Equal(t, []int64{4}, idsMatchingFilter(t, tbl, withCache, from3))
				default:
					require.Equal(t, []int64{2, 4}, idsMatchingFilter(t, tbl, withCache))
				}
			})
		}
	})
}
