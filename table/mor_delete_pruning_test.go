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
func newMergeOnReadTestTableVersion(t *testing.T, formatVersion string) *table.Table {
	t.Helper()

	return newMergeOnReadTestTableProps(t, iceberg.Properties{
		table.PropertyFormatVersion:   formatVersion,
		table.ParquetRowGroupLimitKey: "5",
	})
}

// newMergeOnReadTestTableProps builds a merge-on-read table of id and data with the given properties.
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
// The third delete's collectExistingDVs must skip that ghost entry; otherwise it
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

	// Third delete: DV #1 is now a superseded DELETED entry. collectExistingDVs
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
			table.PropertyFormatVersion: "3",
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

	_, itr, err := tbl.Scan(table.WithSelectedFields("id")).ToArrowRecords(context.Background())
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

// TestMergeOnReadDeleteReadsOnlyFilterColumns checks that generating position
// deletes reads only the columns the filter references. The data column holds
// a page larger than arrow-go's 64 MiB default read limit, so reading it would
// fail the delete.
func TestMergeOnReadDeleteReadsOnlyFilterColumns(t *testing.T) {
	ctx := context.Background()
	tbl := newMergeOnReadTestTableProps(t, iceberg.Properties{
		table.PropertyFormatVersion:   "2",
		table.ParquetCompressionKey:   "uncompressed",
		table.ParquetPageSizeBytesKey: "268435456",
	})

	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "data", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	bldr := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer bldr.Release()
	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2}, nil)
	bldr.Field(1).(*array.StringBuilder).AppendValues([]string{strings.Repeat("x", 70*1024*1024), "small"}, nil)
	rec := bldr.NewRecordBatch()
	defer rec.Release()
	rdr, err := array.NewRecordReader(arrowSchema, []arrow.RecordBatch{rec})
	require.NoError(t, err)
	defer rdr.Release()

	tbl, err = tbl.Append(ctx, rdr, nil)
	require.NoError(t, err)

	tbl, err = tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil)
	require.NoError(t, err)

	assert.Equal(t, []int64{1}, idsInTable(t, tbl))
}

// TestMergeOnReadDeleteOnColumnAddedLater deletes by a column that older data
// files don't have, so those files hold none of the filter's columns.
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

// TestMergeOnReadDeleteSkipsAlreadyDeletedRows guards against a v2 merge-on-read DELETE writing a second position delete
// for a row an earlier delete already removed. Reads stay correct either way, but every repeat counts again in the
// snapshot's total-position-deletes, so a table that deletes the same keys over and over reports far more deletes
// than rows and any row count derived from the totals drops toward zero.
func TestMergeOnReadDeleteSkipsAlreadyDeletedRows(t *testing.T) {
	ctx := context.Background()
	tbl := newMergeOnReadTestTable(t)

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

	tbl, err = tbl.Delete(ctx, iceberg.LessThanEqual(iceberg.Reference("id"), int64(2)), nil)
	require.NoError(t, err)
	require.Equal(t, "2", tbl.CurrentSnapshot().Summary.Properties["total-position-deletes"])

	// ids 1 and 2 are already deleted, so only id 3 gets a new position delete.
	tbl, err = tbl.Delete(ctx, iceberg.LessThanEqual(iceberg.Reference("id"), int64(3)), nil)
	require.NoError(t, err)
	assert.Equal(t, []int64{4, 5}, idsInTable(t, tbl))
	summary := tbl.CurrentSnapshot().Summary.Properties
	assert.Equal(t, "1", summary["added-position-deletes"])
	assert.Equal(t, "3", summary["total-position-deletes"])
}

// TestMergeOnReadDeleteAfterV3UpgradeKeepsLegacyDeletes guards a table upgraded from v2 to v3: its data files still carry
// Parquet position deletes, and once a file gets a deletion vector readers ignore them. The vector a repeat delete
// writes must therefore hold the legacy positions too, or the rows they deleted come back.
func TestMergeOnReadDeleteAfterV3UpgradeKeepsLegacyDeletes(t *testing.T) {
	ctx := context.Background()
	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "data", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	// upgraded returns a table that deleted ids 1 and 2 as v2 and was then upgraded to v3.
	upgraded := func() *table.Table {
		tbl := newMergeOnReadTestTable(t)
		data, err := array.TableFromJSON(memory.DefaultAllocator, arrowSchema, []string{
			`[{"id":1,"data":"a"},{"id":2,"data":"b"},{"id":3,"data":"c"},{"id":4,"data":"d"},{"id":5,"data":"e"}]`,
		})
		require.NoError(t, err)
		defer data.Release()

		tbl, err = tbl.Append(ctx, array.NewTableReader(data, -1), nil)
		require.NoError(t, err)
		tbl, err = tbl.Delete(ctx, iceberg.LessThanEqual(iceberg.Reference("id"), int64(2)), nil)
		require.NoError(t, err)

		txn := tbl.NewTransaction()
		require.NoError(t, txn.UpgradeFormatVersion(3))
		tbl, err = txn.Commit(ctx)
		require.NoError(t, err)

		return tbl
	}

	{
		// The new filter matches the legacy-deleted rows again.
		tbl, err := upgraded().Delete(ctx, iceberg.LessThanEqual(iceberg.Reference("id"), int64(3)), nil)
		require.NoError(t, err)
		assert.Equal(t, []int64{4, 5}, idsInTable(t, tbl))
	}
	{
		// The new filter misses the legacy-deleted rows.
		tbl, err := upgraded().Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(4)), nil)
		require.NoError(t, err)
		assert.Equal(t, []int64{3, 5}, idsInTable(t, tbl))
	}
}

// TestMergeOnReadDeleteSkipsAlreadyDeletedRowsAcrossPrunedRowGroups covers the repeat-delete check when the filter
// prunes a row group: positions of rows already deleted must still line up with the surviving rows.
func TestMergeOnReadDeleteSkipsAlreadyDeletedRowsAcrossPrunedRowGroups(t *testing.T) {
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
	tbl, err = tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(7)), nil)
	require.NoError(t, err)

	// The first row group (ids 1..5) is pruned; id 7 is already deleted, so only 6, 8, 9 and 10 get new deletes.
	tbl, err = tbl.Delete(ctx, iceberg.GreaterThanEqual(iceberg.Reference("id"), int64(6)), nil)
	require.NoError(t, err)
	assert.Equal(t, []int64{1, 2, 3, 4, 5}, idsInTable(t, tbl))
	summary := tbl.CurrentSnapshot().Summary.Properties
	assert.Equal(t, "4", summary["added-position-deletes"])
	assert.Equal(t, "5", summary["total-position-deletes"])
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
	// position delete file records full file_path bounds (as artie-labs/base's merge sets), which mark it as targeting
	// one data file; with the default truncated bounds it counts as partition-scoped.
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

	{
		// The new vector holds ids 1-3 and replaces the legacy file of ids 1 and 2.
		tbl, err := upgraded(true).Delete(ctx, iceberg.LessThanEqual(iceberg.Reference("id"), int64(3)), nil)
		require.NoError(t, err)
		assert.Equal(t, []int64{4, 5}, idsInTable(t, tbl))
		deletes, files := totals(tbl)
		assert.Equal(t, "3", deletes)
		assert.Equal(t, "1", files)
	}
	{
		// A partition-scoped legacy file may apply to other data files, so it stays (and keeps counting).
		tbl, err := upgraded(false).Delete(ctx, iceberg.LessThanEqual(iceberg.Reference("id"), int64(3)), nil)
		require.NoError(t, err)
		assert.Equal(t, []int64{4, 5}, idsInTable(t, tbl))
		_, files := totals(tbl)
		assert.Equal(t, "2", files)
	}
	{
		// Rows the legacy file already deleted: nothing new to write.
		tbl, err := upgraded(true).Delete(ctx, iceberg.LessThanEqual(iceberg.Reference("id"), int64(2)), nil)
		require.NoError(t, err)
		assert.Equal(t, []int64{3, 4, 5}, idsInTable(t, tbl))
		deletes, files := totals(tbl)
		assert.Equal(t, "2", deletes)
		assert.Equal(t, "1", files)
	}
	{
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
	}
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

	{
		// Deletion vectors: A's is rewritten as {2, 3}, B's {7} stays.
		tbl, err := twoFiles(iceberg.Properties{table.PropertyFormatVersion: "3"}).Delete(ctx, filter, nil)
		require.NoError(t, err)
		assert.Equal(t, []int64{1, 4, 5, 6, 8, 9, 10}, idsInTable(t, tbl))
		summary := tbl.CurrentSnapshot().Summary.Properties
		assert.Equal(t, "1", summary["added-delete-files"])
		assert.Equal(t, "1", summary["removed-delete-files"])
		assert.Equal(t, "3", summary["total-position-deletes"])
		assert.Equal(t, "2", summary["total-delete-files"])
	}
	{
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
	}
}

// A merge-on-read delete reads the data files' existing position deletes only once it starts writing, so a delete
// file it can't read must still fail the delete instead of being skipped.
func TestMergeOnReadDeleteFailsOnUnreadablePositionDeletes(t *testing.T) {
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

	scan := tbl.Scan()
	tasks, err := scan.PlanFiles(ctx)
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	require.Len(t, tasks[0].DeleteFiles, 1)
	require.NoError(t, os.Remove(strings.TrimPrefix(tasks[0].DeleteFiles[0].FilePath(), "file://")))

	_, err = tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil)
	require.Error(t, err)
}
