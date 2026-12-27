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
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type scannedRowPos struct {
	file string
	pos  int64
}

func rowPosByID(t *testing.T, ctx context.Context, tbl *table.Table, opts ...table.ScanOption) map[int64]scannedRowPos {
	t.Helper()

	scanOpts := append([]table.ScanOption{table.WithRowPosition()}, opts...)
	_, records, err := tbl.Scan(scanOpts...).ToArrowRecords(ctx)
	require.NoError(t, err)

	got := make(map[int64]scannedRowPos)
	for rec, err := range records {
		require.NoError(t, err)
		idIdx := rec.Schema().FieldIndices("id")[0]
		fileIdx := rec.Schema().FieldIndices(iceberg.FilePathColumnName)[0]
		posIdx := rec.Schema().FieldIndices(iceberg.RowPositionColumnName)[0]

		ids := rec.Column(idIdx).(*array.Int64)
		files := rec.Column(fileIdx).(*array.String)
		positions := rec.Column(posIdx).(*array.Int64)
		for i := range int(rec.NumRows()) {
			require.False(t, files.IsNull(i))
			require.False(t, positions.IsNull(i))
			got[ids.Value(i)] = scannedRowPos{
				file: files.Value(i),
				pos:  positions.Value(i),
			}
		}
		rec.Release()
	}

	return got
}

func TestScanRowPositionWithNestedInitialDefaultFilter(t *testing.T) {
	tbl := withNestedInitialDefault(t, newMergeOnReadTestTableVersion(t, "3"))
	files, _ := liveFilesOnRef(t, tbl, table.MainBranch)
	require.Len(t, files, 1)

	got := rowPosByID(t, t.Context(), tbl, table.WithRowFilter(iceberg.EqualTo(iceberg.Reference("loc.country"), "DE")))
	require.Equal(t, map[int64]scannedRowPos{1: {file: files[0], pos: 0}, 3: {file: files[0], pos: 2}}, got)
}

func TestScanRowPositionPreservedAcrossPrunedRowGroupsAndDeletes(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer alloc.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), alloc)

	tbl := newV3RowLineageTestTable(t)

	tx := tbl.NewTransaction()
	require.NoError(t, tx.SetProperties(iceberg.Properties{
		table.ParquetRowGroupLimitKey: "5",
		table.WriteDeleteModeKey:      table.WriteModeMergeOnRead,
	}))
	tbl, err := tx.Commit(ctx)
	require.NoError(t, err)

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
	require.Equal(t, 2, parquetRowGroupCount(t, tbl))

	tasks, err := tbl.Scan().PlanFiles(ctx)
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	filePath := tasks[0].File.FilePath()

	// Unfiltered scan sees positions 0..9 in the data file.
	full := rowPosByID(t, ctx, tbl)
	require.Len(t, full, 10)
	for id := int64(1); id <= 10; id++ {
		assert.Equal(t, scannedRowPos{file: filePath, pos: id - 1}, full[id])
	}

	// Row-group pruning skips the first row group (ids 1..5); survivors must keep positions 5..9.
	pruned := rowPosByID(t, ctx, tbl, table.WithRowFilter(iceberg.GreaterThan(iceberg.Reference("id"), int64(5))))
	require.Len(t, pruned, 5)
	for id := int64(6); id <= 10; id++ {
		assert.Equal(t, scannedRowPos{file: filePath, pos: id - 1}, pruned[id])
	}

	// After a v3 DV delete of id=7 (pos 6), survivors still keep their original physical positions.
	delTx := tbl.NewTransaction()
	require.NoError(t, delTx.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(7)), nil))
	tbl, err = delTx.Commit(ctx)
	require.NoError(t, err)

	afterDel := rowPosByID(t, ctx, tbl, table.WithRowFilter(iceberg.GreaterThan(iceberg.Reference("id"), int64(5))))
	assert.Equal(t, map[int64]scannedRowPos{
		6:  {file: filePath, pos: 5},
		8:  {file: filePath, pos: 7},
		9:  {file: filePath, pos: 8},
		10: {file: filePath, pos: 9},
	}, afterDel)

	// Combined WithRowPosition() + WithRowLineage() projects both _row_id and (_file, _pos).
	_, recs, err := tbl.Scan(
		table.WithRowLineage(),
		table.WithRowPosition(),
		table.WithRowFilter(iceberg.EqualTo(iceberg.Reference("id"), int64(8))),
	).ToArrowRecords(ctx)
	require.NoError(t, err)
	var seen int
	for rec, err := range recs {
		require.NoError(t, err)
		rowIDs := rec.Column(rec.Schema().FieldIndices(iceberg.RowIDColumnName)[0]).(*array.Int64)
		files := rec.Column(rec.Schema().FieldIndices(iceberg.FilePathColumnName)[0]).(*array.String)
		positions := rec.Column(rec.Schema().FieldIndices(iceberg.RowPositionColumnName)[0]).(*array.Int64)
		for i := range int(rec.NumRows()) {
			assert.Equal(t, int64(7), rowIDs.Value(i))
			assert.Equal(t, filePath, files.Value(i))
			assert.Equal(t, int64(7), positions.Value(i))
			seen++
		}
		rec.Release()
	}
	assert.Equal(t, 1, seen)
}

func TestScanRowPositionV2WithPosDeletesAndReadTasks(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer alloc.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), alloc)

	tbl := newV2RowLineageTestTable(t)
	tx := tbl.NewTransaction()
	require.NoError(t, tx.SetProperties(iceberg.Properties{
		table.WriteDeleteModeKey: table.WriteModeMergeOnRead,
	}))
	tbl, err := tx.Commit(ctx)
	require.NoError(t, err)

	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "data", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	data, err := array.TableFromJSON(memory.DefaultAllocator, arrowSchema, []string{
		`[{"id":1,"data":"a"},{"id":2,"data":"b"},{"id":3,"data":"c"},{"id":4,"data":"d"}]`,
	})
	require.NoError(t, err)
	defer data.Release()

	tbl, err = tbl.Append(ctx, array.NewTableReader(data, -1), nil)
	require.NoError(t, err)

	delTx := tbl.NewTransaction()
	require.NoError(t, delTx.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil))
	tbl, err = delTx.Commit(ctx)
	require.NoError(t, err)

	scan := tbl.Scan(table.WithRowPosition(), table.WithSelectedFields("id"))
	tasks, err := scan.PlanFiles(ctx)
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	filePath := tasks[0].File.FilePath()

	_, recs, err := scan.ReadTasks(ctx, tasks)
	require.NoError(t, err)
	got := make(map[int64]scannedRowPos)
	for rec, err := range recs {
		require.NoError(t, err)
		ids := rec.Column(rec.Schema().FieldIndices("id")[0]).(*array.Int64)
		files := rec.Column(rec.Schema().FieldIndices(iceberg.FilePathColumnName)[0]).(*array.String)
		positions := rec.Column(rec.Schema().FieldIndices(iceberg.RowPositionColumnName)[0]).(*array.Int64)
		for i := range int(rec.NumRows()) {
			got[ids.Value(i)] = scannedRowPos{file: files.Value(i), pos: positions.Value(i)}
		}
		rec.Release()
	}
	assert.Equal(t, map[int64]scannedRowPos{
		1: {file: filePath, pos: 0},
		3: {file: filePath, pos: 2},
		4: {file: filePath, pos: 3},
	}, got)
}

func TestNormalizedChangelogIgnoresRowPositionMetadata(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer alloc.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), alloc)

	tbl := newV2RowLineageTestTable(t)
	tx := tbl.NewTransaction()
	require.NoError(t, tx.SetProperties(iceberg.Properties{
		table.WriteDeleteModeKey: table.WriteModeCopyOnWrite,
	}))
	tbl, err := tx.Commit(ctx)
	require.NoError(t, err)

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
	startSnap := tbl.CurrentSnapshot().SnapshotID

	// CoW delete of id=2 rewrites survivors (id=1, id=3) into a new data file with different _file/_pos.
	delTx := tbl.NewTransaction()
	require.NoError(t, delTx.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil))
	tbl, err = delTx.Commit(ctx)
	require.NoError(t, err)
	endSnap := tbl.CurrentSnapshot().SnapshotID

	changelog := tbl.NewIncrementalChangelogScan(table.WithRowPosition()).
		FromSnapshotExclusive(startSnap).
		ToSnapshot(endSnap)
	_, recs, err := changelog.ToNormalizedArrowRecords(ctx, table.ChangelogNormalizationOptions{})
	require.NoError(t, err)

	var changes []string
	for rec, err := range recs {
		require.NoError(t, err)
		ids := rec.Column(rec.Schema().FieldIndices("id")[0]).(*array.Int64)
		changeTypes := rec.Column(rec.Schema().FieldIndices(table.ChangelogChangeTypeColumn)[0]).(*array.String)
		for i := range int(rec.NumRows()) {
			changes = append(changes, changeTypes.Value(i)+":"+ids.ValueStr(i))
		}
		rec.Release()
	}
	// Survivors rewritten to a new file must cancel out, leaving only DELETE for id=2.
	assert.Equal(t, []string{string(table.ChangelogOpDelete) + ":2"}, changes)
}
