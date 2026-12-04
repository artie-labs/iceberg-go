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
	"path/filepath"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

type pageScanRow struct{ pos, rowID int64 }

// scanPageRows returns _pos and _row_id (-1 without row lineage) by id.
func scanPageRows(t *testing.T, tbl *table.Table, lineage bool, opts ...table.ScanOption) map[int64]pageScanRow {
	t.Helper()
	opts = append(opts, table.WithRowPosition())
	if lineage {
		opts = append(opts, table.WithRowLineage())
	}
	_, records, err := tbl.Scan(opts...).ToArrowRecords(context.Background())
	require.NoError(t, err)

	got := map[int64]pageScanRow{}
	for rec, err := range records {
		require.NoError(t, err)
		ids := rec.Column(rec.Schema().FieldIndices("id")[0]).(*array.Int64)
		pos := rec.Column(rec.Schema().FieldIndices(iceberg.RowPositionColumnName)[0]).(*array.Int64)
		for i := range int(rec.NumRows()) {
			row := pageScanRow{pos: pos.Value(i), rowID: -1}
			if lineage {
				row.rowID = rec.Column(rec.Schema().FieldIndices(iceberg.RowIDColumnName)[0]).(*array.Int64).Value(i)
			}
			got[ids.Value(i)] = row
		}
		rec.Release()
	}

	return got
}

// TestScanPageIndexMatchesFullRead writes ids 0..399 sorted, in 2 row groups of
// 10 pages each, with n null for ids 200..239. Deletes hit pages that the
// filters keep and pages they skip.
func TestScanPageIndexMatchesFullRead(t *testing.T) {
	ref := func(name string) iceberg.UnboundTerm { return iceberg.Reference(name) }
	deleted := map[int64]bool{5: true, 47: true, 110: true, 250: true, 300: true, 395: true}
	filters := []struct {
		name  string
		expr  iceberg.BooleanExpression
		match func(id int64) bool
	}{
		{"point", iceberg.EqualTo(ref("id"), int64(48)), func(id int64) bool { return id == 48 }},
		{
			"between", iceberg.NewAnd(iceberg.GreaterThanEqual(ref("id"), int64(105)), iceberg.LessThanEqual(ref("id"), int64(130))),
			func(id int64) bool { return id >= 105 && id <= 130 },
		},
		{
			"in", iceberg.IsIn(ref("id"), int64(3), int64(249), int64(251), int64(399)),
			func(id int64) bool { return id == 3 || id == 249 || id == 251 || id == 399 },
		},
		{
			"or", iceberg.NewOr(iceberg.LessThan(ref("id"), int64(10)), iceberg.GreaterThan(ref("id"), int64(390))),
			func(id int64) bool { return id < 10 || id > 390 },
		},
		{"not", iceberg.NewNot(iceberg.GreaterThanEqual(ref("id"), int64(20))), func(id int64) bool { return id < 20 }},
		{"null pages", iceberg.IsNull(ref("n")), func(id int64) bool { return id >= 200 && id < 240 }},
		{
			"skips null pages", iceberg.NewAnd(iceberg.GreaterThanEqual(ref("n"), int64(230)), iceberg.LessThan(ref("id"), int64(260))),
			func(id int64) bool { return id >= 240 && id < 260 },
		},
	}

	for _, version := range []string{"2", "3"} {
		t.Run("v"+version, func(t *testing.T) {
			ctx := context.Background()
			lineage := version == "3"
			tbl := newPageIndexTable(t, version)
			tbl = appendPageIndexRows(t, tbl)
			requirePages(t, tbl, 2, 8)
			var del []int64
			for id := range deleted {
				del = append(del, id)
			}
			tbl, err := tbl.Delete(ctx, iceberg.IsIn(ref("id"), del...), nil)
			require.NoError(t, err)

			for _, f := range filters {
				t.Run(f.name, func(t *testing.T) {
					want := map[int64]pageScanRow{}
					for id := range int64(400) {
						if f.match(id) && !deleted[id] {
							want[id] = pageScanRow{pos: id, rowID: -1}
							if lineage {
								want[id] = pageScanRow{pos: id, rowID: id}
							}
						}
					}
					for _, on := range []string{"false", "true"} {
						got := scanPageRows(t, tbl, lineage, table.WithRowFilter(f.expr),
							table.WithOptions(iceberg.Properties{table.ParquetPageIndexReadKey: on}))
						require.Equal(t, want, got, "page index %s", on)
					}
				})
			}

			t.Run("delete with page index on", func(t *testing.T) {
				tx := tbl.NewTransaction()
				require.NoError(t, tx.SetProperties(iceberg.Properties{table.ParquetPageIndexReadKey: "true"}))
				tbl, err := tx.Commit(ctx)
				require.NoError(t, err)
				tbl, err = tbl.Delete(ctx, iceberg.EqualTo(ref("id"), int64(333)), nil)
				require.NoError(t, err)
				got := scanPageRows(t, tbl, lineage, table.WithRowFilter(iceberg.GreaterThan(ref("id"), int64(320))))
				require.Len(t, got, 400-321-2)
				require.NotContains(t, got, int64(333))
				require.Equal(t, int64(334), got[334].pos)
			})
		})
	}
}

func newPageIndexTable(t *testing.T, version string) *table.Table {
	location := filepath.ToSlash(t.TempDir())
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "n", Type: iceberg.PrimitiveTypes.Int64},
	)
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, location,
		iceberg.Properties{
			table.PropertyFormatVersion:   version,
			table.WriteDeleteModeKey:      table.WriteModeMergeOnRead,
			table.ParquetRowGroupLimitKey: "200",
			table.ParquetPageRowLimitKey:  "20",
			table.ParquetPageSizeBytesKey: "1",
		})
	require.NoError(t, err)
	metaLoc := location + "/metadata/v1.metadata.json"
	fsF := func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }

	return table.New(table.Identifier{"db", "page_index"}, meta, metaLoc, fsF,
		&concurrentTestCatalog{metadata: meta, location: metaLoc, fsF: fsF})
}

func appendPageIndexRows(t *testing.T, tbl *table.Table) *table.Table {
	sc := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "n", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, sc)
	defer b.Release()
	for id := range int64(400) {
		b.Field(0).(*array.Int64Builder).Append(id)
		if id >= 200 && id < 240 {
			b.Field(1).AppendNull()
		} else {
			b.Field(1).(*array.Int64Builder).Append(id)
		}
	}
	rec := b.NewRecordBatch()
	defer rec.Release()
	rdr, err := array.NewRecordReader(sc, []arrow.RecordBatch{rec})
	require.NoError(t, err)
	defer rdr.Release()
	tbl, err = tbl.Append(context.Background(), rdr, nil)
	require.NoError(t, err)

	return tbl
}

// requirePages checks the file's row groups and that each column chunk has at
// least minPages pages.
func requirePages(t *testing.T, tbl *table.Table, groups, minPages int) {
	tasks, err := tbl.Scan().PlanFiles(context.Background())
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	rdr, err := file.OpenParquetFile(tasks[0].File.FilePath(), false)
	require.NoError(t, err)
	defer rdr.Close()
	require.Equal(t, groups, rdr.NumRowGroups())
	for rg := range groups {
		idx, err := rdr.GetPageIndexReader().RowGroup(rg)
		require.NoError(t, err)
		for col := range 2 {
			oi, err := idx.GetOffsetIndex(col)
			require.NoError(t, err)
			require.GreaterOrEqual(t, len(oi.GetPageLocations()), minPages)
		}
	}
}
