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

package table

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/arrow-go/v18/parquet/variant"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/artie-labs/iceberg-go/table/internal"
	"github.com/stretchr/testify/require"
)

var rowFilterTestSchema = iceberg.NewSchema(0,
	iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	iceberg.NestedField{ID: 2, Name: "key", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	iceberg.NestedField{ID: 3, Name: "payload", Type: iceberg.PrimitiveTypes.String, Required: true},
)

// writeRowFilterParquet writes rows whose id is their file position. The key
// of the first and last row of each group is 0 and 1<<40, so statistics never
// prune a group; every other key equals the id. Dictionaries are off so they
// do not prune either.
func writeRowFilterParquet(tb testing.TB, path string, groups, rowsPerGroup int) iceberg.DataFile {
	return writeRowFilterParquetWith(tb, path, rowFilterTestSchema, groups, rowsPerGroup, 120)
}

// writeRowFilterParquetWith is writeRowFilterParquet with a payload padding of
// width bytes. A fourth field of sc, a list, holds the id.
func writeRowFilterParquetWith(
	tb testing.TB, path string, sc *iceberg.Schema, groups, rowsPerGroup, width int, opts ...parquet.WriterProperty,
) iceberg.DataFile {
	tb.Helper()

	arrSchema, err := SchemaToArrowSchema(sc, nil, true, false)
	require.NoError(tb, err)
	bldr := array.NewRecordBuilder(memory.DefaultAllocator, arrSchema)
	defer bldr.Release()
	padding := strings.Repeat("x", width)
	n := groups * rowsPerGroup
	for i := range n {
		key := int64(i)
		switch i % rowsPerGroup {
		case 0:
			key = 0
		case rowsPerGroup - 1:
			key = 1 << 40
		}
		bldr.Field(0).(*array.Int64Builder).Append(int64(i))
		bldr.Field(1).(*array.Int64Builder).Append(key)
		bldr.Field(2).(*array.StringBuilder).Append(fmt.Sprintf("%d-%s", i, padding))
		if len(sc.Fields()) > 3 {
			lb := bldr.Field(3).(*array.ListBuilder)
			lb.Append(true)
			lb.ValueBuilder().(*array.Int64Builder).Append(int64(i))
		}
	}
	rec := bldr.NewRecordBatch()
	defer rec.Release()
	tbl := array.NewTableFromRecords(arrSchema, []arrow.RecordBatch{rec})
	defer tbl.Release()

	fo, err := iceio.LocalFS{}.Create(context.Background(), path)
	require.NoError(tb, err)
	props := parquet.NewWriterProperties(append([]parquet.WriterProperty{
		parquet.WithMaxRowGroupLength(int64(rowsPerGroup)),
		parquet.WithDictionaryDefault(false),
		parquet.WithStats(true),
	}, opts...)...)
	require.NoError(tb, pqarrow.WriteTable(tbl, fo, int64(rowsPerGroup), props, pqarrow.DefaultWriterProps()))

	return &mockDataFile{path: path, contentType: iceberg.EntryContentData, format: iceberg.ParquetFile, count: int64(n)}
}

func newRowFilterScan(tb testing.TB, filter iceberg.BooleanExpression) *arrowScan {
	return newRowFilterScanOf(tb, rowFilterTestSchema, filter)
}

func newRowFilterScanOf(tb testing.TB, sc *iceberg.Schema, filter iceberg.BooleanExpression) *arrowScan {
	tb.Helper()

	meta, err := NewMetadata(sc, iceberg.UnpartitionedSpec, UnsortedSortOrder, tb.TempDir(),
		iceberg.Properties{PropertyFormatVersion: "3"})
	require.NoError(tb, err)
	bound, err := iceberg.BindExpr(sc, filter, true)
	require.NoError(tb, err)

	return &arrowScan{
		fs:              iceio.LocalFS{},
		metadata:        meta,
		scanSchema:      sc,
		projectedSchema: sc,
		boundRowFilter:  bound,
		rowLimit:        -1,
		concurrency:     1,
	}
}

// rowFilterTestGroupRows makes each group large enough for the scan to check
// the row filter before reading the payload.
const rowFilterTestGroupRows = 10000

func TestScanRowFilterSkipsRowGroups(t *testing.T) {
	t.Run("skips groups without a match and keeps deletes aligned", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "data.parquet")
		data := writeRowFilterParquet(t, path, 4, rowFilterTestGroupRows)
		dvFile := writeDeletionVector(t, path, []int64{30005})
		scan := newRowFilterScan(t, iceberg.IsIn(iceberg.Reference("key"), int64(10005), int64(30005), int64(30006)))

		got := scanIDs(t, scan, []FileScanTask{{File: data, DeletionVectorFiles: []iceberg.DataFile{dvFile}}})

		require.Equal(t, []int64{10005, 30006}, got)
	})

	t.Run("stops checking after a skip and keeps deletes aligned", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "data.parquet")
		data := writeRowFilterParquet(t, path, 6, rowFilterTestGroupRows)
		dvFile := writeDeletionVector(t, path, []int64{50005})
		scan := newRowFilterScan(t, iceberg.IsIn(iceberg.Reference("key"),
			int64(10005), int64(20005), int64(30005), int64(40005), int64(50005)))

		got := scanIDs(t, scan, []FileScanTask{{File: data, DeletionVectorFiles: []iceberg.DataFile{dvFile}}})

		require.Equal(t, []int64{10005, 20005, 30005, 40005}, got)
	})

	t.Run("stops checking after a dense match and keeps deletes aligned", func(t *testing.T) {
		n := int64(rowFilterTestGroupRows)
		path := filepath.Join(t.TempDir(), "data.parquet")
		data := writeRowFilterParquet(t, path, 4, rowFilterTestGroupRows)
		dvFile := writeDeletionVector(t, path, []int64{3*n + 5})
		scan := newRowFilterScan(t, iceberg.NewAnd(
			iceberg.GreaterThanEqual(iceberg.Reference("key"), n),
			iceberg.LessThan(iceberg.Reference("key"), int64(1<<40))))

		got := scanIDs(t, scan, []FileScanTask{{File: data, DeletionVectorFiles: []iceberg.DataFile{dvFile}}})

		var want []int64
		for id := n + 1; id < 4*n-1; id++ {
			if id%n != 0 && id%n != n-1 && id != 3*n+5 {
				want = append(want, id)
			}
		}
		require.Equal(t, want, got)
	})

	t.Run("no group matches", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "data.parquet")
		data := writeRowFilterParquet(t, path, 4, rowFilterTestGroupRows)
		scan := newRowFilterScan(t, iceberg.EqualTo(iceberg.Reference("key"), int64(2*rowFilterTestGroupRows)))

		got := scanIDs(t, scan, []FileScanTask{{File: data}, {File: data}})

		require.Empty(t, got)
	})

	t.Run("every group matches", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "data.parquet")
		data := writeRowFilterParquet(t, path, 4, rowFilterTestGroupRows)
		scan := newRowFilterScan(t, iceberg.EqualTo(iceberg.Reference("key"), int64(0)))

		got := scanIDs(t, scan, []FileScanTask{{File: data}})

		n := int64(rowFilterTestGroupRows)
		require.Equal(t, []int64{0, n, 2 * n, 3 * n}, got)
	})

	for _, coalesce := range []bool{false, true} {
		t.Run(fmt.Sprintf("reads only the filter column of skipped groups, coalesce=%t", coalesce), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "data.parquet")
			data := writeRowFilterParquet(t, path, 4, rowFilterTestGroupRows)
			content, err := os.ReadFile(path)
			require.NoError(t, err)
			rio := &remoteIO{MemFS: iceio.NewMemFS()}
			require.NoError(t, rio.WriteFile(t.Context(), path, content))
			bytesRead := func(filter iceberg.BooleanExpression) ([]int64, int64) {
				scan := newRowFilterScan(t, filter)
				scan.fs = rio
				scan.options = iceberg.Properties{ParquetCoalesceReadsKey: strconv.FormatBool(coalesce)}
				before := rio.bytes.Load()
				ids := scanIDs(t, scan, []FileScanTask{{File: data}})

				return ids, rio.bytes.Load() - before
			}

			all, allBytes := bytesRead(iceberg.AlwaysTrue{})
			require.Len(t, all, 4*rowFilterTestGroupRows)
			got, filteredBytes := bytesRead(iceberg.EqualTo(iceberg.Reference("key"), int64(2*rowFilterTestGroupRows+5)))
			require.Equal(t, []int64{2*rowFilterTestGroupRows + 5}, got)
			require.Less(t, 2*filteredBytes, allBytes)
		})
	}
}

func BenchmarkArrowScanSelectiveRowFilter(b *testing.B) {
	const (
		groups       = 16
		rowsPerGroup = 16384
	)
	path := filepath.Join(b.TempDir(), "data.parquet")
	data := writeRowFilterParquet(b, path, groups, rowsPerGroup)
	// Keys of the second to last row of every group but the first.
	var lateKeys []int64
	for g := 1; g < groups; g++ {
		lateKeys = append(lateKeys, int64((g+1)*rowsPerGroup-2))
	}
	for _, tc := range []struct {
		name     string
		filter   iceberg.BooleanExpression
		wantRows int64
	}{
		{name: "one_group_matches", filter: iceberg.EqualTo(iceberg.Reference("key"), int64(5*rowsPerGroup+7)), wantRows: 1},
		{name: "every_group_matches", filter: iceberg.EqualTo(iceberg.Reference("key"), int64(0)), wantRows: groups},
		{name: "first_group_misses", filter: iceberg.IsIn(iceberg.Reference("key"), lateKeys...), wantRows: groups - 1},
	} {
		b.Run(tc.name, func(b *testing.B) {
			benchScanRows(b, newRowFilterScan(b, tc.filter), data, tc.wantRows)
		})
	}
}

func benchScanRows(b *testing.B, scan *arrowScan, data iceberg.DataFile, wantRows int64) {
	b.ReportAllocs()
	for b.Loop() {
		_, records, err := scan.GetRecords(context.Background(), []FileScanTask{{File: data}})
		if err != nil {
			b.Fatal(err)
		}
		var rows int64
		for rec, err := range records {
			if err != nil {
				b.Fatal(err)
			}
			rows += rec.NumRows()
			rec.Release()
		}
		if rows != wantRows {
			b.Fatalf("got %d rows, want %d", rows, wantRows)
		}
	}
}

var rowFilterListSchema = iceberg.NewSchema(0, append(rowFilterTestSchema.Fields(), iceberg.NestedField{
	ID: 4, Name: "tags", Type: iceberg.NewListType(5, iceberg.PrimitiveTypes.Int64, true), Required: true,
})...)

// filterBatchRows is the batch size of the scan's row filter checks.
const filterBatchRows = 8192

func TestScanFilterBatchRanges(t *testing.T) {
	const g = 30000 // three full filter batches and a short one
	key := func(ks ...int64) iceberg.BooleanExpression { return iceberg.IsIn(iceberg.Reference("key"), ks...) }
	edges := []int64{8191, g + 8192, g + 16383, 2*g + 24576, 2*g + 29998}
	// Batches 0, 3, ..., 24 of one group: nine ranges, two batches apart.
	var scattered []int64
	for b := int64(0); b < 25; b += 3 {
		scattered = append(scattered, b*filterBatchRows+5)
	}
	idIn := func(from, to int64) iceberg.BooleanExpression {
		return iceberg.NewAnd(iceberg.GreaterThanEqual(iceberg.Reference("id"), from), iceberg.LessThan(iceberg.Reference("id"), to))
	}

	for _, tc := range []struct {
		name         string
		groups, rows int
		sc           *iceberg.Schema
		noPageIndex  bool
		filter       iceberg.BooleanExpression
		dv, pos      []int64
		want         []int64
	}{
		{name: "matches at batch edges", filter: key(edges...), want: edges},
		{name: "first row of each group", filter: key(0), want: []int64{0, g, 2 * g}},
		{name: "sparse matches in every group", filter: key(100, 25000, g+9000, 2*g+17000), want: []int64{100, 25000, g + 9000, 2*g + 17000}},
		{name: "more ranges than the cap", groups: 1, rows: 25 * filterBatchRows, filter: key(scattered...), want: scattered},
		// Row g+3616 is where row g+20000 lands if its range start is lost.
		{name: "deletion vector", filter: key(g+20000, g+20001, 2*g+5), dv: []int64{g + 20001, g + 3616}, want: []int64{g + 20000, 2*g + 5}},
		{name: "position deletes", filter: key(g+20000, g+20001, 2*g+5), pos: []int64{g + 20001, g + 3616}, want: []int64{g + 20000, 2*g + 5}},
		// Every group is kept and narrowed; row 8192+3616 is where row g+20000 lands if the spans are dropped.
		{name: "deletion vector, every group narrowed", filter: key(5, g+20000, g+20001, 2*g+5), dv: []int64{g + 20001, 8192 + 3616}, want: []int64{5, g + 20000, 2*g + 5}},
		{
			name:   "group proven by statistics after a narrowed group",
			filter: iceberg.NewOr(key(100, 2*g+100), idIn(g, 2*g)),
			want:   append(append([]int64{100}, positionRange(g, 2*g)...), 2*g+100),
		},
		{name: "file without a page index", noPageIndex: true, filter: key(edges...), want: edges},
		{name: "list column", sc: rowFilterListSchema, filter: key(edges...), want: edges},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sc := cmp.Or(tc.sc, rowFilterTestSchema)
			path := filepath.Join(t.TempDir(), "data.parquet")
			data := writeRowFilterParquetWith(t, path, sc, cmp.Or(tc.groups, 3), cmp.Or(tc.rows, g), 40,
				parquet.WithPageIndexEnabled(!tc.noPageIndex))
			task := FileScanTask{File: data}
			if tc.dv != nil {
				task.DeletionVectorFiles = []iceberg.DataFile{writeDeletionVector(t, path, tc.dv)}
			}
			if tc.pos != nil {
				task.DeleteFiles = []iceberg.DataFile{writePositionDeletes(t, path, tc.pos)}
			}
			want := make([]string, len(tc.want))
			for i, id := range tc.want {
				want[i] = strconv.FormatInt(id, 10)
			}
			read := func(t *testing.T, on bool) [][]string {
				scan := newRowFilterScanOf(t, sc, tc.filter)
				// Small read batches let a misplaced proven span pass rows unfiltered.
				scan.options = iceberg.Properties{ParquetLateMaterializationKey: strconv.FormatBool(on), ParquetBatchSizeKey: "1000"}

				return scanRows(t, scan, task)
			}
			for _, on := range []bool{false, true} {
				t.Run(fmt.Sprintf("late materialization %t", on), func(t *testing.T) {
					rows := read(t, on)
					ids := make([]string, len(rows))
					for i, row := range rows {
						ids[i] = row[0]
					}
					require.Equal(t, want, ids)
					if on {
						require.Equal(t, read(t, false), rows, "every column matches a read without late materialization")
					}
				})
			}
		})
	}

	// The cases above pass without narrowing too: check that this file shape is narrowed.
	t.Run("reader narrows this file shape", func(t *testing.T) {
		data := writeRowFilterParquetWith(t, filepath.Join(t.TempDir(), "data.parquet"), rowFilterTestSchema, 3, g, 40,
			parquet.WithPageIndexEnabled(true))
		cfg, err := internal.ParseParquetReadConfig(iceberg.Properties{ParquetLateMaterializationKey: "true"})
		require.NoError(t, err)
		ctx := internal.WithParquetReadConfig(t.Context(), cfg)
		src, err := internal.GetFile(ctx, iceio.LocalFS{}, data, false)
		require.NoError(t, err)
		rdr, err := src.GetReader(ctx)
		require.NoError(t, err)
		defer rdr.Close()
		rf := &internal.RowGroupRowFilter{Cols: []int{1}, Match: func(rec arrow.RecordBatch) (int64, error) {
			if slices.Contains(rec.Column(0).(*array.Int64).Int64Values(), 100) {
				return 1, nil
			}

			return 0, nil
		}}
		var spans []internal.RowGroupSpan
		rr, err := rdr.GetRecords(ctx, nil, &internal.ParquetRowGroupTester{
			RowFilter: func() *internal.RowGroupRowFilter { return rf },
			Survivors: &spans,
		})
		require.NoError(t, err)
		rr.Release()
		require.Equal(t, []internal.RowGroupSpan{{FirstRowPos: 0, NumRows: filterBatchRows}}, spans)
	})

	t.Run("scan option reaches the reader", func(t *testing.T) {
		scan := newRowFilterScan(t, key(0))
		scan.options = iceberg.Properties{ParquetLateMaterializationKey: "maybe"}
		_, _, err := scan.GetRecords(t.Context(), []FileScanTask{{File: &mockDataFile{format: iceberg.ParquetFile}}})
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	})
}

// The page index and late materialization must compare a millisecond column in
// the filter's microseconds, or they drop rows that match.
func TestScanTimestampMillisWithPageSkipping(t *testing.T) {
	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp, Required: true},
		iceberg.NestedField{ID: 3, Name: "payload", Type: iceberg.PrimitiveTypes.String, Required: true},
	)
	arrSchema, err := SchemaToArrowSchema(sc, nil, true, false)
	require.NoError(t, err)
	fields := arrSchema.Fields()
	fields[1].Type = &arrow.TimestampType{Unit: arrow.Millisecond}
	arrSchema = arrow.NewSchema(fields, nil)

	const start, rows = int64(1_704_067_200_000), 30000 // 2024-01-01
	bldr := array.NewRecordBuilder(memory.DefaultAllocator, arrSchema)
	defer bldr.Release()
	for i := range int64(rows) {
		bldr.Field(0).(*array.Int64Builder).Append(i)
		bldr.Field(1).(*array.TimestampBuilder).Append(arrow.Timestamp(start + i))
		bldr.Field(2).(*array.StringBuilder).Append(strings.Repeat("x", 120))
	}
	rec := bldr.NewRecordBatch()
	defer rec.Release()
	tbl := array.NewTableFromRecords(arrSchema, []arrow.RecordBatch{rec})
	defer tbl.Release()

	path := filepath.Join(t.TempDir(), "data.parquet")
	fo, err := iceio.LocalFS{}.Create(t.Context(), path)
	require.NoError(t, err)
	require.NoError(t, pqarrow.WriteTable(tbl, fo, rows, parquet.NewWriterProperties(
		parquet.WithDictionaryDefault(false), parquet.WithStats(true), parquet.WithPageIndexEnabled(true),
	), pqarrow.DefaultWriterProps()))
	data := &mockDataFile{path: path, contentType: iceberg.EntryContentData, format: iceberg.ParquetFile, count: rows}

	ref := iceberg.Reference("ts")
	filter := iceberg.NewAnd(
		iceberg.GreaterThanEqual(ref, iceberg.Timestamp((start+20000)*1000)),
		iceberg.LessThan(ref, iceberg.Timestamp((start+20003)*1000)),
	)
	for _, opts := range []iceberg.Properties{
		{},
		{ParquetPageIndexReadKey: "true"},
		{ParquetLateMaterializationKey: "true"},
		{ParquetPageIndexReadKey: "true", ParquetLateMaterializationKey: "true"},
	} {
		t.Run(fmt.Sprint(opts), func(t *testing.T) {
			scan := newRowFilterScanOf(t, sc, filter)
			scan.options = opts
			var ids []string
			for _, row := range scanRows(t, scan, FileScanTask{File: data}) {
				ids = append(ids, row[0])
			}
			require.Equal(t, []string{"20000", "20001", "20002"}, ids)
		})
	}
}

// scanRows returns every column of the rows scan reads.
func scanRows(tb testing.TB, scan *arrowScan, task FileScanTask) [][]string {
	tb.Helper()

	_, records, err := scan.GetRecords(tb.Context(), []FileScanTask{task})
	require.NoError(tb, err)
	var rows [][]string
	for rec, err := range records {
		require.NoError(tb, err)
		for j := range int(rec.NumRows()) {
			row := make([]string, rec.NumCols())
			for i := range row {
				row[i] = rec.Column(i).ValueStr(j)
			}
			rows = append(rows, row)
		}
		rec.Release()
	}

	return rows
}

func BenchmarkArrowScanFilterBatchRanges(b *testing.B) {
	const groups, rows = 8, 65536
	path := filepath.Join(b.TempDir(), "data.parquet")
	data := writeRowFilterParquetWith(b, path, rowFilterTestSchema, groups, rows, 120, parquet.WithPageIndexEnabled(true))
	// One key per group, in the fourth of its eight filter batches.
	var keys []int64
	for g := range groups {
		keys = append(keys, int64(g*rows+3*filterBatchRows+7))
	}
	key := iceberg.Reference("key")
	for _, tc := range []struct {
		name     string
		filter   iceberg.BooleanExpression
		wantRows int64
	}{
		{name: "one_batch_per_group", filter: iceberg.IsIn(key, keys...), wantRows: groups},
		{name: "dense", filter: iceberg.NewAnd(iceberg.GreaterThan(key, int64(0)), iceberg.LessThan(key, int64(1<<40))), wantRows: groups * (rows - 2)},
	} {
		for _, on := range []bool{false, true} {
			b.Run(fmt.Sprintf("%s/late_materialization=%t", tc.name, on), func(b *testing.B) {
				scan := newRowFilterScan(b, tc.filter)
				scan.options = iceberg.Properties{ParquetLateMaterializationKey: strconv.FormatBool(on)}
				benchScanRows(b, scan, data, tc.wantRows)
			})
		}
	}
}

var rowFilterShapeFileSchema = iceberg.NewSchema(0,
	iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	iceberg.NestedField{ID: 2, Name: "n", Type: iceberg.PrimitiveTypes.Int64},
	iceberg.NestedField{ID: 3, Name: "f", Type: iceberg.PrimitiveTypes.Float64},
	iceberg.NestedField{ID: 4, Name: "s", Type: iceberg.NewStructType(
		iceberg.NestedField{ID: 6, Name: "a", Type: iceberg.PrimitiveTypes.Int64},
	)},
	iceberg.NestedField{ID: 5, Name: "payload", Type: iceberg.PrimitiveTypes.String, Required: true},
)

// rowFilterShapeTableSchema adds columns that the data file lacks.
var rowFilterShapeTableSchema = iceberg.NewSchema(0, append(rowFilterShapeFileSchema.Fields(),
	iceberg.NestedField{ID: 7, Name: "gone", Type: iceberg.PrimitiveTypes.Int64},
	iceberg.NestedField{ID: 8, Name: "dflt", Type: iceberg.PrimitiveTypes.Int64, InitialDefault: int64(42)},
)...)

// rowFilterShapeRow describes row i of a file with 4 groups. Only group 2
// holds values other than 0, 1.0 and -1, so a filter on them can skip every
// other group; nulls and NaNs appear in every group.
type rowFilterShapeRow struct {
	n, a          int64
	f             float64
	nNull, sNull  bool
	aNull, inHot2 bool
}

func rowFilterShape(i int) rowFilterShapeRow {
	j := i % rowFilterTestGroupRows
	if i/rowFilterTestGroupRows != 2 {
		odd := j%2 == 1
		f := 1.0
		if odd {
			f = math.NaN()
		}

		return rowFilterShapeRow{n: 0, nNull: odd, f: f, sNull: !odd, a: -1}
	}

	r := rowFilterShapeRow{n: int64(i), f: float64(i), a: int64(i), inHot2: true}
	switch j {
	case 5:
		r.nNull, r.f, r.sNull = true, math.NaN(), true
	case 6:
		r.aNull = true
	}

	return r
}

// writeRowFilterShapeParquet writes 4 groups without statistics or
// dictionaries, so only the row filter check can skip a group.
func writeRowFilterShapeParquet(tb testing.TB, path string, fieldIDs bool) iceberg.DataFile {
	tb.Helper()

	arrSchema, err := SchemaToArrowSchema(rowFilterShapeFileSchema, nil, fieldIDs, false)
	require.NoError(tb, err)
	bldr := array.NewRecordBuilder(memory.DefaultAllocator, arrSchema)
	defer bldr.Release()
	padding := strings.Repeat("x", 120)
	n := 4 * rowFilterTestGroupRows
	for i := range n {
		r := rowFilterShape(i)
		bldr.Field(0).(*array.Int64Builder).Append(int64(i))
		if r.nNull {
			bldr.Field(1).AppendNull()
		} else {
			bldr.Field(1).(*array.Int64Builder).Append(r.n)
		}
		bldr.Field(2).(*array.Float64Builder).Append(r.f)
		sb := bldr.Field(3).(*array.StructBuilder)
		switch {
		case r.sNull:
			sb.AppendNull()
		case r.aNull:
			sb.Append(true)
			sb.FieldBuilder(0).AppendNull()
		default:
			sb.Append(true)
			sb.FieldBuilder(0).(*array.Int64Builder).Append(r.a)
		}
		bldr.Field(4).(*array.StringBuilder).Append(fmt.Sprintf("%d-%s", i, padding))
	}
	rec := bldr.NewRecordBatch()
	defer rec.Release()
	tbl := array.NewTableFromRecords(arrSchema, []arrow.RecordBatch{rec})
	defer tbl.Release()

	fo, err := iceio.LocalFS{}.Create(context.Background(), path)
	require.NoError(tb, err)
	props := parquet.NewWriterProperties(
		parquet.WithMaxRowGroupLength(rowFilterTestGroupRows),
		parquet.WithDictionaryDefault(false),
		parquet.WithStats(false),
	)
	require.NoError(tb, pqarrow.WriteTable(tbl, fo, rowFilterTestGroupRows, props, pqarrow.DefaultWriterProps()))

	return &mockDataFile{path: path, contentType: iceberg.EntryContentData, format: iceberg.ParquetFile, count: int64(n)}
}

func writeIDEqualityDeletes(tb testing.TB, path string, ids ...int64) iceberg.DataFile {
	tb.Helper()

	arrSchema, err := SchemaToArrowSchema(iceberg.NewSchema(0, rowFilterShapeFileSchema.Field(0)), nil, true, false)
	require.NoError(tb, err)
	bldr := array.NewRecordBuilder(memory.DefaultAllocator, arrSchema)
	defer bldr.Release()
	bldr.Field(0).(*array.Int64Builder).AppendValues(ids, nil)
	rec := bldr.NewRecordBatch()
	defer rec.Release()
	tbl := array.NewTableFromRecords(arrSchema, []arrow.RecordBatch{rec})
	defer tbl.Release()
	fo, err := iceio.LocalFS{}.Create(context.Background(), path)
	require.NoError(tb, err)
	require.NoError(tb, pqarrow.WriteTable(tbl, fo, tbl.NumRows(), nil, pqarrow.DefaultWriterProps()))

	builder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentEqDeletes,
		path, iceberg.ParquetFile, nil, nil, nil, int64(len(ids)), 1024)
	require.NoError(tb, err)

	return builder.EqualityFieldIDs([]int{1}).Build()
}

var rowFilterTypedFileSchema = iceberg.NewSchema(0,
	iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	iceberg.NestedField{ID: 2, Name: "i", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	iceberg.NestedField{ID: 3, Name: "f", Type: iceberg.PrimitiveTypes.Float32, Required: true},
	iceberg.NestedField{ID: 4, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp, Required: true},
	iceberg.NestedField{ID: 5, Name: "tsns", Type: iceberg.PrimitiveTypes.TimestampNs, Required: true},
	iceberg.NestedField{ID: 6, Name: "dec", Type: iceberg.MustDecimalTypeOf(10, 2), Required: true},
	iceberg.NestedField{ID: 7, Name: "v", Type: iceberg.VariantType{}, Required: true},
	iceberg.NestedField{ID: 8, Name: "payload", Type: iceberg.PrimitiveTypes.String, Required: true},
)

// rowFilterTypedTableSchema promotes i to long and f to double.
var rowFilterTypedTableSchema = func() *iceberg.Schema {
	fields := rowFilterTypedFileSchema.Fields()
	fields[1].Type = iceberg.PrimitiveTypes.Int64
	fields[2].Type = iceberg.PrimitiveTypes.Float64

	return iceberg.NewSchema(0, fields...)
}()

// rowFilterTypedTS is the timestamp, in microseconds, of row i.
func rowFilterTypedTS(i int) int64 { return 1_700_000_000_000_000 + int64(i)*1000 }

// writeRowFilterTypedParquet writes 4 groups whose values all grow with the
// row id, without statistics or dictionaries.
func writeRowFilterTypedParquet(tb testing.TB, path string) iceberg.DataFile {
	tb.Helper()

	arrSchema, err := SchemaToArrowSchema(rowFilterTypedFileSchema, nil, true, false)
	require.NoError(tb, err)
	bldr := array.NewRecordBuilder(memory.DefaultAllocator, arrSchema)
	defer bldr.Release()
	padding := strings.Repeat("x", 120)
	n := 4 * rowFilterTestGroupRows
	for i := range n {
		bldr.Field(0).(*array.Int64Builder).Append(int64(i))
		bldr.Field(1).(*array.Int32Builder).Append(int32(i))
		bldr.Field(2).(*array.Float32Builder).Append(float32(i))
		bldr.Field(3).(*array.TimestampBuilder).Append(arrow.Timestamp(rowFilterTypedTS(i)))
		bldr.Field(4).(*array.TimestampBuilder).Append(arrow.Timestamp(rowFilterTypedTS(i) * 1000))
		bldr.Field(5).(*array.Decimal128Builder).Append(decimal128.FromI64(int64(i)))
		var vb variant.Builder
		require.NoError(tb, vb.Append(map[string]any{"a": int64(i)}))
		v, err := vb.Build()
		require.NoError(tb, err)
		bldr.Field(6).(*extensions.VariantBuilder).Append(v)
		bldr.Field(7).(*array.StringBuilder).Append(fmt.Sprintf("%d-%s", i, padding))
	}
	rec := bldr.NewRecordBatch()
	defer rec.Release()
	tbl := array.NewTableFromRecords(arrSchema, []arrow.RecordBatch{rec})
	defer tbl.Release()

	fo, err := iceio.LocalFS{}.Create(context.Background(), path)
	require.NoError(tb, err)
	props := parquet.NewWriterProperties(
		parquet.WithMaxRowGroupLength(rowFilterTestGroupRows),
		parquet.WithDictionaryDefault(false),
		parquet.WithStats(false),
	)
	require.NoError(tb, pqarrow.WriteTable(tbl, fo, rowFilterTestGroupRows, props, pqarrow.DefaultWriterProps()))

	return &mockDataFile{path: path, contentType: iceberg.EntryContentData, format: iceberg.ParquetFile, count: int64(n)}
}

func TestScanRowFilterShapesMatchRowByRow(t *testing.T) {
	const (
		groupRows = rowFilterTestGroupRows
		hot       = 2 * groupRows
	)
	notZero := iceberg.NotEqualTo(iceberg.Reference("n"), int64(0))
	notZeroWant := func(r rowFilterShapeRow, _ int) bool { return r.inHot2 && !r.nNull }

	for _, tc := range []struct {
		name            string
		filter          iceberg.BooleanExpression
		want            func(r rowFilterShapeRow, id int) bool
		caseInsensitive bool
		nameMapping     bool
		deletes         bool
		typed           bool
	}{
		{name: "not equal drops nulls", filter: notZero, want: notZeroWant},
		{
			name: "is null", filter: iceberg.IsNull(iceberg.Reference("n")),
			want: func(r rowFilterShapeRow, _ int) bool { return r.nNull },
		},
		{
			name:   "not null and equal",
			filter: iceberg.NewAnd(iceberg.NotNull(iceberg.Reference("n")), iceberg.EqualTo(iceberg.Reference("n"), int64(hot+7))),
			want:   func(_ rowFilterShapeRow, id int) bool { return id == hot+7 },
		},
		{
			name: "greater than drops NaN", filter: iceberg.GreaterThan(iceberg.Reference("f"), 1.5),
			want: func(r rowFilterShapeRow, _ int) bool { return r.f > 1.5 },
		},
		{
			name: "is NaN", filter: iceberg.IsNaN(iceberg.Reference("f")),
			want: func(r rowFilterShapeRow, _ int) bool { return math.IsNaN(r.f) },
		},
		{
			name: "struct child", filter: iceberg.GreaterThanEqual(iceberg.Reference("s.a"), int64(0)),
			want: func(r rowFilterShapeRow, _ int) bool { return !r.sNull && !r.aNull && r.a >= 0 },
		},
		{
			name:   "struct child is null",
			filter: iceberg.NewAnd(iceberg.IsNull(iceberg.Reference("s.a")), notZero),
			want:   func(r rowFilterShapeRow, _ int) bool { return (r.sNull || r.aNull) && r.inHot2 && !r.nNull },
		},
		{
			name:   "column missing from the file",
			filter: iceberg.NewAnd(iceberg.IsNull(iceberg.Reference("gone")), notZero),
			want:   notZeroWant,
		},
		{
			name:   "missing column with an initial default",
			filter: iceberg.NewAnd(iceberg.EqualTo(iceberg.Reference("dflt"), int64(42)), notZero),
			want:   notZeroWant,
		},
		{
			name:            "case insensitive binding",
			filter:          iceberg.NotEqualTo(iceberg.Reference("N"), int64(0)),
			want:            notZeroWant,
			caseInsensitive: true,
		},
		{name: "file without field IDs read by name mapping", filter: notZero, want: notZeroWant, nameMapping: true},
		{
			name: "position and equality deletes after skipped groups", filter: notZero, deletes: true,
			want: func(r rowFilterShapeRow, id int) bool { return notZeroWant(r, id) && id != hot+8 && id != hot+9 },
		},
		{
			name: "int promoted to long", typed: true,
			filter: iceberg.GreaterThanEqual(iceberg.Reference("i"), int64(3*groupRows)),
			want:   func(_ rowFilterShapeRow, id int) bool { return id >= 3*groupRows },
		},
		{
			name: "float promoted to double", typed: true,
			filter: iceberg.LessThan(iceberg.Reference("f"), float64(groupRows)-0.5),
			want:   func(_ rowFilterShapeRow, id int) bool { return id < groupRows },
		},
		{
			name: "timestamp bound between groups", typed: true,
			filter: iceberg.GreaterThan(iceberg.Reference("ts"), iceberg.Timestamp(rowFilterTypedTS(2*groupRows-1)+500)),
			want:   func(_ rowFilterShapeRow, id int) bool { return id >= 2*groupRows },
		},
		{
			name: "timestamp_ns bound between groups", typed: true,
			filter: iceberg.LessThanEqual(iceberg.Reference("tsns"), iceberg.TimestampNano(rowFilterTypedTS(groupRows)*1000-1)),
			want:   func(_ rowFilterShapeRow, id int) bool { return id < groupRows },
		},
		{
			name: "decimal", typed: true,
			filter: iceberg.GreaterThan(iceberg.Reference("dec"),
				iceberg.Decimal{Val: decimal128.FromI64(int64(3*groupRows + 5)), Scale: 2}),
			want: func(_ rowFilterShapeRow, id int) bool { return id > 3*groupRows+5 },
		},
		{
			name: "variant extract", typed: true,
			filter: iceberg.LiteralPredicate(iceberg.OpGTEQ, iceberg.Extract("v", "$.a", iceberg.PrimitiveTypes.Int64),
				iceberg.NewLiteral(int64(3*groupRows))),
			want: func(_ rowFilterShapeRow, id int) bool { return id >= 3*groupRows },
		},
		{
			name: "or matching different groups", typed: true,
			filter: iceberg.NewOr(iceberg.EqualTo(iceberg.Reference("i"), int64(groupRows+3)),
				iceberg.EqualTo(iceberg.Reference("i"), int64(3*groupRows+4))),
			want: func(_ rowFilterShapeRow, id int) bool { return id == groupRows+3 || id == 3*groupRows+4 },
		},
		{
			name: "not", typed: true,
			filter: iceberg.NewNot(iceberg.LessThan(iceberg.Reference("i"), int64(3*groupRows))),
			want:   func(_ rowFilterShapeRow, id int) bool { return id >= 3*groupRows },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "data.parquet")
			tableSchema := rowFilterShapeTableSchema
			var data iceberg.DataFile
			if tc.typed {
				tableSchema = rowFilterTypedTableSchema
				data = writeRowFilterTypedParquet(t, path)
			} else {
				data = writeRowFilterShapeParquet(t, path, !tc.nameMapping)
			}
			props := iceberg.Properties{PropertyFormatVersion: "3"}
			if tc.nameMapping {
				mapping, err := json.Marshal(rowFilterShapeTableSchema.NameMapping())
				require.NoError(t, err)
				props[DefaultNameMappingKey] = string(mapping)
			}
			meta, err := NewMetadata(tableSchema, iceberg.UnpartitionedSpec, UnsortedSortOrder, t.TempDir(), props)
			require.NoError(t, err)
			caseSensitive := !tc.caseInsensitive
			bound, err := iceberg.BindExpr(tableSchema, tc.filter, caseSensitive)
			require.NoError(t, err)
			scan := &arrowScan{
				fs:              iceio.LocalFS{},
				metadata:        meta,
				scanSchema:      tableSchema,
				projectedSchema: tableSchema,
				boundRowFilter:  bound,
				caseSensitive:   caseSensitive,
				rowLimit:        -1,
				concurrency:     1,
			}
			task := FileScanTask{File: data}
			if tc.deletes {
				task.DeleteFiles = []iceberg.DataFile{writePositionDeletes(t, path, []int64{hot + 8})}
				task.EqualityDeleteFiles = []iceberg.DataFile{writeIDEqualityDeletes(t, path+".eq.parquet", hot+9)}
			}

			got := scanIDs(t, scan, []FileScanTask{task})

			var want []int64
			for id := range 4 * rowFilterTestGroupRows {
				if tc.want(rowFilterShape(id), id) {
					want = append(want, int64(id))
				}
			}
			require.Equal(t, want, got)
		})
	}
}
