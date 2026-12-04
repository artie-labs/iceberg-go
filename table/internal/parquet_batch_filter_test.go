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

package internal

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/artie-labs/iceberg-go"
	"github.com/stretchr/testify/require"
)

const filterGroupRows = 1000

// writeFilterFile writes two groups of filterGroupRows rows: id is the row
// position in the file, s a payload.
func writeFilterFile(t *testing.T) []byte {
	sc := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "s", Type: arrow.BinaryTypes.String},
	}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, sc)
	defer b.Release()
	for i := range 2 * filterGroupRows {
		b.Field(0).(*array.Int64Builder).Append(int64(i))
		b.Field(1).(*array.StringBuilder).Append(fmt.Sprintf("row-%d", i))
	}
	rec := b.NewRecordBatch()
	defer rec.Release()

	var buf bytes.Buffer
	props := parquet.NewWriterProperties(parquet.WithPageIndexEnabled(true), parquet.WithDataPageSize(512),
		parquet.WithBatchSize(50), parquet.WithMaxRowGroupLength(filterGroupRows))
	w, err := pqarrow.NewFileWriter(sc, &buf, props, pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, w.Write(rec))
	require.NoError(t, w.Close())

	return buf.Bytes()
}

func TestMatchingRanges(t *testing.T) {
	data := writeFilterFile(t)
	span := func(from, to int64) []int64 {
		var rows []int64
		for r := from; r < to; r++ {
			rows = append(rows, r)
		}

		return rows
	}
	whole := []RowRange{{0, filterGroupRows}}

	cases := []struct {
		name  string
		batch int64
		rows  []int64 // matching rows of the group
		want  []RowRange
		dense bool
		calls int
	}{
		{name: "no match", rows: nil, want: nil, calls: 10},
		{name: "one match in batch 5", rows: []int64{550}, want: []RowRange{{500, 600}}},
		{name: "matches in batches 1 and 8", rows: []int64{150, 899}, want: []RowRange{{100, 200}, {800, 900}}},
		{name: "adjacent batches merge", rows: []int64{399, 400}, want: []RowRange{{300, 500}}},
		{name: "one batch gap is filled", rows: []int64{200, 450}, want: []RowRange{{200, 500}}},
		{name: "two batch gap is kept", rows: []int64{200, 550}, want: []RowRange{{200, 300}, {500, 600}}},
		{name: "under a quarter skipped gives whole group", rows: []int64{0, 200, 400, 600, 800}, want: whole},
		{name: "matches in 8 of 10 batches", rows: []int64{0, 100, 200, 400, 500, 600, 800, 900}, want: whole},
		{name: "dense first batch", rows: span(0, 60), want: whole, dense: true, calls: 1},
		{name: "sparse matches in batches 0-7 stop early", rows: []int64{0, 100, 200, 300, 400, 500, 600, 700}, want: whole, calls: 8},
		{
			name: "more than 8 ranges are capped", batch: 10,
			rows: []int64{0, 150, 300, 420, 450, 600, 720, 750, 900, 990},
			want: []RowRange{{0, 10}, {150, 160}, {300, 310}, {420, 460}, {600, 610}, {720, 760}, {900, 910}, {990, 1000}},
		},
		{name: "short last batch ends at the group end", batch: 300, rows: []int64{950}, want: []RowRange{{900, 1000}}},
		{name: "half a first batch is not dense", rows: span(0, 50), want: []RowRange{{0, 100}}},
		{name: "dense later batch is not dense", rows: append([]int64{5}, span(500, 600)...), want: []RowRange{{0, 100}, {500, 600}}},
		{name: "exactly 3/4 matched keeps the last quarter", batch: 250, rows: []int64{0, 250, 500}, want: []RowRange{{0, 750}}, calls: 4},
		{name: "scattered matches", rows: []int64{3, 37, 412, 415, 640, 999}, want: []RowRange{{0, 100}, {400, 700}, {900, 1000}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			batch := tc.batch
			if batch == 0 {
				batch = 100
			}
			fr := openFilterFile(t, data, batch)
			// Group 1 checks that ranges are relative to the group.
			keys := make(map[int64]bool)
			for _, r := range tc.rows {
				keys[filterGroupRows+r] = true
			}
			calls := 0
			rf := &RowGroupRowFilter{Cols: []int{0}, Match: func(rec arrow.RecordBatch) (int64, error) {
				calls++
				n := int64(0)
				for _, v := range rec.Column(0).(*array.Int64).Int64Values() {
					if keys[v] {
						n++
					}
				}

				return n, nil
			}}

			got, dense, err := matchingRanges(t.Context(), fr, rf, 1)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
			require.Equal(t, tc.dense, dense)
			if tc.calls > 0 {
				require.Equal(t, tc.calls, calls)
			}
			require.LessOrEqual(t, len(got), maxRangesPerGroup)
			for _, r := range tc.rows {
				require.True(t, inRanges(got, r), "row %d is not in %v", r, got)
			}
		})
	}

	t.Run("match error", func(t *testing.T) {
		boom := errors.New("boom")
		rf := &RowGroupRowFilter{Cols: []int{0}, Match: func(arrow.RecordBatch) (int64, error) { return 0, boom }}
		_, _, err := matchingRanges(t.Context(), openFilterFile(t, data, 100), rf, 0)
		require.ErrorIs(t, err, boom)
	})
}

func TestRangeReadable(t *testing.T) {
	open := func(data []byte) *file.Reader {
		rdr, err := file.NewParquetReader(bytes.NewReader(data))
		require.NoError(t, err)

		return rdr
	}
	indexed := open(writeRangeFile(t, true, true)).MetaData()
	plain := open(writeRangeFile(t, false, false)).MetaData()

	t.Run("flat columns with a page index", func(t *testing.T) {
		require.True(t, rangeReadable(indexed, []int{0, 1, 2}, 1))
	})
	t.Run("no page index", func(t *testing.T) {
		require.False(t, rangeReadable(plain, []int{0}, 1))
		require.False(t, rangeReadable(plain, nil, 1))
	})
	t.Run("list column", func(t *testing.T) {
		require.False(t, rangeReadable(indexed, []int{0, 3}, 1))
		require.False(t, rangeReadable(indexed, nil, 1))
	})
}

func openFilterFile(t *testing.T, data []byte, batch int64) *pqarrow.FileReader {
	rdr, err := file.NewParquetReader(bytes.NewReader(data))
	require.NoError(t, err)
	fr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{BatchSize: batch}, memory.DefaultAllocator)
	require.NoError(t, err)

	return fr
}

func inRanges(ranges []RowRange, row int64) bool {
	return slices.ContainsFunc(ranges, func(r RowRange) bool { return r.Start <= row && row < r.End })
}

func TestGetRecordsFilterRanges(t *testing.T) {
	const rows = 30000 // three full filter batches and a short one
	sc := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "s", Type: arrow.BinaryTypes.String},
		{Name: "st", Nullable: true, Type: arrow.StructOf(
			arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
			arrow.Field{Name: "b", Type: arrow.BinaryTypes.String, Nullable: true},
		)},
	}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, sc)
	defer b.Release()
	st := b.Field(2).(*array.StructBuilder)
	for i := range 2 * rows {
		b.Field(0).(*array.Int64Builder).Append(int64(i))
		b.Field(1).(*array.StringBuilder).Append(fmt.Sprintf("%064d", i))
		if i%7 == 0 {
			st.AppendNull()

			continue
		}
		st.Append(true)
		if a := st.FieldBuilder(0).(*array.Int64Builder); i%5 == 0 {
			a.AppendNull()
		} else {
			a.Append(int64(i))
		}
		if s := st.FieldBuilder(1).(*array.StringBuilder); i%3 == 0 {
			s.AppendNull()
		} else {
			s.Append(strconv.Itoa(i))
		}
	}
	rec := b.NewRecordBatch()
	defer rec.Release()
	var buf bytes.Buffer
	props := parquet.NewWriterProperties(parquet.WithPageIndexEnabled(true), parquet.WithDictionaryDefault(false),
		parquet.WithMaxRowGroupLength(rows))
	w, err := pqarrow.NewFileWriter(sc, &buf, props, pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, w.Write(rec))
	require.NoError(t, w.Close())

	// Group 0 matches in its first and short last filter batch, group 1 in its third.
	keys := map[int64]bool{100: true, 25000: true, rows + 17000: true}
	rf := &RowGroupRowFilter{Cols: []int{0}, Match: func(rec arrow.RecordBatch) (int64, error) {
		n := int64(0)
		for _, v := range rec.Column(0).(*array.Int64).Int64Values() {
			if keys[v] {
				n++
			}
		}

		return n, nil
	}}
	wantSpans := []RowGroupSpan{{0, 8192}, {24576, rows - 24576}, {rows + 16384, 8192}}
	all, _ := rangeRows(t, must(openRangeFile(t, bytes.NewReader(buf.Bytes())).GetRecordReader(t.Context(), nil, nil)))
	var want [][]string
	for _, s := range wantSpans {
		want = append(want, all[s.FirstRowPos:s.FirstRowPos+s.NumRows]...)
	}
	ctx := WithTableProperties(t.Context(), iceberg.Properties{ParquetLateMaterializationKey: "true"})

	for _, coalesce := range []bool{false, true} {
		t.Run(fmt.Sprintf("coalesce %t", coalesce), func(t *testing.T) {
			r := wrapPqArrowReader{FileReader: openRangeFile(t, bytes.NewReader(buf.Bytes()))}
			if coalesce {
				r = plannedRangeFile(t, newCountingFile(buf.Bytes()))
			}
			var spans []RowGroupSpan
			rr, err := r.GetRecords(ctx, nil, &ParquetRowGroupTester{
				RowFilter: func() *RowGroupRowFilter { return rf },
				Survivors: &spans,
			})
			require.NoError(t, err)
			got, _ := rangeRows(t, rr)
			require.Equal(t, wantSpans, spans)
			require.Equal(t, want, got)
		})
	}
}
