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
	"context"
	"errors"
	"fmt"
	"io/fs"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/artie-labs/iceberg-go"
	"github.com/stretchr/testify/require"
)

const rangeGroupRows = 100

func writeRangeFile(t *testing.T, pageIndex, withList bool) []byte {
	fields := []arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "s", Type: arrow.BinaryTypes.String},
		{Name: "n", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
	}
	if withList {
		fields = append(fields, arrow.Field{Name: "l", Type: arrow.ListOf(arrow.PrimitiveTypes.Int32), Nullable: true})
	}
	sc := arrow.NewSchema(fields, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, sc)
	defer b.Release()
	for i := range 3 * rangeGroupRows {
		b.Field(0).(*array.Int64Builder).Append(int64(i % 40))
		b.Field(1).(*array.StringBuilder).Append(fmt.Sprintf("row-%d", i))
		if i%7 == 0 {
			b.Field(2).AppendNull()
		} else {
			b.Field(2).(*array.Int32Builder).Append(int32(i))
		}
		if withList {
			lb := b.Field(3).(*array.ListBuilder)
			lb.Append(true)
			lb.ValueBuilder().(*array.Int32Builder).Append(int32(i))
		}
	}
	rec := b.NewRecordBatch()
	defer rec.Release()

	var buf bytes.Buffer
	props := parquet.NewWriterProperties(parquet.WithPageIndexEnabled(pageIndex), parquet.WithDataPageSize(64),
		parquet.WithBatchSize(16), parquet.WithMaxRowGroupLength(rangeGroupRows), parquet.WithDictionaryFor("s", false))
	w, err := pqarrow.NewFileWriter(sc, &buf, props, pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, w.Write(rec))
	require.NoError(t, w.Close())

	return buf.Bytes()
}

func openRangeFile(t *testing.T, src parquet.ReaderAtSeeker) *pqarrow.FileReader {
	rdr, err := file.NewParquetReader(src)
	require.NoError(t, err)
	fr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{Parallel: true, BatchSize: 16}, memory.DefaultAllocator)
	require.NoError(t, err)

	return fr
}

func plannedRangeFile(t *testing.T, f *countingFile) wrapPqArrowReader {
	c := &coalescingReader{File: f, sem: make(chan struct{}, coalesceConcurrency)}

	return wrapPqArrowReader{FileReader: openRangeFile(t, c), coalescer: c}
}

func rangeRows(t *testing.T, rr array.RecordReader) (rows [][]string, sizes []int64) {
	defer rr.Release()
	for rr.Next() {
		rec := rr.RecordBatch()
		sizes = append(sizes, rec.NumRows())
		for j := range int(rec.NumRows()) {
			row := make([]string, rec.NumCols())
			for i := range row {
				row[i] = rec.Column(i).ValueStr(j)
			}
			rows = append(rows, row)
		}
	}
	require.NoError(t, rr.Err())

	return rows, sizes
}

// wantRows slices the rows of a full read, whose groups all have rangeGroupRows rows.
func wantRows(all [][]string, rowGroups []int, ranges [][]RowRange) [][]string {
	var out [][]string
	for i, rg := range rowGroups {
		for _, r := range ranges[i] {
			out = append(out, all[int64(rg)*rangeGroupRows+r.Start:int64(rg)*rangeGroupRows+r.End]...)
		}
	}

	return out
}

func TestRowRangeReader(t *testing.T) {
	ctx := t.Context()
	cols := []int{0, 1, 2}
	indexed := writeRangeFile(t, true, true)

	meta := openRangeFile(t, bytes.NewReader(indexed)).ParquetReader()
	require.Equal(t, 3, meta.NumRowGroups())
	rgIndex, err := meta.GetPageIndexReader().RowGroup(0)
	require.NoError(t, err)
	oi, err := rgIndex.GetOffsetIndex(0)
	require.NoError(t, err)
	pages := oi.GetPageLocations()
	require.Greater(t, len(pages), 2)
	boundary := pages[2].FirstRowIndex

	cases := []struct {
		name      string
		rowGroups []int
		ranges    [][]RowRange
		sizes     []int64
	}{
		{"one range mid page", []int{0, 1, 2}, [][]RowRange{nil, {{boundary + 1, boundary + 3}}, nil}, nil},
		{"several ranges in one group", []int{1}, [][]RowRange{{{3, 7}, {40, 41}, {60, 90}}}, nil},
		{"groups 0 and 2", []int{0, 2}, [][]RowRange{{{10, 20}}, {{50, 60}}}, nil},
		{"first and last row", []int{0, 1, 2}, [][]RowRange{{{0, 1}}, nil, {{99, 100}}}, nil},
		{"range larger than batch", []int{0}, [][]RowRange{{{10, 50}}}, []int64{16, 16, 8}},
		{"range ends on page boundary", []int{0}, [][]RowRange{{{boundary - 3, boundary}, {boundary, boundary + 2}}}, nil},
	}
	for _, pageIndex := range []bool{true, false} {
		t.Run(fmt.Sprintf("page index %v", pageIndex), func(t *testing.T) {
			data := indexed
			if !pageIndex {
				data = writeRangeFile(t, false, true)
			}
			all, _ := rangeRows(t, must(openRangeFile(t, bytes.NewReader(data)).GetRecordReader(ctx, cols, nil)))
			require.Len(t, all, 3*rangeGroupRows)
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					rr, err := wrapPqArrowReader{FileReader: openRangeFile(t, bytes.NewReader(data))}.readRowRanges(ctx, cols, tc.rowGroups, tc.ranges)
					require.NoError(t, err)
					rows, sizes := rangeRows(t, rr)
					require.Equal(t, wantRows(all, tc.rowGroups, tc.ranges), rows)
					if tc.sizes != nil {
						require.Equal(t, tc.sizes, sizes)
					}
				})
			}
		})
	}

	t.Run("invalid", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			rowGroups []int
			ranges    [][]RowRange
			cols      []int
		}{
			{"length mismatch", []int{0, 1}, [][]RowRange{{{0, 1}}}, cols},
			{"unsorted", []int{0}, [][]RowRange{{{5, 6}, {1, 2}}}, cols},
			{"overlapping", []int{0}, [][]RowRange{{{1, 5}, {4, 6}}}, cols},
			{"empty range", []int{0}, [][]RowRange{{{3, 3}}}, cols},
			{"past group end", []int{0}, [][]RowRange{{{90, 101}}}, cols},
			{"bad row group", []int{3}, [][]RowRange{{{0, 1}}}, cols},
			{"negative row group", []int{-1}, [][]RowRange{{{0, 1}}}, cols},
			{"list column", []int{0}, [][]RowRange{{{5, 6}}}, []int{0, 3}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				w := plannedRangeFile(t, newCountingFile(indexed))
				_, err := w.readRowRanges(ctx, tc.cols, tc.rowGroups, tc.ranges)
				require.Error(t, err)
			})
		}
	})

	t.Run("nil cols", func(t *testing.T) {
		data := writeRangeFile(t, true, false)
		all, _ := rangeRows(t, must(openRangeFile(t, bytes.NewReader(data)).GetRecordReader(ctx, nil, nil)))
		rowGroups, ranges := []int{0, 2}, [][]RowRange{{{10, 20}}, {{50, 60}}}
		rr, err := wrapPqArrowReader{FileReader: openRangeFile(t, bytes.NewReader(data))}.readRowRanges(ctx, nil, rowGroups, ranges)
		require.NoError(t, err)
		rows, _ := rangeRows(t, rr)
		require.Equal(t, wantRows(all, rowGroups, ranges), rows)
	})
}

type countingFile struct {
	*bytes.Reader
	mu    sync.Mutex
	reads map[int64]int
}

func newCountingFile(data []byte) *countingFile {
	return &countingFile{Reader: bytes.NewReader(data), reads: map[int64]int{}}
}

func (f *countingFile) ReadAt(p []byte, off int64) (int, error) {
	f.mu.Lock()
	f.reads[off]++
	f.mu.Unlock()

	return f.Reader.ReadAt(p, off)
}

func (f *countingFile) Stat() (fs.FileInfo, error) { return nil, nil }
func (f *countingFile) Close() error               { return nil }

func TestCoalescingReaderOffsetIndexOnce(t *testing.T) {
	ctx := t.Context()
	data := writeRangeFile(t, true, true)
	cols := []int{0, 1, 2}
	rowGroups := []int{0, 2}
	ranges := [][]RowRange{{{5, 10}, {30, 35}}, {{20, 25}, {70, 75}}}

	ref := openRangeFile(t, bytes.NewReader(data))
	all, _ := rangeRows(t, must(ref.GetRecordReader(ctx, cols, nil)))
	// The offsets arrow reads each row group's offset index at.
	planner := &coalescingReader{}
	planner.planOffsetIndex(ref.ParquetReader().MetaData(), rowGroups)
	require.Len(t, planner.indexes, len(rowGroups))

	for _, planned := range []bool{true, false} {
		t.Run(fmt.Sprintf("planned %v", planned), func(t *testing.T) {
			f := newCountingFile(data)
			w := wrapPqArrowReader{FileReader: openRangeFile(t, f)}
			if planned {
				w = plannedRangeFile(t, f)
			}
			rr, err := w.readRowRanges(ctx, cols, rowGroups, ranges)
			require.NoError(t, err)
			rows, _ := rangeRows(t, rr)
			require.Equal(t, wantRows(all, rowGroups, ranges), rows)
			for off := range planner.indexes {
				if planned {
					require.Equal(t, 1, f.reads[off])
				} else {
					require.Greater(t, f.reads[off], 1)
				}
			}
		})
	}
}

func TestGetRecordsPageRanges(t *testing.T) {
	data := writeRangeFile(t, true, true)
	on := WithTableProperties(t.Context(), iceberg.Properties{ParquetPageIndexReadKey: "true"})
	cols := []int{0, 1, 2}
	all, _ := rangeRows(t, must(openRangeFile(t, bytes.NewReader(data)).GetRecordReader(t.Context(), cols, nil)))
	// Group 0 keeps two ranges, group 1 is whole, group 2 matches no page.
	byGroup := [][]RowRange{{{16, 32}, {64, 80}}, {{0, 100}}, nil}
	pages := func(rg *metadata.RowGroupMetaData, _ *metadata.RowGroupPageIndexReader, _ map[int]int) ([]RowRange, error) {
		return byGroup[rg.Ordinal()], nil
	}

	read := func(t *testing.T, ctx context.Context, w wrapPqArrowReader, cols []int, tester *ParquetRowGroupTester) [][]string {
		tester.Survivors = &[]RowGroupSpan{}
		rows, _ := rangeRows(t, must(w.GetRecords(ctx, cols, tester)))

		return rows
	}
	open := func() wrapPqArrowReader {
		return wrapPqArrowReader{FileReader: openRangeFile(t, bytes.NewReader(data))}
	}

	t.Run("narrows", func(t *testing.T) {
		for name, w := range map[string]wrapPqArrowReader{"plain": open(), "coalesced": plannedRangeFile(t, newCountingFile(data))} {
			t.Run(name, func(t *testing.T) {
				tester := &ParquetRowGroupTester{PageRanges: pages}
				rows := read(t, on, w, cols, tester)
				require.Equal(t, wantRows(all, []int{0, 1}, byGroup[:2]), rows)
				require.Equal(t, []RowGroupSpan{{16, 16}, {64, 16}, {100, 100}}, *tester.Survivors)
			})
		}
	})

	t.Run("matched counts read rows", func(t *testing.T) {
		tester := &ParquetRowGroupTester{
			PageRanges: pages,
			AllMatch:   func(rg *metadata.RowGroupMetaData, _ []int) bool { return rg.Ordinal() == 1 },
			Matched:    &[]RowGroupSpan{},
		}
		read(t, on, open(), cols, tester)
		require.Equal(t, []RowGroupSpan{{32, 100}}, *tester.Matched)
	})

	t.Run("option off", func(t *testing.T) {
		tester := &ParquetRowGroupTester{PageRanges: pages}
		require.Equal(t, all, read(t, t.Context(), open(), cols, tester))
		require.Nil(t, *tester.Survivors)
	})

	t.Run("list column reads whole groups", func(t *testing.T) {
		tester := &ParquetRowGroupTester{PageRanges: pages}
		rows := read(t, on, open(), []int{0, 3}, tester)
		require.Equal(t, 3*rangeGroupRows, len(rows))
		require.Nil(t, *tester.Survivors)
	})

	t.Run("error keeps the group", func(t *testing.T) {
		tester := &ParquetRowGroupTester{PageRanges: func(rg *metadata.RowGroupMetaData, idx *metadata.RowGroupPageIndexReader, m map[int]int) ([]RowRange, error) {
			if rg.Ordinal() == 0 {
				return nil, errors.New("bad index")
			}

			return pages(rg, idx, m)
		}}
		rows := read(t, on, open(), cols, tester)
		require.Equal(t, all[:2*rangeGroupRows], rows)
		require.Equal(t, []RowGroupSpan{{0, 100}, {100, 100}}, *tester.Survivors)
	})

	t.Run("no page matches", func(t *testing.T) {
		tester := &ParquetRowGroupTester{PageRanges: func(*metadata.RowGroupMetaData, *metadata.RowGroupPageIndexReader, map[int]int) ([]RowRange, error) {
			return nil, nil
		}}
		require.Empty(t, read(t, on, open(), cols, tester))
		require.Empty(t, *tester.Survivors)
	})
}
