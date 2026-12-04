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
	"context"
	"fmt"
	"maps"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/stretchr/testify/require"
)

const pageIndexRows = 5000

var pageIndexSchema = iceberg.NewSchema(0,
	iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	iceberg.NestedField{ID: 2, Name: "s", Type: iceberg.PrimitiveTypes.String, Required: true},
	iceberg.NestedField{ID: 3, Name: "n", Type: iceberg.PrimitiveTypes.Int64},
	iceberg.NestedField{ID: 4, Name: "l", Type: iceberg.NewListType(5, iceberg.PrimitiveTypes.Int64, true), Required: true},
)

// pageIndexBatch has a sorted id, a string with 4 values, a nullable int64 that
// is null for rows 1000-1999 and 3000-3999, and a list<int64> with 4 values.
func pageIndexBatch(mem memory.Allocator) arrow.RecordBatch {
	nullable := compressionField(3, "n", arrow.PrimitiveTypes.Int64)
	nullable.Nullable = true
	sc := arrow.NewSchema([]arrow.Field{
		compressionField(1, "id", arrow.PrimitiveTypes.Int64),
		compressionField(2, "s", arrow.BinaryTypes.String),
		nullable,
		compressionField(4, "l", arrow.ListOfField(compressionField(5, "element", arrow.PrimitiveTypes.Int64))),
	}, nil)
	b := array.NewRecordBuilder(mem, sc)
	defer b.Release()
	list := b.Field(3).(*array.ListBuilder)
	for i := range int64(pageIndexRows) {
		b.Field(0).(*array.Int64Builder).Append(i)
		b.Field(1).(*array.StringBuilder).Append(fmt.Sprintf("s%03d", i%4))
		if (i/1000)%2 == 1 {
			b.Field(2).(*array.Int64Builder).AppendNull()
		} else {
			b.Field(2).(*array.Int64Builder).Append(i * 3)
		}
		list.Append(true)
		for j := range i % 4 {
			list.ValueBuilder().(*array.Int64Builder).Append((i + j) % 4)
		}
	}

	return b.NewRecordBatch()
}

func pageIndexProps(extra iceberg.Properties) iceberg.Properties {
	props := iceberg.Properties{
		ParquetPageSizeBytesKey: "1024",
		ParquetDictEnabledKey:   "false",
	}
	maps.Copy(props, extra)

	return props
}

func writePageIndexFile(tb testing.TB, fs iceio.WriteFileIO, sc *iceberg.Schema, props iceberg.Properties, batch arrow.RecordBatch) iceberg.DataFile {
	tb.Helper()
	names, err := iceberg.IndexByName(sc)
	require.NoError(tb, err)
	statsCols := make(map[int]StatisticsCollector)
	for name, id := range names {
		field, _ := sc.FindFieldByID(id)
		if typ, ok := field.Type.(iceberg.PrimitiveType); ok {
			statsCols[id] = StatisticsCollector{FieldID: id, Mode: MetricsMode{Typ: MetricModeNone}, ColName: name, IcebergTyp: typ}
		}
	}
	format := parquetFormat{}
	w, err := format.NewFileWriter(context.Background(), fs, nil, WriteFileInfo{
		FileSchema: sc,
		Spec:       *iceberg.UnpartitionedSpec,
		FileName:   "mem://page-index/data.parquet",
		WriteProps: format.GetWriteProperties(props),
		StatsCols:  statsCols,
	}, batch.Schema())
	require.NoError(tb, err)
	require.NoError(tb, w.Write(batch))
	df, err := w.Close()
	require.NoError(tb, err)

	return df
}

func TestParquetWriterPageIndex(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	batch := pageIndexBatch(mem)
	defer batch.Release()

	open := func(t *testing.T, extra iceberg.Properties) *file.Reader {
		fs := iceio.NewMemFS()
		df := writePageIndexFile(t, fs, pageIndexSchema, pageIndexProps(extra), batch)
		input, err := fs.Open(context.Background(), df.FilePath())
		require.NoError(t, err)
		t.Cleanup(func() { input.Close() })
		info, err := input.Stat()
		require.NoError(t, err)
		require.Equal(t, info.Size(), df.FileSizeBytes())
		rdr, err := file.NewParquetReader(input)
		require.NoError(t, err)
		t.Cleanup(func() { rdr.Close() })

		return rdr
	}
	readsBack := func(t *testing.T, rdr *file.Reader) {
		tbl, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{}, mem)
		require.NoError(t, err)
		got, err := tbl.ReadTable(context.Background())
		require.NoError(t, err)
		defer got.Release()
		for c := range 4 {
			col, err := array.Concatenate(got.Column(c).Data().Chunks(), mem)
			require.NoError(t, err)
			require.True(t, array.Equal(batch.Column(c), col), "column %d", c)
			col.Release()
		}
	}
	// indexes returns, per row group and column, whether the column and offset indexes exist.
	indexes := func(t *testing.T, rdr *file.Reader) [][][2]bool {
		var out [][][2]bool
		for rg := range rdr.NumRowGroups() {
			meta := rdr.MetaData().RowGroup(rg)
			var cols [][2]bool
			for c := range meta.NumColumns() {
				chunk, err := meta.ColumnChunk(c)
				require.NoError(t, err)
				cols = append(cols, [2]bool{chunk.GetColumnIndexLocation() != nil, chunk.GetOffsetIndexLocation() != nil})
			}
			out = append(out, cols)
		}

		return out
	}
	both := [][2]bool{{true, true}, {true, true}, {true, true}, {true, true}}

	t.Run("default", func(t *testing.T) {
		rdr := open(t, nil)
		require.Equal(t, [][][2]bool{both}, indexes(t, rdr))

		rgIdx, err := rdr.GetPageIndexReader().RowGroup(0)
		require.NoError(t, err)
		cidx, err := rgIdx.GetColumnIndex(0)
		require.NoError(t, err)
		require.Equal(t, metadata.Ascending, cidx.GetBoundaryOrder())
		typed := cidx.(*metadata.TypedColumnIndex[int64])
		for i, lo := range typed.MinValues() {
			require.LessOrEqual(t, lo, typed.MaxValues()[i])
		}

		nidx, err := rgIdx.GetColumnIndex(2)
		require.NoError(t, err)
		require.True(t, nidx.IsSetNullCounts())
		var nulls int64
		for _, n := range nidx.GetNullCounts() {
			nulls += n
		}
		require.EqualValues(t, 2000, nulls)

		readsBack(t, rdr)
	})

	t.Run("disabled", func(t *testing.T) {
		rdr := open(t, iceberg.Properties{ParquetPageIndexEnabledKey: "false"})
		require.Equal(t, [][][2]bool{{{false, false}, {false, false}, {false, false}, {false, false}}}, indexes(t, rdr))
	})

	t.Run("stats disabled for one column", func(t *testing.T) {
		rdr := open(t, iceberg.Properties{ParquetColumnStatsEnabledKeyPrefix + ".s": "false"})
		require.Equal(t, [][][2]bool{{{true, true}, {false, true}, {true, true}, {true, true}}}, indexes(t, rdr))
	})

	t.Run("several row groups", func(t *testing.T) {
		rdr := open(t, iceberg.Properties{ParquetRowGroupLimitKey: "1000"})
		require.Equal(t, [][][2]bool{both, both, both, both, both}, indexes(t, rdr))

		// Column n is null for all of row group 1.
		rgIdx, err := rdr.GetPageIndexReader().RowGroup(1)
		require.NoError(t, err)
		nidx, err := rgIdx.GetColumnIndex(2)
		require.NoError(t, err)
		require.NotEmpty(t, nidx.GetNullPages())
		for _, isNull := range nidx.GetNullPages() {
			require.True(t, isNull)
		}
	})

	t.Run("column compression", func(t *testing.T) {
		rdr := open(t, iceberg.Properties{ParquetCompressionColumnCodecKeyPrefix + ".id": "snappy"})
		require.Equal(t, [][][2]bool{both}, indexes(t, rdr))
	})

	for _, tc := range [][2]string{{"true", "1"}, {"true", "2"}, {"false", "1"}, {"false", "2"}} {
		t.Run("offsets match pages, dictionary "+tc[0]+" page version "+tc[1], func(t *testing.T) {
			rdr := open(t, iceberg.Properties{ParquetRowGroupLimitKey: "2000", ParquetDictEnabledKey: tc[0], ParquetPageVersionKey: tc[1]})
			require.Equal(t, 3, rdr.NumRowGroups())
			var dicts []int
			for rg := range rdr.NumRowGroups() {
				meta := rdr.MetaData().RowGroup(rg)
				rgIdx, err := rdr.GetPageIndexReader().RowGroup(rg)
				require.NoError(t, err)
				for c := range meta.NumColumns() {
					chunk, err := meta.ColumnChunk(c)
					require.NoError(t, err)
					start := chunk.DataPageOffset()
					if chunk.HasDictionaryPage() {
						start = chunk.DictionaryPageOffset()
						dicts = append(dicts, c)
					}
					oidx, err := rgIdx.GetOffsetIndex(c)
					require.NoError(t, err)
					locs := oidx.GetPageLocations()
					next := chunk.DataPageOffset()
					for _, page := range locs {
						require.Equal(t, next, page.Offset, "row group %d column %d", rg, c)
						next += int64(page.CompressedPageSize)
					}
					require.Equal(t, start+chunk.TotalCompressedSize(), next)

					// Each page starts a new row (repetition level 0) at its FirstRowIndex.
					pr, err := rdr.RowGroup(rg).GetColumnPageReader(c)
					require.NoError(t, err)
					var levels []int
					total := 0
					for pr.Next() {
						if p, ok := pr.Page().(file.DataPage); ok {
							levels = append(levels, int(p.NumValues()))
							total += int(p.NumValues())
						}
					}
					require.NoError(t, pr.Err())
					require.Greater(t, len(levels), 1, "row group %d column %d", rg, c)
					require.Len(t, locs, len(levels))
					reps := make([]int16, total) // flat columns: every level is a new row
					if c == 3 {
						cr, err := rdr.RowGroup(rg).Column(c)
						require.NoError(t, err)
						n, _, err := cr.(*file.Int64ColumnChunkReader).ReadBatch(int64(total), make([]int64, total), make([]int16, total), reps)
						require.NoError(t, err)
						require.EqualValues(t, total, n)
					}
					var pos int
					var row int64
					for i, n := range levels {
						require.Zero(t, reps[pos], "row group %d column %d page %d", rg, c, i)
						require.Equal(t, row, locs[i].FirstRowIndex, "row group %d column %d page %d", rg, c, i)
						for _, r := range reps[pos : pos+n] {
							if r == 0 {
								row++
							}
						}
						pos += n
					}
					require.Equal(t, meta.NumRows(), row)
				}
			}
			require.Equal(t, tc[0] == "true", len(dicts) > 0)

			readsBack(t, rdr)
		})
	}

	t.Run("seek", func(t *testing.T) {
		rdr := open(t, iceberg.Properties{ParquetRowGroupLimitKey: "2000"})
		fr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{BatchSize: 10}, mem)
		require.NoError(t, err)
		rr, err := fr.GetRecordReader(context.Background(), nil, nil)
		require.NoError(t, err)
		defer rr.Release()
		require.NoError(t, rr.SeekToRow(3950))
		require.True(t, rr.Next())
		require.EqualValues(t, 3950, rr.RecordBatch().Column(0).(*array.Int64).Value(0))
		require.True(t, array.SliceEqual(batch.Column(3), 3950, 3951, rr.RecordBatch().Column(3), 0, 1))
	})
}
