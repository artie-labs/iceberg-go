// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package table

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/stretchr/testify/require"
)

const stringScanColumns = 4

func writeStringScanFile(tb testing.TB, rowGroups, rowsPerGroup int) (*iceberg.Schema, iceio.IO, FileScanTask, int64) {
	tb.Helper()
	fields := []iceberg.NestedField{{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true}}
	for c := range stringScanColumns {
		fields = append(fields, iceberg.NestedField{
			ID: c + 2, Name: fmt.Sprintf("s%d", c), Type: iceberg.PrimitiveTypes.String,
		})
	}
	schema := iceberg.NewSchema(0, fields...)
	arrowSchema, err := SchemaToArrowSchema(schema, nil, true, false)
	require.NoError(tb, err)

	rowCount := int64(rowGroups * rowsPerGroup)
	bldr := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer bldr.Release()
	for i := range rowCount {
		bldr.Field(0).(*array.Int64Builder).Append(i)
		for c := range stringScanColumns {
			sb := bldr.Field(c + 1).(*array.StringBuilder)
			if (i+int64(c))%17 == 0 {
				sb.AppendNull()

				continue
			}
			sb.Append(strconv.FormatInt(i*31+int64(c), 36) + strings.Repeat("x", int(i%64)))
		}
	}
	record := bldr.NewRecordBatch()
	defer record.Release()
	tbl := array.NewTableFromRecords(arrowSchema, []arrow.RecordBatch{record})
	defer tbl.Release()

	var buf bytes.Buffer
	require.NoError(tb, pqarrow.WriteTable(tbl, &buf, int64(rowsPerGroup),
		parquet.NewWriterProperties(parquet.WithMaxRowGroupLength(int64(rowsPerGroup))),
		pqarrow.DefaultWriterProps()))

	path := filepath.Join(tb.TempDir(), "strings.parquet")
	fs := iceio.LocalFS{}
	require.NoError(tb, fs.WriteFile(context.Background(), path, buf.Bytes()))

	df, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
		path, iceberg.ParquetFile, nil, nil, nil, rowCount, int64(buf.Len()))
	require.NoError(tb, err)

	return schema, fs, FileScanTask{File: df.Build(), Length: int64(buf.Len())}, rowCount
}

func newStringScan(tb testing.TB, schema *iceberg.Schema, fs iceio.IO, props, options iceberg.Properties) *arrowScan {
	tb.Helper()
	metadata, err := NewMetadata(schema, iceberg.UnpartitionedSpec, UnsortedSortOrder, "mem://strings", props)
	require.NoError(tb, err)

	return &arrowScan{
		fs:              fs,
		metadata:        metadata,
		scanSchema:      metadata.CurrentSchema(),
		projectedSchema: metadata.CurrentSchema(),
		boundRowFilter:  iceberg.AlwaysTrue{},
		rowLimit:        -1,
		concurrency:     1,
		options:         options,
	}
}

func scanStringFile(tb testing.TB, schema *iceberg.Schema, fs iceio.IO, task FileScanTask, props iceberg.Properties) []arrow.RecordBatch {
	tb.Helper()
	scan := newStringScan(tb, schema, fs, props, nil)
	_, records, err := scan.GetRecords(context.Background(), []FileScanTask{task})
	require.NoError(tb, err)

	var out []arrow.RecordBatch
	for rec, err := range records {
		require.NoError(tb, err)
		out = append(out, rec)
	}

	return out
}

func TestArrowScanPreallocBinaryMatches(t *testing.T) {
	schema, fs, task, rowCount := writeStringScanFile(t, 3, 5000)

	for _, batchSize := range []string{"1000", "131072"} {
		t.Run("batch_"+batchSize, func(t *testing.T) {
			read := func(prealloc string) arrow.Table {
				recs := scanStringFile(t, schema, fs, task, iceberg.Properties{
					ParquetBatchSizeKey:      batchSize,
					ParquetPreallocBinaryKey: prealloc,
				})
				tbl := array.NewTableFromRecords(recs[0].Schema(), recs)
				for _, r := range recs {
					r.Release()
				}

				return tbl
			}
			off, on := read("false"), read("true")
			defer off.Release()
			defer on.Release()

			require.Equal(t, rowCount, on.NumRows())
			require.True(t, array.TableEqual(off, on))
		})
	}

	t.Run("invalid_scan_option", func(t *testing.T) {
		scan := newStringScan(t, schema, fs, nil, iceberg.Properties{ParquetPreallocBinaryKey: "maybe"})
		_, _, err := scan.GetRecords(t.Context(), []FileScanTask{task})
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	})
}

func BenchmarkArrowScanStringColumns(b *testing.B) {
	schema, fs, task, rowCount := writeStringScanFile(b, 4, 65536)

	for _, batchSize := range []string{"8192", "131072"} {
		for _, prealloc := range []string{"false", "true"} {
			b.Run(fmt.Sprintf("batch_%s/prealloc_%s", batchSize, prealloc), func(b *testing.B) {
				props := iceberg.Properties{ParquetBatchSizeKey: batchSize, ParquetPreallocBinaryKey: prealloc}
				b.ReportAllocs()
				for b.Loop() {
					var rows int64
					for _, rec := range scanStringFile(b, schema, fs, task, props) {
						rows += rec.NumRows()
						rec.Release()
					}
					if rows != rowCount {
						b.Fatalf("got %d rows, want %d", rows, rowCount)
					}
				}
			})
		}
	}
}
