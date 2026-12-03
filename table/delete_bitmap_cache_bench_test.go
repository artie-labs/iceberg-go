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
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/stretchr/testify/require"
)

// writeLocalPosDeleteFile writes a position delete file that deletes every
// step-th row below rows of each data path.
func writeLocalPosDeleteFile(tb testing.TB, path string, dataPaths []string, rows, step int64) iceberg.DataFile {
	tb.Helper()

	pathBuilder := array.NewStringBuilder(memory.DefaultAllocator)
	posBuilder := array.NewInt64Builder(memory.DefaultAllocator)
	var count int64
	for _, dataPath := range dataPaths {
		for pos := int64(0); pos < rows; pos += step {
			pathBuilder.Append(dataPath)
			posBuilder.Append(pos)
			count++
		}
	}
	paths, positions := pathBuilder.NewArray(), posBuilder.NewArray()
	pathBuilder.Release()
	posBuilder.Release()
	record := array.NewRecordBatch(PositionalDeleteArrowSchema, []arrow.Array{paths, positions}, count)
	paths.Release()
	positions.Release()
	tbl := array.NewTableFromRecords(PositionalDeleteArrowSchema, []arrow.RecordBatch{record})
	record.Release()
	defer tbl.Release()

	var buf bytes.Buffer
	require.NoError(tb, pqarrow.WriteTable(tbl, &buf, count, nil, pqarrow.DefaultWriterProps()))
	require.NoError(tb, iceio.LocalFS{}.WriteFile(context.Background(), path, buf.Bytes()))
	builder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
		path, iceberg.ParquetFile, nil, nil, nil, count, int64(buf.Len()))
	require.NoError(tb, err)

	return builder.Build()
}

// BenchmarkArrowScanDeleteBitmapCache runs the same scan twice per op, with
// and without a shared delete bitmap cache. This is the best case for the
// cache: a repeated scan of the same data files, where reading the position
// delete file is most of the work. The delete file also holds deletes for
// other data files.
func BenchmarkArrowScanDeleteBitmapCache(b *testing.B) {
	metadata, fs, _, tasks, rowCount := benchmarkSplitParquetScanWithRowGroups(b, 2, 8192)
	deletePaths := []string{tasks[0].File.FilePath()}
	for i := range 15 {
		deletePaths = append(deletePaths, fmt.Sprintf("file:///data/other-%02d.parquet", i))
	}
	deleteFile := writeLocalPosDeleteFile(b, filepath.Join(b.TempDir(), "deletes.parquet"), deletePaths, rowCount, 2)
	for i := range tasks {
		tasks[i].DeleteFiles = []iceberg.DataFile{deleteFile}
	}

	for _, maxBytes := range []int64{0, 64 << 20} {
		name := "cache=off"
		if maxBytes > 0 {
			name = "cache=on"
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				cache := NewDeleteBitmapCache(maxBytes)
				for range 2 {
					scan := &arrowScan{
						metadata:          metadata,
						fs:                fs,
						projectedSchema:   metadata.CurrentSchema(),
						boundRowFilter:    iceberg.AlwaysTrue{},
						rowLimit:          -1,
						concurrency:       4,
						deleteBitmapCache: cache,
					}
					_, records, err := scan.GetRecords(b.Context(), tasks)
					if err != nil {
						b.Fatal(err)
					}
					var rows int64
					for record, err := range records {
						if err != nil {
							b.Fatal(err)
						}
						rows += record.NumRows()
						record.Release()
					}
					if rows != rowCount/2 {
						b.Fatalf("got %d rows, expected %d", rows, rowCount/2)
					}
				}
			}
		})
	}
}
