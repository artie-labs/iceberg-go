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
	"fmt"
	"path/filepath"
	"testing"

	"github.com/artie-labs/iceberg-go"
)

// BenchmarkArrowScanDeleteBitmapCache runs the same scan twice per op, as a
// repeated query would, with and without a shared delete bitmap cache. The
// position delete file also holds deletes for other data files, as in an
// unpartitioned table.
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
