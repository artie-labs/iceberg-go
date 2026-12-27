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
	"context"
	"fmt"
	"runtime"
	"testing"

	iceio "github.com/artie-labs/iceberg-go/io"
)

// BenchmarkScanEqualityDeleteMemory reports the peak live heap of a scan
// where every data file has its own large equality delete file. With release
// on, sets of finished tasks are freed, so the peak follows the tasks in
// flight and not the number of delete files. Release off keeps every set
// until the scan ends, as before, and is the baseline.
func BenchmarkScanEqualityDeleteMemory(b *testing.B) {
	const (
		numFiles      = 100
		rowsPerFile   = 1_000
		keysPerDelete = 200_000
	)

	fs := iceio.NewMemFS()
	tasks := make([]FileScanTask, numFiles)
	for i := range tasks {
		start := int64(i) * 1_000_000
		deletePath := fmt.Sprintf("mem://bench/delete-%d.parquet", i)
		writeInt64ParquetToMemFS(b, fs, deletePath, start+rowsPerFile/2, keysPerDelete)
		tasks[i] = newEqualityDeleteReleaseTask(b, fs,
			fmt.Sprintf("mem://bench/data-%d.parquet", i), start, rowsPerFile, deletePath)
	}

	for _, release := range []bool{false, true} {
		name := "release=off"
		if release {
			name = "release=on"
		}
		b.Run(name, func(b *testing.B) {
			for b.Loop() {
				scan := newEqualityDeleteReleaseScan(b)
				scan.fs = fs
				scan.keepEqualityDeleteSets = !release
				// The ordered scan runs up to 2*concurrency-1 tasks ahead; a
				// small fixed value keeps the gain visible on large machines.
				scan.concurrency = 4

				runtime.GC()
				var baseline runtime.MemStats
				runtime.ReadMemStats(&baseline)

				_, records, err := scan.GetRecords(context.Background(), tasks)
				if err != nil {
					b.Fatal(err)
				}

				// Each data file is one batch, so every batch starts a new task.
				var peak uint64
				rows := 0
				for record, err := range records {
					if err != nil {
						b.Fatal(err)
					}
					rows += int(record.NumRows())
					record.Release()

					runtime.GC()
					var m runtime.MemStats
					runtime.ReadMemStats(&m)
					peak = max(peak, m.HeapInuse)
				}
				if want := numFiles * rowsPerFile / 2; rows != want {
					b.Fatalf("got %d rows, want %d", rows, want)
				}

				b.ReportMetric(float64(peak)-float64(baseline.HeapInuse), "peak-heap-delta-B")
			}
		})
	}
}
