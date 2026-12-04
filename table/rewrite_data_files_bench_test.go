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
	"fmt"
	"maps"
	"os"
	"slices"
	"testing"

	"github.com/artie-labs/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

// BenchmarkRewriteDataFilesGroupConcurrency stages a bin-pack rewrite of
// 8 partitions x 4 files x 50k rows, one group per partition, with each
// group scanned by a single worker so only group concurrency varies.
func BenchmarkRewriteDataFilesGroupConcurrency(b *testing.B) {
	const partitions, files, rows = 8, 4, 50_000
	tbl := newPartialProgressPartitionedTable(b)
	ids := make([]int64, rows)
	for f := range files {
		for p := range partitions {
			for i := range ids {
				ids[i] = int64((f*partitions+p)*rows + i)
			}
			tbl = addPartitionedRowsOnRef(b, tbl, table.MainBranch, fmt.Sprintf("p%d-%d", p, f), fmt.Sprintf("p%d", p), ids...)
		}
	}

	tasks, err := tbl.Scan().PlanFiles(b.Context())
	require.NoError(b, err)
	byPartition := make(map[string]table.CompactionTaskGroup)
	for _, task := range tasks {
		key := fmt.Sprint(task.File.Partition())
		g := byPartition[key]
		g.PartitionKey = key
		g.Tasks = append(g.Tasks, task)
		g.TotalSizeBytes += task.File.FileSizeBytes()
		byPartition[key] = g
	}
	planned := slices.Collect(maps.Values(byPartition))
	require.Len(b, planned, partitions)

	initial := allParquetFiles(b, tbl.Location())
	for _, n := range []int{1, 2, 4, 8} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			opts := table.RewriteDataFilesOptions{
				MaxConcurrentFileGroupRewrites: n,
				GroupOptions:                   []table.CompactionGroupOption{table.WithCompactionScanConcurrency(1)},
			}
			b.ReportAllocs()
			for b.Loop() {
				_, err := tbl.NewTransaction().RewriteDataFiles(b.Context(), planned, opts)
				require.NoError(b, err)

				b.StopTimer()
				for _, path := range allParquetFiles(b, tbl.Location()) {
					if !slices.Contains(initial, path) {
						require.NoError(b, os.Remove(path))
					}
				}
				b.StartTimer()
			}
		})
	}
}
