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
	"path/filepath"
	"testing"
	"testing/synctest"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
)

func TestArrowScanUnordered(t *testing.T) {
	const (
		files       = 32
		rowsPerFile = 256
		numWorkers  = 4
	)

	setup := func(t *testing.T) (*reorderGateIO, *Table, []FileScanTask, *memory.CheckedAllocator, context.Context) {
		dir := filepath.ToSlash(t.TempDir())
		gateIO := &reorderGateIO{}
		tbl, tasks := newReorderScanFixture(t, dir, files, rowsPerFile, gateIO)
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())

		return gateIO, tbl, tasks, mem, compute.WithAllocator(context.Background(), mem)
	}

	t.Run("slow head task does not stall others", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			gateIO, tbl, tasks, mem, ctx := setup(t)
			gateIO.arm(tasks[0].File.FilePath(), nil)

			_, records, err := tbl.Scan(WithMaxConcurrency(numWorkers), WithUnordered(), WithArrowBatchSize(64)).ReadTasks(ctx, tasks)
			require.NoError(t, err)

			type scanResult struct {
				ids     []int64
				rows    int64
				batches int
				err     error
			}
			done := make(chan scanResult, 1)
			go func() {
				var res scanResult
				for rec, err := range records {
					if err != nil {
						res.err = err
						done <- res

						return
					}
					col := rec.Column(0).(*array.Int64)
					res.ids = append(res.ids, col.Int64Values()...)
					res.rows += rec.NumRows()
					res.batches++
					rec.Release()
				}
				done <- res
			}()

			synctest.Wait()
			require.Equal(t, files-1, gateIO.gatedCloses())

			gateIO.release()
			result := <-done
			require.NoError(t, result.err)
			require.Equal(t, int64(files*rowsPerFile), result.rows)
			require.Equal(t, files*rowsPerFile/64, result.batches)

			seen := make(map[int64]bool, files*rowsPerFile)
			last := make(map[int64]int64, files)
			for _, id := range result.ids {
				require.False(t, seen[id], "duplicate id %d", id)
				seen[id] = true
				file := id / rowsPerFile
				if prev, ok := last[file]; ok {
					require.Greater(t, id, prev, "file %d out of order", file)
				}
				last[file] = id
			}
			require.Len(t, seen, files*rowsPerFile)
			mem.AssertSize(t, 0)
		})
	})

	t.Run("limit", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			_, tbl, tasks, mem, ctx := setup(t)

			_, records, err := tbl.Scan(WithMaxConcurrency(numWorkers), WithUnordered(), WithLimit(300)).ReadTasks(ctx, tasks)
			require.NoError(t, err)

			var rows int64
			for rec, err := range records {
				require.NoError(t, err)
				rows += rec.NumRows()
				rec.Release()
			}
			require.Equal(t, int64(300), rows)
			synctest.Wait()
			mem.AssertSize(t, 0)
		})
	})

	t.Run("early break", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			_, tbl, tasks, mem, ctx := setup(t)

			_, records, err := tbl.Scan(WithMaxConcurrency(numWorkers), WithUnordered()).ReadTasks(ctx, tasks)
			require.NoError(t, err)

			for rec, err := range records {
				require.NoError(t, err)
				rec.Release()

				break
			}
			synctest.Wait()
			mem.AssertSize(t, 0)
		})
	})
}
