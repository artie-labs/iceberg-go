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
	"context"
	"fmt"
	"strconv"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

func BenchmarkCommitEqualityDeletesUnpartitioned(b *testing.B) {
	const batches, rows, target = 400, 1 << 20, 64 << 20
	keySc, err := table.SchemaToArrowSchema(iceberg.NewSchema(0, cdcSchema.Field(0)), nil, true, false)
	require.NoError(b, err)
	cat := newCDCCatalog(b)

	b.Run("batches=400/batch=8MiB/target=64MiB", func(b *testing.B) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		var peak int64
		records := func(yield func(arrow.RecordBatch, error) bool) {
			ids := make([]int64, rows)
			for i := range batches {
				for j := range ids {
					ids[j] = int64(i*rows + j)
				}
				bld := array.NewRecordBuilder(mem, keySc)
				bld.Field(0).(*array.Int64Builder).AppendValues(ids, nil)
				rec := bld.NewRecordBatch()
				bld.Release()
				peak = max(peak, int64(mem.CurrentAlloc()))
				ok := yield(rec, nil)
				rec.Release()
				if !ok {
					return
				}
			}
		}

		var files string
		n := 0
		for b.Loop() {
			tbl := newCDCTable(b, cat, fmt.Sprintf("eq_deletes_%d", n))
			n++
			tx := tbl.NewTransaction()
			require.NoError(b, tx.SetProperties(iceberg.Properties{
				table.WriteDeleteTargetFileSizeBytesKey: strconv.Itoa(target),
			}))
			require.NoError(b, tx.CommitEqualityDeletes(context.Background(), []int{1}, records, nil))
			tbl, err := tx.Commit(context.Background())
			require.NoError(b, err)
			files = tbl.CurrentSnapshot().Summary.Properties["added-equality-delete-files"]
		}
		deleteFiles, err := strconv.Atoi(files)
		require.NoError(b, err)
		b.ReportMetric(float64(peak)/(1<<20), "peak-arrow-MiB")
		b.ReportMetric(float64(deleteFiles), "delete-files")
		mem.AssertSize(b, 0)
	})
}
