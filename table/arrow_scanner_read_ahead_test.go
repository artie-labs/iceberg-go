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
	"context"
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/stretchr/testify/require"
)

func newReadAheadTestReader(t *testing.T, mem memory.Allocator, batches int) array.RecordReader {
	t.Helper()

	schema := arrow.NewSchema([]arrow.Field{{Name: "v", Type: arrow.PrimitiveTypes.Int64}}, nil)
	recs := make([]arrow.RecordBatch, 0, batches)
	for i := range batches {
		bldr := array.NewInt64Builder(mem)
		bldr.Append(int64(i))
		col := bldr.NewArray()
		bldr.Release()
		recs = append(recs, array.NewRecordBatch(schema, []arrow.Array{col}, 1))
		col.Release()
	}
	rdr, err := array.NewRecordReader(schema, recs)
	require.NoError(t, err)
	for _, rec := range recs {
		rec.Release()
	}

	return rdr
}

type countingRecordReader struct {
	array.RecordReader
	nexts int
}

func (r *countingRecordReader) Next() bool {
	r.nexts++

	return r.RecordReader.Next()
}

func TestDecodedBatches(t *testing.T) {
	for _, readAhead := range []bool{false, true} {
		t.Run(fmt.Sprintf("read_ahead_%t/all", readAhead), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			rdr := newReadAheadTestReader(t, mem, 5)
			defer rdr.Release()

			var got []int64
			for rec := range decodedBatches(rdr, readAhead) {
				got = append(got, rec.Column(0).(*array.Int64).Value(0))
				rec.Release()
			}
			require.Equal(t, []int64{0, 1, 2, 3, 4}, got)
			require.NoError(t, rdr.Err())
		})

		t.Run(fmt.Sprintf("read_ahead_%t/early_stop", readAhead), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			rdr := newReadAheadTestReader(t, mem, 5)
			defer rdr.Release()

			counted := &countingRecordReader{RecordReader: rdr}
			seen := 0
			for rec := range decodedBatches(counted, readAhead) {
				rec.Release()
				seen++
				if seen == 2 {
					break
				}
			}
			require.Equal(t, 2, seen)
			// At most one batch is decoded past the last one consumed.
			require.LessOrEqual(t, counted.nexts, 3)
		})
	}
}

func TestArrowScanReadAhead(t *testing.T) {
	schema := iceberg.NewSchema(1, iceberg.NestedField{
		ID: 1, Name: "value", Type: iceberg.PrimitiveTypes.Int64,
	})
	metadata, err := NewMetadata(schema, iceberg.UnpartitionedSpec,
		UnsortedSortOrder, "mem://bucket/table", nil)
	require.NoError(t, err)

	fs := iceio.NewMemFS()
	dataFile := writeLimitTestFile(t, fs, "mem://bucket/data/a.parquet", 0, 8000, 1000)
	tasks := []FileScanTask{{File: dataFile}}

	scanValues := func(t *testing.T, limit int64, stopAfter int) []int64 {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)
		ctx, cancel := context.WithCancel(compute.WithAllocator(t.Context(), mem))
		defer cancel()

		scan := &arrowScan{
			metadata:        metadata,
			fs:              fs,
			scanSchema:      schema,
			projectedSchema: schema,
			boundRowFilter:  iceberg.AlwaysTrue{},
			caseSensitive:   true,
			rowLimit:        limit,
			arrowBatchSize:  500,
			concurrency:     4,
		}
		_, records, err := scan.GetRecords(ctx, tasks)
		require.NoError(t, err)

		var got []int64
		batches := 0
		for rec, err := range records {
			if err != nil {
				require.ErrorIs(t, err, context.Canceled)

				break
			}
			got = append(got, rec.Column(0).(*array.Int64).Int64Values()...)
			rec.Release()
			batches++
			if batches == stopAfter {
				cancel()
			}
		}

		return got
	}

	t.Run("all rows in order", func(t *testing.T) {
		got := scanValues(t, -1, 0)
		require.Len(t, got, 8000)
		for i, v := range got {
			require.Equal(t, int64(i), v)
		}
	})

	t.Run("row limit", func(t *testing.T) {
		require.Len(t, scanValues(t, 1200, 0), 1200)
	})

	t.Run("cancel", func(t *testing.T) {
		scanValues(t, -1, 1)
	})
}
