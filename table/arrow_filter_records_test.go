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
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var filterRecordsSchema = iceberg.NewSchema(1,
	iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
	iceberg.NestedField{ID: 2, Name: "payload", Type: iceberg.PrimitiveTypes.String, Required: true},
)

// filterRecordsBatch builds rows with id = 0..n-1; every nullEvery-th id is
// null when nullEvery > 0.
func filterRecordsBatch(tb testing.TB, mem memory.Allocator, n, nullEvery int) arrow.RecordBatch {
	tb.Helper()

	arrowSchema, err := SchemaToArrowSchema(filterRecordsSchema, nil, false, false)
	require.NoError(tb, err)
	bldr := array.NewRecordBuilder(mem, arrowSchema)
	defer bldr.Release()
	for i := range n {
		if nullEvery > 0 && i%nullEvery == 0 {
			bldr.Field(0).AppendNull()
		} else {
			bldr.Field(0).(*array.Int64Builder).Append(int64(i))
		}
		bldr.Field(1).(*array.StringBuilder).Append(fmt.Sprintf("payload-%d", i))
	}

	return bldr.NewRecordBatch()
}

func TestFilterRecordsMaskShortcut(t *testing.T) {
	id := iceberg.Reference("id")
	tests := []struct {
		name        string
		filter      iceberg.BooleanExpression
		nullEvery   int
		wantIDs     []any
		sharesInput bool
	}{
		{name: "all true", filter: iceberg.GreaterThanEqual(id, int64(0)), wantIDs: []any{int64(0), int64(1), int64(2), int64(3), int64(4), int64(5)}, sharesInput: true},
		{name: "all false", filter: iceberg.LessThan(id, int64(0)), wantIDs: []any{}},
		{name: "mixed", filter: iceberg.GreaterThan(id, int64(3)), wantIDs: []any{int64(4), int64(5)}},
		{name: "null mask", filter: iceberg.GreaterThanEqual(id, int64(0)), nullEvery: 2, wantIDs: []any{int64(1), int64(3), int64(5)}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			filter, err := prepareBatchFilter(tt.filter, filterRecordsSchema, true)
			require.NoError(t, err)

			rec := filterRecordsBatch(t, mem, 6, tt.nullEvery)
			idValues := rec.Column(0).Data().Buffers()[1]
			got, err := filter(context.Background(), rec)
			require.NoError(t, err)
			defer got.Release()

			assert.Equal(t, int64(2), got.NumCols())
			assert.Equal(t, tt.sharesInput, got.Column(0).Data().Buffers()[1] == idValues)
			ids := []any{}
			col := got.Column(0).(*array.Int64)
			for i := range col.Len() {
				ids = append(ids, col.Value(i))
			}
			assert.Equal(t, tt.wantIDs, ids)
		})
	}
}

func TestMaskSelectsAll(t *testing.T) {
	bldr := array.NewBooleanBuilder(memory.DefaultAllocator)
	defer bldr.Release()
	bldr.AppendValues([]bool{false, true, true, false, true}, nil)
	arr := bldr.NewBooleanArray()
	defer arr.Release()

	tests := []struct {
		name         string
		offset, size int64
		want         bool
	}{
		{name: "sliced all true", offset: 1, size: 2, want: true},
		{name: "sliced mixed", offset: 2, size: 2, want: false},
		{name: "unsliced mixed", offset: 0, size: 5, want: false},
		{name: "empty", offset: 1, size: 0, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mask := array.NewSlice(arr, tt.offset, tt.offset+tt.size)
			defer mask.Release()
			assert.Equal(t, tt.want, maskSelectsAll(compute.NewDatum(mask), tt.size))
		})
	}
}

func BenchmarkArrowScanFilterRecords(b *testing.B) {
	const rows = 64 * 1024
	id := iceberg.Reference("id")
	for _, bc := range []struct {
		name   string
		filter iceberg.BooleanExpression
	}{
		{name: "all_true", filter: iceberg.GreaterThanEqual(id, int64(0))},
		{name: "all_false", filter: iceberg.LessThan(id, int64(0))},
		{name: "half", filter: iceberg.LessThan(id, int64(rows/2))},
	} {
		b.Run(bc.name, func(b *testing.B) {
			filter, err := prepareBatchFilter(bc.filter, filterRecordsSchema, true)
			require.NoError(b, err)
			rec := filterRecordsBatch(b, memory.DefaultAllocator, rows, 0)
			defer rec.Release()
			ctx := context.Background()

			b.ReportAllocs()
			for b.Loop() {
				rec.Retain()
				out, err := filter(ctx, rec)
				if err != nil {
					b.Fatal(err)
				}
				out.Release()
			}
		})
	}
}
