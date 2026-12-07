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
	"math"
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/table/dv"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestProcessPositionalDeleteBitmapAcrossBatches(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(t.Context(), mem)
	bitmap := dv.NewRoaringPositionBitmap()
	bitmap.Set(3)
	process := processPositionalDeleteBitmap(ctx, bitmap, (&rowPositionSource{}).cursor())

	for i, values := range [][]int64{{10, 11, 12}, {13, 14}} {
		batch := checkedInt64RecordBatch(mem, values...)
		out, err := process(batch)
		require.NoError(t, err)
		if i == 0 {
			assert.Same(t, batch, out, "the clean first batch must retain its input")
			assert.Equal(t, values, out.Column(0).(*array.Int64).Int64Values())
		} else {
			assert.Equal(t, []int64{14}, out.Column(0).(*array.Int64).Int64Values())
		}
		out.Release()
	}
}

func TestCollectPosDeleteBitmapRejectsInvalidPositions(t *testing.T) {
	for _, tc := range []struct {
		name   string
		column func(memory.Allocator) arrow.Array
		want   string
	}{
		{name: "nil chunk", want: "nil pos column chunk"},
		{name: "wrong type", column: func(mem memory.Allocator) arrow.Array {
			return int32Array(mem, 1)
		}, want: "unsupported pos column type"},
		{name: "negative", column: func(mem memory.Allocator) arrow.Array {
			return int64Array(mem, -1)
		}, want: "negative pos -1"},
		{name: "null", column: func(mem memory.Allocator) arrow.Array {
			builder := array.NewInt64Builder(mem)
			defer builder.Release()
			builder.AppendNull()

			return builder.NewArray()
		}, want: "null pos in position delete file"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			var chunk *arrow.Chunked
			if tc.column != nil {
				column := tc.column(mem)
				defer column.Release()
				chunk = arrow.NewChunked(column.DataType(), []arrow.Array{column})
				defer chunk.Release()
			}

			bitmap, err := collectPosDeleteBitmap(positionDeletes{chunk})
			require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
			assert.ErrorContains(t, err, tc.want)
			assert.Nil(t, bitmap)
		})
	}
}

func TestCollectPosDeleteBitmapDeduplicates64BitPositions(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	first := int64Array(mem, 0, 2, 2, 1<<32)
	defer first.Release()
	second := int64Array(mem, 1<<32, math.MaxInt64)
	defer second.Release()
	column := arrow.NewChunked(arrow.PrimitiveTypes.Int64, []arrow.Array{first, second})
	defer column.Release()

	bitmap, err := collectPosDeleteBitmap(positionDeletes{column, column})
	require.NoError(t, err)
	assert.Equal(t, []uint64{0, 2, 1 << 32, math.MaxInt64}, slices.Collect(bitmap.Positions()))
}

func TestProcessPositionalDeleteBitmapPaths(t *testing.T) {
	const nrows = 4096
	values := make([]int64, nrows)
	for i := range values {
		values[i] = int64(i)
	}
	for _, tc := range []struct {
		name   string
		delete func(*dv.RoaringPositionBitmap)
		want   []int64
	}{
		{name: "all deleted", delete: func(b *dv.RoaringPositionBitmap) { b.SetRange(0, nrows) }, want: []int64{}},
		{name: "few survivors", delete: func(b *dv.RoaringPositionBitmap) {
			b.SetRange(0, 7)
			b.SetRange(8, 4000)
			b.SetRange(4001, nrows)
		}, want: []int64{7, 4000}},
		{name: "mask", delete: func(b *dv.RoaringPositionBitmap) { b.SetRange(1, nrows-3) }, want: []int64{0, nrows - 3, nrows - 2, nrows - 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			bitmap := dv.NewRoaringPositionBitmap()
			tc.delete(bitmap)
			process := processPositionalDeleteBitmap(compute.WithAllocator(t.Context(), mem), bitmap, (&rowPositionSource{}).cursor())

			out, err := process(checkedInt64RecordBatch(mem, values...))
			require.NoError(t, err)
			defer out.Release()
			assert.Equal(t, tc.want, out.Column(0).(*array.Int64).Int64Values())
		})
	}
}
