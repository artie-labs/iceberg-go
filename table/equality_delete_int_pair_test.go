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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package table

import (
	"bytes"
	"fmt"
	"math"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// intPairTestSet encodes keys like the delete file reader. A nil value is a null.
func intPairTestSet(types [2]iceberg.Type, keys ...[2]any) *equalityDeleteSet {
	encoded := make(set[string], len(keys))
	var buf bytes.Buffer
	for _, key := range keys {
		buf.Reset()
		for i, value := range key {
			if value == nil {
				buf.WriteByte(0)

				continue
			}
			buf.WriteByte(1)
			if intPairKeyWidth(types[i]) == 4 {
				bufPutUint32(&buf, uint32(int32(value.(int64))))
			} else {
				bufPutUint64(&buf, uint64(value.(int64)))
			}
		}
		encoded[buf.String()] = struct{}{}
	}

	return &equalityDeleteSet{keys: encoded, fieldIDs: []int{1, 2}, colNames: []string{"a", "b"}, fieldTypes: types[:]}
}

func intPairTestColumn(t *testing.T, mem memory.Allocator, typ iceberg.Type, offset int, values []int64, valid []bool) arrow.Array {
	// AppendValues keeps the raw value under a null, which the probe must ignore.
	b := array.NewInt64Builder(mem)
	defer b.Release()
	b.AppendValues(make([]int64, offset), nil)
	b.AppendValues(values, valid)
	full := b.NewArray()
	defer full.Release()
	if intPairKeyWidth(typ) == 4 {
		narrow, err := compute.CastArray(t.Context(), full, compute.UnsafeCastOptions(arrow.PrimitiveTypes.Int32))
		require.NoError(t, err)
		defer narrow.Release()
		full = narrow
	}

	return array.NewSlice(full, int64(offset), int64(offset+len(values)))
}

func TestProcessEqualityDeletesIntPairMatchesGeneric(t *testing.T) {
	int32Type, int64Type := iceberg.PrimitiveTypes.Int32, iceberg.PrimitiveTypes.Int64
	left := []int64{math.MinInt32, -1, 0, 7, 7, 42, 5, math.MaxInt32, 0}
	leftValid := []bool{true, true, true, false, true, true, true, true, false}
	right := []int64{-1, 2, 0, 9, 9, 3, 5, 1, 0}
	rightValid := []bool{true, true, false, true, true, true, false, true, true}
	firstDeletes := [][2]any{{int64(math.MinInt32), int64(-1)}, {int64(7), int64(9)}, {nil, int64(9)}, {int64(42), int64(3)}}
	secondDeletes := [][2]any{{int64(0), nil}, {nil, nil}, {int64(5), int64(5)}, {int64(5), nil}, {int64(-1), int64(3)}}

	tests := []struct {
		name      string
		fileTypes [2]iceberg.Type
		keyTypes  [2]iceberg.Type
	}{
		{name: "int int", fileTypes: [2]iceberg.Type{int32Type, int32Type}, keyTypes: [2]iceberg.Type{int32Type, int32Type}},
		{name: "long long", fileTypes: [2]iceberg.Type{int64Type, int64Type}, keyTypes: [2]iceberg.Type{int64Type, int64Type}},
		{name: "long int", fileTypes: [2]iceberg.Type{int64Type, int32Type}, keyTypes: [2]iceberg.Type{int64Type, int32Type}},
		{name: "widened int to long", fileTypes: [2]iceberg.Type{int32Type, int32Type}, keyTypes: [2]iceberg.Type{int64Type, int64Type}},
	}
	for _, tt := range tests {
		for _, offset := range []int{0, 3} {
			t.Run(fmt.Sprintf("%s/offset=%d", tt.name, offset), func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)
				ctx := compute.WithAllocator(t.Context(), mem)

				fileSchema := iceberg.NewSchema(0,
					iceberg.NestedField{ID: 1, Name: "a", Type: tt.fileTypes[0]},
					iceberg.NestedField{ID: 2, Name: "b", Type: tt.fileTypes[1]})
				arrowSchema, err := SchemaToArrowSchema(fileSchema, nil, false, false)
				require.NoError(t, err)
				leftCol := intPairTestColumn(t, mem, tt.fileTypes[0], offset, left, leftValid)
				defer leftCol.Release()
				rightCol := intPairTestColumn(t, mem, tt.fileTypes[1], offset, right, rightValid)
				defer rightCol.Release()
				record := array.NewRecordBatch(arrowSchema, []arrow.Array{leftCol, rightCol}, int64(len(left)))
				defer record.Release()

				var fastSets, genericSets []*equalityDeleteSet
				for _, deletes := range [][][2]any{firstDeletes, secondDeletes} {
					genericSet := intPairTestSet(tt.keyTypes, deletes...)
					genericSet.intPairOnce.Do(func() {})
					fastSets = append(fastSets, intPairTestSet(tt.keyTypes, deletes...))
					genericSets = append(genericSets, genericSet)
				}

				fast, err := processEqualityDeletesColumnarForFile(ctx, fastSets, fileSchema, "data.parquet")
				require.NoError(t, err)
				for _, s := range fastSets {
					require.NotNil(t, s.intPair, "typed index must be exercised")
				}
				generic, err := processEqualityDeletesColumnarForFile(ctx, genericSets, fileSchema, "data.parquet")
				require.NoError(t, err)

				record.Retain()
				got, err := fast(record)
				require.NoError(t, err)
				defer got.Release()
				record.Retain()
				want, err := generic(record)
				require.NoError(t, err)
				defer want.Release()

				assert.True(t, array.RecordEqual(want, got), "generic: %s; fast: %s", want, got)
				assert.Equal(t, int64(3), got.NumRows())
			})
		}
	}
}

func TestProcessEqualityDeletesIntPairFallsBack(t *testing.T) {
	int32Type, int64Type := iceberg.PrimitiveTypes.Int32, iceberg.PrimitiveTypes.Int64
	flat := func(a, b iceberg.Type) *iceberg.Schema {
		return iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "a", Type: a},
			iceberg.NestedField{ID: 2, Name: "b", Type: b})
	}
	tests := []struct {
		name       string
		fileSchema *iceberg.Schema
		keyTypes   [2]iceberg.Type
		extraKey   string
	}{
		{name: "malformed key", fileSchema: flat(int64Type, int64Type), keyTypes: [2]iceberg.Type{int64Type, int64Type}, extraKey: "\x01\x00\x00"},
		{name: "trailing bytes", fileSchema: flat(int32Type, int32Type), keyTypes: [2]iceberg.Type{int32Type, int32Type}, extraKey: "\x00\x00\x00"},
		{name: "long data with int keys", fileSchema: flat(int64Type, int64Type), keyTypes: [2]iceberg.Type{int32Type, int64Type}},
		{name: "string field", fileSchema: flat(int64Type, iceberg.PrimitiveTypes.String), keyTypes: [2]iceberg.Type{int64Type, iceberg.PrimitiveTypes.String}},
		{
			name: "nested field", fileSchema: iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "a", Type: int64Type},
				iceberg.NestedField{ID: 3, Name: "s", Type: iceberg.NewStructType(
					iceberg.NestedField{ID: 2, Name: "b", Type: int64Type})}),
			keyTypes: [2]iceberg.Type{int64Type, int64Type},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			deleteSet := intPairTestSet(tt.keyTypes)
			if tt.extraKey != "" {
				deleteSet.keys[tt.extraKey] = struct{}{}
			}
			_, err := processEqualityDeletesColumnarForFile(t.Context(),
				[]*equalityDeleteSet{deleteSet}, tt.fileSchema, "data.parquet")
			require.NoError(t, err)
			require.Nil(t, deleteSet.intPair, "must use generic encoding")
		})
	}
}
