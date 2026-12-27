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

package internal

import (
	"bytes"
	"testing"

	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/internal/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func feedStatsAgg[T iceberg.LiteralType](lo, hi T) func(StatsAgg) {
	return func(agg StatsAgg) {
		a := agg.(interface {
			updateMin(T)
			updateMax(T)
		})
		a.updateMin(hi)
		a.updateMin(lo)
		a.updateMax(lo)
		a.updateMax(hi)
	}
}

func statsAggBounds(t *testing.T, typ iceberg.PrimitiveType, phys string, trunc int, feed func(StatsAgg)) ([]byte, []byte) {
	t.Helper()
	agg, err := parquetFormat{}.createStatsAgg(typ, phys, trunc)
	require.NoError(t, err)
	feed(agg)
	lo, err := agg.MinAsBytes()
	require.NoError(t, err)
	hi, err := agg.MaxAsBytes()
	require.NoError(t, err)

	return lo, hi
}

func TestStatsAggTruncateKeepsFullBoundsForNonStringTypes(t *testing.T) {
	tests := []struct {
		name string
		typ  iceberg.PrimitiveType
		phys string
		feed func(StatsAgg)
	}{
		{"bool", iceberg.PrimitiveTypes.Bool, "BOOLEAN", feedStatsAgg(false, true)},
		{"double", iceberg.PrimitiveTypes.Float64, "DOUBLE", feedStatsAgg(1.5, 99.25)},
		{"long", iceberg.PrimitiveTypes.Int64, "INT64", feedStatsAgg[int64](37, 99)},
		{"decimal as int32", iceberg.MustDecimalTypeOf(9, 2), "INT32", feedStatsAgg[int32](37, 99)},
		{"uuid", iceberg.PrimitiveTypes.UUID, "FIXED_LEN_BYTE_ARRAY", feedStatsAgg(uuid.MustParse("00000000-0000-0000-0000-000000000001"), uuid.MustParse("ffffffff-0000-0000-0000-000000000001"))},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wantLo, wantHi := statsAggBounds(t, tt.typ, tt.phys, 0, tt.feed)
			lo, hi := statsAggBounds(t, tt.typ, tt.phys, 16, tt.feed)
			assert.Equal(t, wantLo, lo)
			assert.Equal(t, wantHi, hi)
		})
	}
}

func TestStatsAggTruncateStringAndBinary(t *testing.T) {
	t.Run("string", func(t *testing.T) {
		lo, hi := statsAggBounds(t, iceberg.PrimitiveTypes.String, "BYTE_ARRAY", 4, feedStatsAgg("abcdefgh", "wxyz1234"))
		assert.Equal(t, []byte("abcd"), lo)
		assert.Equal(t, []byte("wxy{"), hi)
	})
	t.Run("binary", func(t *testing.T) {
		lo, hi := statsAggBounds(t, iceberg.PrimitiveTypes.Binary, "BYTE_ARRAY", 4, feedStatsAgg([]byte{1, 2, 3, 4, 5, 6}, []byte{1, 2, 3, 9, 9, 9}))
		assert.Equal(t, []byte{1, 2, 3, 4}, lo)
		assert.Equal(t, []byte{1, 2, 3, 10}, hi)
	})
	t.Run("fixed", func(t *testing.T) {
		lo, hi := statsAggBounds(t, iceberg.MustFixedTypeOf(6), "FIXED_LEN_BYTE_ARRAY", 4, feedStatsAgg([]byte{1, 2, 3, 4, 5, 6}, []byte{1, 2, 3, 9, 9, 9}))
		assert.Equal(t, []byte{1, 2, 3, 4}, lo)
		assert.Equal(t, []byte{1, 2, 3, 10}, hi)
	})
	t.Run("fixed shorter than truncate length", func(t *testing.T) {
		lo, hi := statsAggBounds(t, iceberg.MustFixedTypeOf(4), "FIXED_LEN_BYTE_ARRAY", 16, feedStatsAgg([]byte{1, 2, 3, 4}, []byte{5, 6, 7, 8}))
		assert.Equal(t, []byte{1, 2, 3, 4}, lo)
		assert.Equal(t, []byte{5, 6, 7, 8}, hi)
	})
	t.Run("fixed upper prefix all 0xFF", func(t *testing.T) {
		lo, hi := statsAggBounds(t, iceberg.MustFixedTypeOf(6), "FIXED_LEN_BYTE_ARRAY", 4, feedStatsAgg([]byte{1, 2, 3, 4, 5, 6}, bytes.Repeat([]byte{0xFF}, 6)))
		assert.Equal(t, []byte{1, 2, 3, 4}, lo)
		assert.Nil(t, hi)
	})
}
