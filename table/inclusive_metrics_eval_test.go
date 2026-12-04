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
	"fmt"
	"sync"
	"testing"

	"github.com/artie-labs/iceberg-go"
	iceberginternal "github.com/artie-labs/iceberg-go/internal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var idSchema = iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64})

func idRangeFile(t *testing.T, count, lower, upper int64) iceberg.DataFile {
	t.Helper()

	builder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
		fmt.Sprintf("mem://%d-%d-%d.parquet", count, lower, upper), iceberg.ParquetFile, nil, nil, nil, count, 1024)
	require.NoError(t, err)

	return builder.ValueCounts(map[int]int64{1: count}).NullValueCounts(map[int]int64{1: 0}).
		LowerBoundValues(map[int][]byte{1: mustMarshal(t, iceberg.Int64Literal(lower))}).
		UpperBoundValues(map[int][]byte{1: mustMarshal(t, iceberg.Int64Literal(upper))}).
		Build()
}

func assertEvalNoAllocs(t *testing.T, file iceberg.DataFile) {
	t.Helper()

	eval, err := newInclusiveMetricsEvaluator(idSchema, iceberg.GreaterThan(iceberg.Reference("id"), int64(10)), true, false)
	require.NoError(t, err)

	match, err := eval(file)
	require.NoError(t, err)
	require.True(t, match)

	allocs := testing.AllocsPerRun(100, func() {
		match, err = eval(file)
	})
	require.NoError(t, err)
	assert.True(t, match)
	assert.InDelta(t, 0.0, allocs, 0.5)
}

func TestInclusiveMetricsEvalNoAllocs(t *testing.T) {
	t.Run("full_maps_path", func(t *testing.T) {
		file := idRangeFile(t, 100, 0, 100)
		dataFileStats(file)
		require.Nil(t, iceberginternal.BorrowedDataFileStatsForFields(file, []int{1}))

		assertEvalNoAllocs(t, file)
	})
}

func TestInclusiveMetricsEvalConcurrent(t *testing.T) {
	greater, err := newInclusiveMetricsEvaluator(idSchema, iceberg.GreaterThan(iceberg.Reference("id"), int64(10)), true, true)
	require.NoError(t, err)
	in, err := newInclusiveMetricsEvaluator(idSchema, iceberg.IsIn(iceberg.Reference("id"), int64(5), int64(500)), true, false)
	require.NoError(t, err)

	low := idRangeFile(t, 100, 0, 100)
	high := idRangeFile(t, 100, 200, 300)
	builder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
		"mem://empty.parquet", iceberg.ParquetFile, nil, nil, nil, 0, 0)
	require.NoError(t, err)
	empty := builder.Build()
	// One file reads the full stats maps, the others the per-field scratch.
	dataFileStats(high)

	cases := []struct {
		name string
		eval func(iceberg.DataFile) (bool, error)
		file iceberg.DataFile
		want bool
	}{
		{"greater/low", greater, low, true},
		{"greater/high", greater, high, true},
		{"greater/empty", greater, empty, true},
		{"in/low", in, low, true},
		{"in/high", in, high, false},
		{"in/empty", in, empty, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.eval(tc.file)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}

	t.Run("interleaved", func(t *testing.T) {
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				for range 1000 {
					for _, tc := range cases {
						got, err := tc.eval(tc.file)
						if err != nil || got != tc.want {
							assert.Failf(t, "wrong result", "%s: got %v, err %v", tc.name, got, err)

							return
						}
					}
				}
			})
		}
		wg.Wait()
	})
}
