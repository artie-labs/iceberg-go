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
	"math"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/artie-labs/iceberg-go"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInclusiveMetricsEvaluatorLargeInPrunesGaps(t *testing.T) {
	encode := func(v int64) []byte {
		encoded, err := iceberg.NewLiteral(v).MarshalBinary()
		require.NoError(t, err)

		return encoded
	}

	schema := iceberg.NewSchema(1, iceberg.NestedField{
		ID:   1,
		Name: "id",
		Type: iceberg.PrimitiveTypes.Int64,
	})

	// Build an IN set well above inPredicateLimit (200) with two clusters separated
	// by a wide gap: [0..199] and [100_000..100_199].
	keys := make([]int64, 0, 400)
	for i := range int64(200) {
		keys = append(keys, i, 100_000+i)
	}
	eval, err := newInclusiveMetricsEvaluator(schema, iceberg.IsIn(iceberg.Reference("id"), keys...), true, true)
	require.NoError(t, err)

	{
		// File completely inside the gap [500, 99_500] must be pruned.
		got, err := eval(inclusiveMetricsInTestFile(t, encode(500), encode(99_500)))
		require.NoError(t, err)
		assert.False(t, got)
	}
	{
		// File touching the exact boundary of the first cluster [199, 500] must be kept.
		got, err := eval(inclusiveMetricsInTestFile(t, encode(199), encode(500)))
		require.NoError(t, err)
		assert.True(t, got)
	}
	{
		// File touching the exact boundary of the second cluster [99_500, 100_000] must be kept.
		got, err := eval(inclusiveMetricsInTestFile(t, encode(99_500), encode(100_000)))
		require.NoError(t, err)
		assert.True(t, got)
	}
	{
		// File below min or above max must be pruned.
		below, err := eval(inclusiveMetricsInTestFile(t, encode(-100), encode(-1)))
		require.NoError(t, err)
		assert.False(t, below)

		above, err := eval(inclusiveMetricsInTestFile(t, encode(100_200), encode(200_000)))
		require.NoError(t, err)
		assert.False(t, above)
	}
	{
		// Missing upper bound with lower <= maxLit fails open.
		got, err := eval(inclusiveMetricsInTestFile(t, encode(500), nil))
		require.NoError(t, err)
		assert.True(t, got)
	}
	{
		// Missing lower bound with upper >= minLit fails open.
		got, err := eval(inclusiveMetricsInTestFile(t, nil, encode(500)))
		require.NoError(t, err)
		assert.True(t, got)
	}
	{
		// Disjoint lower bound short-circuits before decoding a malformed upper bound.
		got, err := eval(inclusiveMetricsInTestFile(t, encode(200_000), []byte{1}))
		require.NoError(t, err)
		assert.False(t, got)
	}
	{
		// Concurrent Eval calls over the same evaluator must be race-free.
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				for range 50 {
					gap, err := eval(inclusiveMetricsInTestFile(t, encode(500), encode(99_500)))
					assert.NoError(t, err)
					assert.False(t, gap)

					hit, err := eval(inclusiveMetricsInTestFile(t, encode(100_050), encode(100_060)))
					assert.NoError(t, err)
					assert.True(t, hit)
				}
			})
		}
		wg.Wait()
	}
}

func TestInclusiveMetricsEvaluatorLargeInTypes(t *testing.T) {
	encode := func(lit iceberg.Literal) []byte {
		encoded, err := lit.MarshalBinary()
		require.NoError(t, err)

		return encoded
	}

	{
		// String keys with >200 values and a gap in the middle.
		schema := iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "k", Type: iceberg.PrimitiveTypes.String})
		keys := make([]string, 0, 250)
		for i := range 125 {
			keys = append(keys, fmt.Sprintf("a-%04d", i), fmt.Sprintf("z-%04d", i))
		}
		eval, err := newInclusiveMetricsEvaluator(schema, iceberg.IsIn(iceberg.Reference("k"), keys...), true, true)
		require.NoError(t, err)

		gap, err := eval(inclusiveMetricsInTestFile(t, encode(iceberg.NewLiteral("m-0000")), encode(iceberg.NewLiteral("m-9999"))))
		require.NoError(t, err)
		assert.False(t, gap)

		hit, err := eval(inclusiveMetricsInTestFile(t, encode(iceberg.NewLiteral("z-0000")), encode(iceberg.NewLiteral("z-0005"))))
		require.NoError(t, err)
		assert.True(t, hit)
	}
	{
		// UUID keys with >200 values and a gap.
		schema := iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "k", Type: iceberg.PrimitiveTypes.UUID})
		keys := make([]uuid.UUID, 0, 250)
		for i := range 125 {
			keys = append(keys,
				uuid.MustParse(fmt.Sprintf("00000000-0000-0000-0000-%012x", i)),
				uuid.MustParse(fmt.Sprintf("ffffffff-ffff-ffff-ffff-%012x", i)),
			)
		}
		eval, err := newInclusiveMetricsEvaluator(schema, iceberg.IsIn(iceberg.Reference("k"), keys...), true, true)
		require.NoError(t, err)

		gapLo := uuid.MustParse("50000000-0000-0000-0000-000000000000")
		gapHi := uuid.MustParse("60000000-0000-0000-0000-000000000000")
		gap, err := eval(inclusiveMetricsInTestFile(t, encode(iceberg.NewLiteral(gapLo)), encode(iceberg.NewLiteral(gapHi))))
		require.NoError(t, err)
		assert.False(t, gap)
	}
	{
		// Decimal keys with >200 values and a gap.
		dec := func(v int64) iceberg.Decimal { return iceberg.Decimal{Val: decimal128.FromI64(v), Scale: 2} }
		schema := iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "k", Type: iceberg.DecimalTypeOf(12, 2)})
		keys := make([]iceberg.Decimal, 0, 250)
		for i := range int64(125) {
			keys = append(keys, dec(i), dec(100_000+i))
		}
		eval, err := newInclusiveMetricsEvaluator(schema, iceberg.IsIn(iceberg.Reference("k"), keys...), true, true)
		require.NoError(t, err)

		gap, err := eval(inclusiveMetricsInTestFile(t, encode(iceberg.NewLiteral(dec(500))), encode(iceberg.NewLiteral(dec(99_000)))))
		require.NoError(t, err)
		assert.False(t, gap)
	}
	{
		// Float64 NaN bounds fail open even on oversized sets.
		schema := iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "k", Type: iceberg.PrimitiveTypes.Float64})
		keys := make([]float64, 0, 250)
		for i := range 125 {
			keys = append(keys, float64(i), float64(100_000+i))
		}
		eval, err := newInclusiveMetricsEvaluator(schema, iceberg.IsIn(iceberg.Reference("k"), keys...), true, true)
		require.NoError(t, err)

		nanBytes := encode(iceberg.NewLiteral(math.NaN()))
		got, err := eval(inclusiveMetricsInTestFile(t, nanBytes, encode(iceberg.NewLiteral(float64(500)))))
		require.NoError(t, err)
		assert.True(t, got)
	}
}

func TestManifestEvaluatorLargeInPrunesGaps(t *testing.T) {
	schema := iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "part", Type: iceberg.PrimitiveTypes.Int32})
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{1}, FieldID: 1000, Name: "part", Transform: iceberg.IdentityTransform{},
	})

	keys := make([]int32, 0, 250)
	for i := range int32(125) {
		keys = append(keys, i, 10_000+i)
	}
	eval, err := newManifestEvaluator(spec, schema, iceberg.IsIn(iceberg.Reference("part"), keys...), true)
	require.NoError(t, err)

	makeManifest := func(lo, hi int32) iceberg.ManifestFile {
		loBytes, err := iceberg.NewLiteral(lo).MarshalBinary()
		require.NoError(t, err)
		hiBytes, err := iceberg.NewLiteral(hi).MarshalBinary()
		require.NoError(t, err)

		return iceberg.NewManifestFile(2, "manifest.avro", 1, 0, 1).Partitions(
			[]iceberg.FieldSummary{{LowerBound: &loBytes, UpperBound: &hiBytes}},
		).Build()
	}

	{
		got, err := eval(makeManifest(500, 9_500))
		require.NoError(t, err)
		assert.False(t, got)
	}
	{
		got, err := eval(makeManifest(9_500, 10_000))
		require.NoError(t, err)
		assert.True(t, got)
	}
}

func inclusiveMetricsInTestFile(t testing.TB, lowerBound, upperBound []byte) iceberg.DataFile {
	t.Helper()

	builder, err := iceberg.NewDataFileBuilder(
		*iceberg.UnpartitionedSpec, iceberg.EntryContentData, "file.parquet", iceberg.ParquetFile,
		nil, nil, nil, 10, 100,
	)
	require.NoError(t, err)

	lowerBounds := map[int][]byte{}
	if lowerBound != nil {
		lowerBounds[1] = lowerBound
	}
	upperBounds := map[int][]byte{}
	if upperBound != nil {
		upperBounds[1] = upperBound
	}

	return builder.
		ValueCounts(map[int]int64{1: 10}).
		NullValueCounts(map[int]int64{1: 0}).
		NaNValueCounts(map[int]int64{1: 0}).
		LowerBoundValues(lowerBounds).
		UpperBoundValues(upperBounds).
		Build()
}
