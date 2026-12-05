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
	"slices"
	"testing"

	"github.com/artie-labs/iceberg-go"
)

var manifestEvaluatorBenchmarkSink int

func BenchmarkManifestEvaluatorBuiltInPartitions(b *testing.B) {
	for _, manifestCount := range []int{1, 100, 1_000} {
		for _, fieldCount := range []int{1, 8, 32} {
			b.Run(fmt.Sprintf("manifests=%d/fields=%d", manifestCount, fieldCount), func(b *testing.B) {
				spec, schema := manifestEvaluatorBenchmarkSpec(fieldCount)
				filter := manifestEvaluatorBenchmarkFilter(fieldCount)
				eval, err := newManifestEvaluator(spec, schema, filter, true)
				if err != nil {
					b.Fatal(err)
				}

				summaries := manifestEvaluatorBenchmarkSummaries(fieldCount)
				manifests := make([]iceberg.ManifestFile, manifestCount)
				for i := range manifests {
					manifests[i] = iceberg.NewManifestBuilder(
						2, fmt.Sprintf("manifest-%d.avro", i), 0, int32(spec.ID()), 1,
					).Partitions(summaries).Build()
				}

				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					matched := 0
					for _, manifest := range manifests {
						keep, err := eval(manifest)
						if err != nil {
							b.Fatal(err)
						}
						if keep {
							matched++
						}
					}
					manifestEvaluatorBenchmarkSink = matched
				}
			})
		}
	}
}

func BenchmarkManifestEvaluatorPrunesExcludedSingleValue(b *testing.B) {
	schema := iceberg.NewSchema(1, iceberg.NestedField{
		ID: 1, Name: "value", Type: iceberg.PrimitiveTypes.Int32, Required: true,
	})
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{1}, FieldID: 1000,
		Name: "value", Transform: iceberg.IdentityTransform{},
	})
	value := iceberg.Int32Literal(7)
	bound, err := value.MarshalBinary()
	if err != nil {
		b.Fatal(err)
	}
	manifests := make([]iceberg.ManifestFile, 1_000)
	for i := range manifests {
		manifests[i] = iceberg.NewManifestBuilder(
			2, fmt.Sprintf("manifest-%d.avro", i), 0, int32(spec.ID()), 1,
		).Partitions([]iceberg.FieldSummary{{
			ContainsNull: false,
			LowerBound:   &bound,
			UpperBound:   &bound,
		}}).Build()
	}

	for _, tc := range []struct {
		name   string
		filter iceberg.BooleanExpression
	}{
		{"not_equal", iceberg.NotEqualTo(iceberg.Reference("value"), int32(7))},
		{"not_in", iceberg.NotIn(iceberg.Reference("value"), int32(5), int32(7))},
	} {
		b.Run(tc.name, func(b *testing.B) {
			eval, err := newManifestEvaluator(spec, schema, tc.filter, true)
			if err != nil {
				b.Fatal(err)
			}

			kept := 0
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				kept = 0
				for _, manifest := range manifests {
					matches, err := eval(manifest)
					if err != nil {
						b.Fatal(err)
					}
					if matches {
						kept++
					}
				}
				manifestEvaluatorBenchmarkSink = kept
			}
			b.ReportMetric(float64(len(manifests)), "manifests/op")
			b.ReportMetric(float64(len(manifests)-kept), "pruned/op")
		})
	}
}

func manifestEvaluatorBenchmarkSpec(fieldCount int) (iceberg.PartitionSpec, *iceberg.Schema) {
	schemaFields := make([]iceberg.NestedField, fieldCount)
	partitionFields := make([]iceberg.PartitionField, fieldCount)
	for i := range fieldCount {
		fieldID := i + 1
		fieldName := fmt.Sprintf("field_%d", i)
		schemaFields[i] = iceberg.NestedField{
			ID: fieldID, Name: fieldName, Type: iceberg.PrimitiveTypes.Int32, Required: true,
		}
		partitionFields[i] = iceberg.PartitionField{
			SourceIDs: []int{fieldID}, FieldID: 1000 + i,
			Name: fieldName, Transform: iceberg.IdentityTransform{},
		}
	}

	return iceberg.NewPartitionSpecID(1, partitionFields...), iceberg.NewSchema(1, schemaFields...)
}

func manifestEvaluatorBenchmarkFilter(fieldCount int) iceberg.BooleanExpression {
	var filter iceberg.BooleanExpression = iceberg.GreaterThanEqual(
		iceberg.Reference("field_0"), int32(0))
	for i := 1; i < fieldCount; i++ {
		filter = iceberg.NewAnd(filter,
			iceberg.GreaterThanEqual(iceberg.Reference(fmt.Sprintf("field_%d", i)), int32(0)))
	}

	return filter
}

func manifestEvaluatorBenchmarkSummaries(fieldCount int) []iceberg.FieldSummary {
	lowerBound, err := iceberg.Int32Literal(0).MarshalBinary()
	if err != nil {
		panic(err)
	}
	upperBound, err := iceberg.Int32Literal(100).MarshalBinary()
	if err != nil {
		panic(err)
	}

	summaries := make([]iceberg.FieldSummary, fieldCount)
	for i := range summaries {
		containsNaN := false
		lower := slices.Clone(lowerBound)
		upper := slices.Clone(upperBound)
		summaries[i] = iceberg.FieldSummary{
			ContainsNaN: &containsNaN,
			LowerBound:  &lower,
			UpperBound:  &upper,
		}
	}

	return summaries
}

func BenchmarkInclusiveMetricsUnfiltered(b *testing.B) {
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64})
	lower, err := iceberg.NewLiteral(int64(0)).MarshalBinary()
	if err != nil {
		b.Fatal(err)
	}
	upper, err := iceberg.NewLiteral(int64(100)).MarshalBinary()
	if err != nil {
		b.Fatal(err)
	}
	builder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData, "mem://metrics.parquet", iceberg.ParquetFile, nil, nil, nil, 100, 1024)
	if err != nil {
		b.Fatal(err)
	}
	file := builder.ValueCounts(map[int]int64{1: 100}).NullValueCounts(map[int]int64{1: 0}).LowerBoundValues(map[int][]byte{1: lower}).UpperBoundValues(map[int][]byte{1: upper}).Build()
	for _, tc := range []struct {
		name string
		expr iceberg.BooleanExpression
	}{
		{"always_true", iceberg.AlwaysTrue{}},
		{"real_predicate", iceberg.GreaterThan(iceberg.Reference("id"), int64(10))},
	} {
		b.Run(tc.name, func(b *testing.B) {
			eval, err := newInclusiveMetricsEvaluator(schema, tc.expr, true, false)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				match, err := eval(file)
				if err != nil {
					b.Fatal(err)
				}
				if !match {
					b.Fatal("expected matching file")
				}
			}
		})
	}
}

func wideStatsSchemaAndFiles(tb testing.TB, columns, files int) (*iceberg.Schema, func() []iceberg.DataFile) {
	tb.Helper()

	fields := make([]iceberg.NestedField, columns)
	valueCounts := make(map[int]int64, columns)
	nullCounts := make(map[int]int64, columns)
	lowerBounds := make(map[int][]byte, columns)
	upperBounds := make(map[int][]byte, columns)
	for i := range columns {
		id := i + 1
		fields[i] = iceberg.NestedField{ID: id, Name: fmt.Sprintf("c%d", id), Type: iceberg.PrimitiveTypes.Int64}
		valueCounts[id] = 100
		nullCounts[id] = int64(i % 2)
		lower, err := iceberg.NewLiteral(int64(i)).MarshalBinary()
		if err != nil {
			tb.Fatal(err)
		}
		upper, err := iceberg.NewLiteral(int64(i + 100)).MarshalBinary()
		if err != nil {
			tb.Fatal(err)
		}
		lowerBounds[id], upperBounds[id] = lower, upper
	}

	build := func() []iceberg.DataFile {
		out := make([]iceberg.DataFile, files)
		for i := range out {
			builder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
				fmt.Sprintf("mem://f-%d.parquet", i), iceberg.ParquetFile, nil, nil, nil, 100, 1024)
			if err != nil {
				tb.Fatal(err)
			}
			out[i] = builder.ValueCounts(valueCounts).NullValueCounts(nullCounts).
				LowerBoundValues(lowerBounds).UpperBoundValues(upperBounds).Build()
		}

		return out
	}

	return iceberg.NewSchema(0, fields...), build
}

// BenchmarkInclusiveMetricsWideFile evaluates a one-column filter against
// freshly decoded files with many columns, as scan planning does. The
// then_full_stats case also reads all stats after the eval, as strict
// evaluation of a matched file does.
func BenchmarkInclusiveMetricsWideFile(b *testing.B) {
	for _, columns := range []int{10, 100, 500} {
		for _, tc := range []struct {
			name      string
			bound     int64
			fullStats bool
		}{
			{"match", 10, false},
			{"reject", 500, false},
			{"match_then_full_stats", 10, true},
		} {
			b.Run(fmt.Sprintf("columns=%d/%s", columns, tc.name), func(b *testing.B) {
				const batch = 256
				schema, build := wideStatsSchemaAndFiles(b, columns, batch)
				eval, err := newInclusiveMetricsEvaluator(schema, iceberg.GreaterThan(iceberg.Reference("c1"), tc.bound), true, false)
				if err != nil {
					b.Fatal(err)
				}

				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; {
					b.StopTimer()
					files := build()
					b.StartTimer()
					for _, file := range files {
						if i == b.N {
							break
						}
						match, err := eval(file)
						if err != nil {
							b.Fatal(err)
						}
						if match != (tc.bound < 100) {
							b.Fatalf("unexpected match %v", match)
						}
						if tc.fullStats {
							_, _, _, lower, _ := dataFileStats(file)
							if len(lower) != columns {
								b.Fatal("missing bounds")
							}
						}
						i++
					}
				}
			})
		}
	}
}

// BenchmarkInclusiveMetricsEvalRawBounds evaluates range filters on fixed-width
// columns against files whose bounds are too large to box without allocating.
func BenchmarkInclusiveMetricsEvalRawBounds(b *testing.B) {
	const ts = int64(1_700_000_000_000_000)
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "ts", Type: iceberg.PrimitiveTypes.TimestampTz},
		iceberg.NestedField{ID: 3, Name: "price", Type: iceberg.PrimitiveTypes.Float64},
		iceberg.NestedField{ID: 4, Name: "day", Type: iceberg.PrimitiveTypes.Date},
	)

	const fileCount = 256
	files := make([]iceberg.DataFile, fileCount)
	for i := range files {
		lower := map[int][]byte{
			1: mustMarshal(b, iceberg.Int64Literal(int64(i)*1_000_000)),
			2: mustMarshal(b, iceberg.TimestampLiteral(ts+int64(i)*3_600_000_000)),
			3: mustMarshal(b, iceberg.Float64Literal(float64(i)*10.5)),
			4: mustMarshal(b, iceberg.DateLiteral(19_000+i)),
		}
		upper := map[int][]byte{
			1: mustMarshal(b, iceberg.Int64Literal(int64(i+1)*1_000_000-1)),
			2: mustMarshal(b, iceberg.TimestampLiteral(ts+int64(i+1)*3_600_000_000-1)),
			3: mustMarshal(b, iceberg.Float64Literal(float64(i)*10.5+10)),
			4: mustMarshal(b, iceberg.DateLiteral(19_000+i)),
		}
		builder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
			fmt.Sprintf("mem://f-%d.parquet", i), iceberg.ParquetFile, nil, nil, nil, 100, 1024)
		if err != nil {
			b.Fatal(err)
		}
		files[i] = builder.LowerBoundValues(lower).UpperBoundValues(upper).Build()
	}

	for _, tc := range []struct {
		name   string
		filter iceberg.BooleanExpression
	}{
		{"long", iceberg.NewAnd(
			iceberg.GreaterThanEqual(iceberg.Reference("id"), int64(100_000_000)),
			iceberg.LessThan(iceberg.Reference("id"), int64(120_000_000)))},
		{"timestamptz", iceberg.NewAnd(
			iceberg.GreaterThan(iceberg.Reference("ts"), iceberg.Timestamp(ts+100*3_600_000_000)),
			iceberg.LessThanEqual(iceberg.Reference("ts"), iceberg.Timestamp(ts+120*3_600_000_000)))},
		{"double", iceberg.NewAnd(
			iceberg.GreaterThanEqual(iceberg.Reference("price"), 1000.0),
			iceberg.LessThan(iceberg.Reference("price"), 1200.0))},
		{"date_equal", iceberg.EqualTo(iceberg.Reference("day"), iceberg.Date(19_100))},
	} {
		b.Run(tc.name, func(b *testing.B) {
			eval, err := newInclusiveMetricsEvaluator(schema, tc.filter, true, false)
			if err != nil {
				b.Fatal(err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				if _, err := eval(files[i%fileCount]); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func mustMarshal(tb testing.TB, lit iceberg.Literal) []byte {
	tb.Helper()
	data, err := lit.MarshalBinary()
	if err != nil {
		tb.Fatal(err)
	}

	return data
}
