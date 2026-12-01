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
	"testing"

	"github.com/artie-labs/iceberg-go"
	"github.com/stretchr/testify/require"
)

func BenchmarkInclusiveMetricsEvaluatorLargeIn(b *testing.B) {
	const (
		numFiles     = 1_000
		rangePerFile = 1_000
	)
	schema := iceberg.NewSchema(1, iceberg.NestedField{
		ID:   1,
		Name: "id",
		Type: iceberg.PrimitiveTypes.Int64,
	})

	encode := func(v int64) []byte {
		encoded, err := iceberg.NewLiteral(v).MarshalBinary()
		require.NoError(b, err)

		return encoded
	}

	files := make([]iceberg.DataFile, numFiles)
	for i := range numFiles {
		lo := int64(i * rangePerFile)
		hi := lo + rangePerFile - 1
		files[i] = inclusiveMetricsInTestFile(b, encode(lo), encode(hi))
	}

	// Keys span [0, numFiles*rangePerFile-1] but only land in 10 of the 1,000 files
	// (files 0, 111, 222, ..., 999), simulating scattered-key CDC / StagedMerge.
	targetFiles := []int{0, 111, 222, 333, 444, 555, 666, 777, 888, 999}

	for _, numKeys := range []int{50, 200, 201, 1_000, 10_000} {
		keys := make([]int64, 0, numKeys)
		for i := range numKeys {
			tf := targetFiles[i%len(targetFiles)]
			offset := (i / len(targetFiles)) % rangePerFile
			keys = append(keys, int64(tf*rangePerFile+offset))
		}

		b.Run(fmt.Sprintf("keys=%d", numKeys), func(b *testing.B) {
			expr := iceberg.IsIn(iceberg.Reference("id"), keys...)
			eval, err := newInclusiveMetricsEvaluator(schema, expr, true, true)
			require.NoError(b, err)

			kept := 0
			for _, f := range files {
				ok, err := eval(f)
				require.NoError(b, err)
				if ok {
					kept++
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				for _, f := range files {
					_, err := eval(f)
					if err != nil {
						b.Fatal(err)
					}
				}
			}
			b.ReportMetric(float64(kept), "files_kept/1000")
		})
	}
}
