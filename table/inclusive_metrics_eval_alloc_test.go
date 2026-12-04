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

//go:build !race

package table

import (
	"testing"

	"github.com/artie-labs/iceberg-go"
	iceberginternal "github.com/artie-labs/iceberg-go/internal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Race mode drops some sync.Pool puts, so this test only runs without -race.
func TestInclusiveMetricsEvalNoAllocs(t *testing.T) {
	eval, err := newInclusiveMetricsEvaluator(idSchema, iceberg.GreaterThan(iceberg.Reference("id"), int64(10)), true, false)
	require.NoError(t, err)

	for _, tc := range []struct {
		name      string
		fullStats bool
	}{
		{"scratch_path", false},
		{"full_maps_path", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			file := idRangeFile(t, 100, 0, 100)
			if tc.fullStats {
				dataFileStats(file)
				require.Nil(t, iceberginternal.BorrowedDataFileStatsForFields(file, []int{1}))
			}

			match, err := eval(file)
			require.NoError(t, err)
			require.True(t, match)

			allocs := testing.AllocsPerRun(100, func() {
				match, err = eval(file)
			})
			require.NoError(t, err)
			assert.True(t, match)
			assert.InDelta(t, 0.0, allocs, 0.5)
		})
	}
}
