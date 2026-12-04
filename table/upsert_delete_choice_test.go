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
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestChooseUpsertDeletes(t *testing.T) {
	t.Run("zero kind is equality", func(t *testing.T) {
		var k upsertDeleteKind
		assert.Equal(t, upsertDeleteEquality, k)
	})

	cases := []struct {
		name  string
		stats upsertBatchStats
		want  upsertDeleteKind
	}{
		{
			name:  "zero stats",
			stats: upsertBatchStats{},
			want:  upsertDeleteNone,
		},
		{
			name:  "v2 candidates not set",
			stats: upsertBatchStats{formatVersion: 2, keys: 10},
			want:  upsertDeleteEquality,
		},
		{
			name:  "v1 rewrites files",
			stats: upsertBatchStats{formatVersion: 1, keys: 10, candidatesKnown: true, candidateFiles: 1, candidateRows: 100},
			want:  upsertDeleteCopyOnWrite,
		},
		{
			name:  "v1 zero keys",
			stats: upsertBatchStats{formatVersion: 1, keys: 0},
			want:  upsertDeleteNone,
		},
		{
			name:  "v2 zero keys",
			stats: upsertBatchStats{formatVersion: 2, keys: 0, candidatesKnown: true, candidateFiles: 1, candidateRows: 100},
			want:  upsertDeleteNone,
		},
		{
			name:  "v2 zero keys with unknown candidates",
			stats: upsertBatchStats{formatVersion: 2, keys: 0},
			want:  upsertDeleteNone,
		},
		{
			name:  "v2 negative keys",
			stats: upsertBatchStats{formatVersion: 2, keys: -1, candidatesKnown: true},
			want:  upsertDeleteEquality,
		},
		{
			name:  "v2 negative candidate files",
			stats: upsertBatchStats{formatVersion: 2, keys: 10, candidatesKnown: true, candidateFiles: -1},
			want:  upsertDeleteEquality,
		},
		{
			name:  "v2 no candidates",
			stats: upsertBatchStats{formatVersion: 2, keys: 10, candidatesKnown: true},
			want:  upsertDeleteNone,
		},
		{
			name:  "v3 no candidates",
			stats: upsertBatchStats{formatVersion: 3, keys: 10, candidatesKnown: true},
			want:  upsertDeleteNone,
		},
		{
			name:  "v2 few files",
			stats: upsertBatchStats{formatVersion: 2, keys: 10, candidatesKnown: true, candidateFiles: 3, candidateRows: 1000},
			want:  upsertDeletePosition,
		},
		{
			name:  "v3 few files",
			stats: upsertBatchStats{formatVersion: 3, keys: 10, candidatesKnown: true, candidateFiles: 3, candidateRows: 1000},
			want:  upsertDeleteDV,
		},
		{
			name: "v2 at max files and max rows",
			stats: upsertBatchStats{
				formatVersion: 2, keys: 10, candidatesKnown: true,
				candidateFiles: upsertPositionMaxFiles, candidateRows: upsertPositionMaxScanRows,
			},
			want: upsertDeletePosition,
		},
		{
			name: "v2 over max files",
			stats: upsertBatchStats{
				formatVersion: 2, keys: 10, candidatesKnown: true,
				candidateFiles: upsertPositionMaxFiles + 1, candidateRows: 1000,
			},
			want: upsertDeleteEquality,
		},
		{
			name: "v2 over max rows",
			stats: upsertBatchStats{
				formatVersion: 2, keys: 10, candidatesKnown: true,
				candidateFiles: 3, candidateRows: upsertPositionMaxScanRows + 1,
			},
			want: upsertDeleteEquality,
		},
		{
			name: "v3 over max files",
			stats: upsertBatchStats{
				formatVersion: 3, keys: 10, candidatesKnown: true,
				candidateFiles: upsertPositionMaxFiles + 1, candidateRows: 1000,
			},
			want: upsertDeleteEquality,
		},
		{
			name: "v3 over max rows",
			stats: upsertBatchStats{
				formatVersion: 3, keys: 10, candidatesKnown: true,
				candidateFiles: 3, candidateRows: upsertPositionMaxScanRows + 1,
			},
			want: upsertDeleteEquality,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, chooseUpsertDeletes(tc.stats))
		})
	}
}
