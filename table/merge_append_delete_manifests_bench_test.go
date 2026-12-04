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

package table_test

import (
	"context"
	"testing"

	"github.com/artie-labs/iceberg-go"
	"github.com/stretchr/testify/require"
)

// BenchmarkPlanFilesAfterMergeAppendDeleteManifests plans a table that had 32
// single-row deletes and then a merge append. Without delete manifest merging
// the plan reads 32 delete manifests; with it, one.
func BenchmarkPlanFilesAfterMergeAppendDeleteManifests(b *testing.B) {
	ctx := context.Background()
	tbl := appendIDRange(b, newMergeDeletesTable(b, "2", true), 1, 64)
	for id := range int64(32) {
		var err error
		tbl, err = tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), 2*id+1), nil)
		require.NoError(b, err)
	}
	tbl = appendIDRange(b, tbl, 65, 65)

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		tasks, err := tbl.Scan().PlanFiles(ctx)
		if err != nil {
			b.Fatal(err)
		}
		if len(tasks) != 2 {
			b.Fatalf("got %d tasks, want 2", len(tasks))
		}
	}
}
