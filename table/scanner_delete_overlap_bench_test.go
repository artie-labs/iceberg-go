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
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

// BenchmarkPlanFilesDeleteManifestOverlap plans 2 delete manifests with 2ms
// per manifest open at concurrency 8. With 6 data manifests every data read fits
// in the 6 slots the delete phase leaves free, which saves one open round. With
// 8 data manifests 2 data reads still wait for the delete phase.
func BenchmarkPlanFilesDeleteManifestOverlap(b *testing.B) {
	for _, dataManifests := range []int{6, 8} {
		b.Run(fmt.Sprintf("deletes_2_data_%d", dataManifests), func(b *testing.B) {
			var opens atomic.Int64
			tbl := deleteOverlapTable(b, dataManifests, 2, func(_ context.Context, name string) error {
				if isDataManifest(name) || isDeleteManifest(name) {
					opens.Add(1)
					time.Sleep(2 * time.Millisecond)
				}

				return nil
			})

			b.ReportAllocs()
			for b.Loop() {
				if _, err := tbl.Scan(WithMaxConcurrency(8)).PlanFiles(b.Context()); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(opens.Load())/float64(b.N), "manifest-opens/op")
		})
	}
}
