// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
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
	"testing"
)

func BenchmarkPlanFilesManifestEntryCache(b *testing.B) {
	for _, manifestCount := range []int{8, 32} {
		for _, entryCached := range []bool{false, true} {
			cacheName := "content-cache"
			if entryCached {
				cacheName = "content-and-entry-cache"
			}
			b.Run(fmt.Sprintf("manifests=%d/%s", manifestCount, cacheName), func(b *testing.B) {
				tbl := newRowLimitPlanningBenchmarkTable(b, manifestCount)
				tbl.manifestContentCache = newManifestContentCache(0, 100<<20, 8<<20)
				tbl.manifestEntryCache = nil
				if entryCached {
					tbl.manifestEntryCache = newManifestEntryCache(1 << 20)
				}

				scan := tbl.Scan(WithMaxConcurrency(1))
				if _, err := scan.planFiles(context.Background(), true); err != nil {
					b.Fatal(err)
				}

				b.ReportAllocs()
				for b.Loop() {
					tasks, err := scan.planFiles(context.Background(), true)
					if err != nil {
						b.Fatal(err)
					}
					manifestContentCacheBenchmarkSink = len(tasks)
				}
			})
		}
	}
}
