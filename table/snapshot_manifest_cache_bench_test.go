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
	"iter"
	"sync"
	"testing"

	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
)

var snapshotManifestCacheBenchmarkSink int

func BenchmarkPlanFilesSnapshotManifestCache(b *testing.B) {
	const manifestListPath = "mem://row-limit-benchmark/metadata/snap-1.avro"

	for _, manifestCount := range []int{1, 1_000, 10_000} {
		for _, scanCount := range []int{1, 2, 10} {
			for _, cached := range []bool{false, true} {
				name := "without-cache"
				if cached {
					name = "with-cache"
				}
				b.Run(fmt.Sprintf("manifests=%d/scans=%d/%s", manifestCount, scanCount, name), func(b *testing.B) {
					tbl := newRowLimitPlanningBenchmarkTable(b, manifestCount)
					baseFS, err := tbl.fsF(context.Background())
					if err != nil {
						b.Fatal(err)
					}
					fs := &snapshotManifestCacheBenchmarkIO{
						IO:    baseFS,
						opens: make(map[string]int),
					}
					tbl.fsF = testFSF(fs)
					if !cached {
						tbl.manifestCache = nil
					}

					b.ReportAllocs()
					b.ResetTimer()
					for range b.N {
						b.StopTimer()
						if cached {
							tbl.manifestCache = newSnapshotManifestCache()
						} else {
							tbl.manifestCache = nil
						}
						b.StartTimer()
						for range scanCount {
							tasks, err := tbl.Scan(WithMaxConcurrency(1)).PlanFiles(context.Background())
							if err != nil {
								b.Fatal(err)
							}
							snapshotManifestCacheBenchmarkSink = len(tasks)
						}
					}
					b.StopTimer()
					fs.mu.Lock()
					listOpens := fs.opens[manifestListPath]
					fs.mu.Unlock()
					b.ReportMetric(float64(listOpens)/float64(b.N), "manifest-list-opens")
				})
			}
		}
	}
}

func BenchmarkManifestListAfterRefresh(b *testing.B) {
	for _, manifestCount := range []int{1_000, 10_000} {
		for _, newSnapshot := range []bool{false, true} {
			for _, readParent := range []bool{false, true} {
				if readParent && !newSnapshot {
					continue
				}
				name := fmt.Sprintf("manifests=%d/unchanged", manifestCount)
				if newSnapshot {
					name = fmt.Sprintf("manifests=%d/new-snapshot/read-parent=%t", manifestCount, readParent)
				}
				b.Run(name, func(b *testing.B) {
					benchmarkManifestListAfterRefresh(b, manifestCount, newSnapshot, readParent)
				})
			}
		}
	}
}

func benchmarkManifestListAfterRefresh(b *testing.B, manifestCount int, newSnapshot, readParent bool) {
	tbl := newRowLimitPlanningBenchmarkTable(b, manifestCount)
	baseFS, err := tbl.fsF(b.Context())
	if err != nil {
		b.Fatal(err)
	}
	mem := baseFS.(*trackingIO)
	listBytes := mem.files["mem://row-limit-benchmark/metadata/snap-1.avro"]
	if _, err := tbl.ManifestProvider().Manifests(b.Context(), *tbl.CurrentSnapshot()); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		meta := tbl.metadata
		if newSnapshot {
			b.StopTimer()
			meta = appendBenchmarkSnapshot(b, mem, meta, int64(i+2), listBytes)
			b.StartTimer()
		}
		parent := *tbl.CurrentSnapshot()
		tbl = tbl.withMetadata(meta, tbl.metadataLocation)
		provider := tbl.ManifestProvider()
		manifests, err := provider.Manifests(b.Context(), *tbl.CurrentSnapshot())
		if err != nil {
			b.Fatal(err)
		}
		snapshotManifestCacheBenchmarkSink = countManifests(manifests)
		if readParent {
			manifests, err := provider.Manifests(b.Context(), parent)
			if err != nil {
				b.Fatal(err)
			}
			snapshotManifestCacheBenchmarkSink += countManifests(manifests)
		}
	}
}

func appendBenchmarkSnapshot(b *testing.B, mem *trackingIO, meta Metadata, snapshotID int64, listBytes []byte) Metadata {
	listPath := fmt.Sprintf("mem://row-limit-benchmark/metadata/snap-%d.avro", snapshotID)
	if err := mem.WriteFile(b.Context(), listPath, listBytes); err != nil {
		b.Fatal(err)
	}
	builder, err := MetadataBuilderFromBase(meta, "")
	if err != nil {
		b.Fatal(err)
	}
	parent := meta.CurrentSnapshot()
	schemaID := meta.CurrentSchema().ID
	if err := builder.AddSnapshot(&Snapshot{
		SnapshotID:       snapshotID,
		ParentSnapshotID: &parent.SnapshotID,
		SequenceNumber:   meta.LastSequenceNumber() + 1,
		TimestampMs:      parent.TimestampMs + 1,
		ManifestList:     listPath,
		Summary:          &Summary{Operation: OpAppend},
		SchemaID:         &schemaID,
	}); err != nil {
		b.Fatal(err)
	}
	if err := builder.SetSnapshotRef(MainBranch, snapshotID, BranchRef); err != nil {
		b.Fatal(err)
	}
	next, err := builder.Build()
	if err != nil {
		b.Fatal(err)
	}

	return next
}

type snapshotManifestCacheBenchmarkIO struct {
	iceio.IO

	mu    sync.Mutex
	opens map[string]int
}

func (fs *snapshotManifestCacheBenchmarkIO) Open(_ context.Context, name string) (iceio.File, error) {
	fs.mu.Lock()
	fs.opens[name]++
	fs.mu.Unlock()

	return fs.IO.Open(context.Background(), name)
}

var snapshotManifestSliceBenchmarkSink iter.Seq[iceberg.ManifestFile]

func countManifests(manifests iter.Seq[iceberg.ManifestFile]) int {
	n := 0
	for range manifests {
		n++
	}

	return n
}

func BenchmarkInspectSnapshotManifestCacheHit(b *testing.B) {
	for _, manifestCount := range []int{1, 1000, 10000} {
		b.Run(fmt.Sprintf("manifests=%d", manifestCount), func(b *testing.B) {
			tbl := newRowLimitPlanningBenchmarkTable(b, manifestCount)
			snapshot := *tbl.CurrentSnapshot()
			ctx := b.Context()
			manifests, err := tbl.ManifestProvider().Manifests(ctx, snapshot)
			if err != nil {
				b.Fatal(err)
			}
			if n := countManifests(manifests); n != manifestCount {
				b.Fatalf("got %d manifests, want %d", n, manifestCount)
			}
			b.ReportAllocs()
			for b.Loop() {
				manifests, err := tbl.ManifestProvider().Manifests(ctx, snapshot)
				if err != nil {
					b.Fatal(err)
				}
				if n := countManifests(manifests); n != manifestCount {
					b.Fatalf("got %d manifests, want %d", n, manifestCount)
				}
				snapshotManifestSliceBenchmarkSink = manifests
			}
		})
	}
}
