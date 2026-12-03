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
	"path"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
)

type commitManifestListBenchIO struct {
	*trackingIO
	listDelay time.Duration
	listOpens atomic.Int64
}

func (fs *commitManifestListBenchIO) Open(ctx context.Context, name string) (iceio.File, error) {
	if strings.HasPrefix(path.Base(name), "snap-") {
		fs.listOpens.Add(1)
		time.Sleep(fs.listDelay)
	}

	return fs.trackingIO.Open(ctx, name)
}

func (fs *commitManifestListBenchIO) Create(ctx context.Context, name string) (iceio.FileWriter, error) {
	writer, err := fs.trackingIO.Create(ctx, name)
	if err != nil {
		return nil, err
	}
	writer.(*trackingWriteCloser).onClose = func(data []byte) {
		fs.files[name] = append([]byte(nil), data...)
	}

	return writer, nil
}

// BenchmarkCommitParentManifestList runs sequential appends. Each commit layers
// on the snapshot the previous commit wrote. A reused handle commits through
// the table each commit returns; a fresh handle starts each commit with an
// empty cache, as when a caller loads the table before every commit. The delay
// stands in for object store latency on each manifest list read.
func BenchmarkCommitParentManifestList(b *testing.B) {
	const commits = 4
	spec := iceberg.NewPartitionSpec()

	for _, handle := range []string{"reused", "fresh"} {
		for _, manifestCount := range []int{100, 10_000} {
			for _, delay := range []time.Duration{0, time.Millisecond} {
				b.Run(fmt.Sprintf("handle=%s/manifests=%d/commits=%d/delay=%s", handle, manifestCount, commits, delay), func(b *testing.B) {
					base := newRowLimitPlanningBenchmarkTable(b, manifestCount)
					baseFS, err := base.fsF(b.Context())
					if err != nil {
						b.Fatal(err)
					}
					fs := &commitManifestListBenchIO{trackingIO: baseFS.(*trackingIO), listDelay: delay}
					base.fsF = testFSF(fs)
					baseFiles := make(map[string]struct{}, len(fs.files))
					for name := range fs.files {
						baseFiles[name] = struct{}{}
					}

					var opens int64
					b.ReportAllocs()
					b.ResetTimer()
					for i := range b.N {
						b.StopTimer()
						for name := range fs.files {
							if _, ok := baseFiles[name]; !ok {
								delete(fs.files, name)
							}
						}
						tbl := base.withMetadata(base.metadata, base.metadataLocation)
						tbl.manifestCache = newSnapshotManifestCache()
						tbl.cat = &sequentialCatalog{metadata: base.metadata}
						before := fs.listOpens.Load()
						b.StartTimer()

						for c := range commits {
							if handle == "fresh" {
								tbl.manifestCache = newSnapshotManifestCache()
							}
							sp := newFastAppendFilesProducer(OpAppend, tbl.NewTransaction(), fs, nil, nil)
							sp.appendDataFile(newTestDataFile(b, spec,
								fmt.Sprintf("mem://row-limit-benchmark/data/new-%d-%d.parquet", i, c), nil))
							updates, reqs, err := sp.commit(b.Context())
							if err != nil {
								b.Fatal(err)
							}
							if tbl, err = tbl.doCommit(b.Context(), updates, reqs, withCommitBranch(MainBranch)); err != nil {
								b.Fatal(err)
							}
						}
						opens += fs.listOpens.Load() - before
					}
					b.StopTimer()
					b.ReportMetric(float64(opens)/float64(b.N), "manifest-list-opens/op")
				})
			}
		}
	}
}
