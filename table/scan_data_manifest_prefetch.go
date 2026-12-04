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
	"sync"

	"github.com/artie-labs/iceberg-go"
)

// startDataManifestPrefetch reads the bytes of the first data manifests while
// the delete manifests are read, using only the concurrency the delete phase
// leaves free. Decoding still waits for the delete indexes. stop cancels the
// reads still running and waits for them.
func (scan *Scan) startDataManifestPrefetch(
	ctx context.Context,
	dataManifests []iceberg.ManifestFile,
	deleteManifests int,
) (slots []prefetchedManifest, stop func()) {
	spare := scan.concurrency - min(scan.concurrency, deleteManifests)
	if deleteManifests == 0 || len(dataManifests) == 0 || spare <= 0 || scan.manifestEntryCache != nil {
		return nil, func() {}
	}

	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	manifestIO := newManifestIOBatch(scan.ioF, spare)
	slots = make([]prefetchedManifest, min(spare, len(dataManifests)))
	for i := range slots {
		manifest := dataManifests[i]
		if manifest.Length() <= 0 || manifest.Length() > IOManifestCacheMaxContentLengthDefault {
			continue
		}
		slot := &slots[i]
		slot.done = make(chan struct{})
		wg.Go(func() {
			defer close(slot.done)
			fs, err := manifestIO.acquire(ctx)
			if err != nil {
				slot.err = err

				return
			}
			slot.content, slot.err = readManifestBytes(ctx, scan.manifestContentCache.wrap(ctx, fs, manifest), manifest)
		})
	}

	return slots, func() {
		cancel()
		wg.Wait()
	}
}
