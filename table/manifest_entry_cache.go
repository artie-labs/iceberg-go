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
	"iter"
	"sync"

	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/io"
	lru "github.com/hashicorp/golang-lru/v2"
)

// manifestEntryCache keeps decoded, projected manifest entries so repeated
// planning skips Avro decoding. Entries are cached before partition and
// metrics filtering, so every scan still applies its own evaluators.
// Concurrent misses on the same manifest share one decode.
type manifestEntryCache struct {
	mu         sync.Mutex
	maxEntries int
	size       int
	complete   *lru.Cache[manifestEntryCacheKey, []iceberg.ManifestEntry]
	loads      map[manifestEntryCacheKey]*manifestEntryLoad
}

// Decoding inherits snapshot ID, sequence numbers and first row ID from the
// manifest descriptor, so they are part of the key.
type manifestEntryCacheKey struct {
	location       string
	length         int64
	snapshotID     int64
	sequenceNumber int64
	firstRowID     int64
	projection     iceberg.ManifestEntryProjection
	discardDeleted bool
}

type manifestEntryLoad struct {
	ready   chan struct{}
	entries []iceberg.ManifestEntry
	ok      bool
}

func newManifestEntryCache(maxEntries int) *manifestEntryCache {
	c := &manifestEntryCache{
		maxEntries: maxEntries,
		loads:      make(map[manifestEntryCacheKey]*manifestEntryLoad),
	}
	complete, err := lru.NewWithEvict(maxEntries,
		func(_ manifestEntryCacheKey, entries []iceberg.ManifestEntry) {
			c.size -= entryCacheCost(entries)
		})
	if err != nil {
		panic(err)
	}
	c.complete = complete

	return c
}

func newManifestEntryCacheForConfig(config iceberg.Properties) *manifestEntryCache {
	maxEntries, ok := cacheConfigInt64(config, "manifest entry cache", IOManifestEntryCacheMaxEntriesKey, 0)
	if !ok || maxEntries <= 0 {
		return nil
	}

	return newManifestEntryCache(int(maxEntries))
}

func reuseManifestEntryCache(previous, configured *manifestEntryCache) *manifestEntryCache {
	if previous != nil && configured != nil && previous.maxEntries == configured.maxEntries {
		return previous
	}

	return configured
}

// manifestEntries returns the manifest's entries, decoding and caching them on a miss.
// A nil cache decodes without caching. Callers must treat the returned entries as read-only.
func (c *manifestEntryCache) manifestEntries(ctx context.Context, fs io.IO, manifest iceberg.ManifestFile,
	discardDeleted bool, projection iceberg.ManifestEntryProjection,
) iter.Seq2[iceberg.ManifestEntry, error] {
	expected := expectedManifestEntries(manifest, discardDeleted)
	if c == nil || expected > c.maxEntries {
		return iceberg.EntriesWithProjection(ctx, fs, manifest, discardDeleted, projection)
	}
	key := manifestEntryCacheKey{
		location:       manifest.FilePath(),
		length:         manifest.Length(),
		snapshotID:     manifest.SnapshotID(),
		sequenceNumber: manifest.SequenceNumber(),
		firstRowID:     -1,
		projection:     projection,
		discardDeleted: discardDeleted,
	}
	if id := manifest.FirstRowID(); id != nil {
		key.firstRowID = *id
	}

	return func(yield func(iceberg.ManifestEntry, error) bool) {
		cached, ok, load := c.get(ctx, key)
		if ok {
			for _, entry := range cached {
				if !yield(entry, nil) {
					return
				}
			}

			return
		}

		// Only the load owner collects, and only while the result can fit.
		var decoded []iceberg.ManifestEntry
		cacheable := false
		if load != nil {
			defer func() { c.finish(key, load, decoded, cacheable) }()
			decoded = make([]iceberg.ManifestEntry, 0, expected)
		}
		for entry, err := range iceberg.EntriesWithProjection(ctx, fs, manifest, discardDeleted, projection) {
			if err != nil {
				yield(nil, err)

				return
			}
			if decoded != nil {
				decoded = append(decoded, entry)
				if len(decoded) > c.maxEntries {
					decoded = nil
				}
			}
			if !yield(entry, nil) {
				return
			}
		}
		cacheable = decoded != nil
	}
}

// get returns cached entries, or waits for an in-flight decode of the same key.
// When neither yields entries, a non-nil load means the caller owns the decode
// and must call finish.
func (c *manifestEntryCache) get(ctx context.Context, key manifestEntryCacheKey,
) ([]iceberg.ManifestEntry, bool, *manifestEntryLoad) {
	c.mu.Lock()
	if entries, ok := c.complete.Get(key); ok {
		c.mu.Unlock()

		return entries, true, nil
	}
	load, inFlight := c.loads[key]
	if !inFlight {
		load = &manifestEntryLoad{ready: make(chan struct{})}
		c.loads[key] = load
		c.mu.Unlock()

		return nil, false, load
	}
	c.mu.Unlock()

	select {
	case <-load.ready:
		return load.entries, load.ok, nil
	case <-ctx.Done():
		return nil, false, nil
	}
}

func (c *manifestEntryCache) finish(key manifestEntryCacheKey, load *manifestEntryLoad,
	entries []iceberg.ManifestEntry, ok bool,
) {
	c.mu.Lock()
	delete(c.loads, key)
	if ok {
		c.put(key, entries)
	}
	c.mu.Unlock()

	load.entries, load.ok = entries, ok
	close(load.ready)
}

// put requires c.mu.
func (c *manifestEntryCache) put(key manifestEntryCacheKey, entries []iceberg.ManifestEntry) {
	if len(entries) > c.maxEntries {
		return
	}
	c.complete.Remove(key)
	c.complete.Add(key, entries)
	c.size += entryCacheCost(entries)
	for c.size > c.maxEntries {
		if _, _, ok := c.complete.RemoveOldest(); !ok {
			break
		}
	}
}

// Counts may be -1 (unset) on V1 manifests; those count as zero.
func expectedManifestEntries(manifest iceberg.ManifestFile, discardDeleted bool) int {
	counts := []int32{manifest.AddedDataFiles(), manifest.ExistingDataFiles()}
	if !discardDeleted {
		counts = append(counts, manifest.DeletedDataFiles())
	}
	total := 0
	for _, n := range counts {
		total += int(max(n, 0))
	}

	return total
}

// Empty manifests still cost one slot so they cannot grow the map unbounded.
func entryCacheCost(entries []iceberg.ManifestEntry) int {
	return max(1, len(entries))
}
