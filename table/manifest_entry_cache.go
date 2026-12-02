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
	"container/list"
	"context"
	"iter"
	"log"
	"strconv"
	"sync"

	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/io"
)

// manifestEntryCache keeps decoded, projected manifest entries so repeated
// planning skips Avro decoding. Entries are cached before partition and
// metrics filtering, so every scan still applies its own evaluators.
type manifestEntryCache struct {
	mu         sync.Mutex
	maxEntries int
	size       int
	entries    map[manifestEntryCacheKey]*list.Element
	lru        list.List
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

type manifestEntryCacheItem struct {
	key     manifestEntryCacheKey
	entries []iceberg.ManifestEntry
}

func newManifestEntryCache(maxEntries int) *manifestEntryCache {
	return &manifestEntryCache{
		maxEntries: maxEntries,
		entries:    make(map[manifestEntryCacheKey]*list.Element),
	}
}

func newManifestEntryCacheForConfig(config iceberg.Properties) *manifestEntryCache {
	raw, ok := config[IOManifestEntryCacheMaxEntriesKey]
	if !ok {
		return nil
	}
	maxEntries, err := strconv.Atoi(raw)
	if err != nil {
		log.Printf("Warning: disabling manifest entry cache: invalid %s=%q: %v",
			IOManifestEntryCacheMaxEntriesKey, raw, err)

		return nil
	}
	if maxEntries <= 0 {
		return nil
	}

	return newManifestEntryCache(maxEntries)
}

func reuseManifestEntryCache(previous, configured *manifestEntryCache) *manifestEntryCache {
	if previous != nil && configured != nil && previous.maxEntries == configured.maxEntries {
		return previous
	}

	return configured
}

// manifestEntries returns the manifest's entries, decoding and caching them on a miss.
// Callers must treat the returned entries as read-only.
func (c *manifestEntryCache) manifestEntries(ctx context.Context, fs io.IO, manifest iceberg.ManifestFile,
	discardDeleted bool, projection iceberg.ManifestEntryProjection,
) iter.Seq2[iceberg.ManifestEntry, error] {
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
	if cached, ok := c.get(key); ok {
		return func(yield func(iceberg.ManifestEntry, error) bool) {
			for _, entry := range cached {
				if !yield(entry, nil) {
					return
				}
			}
		}
	}

	return func(yield func(iceberg.ManifestEntry, error) bool) {
		var decoded []iceberg.ManifestEntry
		for entry, err := range iceberg.EntriesWithProjection(ctx, fs, manifest, discardDeleted, projection) {
			if err != nil {
				yield(nil, err)

				return
			}
			decoded = append(decoded, entry)
			if !yield(entry, nil) {
				return
			}
		}
		c.put(key, decoded)
	}
}

func (c *manifestEntryCache) get(key manifestEntryCacheKey) ([]iceberg.ManifestEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	elem, ok := c.entries[key]
	if !ok {
		return nil, false
	}
	c.lru.MoveToFront(elem)

	return elem.Value.(*manifestEntryCacheItem).entries, true
}

func (c *manifestEntryCache) put(key manifestEntryCacheKey, entries []iceberg.ManifestEntry) {
	if len(entries) > c.maxEntries {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if elem, ok := c.entries[key]; ok {
		c.remove(elem)
	}
	for c.size+entryCacheCost(entries) > c.maxEntries && c.lru.Len() > 0 {
		c.remove(c.lru.Back())
	}
	c.entries[key] = c.lru.PushFront(&manifestEntryCacheItem{key: key, entries: entries})
	c.size += entryCacheCost(entries)
}

func (c *manifestEntryCache) remove(elem *list.Element) {
	item := c.lru.Remove(elem).(*manifestEntryCacheItem)
	delete(c.entries, item.key)
	c.size -= entryCacheCost(item.entries)
}

// Empty manifests still cost one slot so they cannot grow the map unbounded.
func entryCacheCost(entries []iceberg.ManifestEntry) int {
	return max(1, len(entries))
}
