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
	"bytes"
	"context"
	"fmt"
	"iter"
	"slices"
	"strings"
	"sync"

	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	lru "github.com/hashicorp/golang-lru/v2"
)

// snapshotManifestCacheSize bounds the number of decoded manifest lists held
// by a table. A table normally reuses its current snapshot, while a bounded
// history is enough to retain useful locality for repeated historical scans.
const snapshotManifestCacheSize = 64

// snapshotManifestCacheManifestLimit bounds the total number of manifest
// descriptors retained by the cache. Memory per descriptor also depends on
// paths, partition summaries, and key metadata; this is not a byte limit.
const snapshotManifestCacheManifestLimit = 32 * 1024

// snapshotManifestSet keeps the complete manifest list and data partition
// together. Manifest descriptors are immutable for an Iceberg snapshot, so a
// table can safely share this decoded result across scans.
type snapshotManifestSet struct {
	all  []iceberg.ManifestFile
	data []iceberg.ManifestFile

	// encoded holds a primed manifest list that is decoded on first read.
	encoded      []byte
	encodedCount int
}

func newSnapshotManifestSet(manifests []iceberg.ManifestFile) snapshotManifestSet {
	set := snapshotManifestSet{all: manifests}
	dataCount := 0
	for _, manifest := range manifests {
		if manifest.ManifestContent() == iceberg.ManifestContentData {
			dataCount++
		}
	}
	if dataCount == 0 {
		return set
	}

	set.data = make([]iceberg.ManifestFile, 0, dataCount)
	for _, manifest := range manifests {
		if manifest.ManifestContent() == iceberg.ManifestContentData {
			set.data = append(set.data, manifest)
		}
	}

	return set
}

func (s snapshotManifestSet) allManifests() []iceberg.ManifestFile {
	return slices.Clone(s.all)
}

func (s snapshotManifestSet) dataManifests() []iceberg.ManifestFile {
	return slices.Clone(s.data)
}

// borrowAllManifests returns the cache-owned manifest slice without copying.
// Callers must treat the slice as read-only and must not reorder or replace entries.
func (s snapshotManifestSet) borrowAllManifests() []iceberg.ManifestFile {
	return s.all
}

// borrowDataManifests returns the cache-owned data-manifest slice without copying.
// Callers must treat the slice as read-only and must not reorder or replace entries.
func (s snapshotManifestSet) borrowDataManifests() []iceberg.ManifestFile {
	return s.data
}

func snapshotManifestSetSize(set snapshotManifestSet) int {
	if set.encoded != nil {
		return set.encodedCount
	}

	return len(set.all)
}

type snapshotManifestCacheKey struct {
	snapshotID              int64
	manifestList            string
	hasEmbeddedSources      bool
	embeddedManifestSources string
}

func snapshotManifestCacheKeyFor(snapshot Snapshot) snapshotManifestCacheKey {
	var (
		hasEmbeddedSources      bool
		embeddedManifestSources string
	)
	if snapshot.ManifestList == "" {
		hasEmbeddedSources = snapshot.ManifestLocations != nil
		// Valid file locations cannot contain a literal NUL, so this join is
		// collision-free while preserving nil versus empty locations.
		embeddedManifestSources = strings.Join(snapshot.ManifestLocations, "\x00")
	}

	return snapshotManifestCacheKey{
		snapshotID:              snapshot.SnapshotID,
		manifestList:            snapshot.ManifestList,
		hasEmbeddedSources:      hasEmbeddedSources,
		embeddedManifestSources: embeddedManifestSources,
	}
}

type snapshotManifestCacheEntry struct {
	ready     chan struct{}
	readyOnce sync.Once
	manifests snapshotManifestSet
	err       error
	canceled  bool
}

type snapshotManifestLoader func(context.Context) (snapshotManifestSet, error)

// snapshotManifestCache memoizes successful manifest-list reads and shares an
// in-flight read with concurrent scans. Completed reads use a bounded LRU so a
// historical scan cannot retain every snapshot for the lifetime of a table.
// Failed reads are removed so a transient object-store error does not poison
// the cache.
type snapshotManifestCache struct {
	mu                    sync.Mutex
	entries               map[snapshotManifestCacheKey]*snapshotManifestCacheEntry
	complete              *lru.Cache[snapshotManifestCacheKey, snapshotManifestSet]
	completeManifestCount int
}

func newSnapshotManifestCache() *snapshotManifestCache {
	cache := &snapshotManifestCache{
		entries: make(map[snapshotManifestCacheKey]*snapshotManifestCacheEntry),
	}
	complete, err := lru.NewWithEvict(
		snapshotManifestCacheSize,
		func(_ snapshotManifestCacheKey, value snapshotManifestSet) {
			cache.completeManifestCount -= snapshotManifestSetSize(value)
		},
	)
	if err != nil {
		panic(err)
	}
	cache.complete = complete

	return cache
}

func newSnapshotManifestCacheForMetadata(meta Metadata) *snapshotManifestCache {
	if meta != nil && !meta.Properties().GetBool(ReadManifestListCacheEnabledKey, ReadManifestListCacheEnabledDefault) {
		return nil
	}

	return newSnapshotManifestCache()
}

// Decoded manifest lists are immutable per snapshot, so a refreshed or
// committed table keeps them while it is the same table and caching is on.
func reuseSnapshotManifestCache(previous, configured *snapshotManifestCache, sameTable bool) *snapshotManifestCache {
	if sameTable && previous != nil && configured != nil {
		return previous
	}

	return configured
}

func sameTableUUID(a, b Metadata) bool {
	return a != nil && b != nil && a.TableUUID() == b.TableUUID()
}

func (c *snapshotManifestCache) get(
	ctx context.Context,
	snapshot Snapshot,
	load snapshotManifestLoader,
) (snapshotManifestSet, error) {
	if c == nil {
		return load(ctx)
	}
	key := snapshotManifestCacheKeyFor(snapshot)
	for {
		if err := ctx.Err(); err != nil {
			return snapshotManifestSet{}, err
		}

		c.mu.Lock()
		if manifests, ok := c.complete.Get(key); ok {
			if manifests.encoded == nil {
				c.mu.Unlock()

				return manifests, nil
			}
			c.complete.Remove(key)
			load = decodeOrLoad(manifests.encoded, load)
		}
		if entry, ok := c.entries[key]; ok {
			c.mu.Unlock()

			select {
			case <-entry.ready:
			default:
				select {
				case <-entry.ready:
				case <-ctx.Done():
					return snapshotManifestSet{}, ctx.Err()
				}
			}
			// A failed read owned by a canceled caller must not fail an
			// independent scan. Retry with this caller's context and FileIO.
			if entry.canceled {
				continue
			}

			return entry.manifests, entry.err
		}

		entry := &snapshotManifestCacheEntry{ready: make(chan struct{})}
		c.entries[key] = entry
		c.mu.Unlock()

		return c.load(ctx, snapshot, key, entry, load)
	}
}

// tryGetComplete returns a completed manifest list without starting or joining
// a read. UniqueManifests uses this to keep warm-cache traversal synchronous
// while still prefetching cache misses concurrently.
func (c *snapshotManifestCache) tryGetComplete(snapshot Snapshot) (snapshotManifestSet, bool) {
	if c == nil {
		return snapshotManifestSet{}, false
	}

	c.mu.Lock()
	manifests, ok := c.complete.Get(snapshotManifestCacheKeyFor(snapshot))
	c.mu.Unlock()

	return manifests, ok && manifests.encoded == nil
}

func (c *snapshotManifestCache) load(
	ctx context.Context,
	snapshot Snapshot,
	key snapshotManifestCacheKey,
	entry *snapshotManifestCacheEntry,
	load snapshotManifestLoader,
) (snapshotManifestSet, error) {
	var (
		value snapshotManifestSet
		err   error
	)
	defer func() {
		if recovered := recover(); recovered != nil {
			c.finish(key, entry, snapshotManifestSet{}, fmt.Errorf(
				"panic while reading snapshot %d manifest list: %v", snapshot.SnapshotID, recovered))
			panic(recovered)
		}

		entry.canceled = err != nil && ctx.Err() != nil
		c.finish(key, entry, value, err)
	}()

	// Both factory resolution and context-bound IO must stop with the caller.
	// Healthy waiters retry a canceled load instead of inheriting its error.
	value, err = load(ctx)

	return value, err
}

func (c *snapshotManifestCache) finish(
	key snapshotManifestCacheKey,
	entry *snapshotManifestCacheEntry,
	value snapshotManifestSet,
	err error,
) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if current, ok := c.entries[key]; ok && current == entry {
		delete(c.entries, key)
		if err == nil {
			c.add(key, value)
		}
	}

	entry.manifests = value
	entry.err = err
	entry.readyOnce.Do(func() { close(entry.ready) })
}

// add stores a completed set and trims the cache to its descriptor budget.
// The caller holds c.mu.
func (c *snapshotManifestCache) add(key snapshotManifestCacheKey, value snapshotManifestSet) {
	c.complete.Add(key, value)
	c.completeManifestCount += snapshotManifestSetSize(value)
	for c.completeManifestCount > snapshotManifestCacheManifestLimit {
		if _, _, ok := c.complete.RemoveOldest(); !ok {
			break
		}
	}
}

// decodeOrLoad decodes primed bytes and falls back to load if they do not decode.
func decodeOrLoad(data []byte, load snapshotManifestLoader) snapshotManifestLoader {
	return func(ctx context.Context) (snapshotManifestSet, error) {
		if manifests, err := iceberg.ReadManifestList(bytes.NewReader(data)); err == nil {
			return newSnapshotManifestSet(manifests), nil
		}

		return load(ctx)
	}
}

func readSnapshotManifestSet(
	ctx context.Context,
	snapshot Snapshot,
	fsF FSysF,
) (snapshotManifestSet, error) {
	if err := ctx.Err(); err != nil {
		return snapshotManifestSet{}, err
	}
	if fsF == nil {
		return snapshotManifestSet{}, fmt.Errorf("%w: table file IO is not configured", ErrInvalidOperation)
	}

	// Keep factory resolution and the resulting FileIO on the same cancellable
	// context, including backends that capture it for subsequent reads.
	fio, err := fsF(ctx)
	if err != nil {
		return snapshotManifestSet{}, fmt.Errorf("get file IO: %w", err)
	}
	manifests, err := snapshot.Manifests(ctx, fio)
	if err != nil {
		return snapshotManifestSet{}, err
	}

	return newSnapshotManifestSet(manifests), nil
}

// manifests reads a snapshot's manifest list through the cache and returns a
// slice the caller owns. A nil cache reads the list directly.
func (c *snapshotManifestCache) manifests(ctx context.Context, snapshot Snapshot, fio iceio.IO) ([]iceberg.ManifestFile, error) {
	if c == nil {
		return snapshot.Manifests(ctx, fio)
	}
	loaded := false
	set, err := c.get(ctx, snapshot, func(loadCtx context.Context) (snapshotManifestSet, error) {
		loaded = true
		manifests, err := snapshot.Manifests(loadCtx, fio)
		if err != nil {
			return snapshotManifestSet{}, err
		}

		return newSnapshotManifestSet(manifests), nil
	})
	if err != nil {
		// Do not fail a commit on an error from another caller's read.
		if loaded || ctx.Err() != nil {
			return nil, err
		}

		return snapshot.Manifests(ctx, fio)
	}

	return set.allManifests(), nil
}

// prime keeps the bytes written to a snapshot's manifest list file, so the
// next commit on this table decodes them instead of reading the file back.
// The bytes count against the descriptor budget and are dropped on eviction.
func (c *snapshotManifestCache) prime(snapshot Snapshot, data []byte, count int) {
	if c == nil || len(data) == 0 {
		return
	}
	key := snapshotManifestCacheKeyFor(snapshot)
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.entries[key]; ok || c.complete.Contains(key) {
		return
	}
	c.add(key, snapshotManifestSet{encoded: data, encodedCount: count})
}

func (t *Transaction) manifestCache() *snapshotManifestCache {
	if t == nil || t.tbl == nil {
		return nil
	}

	return t.tbl.manifestCache
}

// parentManifests reads a parent snapshot's manifest list. Only snapshots
// committed to the table go through the table cache, not staged ones.
func (t *Transaction) parentManifests(ctx context.Context, parent Snapshot, fio iceio.IO) ([]iceberg.ManifestFile, error) {
	cache := t.manifestCache()
	if cache != nil {
		if t.tbl.metadata == nil {
			return parent.Manifests(ctx, fio)
		}
		if s := t.tbl.metadata.SnapshotByID(parent.SnapshotID); s == nil || s.ManifestList != parent.ManifestList {
			cache = nil
		}
	}

	return cache.manifests(ctx, parent, fio)
}

// primeCommittedManifestLists primes the cache with the manifest lists of
// committed snapshots whose landed manifest list is the one this commit wrote.
// It drops the written bytes in all cases; a nil meta only drops them.
func primeCommittedManifestLists(cache *snapshotManifestCache, meta Metadata, updates []Update) {
	for _, u := range updates {
		su, ok := u.(*addSnapshotUpdate)
		if !ok || su.written == nil || su.written.listData == nil {
			continue
		}
		w := su.written
		data, count := w.listData, w.listCount
		w.listData = nil
		if meta == nil || w.list != su.Snapshot.ManifestList {
			continue
		}
		if landed := meta.SnapshotByID(su.Snapshot.SnapshotID); landed != nil && landed.ManifestList == w.list {
			cache.prime(*landed, data, count)
		}
	}
}

// ManifestProvider reads snapshots' manifest lists through a table's shared,
// bounded manifest-list cache. It resolves the table FileIO once and reuses it
// across every read on the provider, so iterating many snapshots (for example
// the all_* metadata tables) resolves the storage backend only once. Obtain one
// with [Table.ManifestProvider].
//
// A provider is meant for a single operation. The FileIO is resolved on the
// first call and that result, success or error, is kept for the provider's
// lifetime: if resolution fails (including because the first call's context was
// canceled), every later call on the same provider returns that error. Get a
// new provider from [Table.ManifestProvider] to retry.
//
// The zero value is not usable; callers outside this package use
// Table.ManifestProvider. Reads honor the caller's context, and a table with no
// configured FileIO returns an error from every method.
type ManifestProvider struct {
	cache *snapshotManifestCache
	fsF   FSysF
}

// ManifestProvider returns a provider that reads this table's manifest lists
// through its shared manifest cache, resolving the table FileIO once and reusing
// it for every read on the returned provider.
func (t Table) ManifestProvider() ManifestProvider {
	return ManifestProvider{cache: t.manifestCache, fsF: sharedSnapshotManifestFSF(t.fsF)}
}

// FS returns the table FileIO, resolved once and shared with this provider's
// manifest reads. Use it to read the entries of the manifests returned by
// Manifests.
func (p ManifestProvider) FS(ctx context.Context) (iceio.IO, error) {
	return p.fsF(ctx)
}

// Manifests returns an iterator over every manifest file in the snapshot's
// manifest list. The iterator reads the shared cache without copying it, so
// it is cheap to range over repeatedly.
func (p ManifestProvider) Manifests(ctx context.Context, snapshot Snapshot) (iter.Seq[iceberg.ManifestFile], error) {
	set, err := p.set(ctx, snapshot)
	if err != nil {
		return nil, err
	}

	return slices.Values(set.borrowAllManifests()), nil
}

// UniqueManifests yields the distinct manifest descriptors referenced by the
// given snapshots, in first-seen order. It reads manifest lists but not the
// manifest Avro files themselves. The caller must not modify snapshots during
// iteration. It shares this provider's bounded cache and FileIO, with bounded
// concurrent prefetch of historical lists. An error ends the sequence.
// Manifests are deduplicated by manifest file path.
func (p ManifestProvider) UniqueManifests(ctx context.Context, snapshots []Snapshot) iter.Seq2[iceberg.ManifestFile, error] {
	return func(yield func(iceberg.ManifestFile, error) bool) {
		streamSnapshotManifests(ctx, snapshots, p.cachedSet, p.set, yield)
	}
}

func (p ManifestProvider) set(ctx context.Context, snapshot Snapshot) (snapshotManifestSet, error) {
	return p.cache.get(ctx, snapshot, func(loadCtx context.Context) (snapshotManifestSet, error) {
		return readSnapshotManifestSet(loadCtx, snapshot, p.fsF)
	})
}

func (p ManifestProvider) cachedSet(snapshot Snapshot) (snapshotManifestSet, bool) {
	return p.cache.tryGetComplete(snapshot)
}

func sharedSnapshotManifestFSF(fsF FSysF) FSysF {
	var (
		once sync.Once
		fio  iceio.IO
		err  error
	)

	return func(ctx context.Context) (iceio.IO, error) {
		once.Do(func() {
			if fsF == nil {
				err = fmt.Errorf("%w: table file IO is not configured", ErrInvalidOperation)

				return
			}

			fio, err = fsF(ctx)
		})

		return fio, err
	}
}
