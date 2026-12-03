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
	"sync"

	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/table/dv"
)

// DeleteBitmapCache keeps the position-delete bitmaps that scans load, so
// later scans that apply the same delete files do not read them again. It
// holds about maxBytes of bitmaps and evicts the least recently used delete
// files first. One cache can be shared by many scans and tables; pass it to
// a scan with [WithDeleteBitmapCache]. It is safe for concurrent use.
type DeleteBitmapCache struct {
	mu       sync.Mutex
	maxBytes int64
	used     int64
	entries  map[deleteBitmapCacheKey]*list.Element
	lru      list.List
}

type deleteBitmapCacheKey struct {
	path        string
	size        int64
	recordCount int64
}

type deleteBitmapCacheEntry struct {
	key deleteBitmapCacheKey
	// targets are the data files the bitmaps were read for; nil means all.
	targets map[string]struct{}
	bitmaps map[string]*dv.RoaringPositionBitmap
	bytes   int64
}

// NewDeleteBitmapCache returns a cache that holds about maxBytes of
// bitmaps, or nil, which disables caching, if maxBytes is not positive.
func NewDeleteBitmapCache(maxBytes int64) *DeleteBitmapCache {
	if maxBytes <= 0 {
		return nil
	}

	return &DeleteBitmapCache{
		maxBytes: maxBytes,
		entries:  make(map[deleteBitmapCacheKey]*list.Element),
	}
}

func deleteBitmapCacheKeyFor(file iceberg.DataFile) deleteBitmapCacheKey {
	return deleteBitmapCacheKey{path: file.FilePath(), size: file.FileSizeBytes(), recordCount: file.Count()}
}

// get returns the cached bitmaps of deleteFile if they were read for every
// path in targets. A nil targets needs bitmaps read for all data files.
func (c *DeleteBitmapCache) get(deleteFile iceberg.DataFile, targets map[string]struct{}) (map[string]*dv.RoaringPositionBitmap, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	elem, ok := c.entries[deleteBitmapCacheKeyFor(deleteFile)]
	if !ok {
		return nil, false
	}
	entry := elem.Value.(*deleteBitmapCacheEntry)
	if entry.targets != nil {
		if targets == nil {
			return nil, false
		}
		for path := range targets {
			if _, ok := entry.targets[path]; !ok {
				return nil, false
			}
		}
	}
	c.lru.MoveToFront(elem)

	return entry.bitmaps, true
}

func (c *DeleteBitmapCache) put(deleteFile iceberg.DataFile, targets map[string]struct{}, bitmaps map[string]*dv.RoaringPositionBitmap) {
	if c == nil {
		return
	}
	key := deleteBitmapCacheKeyFor(deleteFile)
	size := int64(len(key.path))
	for path := range targets {
		size += int64(len(path))
	}
	for path, bitmap := range bitmaps {
		size += int64(len(path)) + bitmap.SizeInBytes()
	}
	if size > c.maxBytes {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if elem, ok := c.entries[key]; ok {
		c.remove(elem)
	}
	entry := &deleteBitmapCacheEntry{key: key, targets: targets, bitmaps: bitmaps, bytes: size}
	c.entries[key] = c.lru.PushFront(entry)
	c.used += size
	for c.used > c.maxBytes {
		c.remove(c.lru.Back())
	}
}

func (c *DeleteBitmapCache) remove(elem *list.Element) {
	entry := c.lru.Remove(elem).(*deleteBitmapCacheEntry)
	delete(c.entries, entry.key)
	c.used -= entry.bytes
}
