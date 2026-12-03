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
	"path/filepath"
	"testing"

	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/artie-labs/iceberg-go/table/dv"
	"github.com/stretchr/testify/require"
)

func TestDeleteBitmapCache(t *testing.T) {
	deleteFile := &mockDataFile{path: "deletes.parquet"}
	bitmapA, bitmapB := dv.NewRoaringPositionBitmap(), dv.NewRoaringPositionBitmap()
	bitmapA.Set(1)
	bitmapB.Set(2)
	both := map[string]*dv.RoaringPositionBitmap{"a": bitmapA, "b": bitmapB}
	targets := func(paths ...string) map[string]struct{} {
		set := make(map[string]struct{}, len(paths))
		for _, path := range paths {
			set[path] = struct{}{}
		}

		return set
	}

	// Merging entries relies on a targeted read leaving out other paths,
	// whose bitmaps may be partial.
	t.Run("targeted read returns only target paths", func(t *testing.T) {
		file := writeLocalPosDeleteFile(t, filepath.Join(t.TempDir(), "deletes.parquet"), []string{"a", "b"}, 4, 1)
		bitmaps, err := readPositionDeleteBitmapsForPaths(t.Context(), iceio.LocalFS{}, file, targets("a"))
		require.NoError(t, err)
		require.Len(t, bitmaps, 1)
		require.Equal(t, int64(4), bitmaps["a"].Cardinality())
	})

	t.Run("merges targets of separate reads", func(t *testing.T) {
		cache := NewDeleteBitmapCache(1 << 20)
		cache.put(deleteFile, targets("a"), map[string]*dv.RoaringPositionBitmap{"a": bitmapA})
		cache.put(deleteFile, targets("b"), map[string]*dv.RoaringPositionBitmap{"b": bitmapB})

		bitmaps, ok := cache.get(deleteFile, targets("a", "b"))
		require.True(t, ok)
		require.Equal(t, both, bitmaps)
	})

	t.Run("narrower read keeps wider entry", func(t *testing.T) {
		cache := NewDeleteBitmapCache(1 << 20)
		cache.put(deleteFile, targets("a", "b"), both)
		cache.put(deleteFile, targets("a"), map[string]*dv.RoaringPositionBitmap{"a": bitmapA})

		bitmaps, ok := cache.get(deleteFile, targets("a", "b"))
		require.True(t, ok)
		require.Equal(t, both, bitmaps)
	})

	t.Run("entry read for all targets serves any scan", func(t *testing.T) {
		cache := NewDeleteBitmapCache(1 << 20)
		cache.put(deleteFile, nil, both)
		cache.put(deleteFile, targets("a"), map[string]*dv.RoaringPositionBitmap{"a": bitmapA})

		_, ok := cache.get(deleteFile, targets("c"))
		require.True(t, ok)
		bitmaps, ok := cache.get(deleteFile, nil)
		require.True(t, ok)
		require.Equal(t, both, bitmaps)
	})

	t.Run("entry read for some targets does not serve all", func(t *testing.T) {
		cache := NewDeleteBitmapCache(1 << 20)
		cache.put(deleteFile, targets("a", "b"), both)

		_, ok := cache.get(deleteFile, nil)
		require.False(t, ok)
	})

	t.Run("evicts least recently used over budget", func(t *testing.T) {
		entry := map[string]*dv.RoaringPositionBitmap{"d": bitmapA}
		fileA, fileB, fileC := &mockDataFile{path: "a"}, &mockDataFile{path: "b"}, &mockDataFile{path: "c"}
		entrySize := (&deleteBitmapCacheEntry{bitmaps: entry}).size(deleteBitmapCacheKeyFor(fileA))

		cache := NewDeleteBitmapCache(2 * entrySize)
		cache.put(fileA, nil, entry)
		cache.put(fileB, nil, entry)
		_, ok := cache.get(fileA, nil)
		require.True(t, ok)
		cache.put(fileC, nil, entry)

		_, ok = cache.get(fileB, nil)
		require.False(t, ok)
		_, ok = cache.get(fileA, nil)
		require.True(t, ok)
		require.Equal(t, 2*entrySize, cache.used)
	})
}
