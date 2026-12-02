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
	"sync"
	"testing"

	"github.com/artie-labs/iceberg-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestManifestEntryCache(t *testing.T) {
	t.Run("repeated planning skips manifest reads", func(t *testing.T) {
		tbl := newRowLimitPlanningBenchmarkTable(t, 4)
		baseFS, err := tbl.fsF(context.Background())
		require.NoError(t, err)
		fs := &manifestContentCacheBenchmarkIO{IO: baseFS}
		tbl.fsF = testFSF(fs)
		tbl.manifestContentCache = nil
		tbl.manifestEntryCache = newManifestEntryCache(100)

		scan := tbl.Scan(WithMaxConcurrency(1))
		first, err := scan.planFiles(context.Background(), true)
		require.NoError(t, err)
		assert.EqualValues(t, 4, fs.count())

		fs.reset()
		second, err := scan.planFiles(context.Background(), true)
		require.NoError(t, err)
		assert.Zero(t, fs.count())
		assert.Len(t, second, len(first))
		for i := range first {
			assert.Equal(t, first[i].File.FilePath(), second[i].File.FilePath())
		}
	})

	t.Run("concurrent filtered scans match an uncached scan", func(t *testing.T) {
		tbl := newRowLimitPlanningBenchmarkTable(t, 8)
		filter := iceberg.GreaterThan(iceberg.Reference("id"), int32(5))
		want, err := tbl.Scan(WithRowFilter(filter)).planFiles(context.Background(), true)
		require.NoError(t, err)

		tbl.manifestEntryCache = newManifestEntryCache(100)
		var wg sync.WaitGroup
		results := make([][]FileScanTask, 8)
		errs := make([]error, len(results))
		for i := range results {
			wg.Add(1)
			go func() {
				defer wg.Done()
				results[i], errs[i] = tbl.Scan(WithRowFilter(filter)).planFiles(context.Background(), true)
			}()
		}
		wg.Wait()
		for i, got := range results {
			require.NoError(t, errs[i])
			require.Len(t, got, len(want))
			for j := range want {
				assert.Equal(t, want[j].File.FilePath(), got[j].File.FilePath())
				assert.Equal(t, want[j].File.ColumnSizes(), got[j].File.ColumnSizes())
			}
		}
	})

	t.Run("empty manifests use one slot", func(t *testing.T) {
		c := newManifestEntryCache(1)
		c.put(manifestEntryCacheKey{location: "a"}, nil)
		c.put(manifestEntryCacheKey{location: "b"}, nil)
		assert.Len(t, c.entries, 1)
	})

	t.Run("evicts least recently used past the entry budget", func(t *testing.T) {
		c := newManifestEntryCache(2)
		entry := []iceberg.ManifestEntry{nil}
		keys := []manifestEntryCacheKey{{location: "a"}, {location: "b"}, {location: "c"}}
		c.put(keys[0], entry)
		c.put(keys[1], entry)
		_, ok := c.get(keys[0])
		require.True(t, ok)
		c.put(keys[2], entry)

		_, ok = c.get(keys[1])
		assert.False(t, ok)
		_, ok = c.get(keys[0])
		assert.True(t, ok)
		assert.Equal(t, 2, c.size)
	})

	t.Run("disabled unless configured", func(t *testing.T) {
		assert.Nil(t, newManifestEntryCacheForConfig(iceberg.Properties{}))
		assert.Nil(t, newManifestEntryCacheForConfig(iceberg.Properties{IOManifestEntryCacheMaxEntriesKey: "0"}))
		assert.NotNil(t, newManifestEntryCacheForConfig(iceberg.Properties{IOManifestEntryCacheMaxEntriesKey: "10"}))
	})
}
