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
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestManifestEntryCache(t *testing.T) {
	t.Run("filtered scans with deletes match uncached scans", func(t *testing.T) {
		ctx := context.Background()
		tbl := skippedFilesTestTable(t, nil)
		filters := []iceberg.BooleanExpression{
			skippedFilesTestFilter,
			iceberg.NewAnd(
				iceberg.EqualTo(iceberg.Reference("category"), int32(0)),
				iceberg.LessThan(iceberg.Reference("id"), int32(15))),
			iceberg.AlwaysTrue{},
		}
		want := make([][]string, len(filters))
		for i, filter := range filters {
			tasks, err := tbl.Scan(WithRowFilter(filter)).planFiles(ctx, true)
			require.NoError(t, err)
			want[i] = scanTaskFiles(tasks)
		}
		require.Len(t, want[0], 2)
		require.Len(t, want[1], 2)
		require.Contains(t, want[1][0], " pos:")

		tbl.manifestEntryCache = newManifestEntryCache(100)
		var wg sync.WaitGroup
		results := make([][]string, 2*len(filters))
		errs := make([]error, len(results))
		for i := range results {
			wg.Go(func() {
				var tasks []FileScanTask
				tasks, errs[i] = tbl.Scan(WithRowFilter(filters[i%len(filters)])).planFiles(ctx, true)
				results[i] = scanTaskFiles(tasks)
			})
		}
		wg.Wait()
		for i, got := range results {
			require.NoError(t, errs[i])
			assert.Equal(t, want[i%len(filters)], got)
		}

		baseFS, err := tbl.fsF(ctx)
		require.NoError(t, err)
		tbl.fsF = testFSF(noManifestReadsIO{baseFS})
		for i, filter := range filters {
			tasks, err := tbl.Scan(WithRowFilter(filter)).planFiles(ctx, true)
			require.NoError(t, err)
			assert.Equal(t, want[i], scanTaskFiles(tasks))
		}
	})

	t.Run("empty manifests use one slot", func(t *testing.T) {
		c := newManifestEntryCache(1)
		c.put(manifestEntryCacheKey{location: "a"}, nil)
		c.put(manifestEntryCacheKey{location: "b"}, nil)
		assert.Equal(t, 1, c.complete.Len())
		assert.Equal(t, 1, c.size)
	})

	t.Run("evicts least recently used past the entry budget", func(t *testing.T) {
		c := newManifestEntryCache(2)
		entry := []iceberg.ManifestEntry{nil}
		keys := []manifestEntryCacheKey{{location: "a"}, {location: "b"}, {location: "c"}}
		c.put(keys[0], entry)
		c.put(keys[1], entry)
		_, ok := c.complete.Get(keys[0])
		require.True(t, ok)
		c.put(keys[2], entry)

		assert.False(t, c.complete.Contains(keys[1]))
		assert.True(t, c.complete.Contains(keys[0]))
		assert.Equal(t, 2, c.size)
	})

	t.Run("concurrent misses share one decode", func(t *testing.T) {
		c := newManifestEntryCache(2)
		key := manifestEntryCacheKey{location: "a"}
		_, ok, load := c.get(t.Context(), key)
		require.False(t, ok)
		require.NotNil(t, load)

		waiter := make(chan []iceberg.ManifestEntry)
		go func() {
			entries, ok, load := c.get(t.Context(), key)
			assert.True(t, ok)
			assert.Nil(t, load)
			waiter <- entries
		}()
		entries := []iceberg.ManifestEntry{nil}
		c.finish(key, load, entries, true)
		assert.Equal(t, entries, <-waiter)
		assert.True(t, c.complete.Contains(key))
	})

	t.Run("disabled unless configured", func(t *testing.T) {
		assert.Nil(t, newManifestEntryCacheForConfig(iceberg.Properties{}))
		assert.Nil(t, newManifestEntryCacheForConfig(iceberg.Properties{IOManifestEntryCacheMaxEntriesKey: "0"}))
		assert.NotNil(t, newManifestEntryCacheForConfig(iceberg.Properties{IOManifestEntryCacheMaxEntriesKey: "10"}))
	})
}

// noManifestReadsIO fails every manifest open, so planning only succeeds when
// the entry cache serves all manifests. Manifest lists stay readable.
type noManifestReadsIO struct{ iceio.IO }

func (fs noManifestReadsIO) Open(ctx context.Context, name string) (iceio.File, error) {
	if strings.HasSuffix(name, ".avro") && !strings.Contains(name, "/snap") {
		return nil, fmt.Errorf("unexpected manifest read: %s", name)
	}

	return fs.IO.Open(ctx, name)
}

func scanTaskFiles(tasks []FileScanTask) []string {
	out := make([]string, 0, len(tasks))
	for _, task := range tasks {
		var s strings.Builder
		s.WriteString(task.File.FilePath())
		for _, f := range task.DeleteFiles {
			s.WriteString(" pos:" + f.FilePath())
		}
		for _, f := range task.EqualityDeleteFiles {
			s.WriteString(" eq:" + f.FilePath())
		}
		for _, f := range task.DeletionVectorFiles {
			s.WriteString(" dv:" + f.FilePath())
		}
		out = append(out, s.String())
	}
	slices.Sort(out)

	return out
}
