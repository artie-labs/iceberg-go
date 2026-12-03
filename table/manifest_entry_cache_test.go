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
	"sync/atomic"
	"testing"
	"testing/synctest"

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

	t.Run("row filters that read different stats share one decode", func(t *testing.T) {
		ctx := context.Background()
		tbl := skippedFilesTestTable(t, nil)
		tbl.manifestEntryCache = newManifestEntryCache(1000)
		id := iceberg.Reference("id")
		_, err := tbl.Scan(WithRowFilter(iceberg.GreaterThan(id, int32(5)))).planFiles(ctx, true)
		require.NoError(t, err)
		keys := tbl.manifestEntryCache.complete.Len()

		baseFS, err := tbl.fsF(ctx)
		require.NoError(t, err)
		tbl.fsF = testFSF(noManifestReadsIO{baseFS})
		for _, filter := range []iceberg.BooleanExpression{
			iceberg.LessThan(id, int32(15)),
			iceberg.EqualTo(id, int32(7)),
			iceberg.IsNull(id),
			iceberg.NotNull(id),
		} {
			t.Run(filter.String(), func(t *testing.T) {
				_, err := tbl.Scan(WithRowFilter(filter)).planFiles(ctx, true)
				require.NoError(t, err)
				assert.Equal(t, keys, tbl.manifestEntryCache.complete.Len())
			})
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

	t.Run("a miss during an in-flight decode shares it", func(t *testing.T) {
		base, manifest := entryCacheTestManifest(t)
		synctest.Test(t, func(t *testing.T) {
			c := newManifestEntryCache(100)
			fs := &gatedOpenIO{IO: base, path: manifest.FilePath(), release: make(chan struct{})}
			owner := collectManifestEntries(t, c, fs, manifest, -1)
			synctest.Wait()
			waiter := collectManifestEntries(t, c, fs, manifest, -1)
			synctest.Wait()
			assert.EqualValues(t, 1, fs.opens.Load())

			close(fs.release)
			want := <-owner
			require.NotEmpty(t, want)
			assert.Equal(t, want, <-waiter)
			assert.EqualValues(t, 1, fs.opens.Load())
			assert.Equal(t, 1, c.complete.Len())
		})
	})

	t.Run("a waiter decodes itself when the owner stops early", func(t *testing.T) {
		base, manifest := entryCacheTestManifest(t)
		synctest.Test(t, func(t *testing.T) {
			c := newManifestEntryCache(100)
			fs := &gatedOpenIO{IO: base, path: manifest.FilePath(), release: make(chan struct{})}
			owner := collectManifestEntries(t, c, fs, manifest, 1)
			synctest.Wait()
			waiter := collectManifestEntries(t, c, fs, manifest, -1)
			synctest.Wait()

			close(fs.release)
			assert.Len(t, <-owner, 1)
			assert.Len(t, <-waiter, expectedManifestEntries(manifest, true))
			assert.EqualValues(t, 2, fs.opens.Load())
			assert.Zero(t, c.complete.Len())
			assert.Empty(t, c.loads)
		})
	})

	t.Run("disabled unless configured", func(t *testing.T) {
		assert.Nil(t, newManifestEntryCacheForConfig(iceberg.Properties{}))
		assert.Nil(t, newManifestEntryCacheForConfig(iceberg.Properties{IOManifestEntryCacheMaxEntriesKey: "0"}))
		assert.NotNil(t, newManifestEntryCacheForConfig(iceberg.Properties{IOManifestEntryCacheMaxEntriesKey: "10"}))
	})
}

func entryCacheTestManifest(t *testing.T) (iceio.IO, iceberg.ManifestFile) {
	tbl := skippedFilesTestTable(t, nil)
	fs, err := tbl.fsF(t.Context())
	require.NoError(t, err)
	manifests, err := tbl.CurrentSnapshot().Manifests(t.Context(), fs)
	require.NoError(t, err)
	for _, m := range manifests {
		if m.ManifestContent() == iceberg.ManifestContentData && expectedManifestEntries(m, true) > 1 {
			return fs, m
		}
	}
	t.Fatal("no data manifest with more than one entry")

	return nil, nil
}

// collectManifestEntries reads up to limit entries (all when limit < 0) in a goroutine.
func collectManifestEntries(t *testing.T, c *manifestEntryCache, fs iceio.IO, manifest iceberg.ManifestFile, limit int,
) <-chan []iceberg.ManifestEntry {
	out := make(chan []iceberg.ManifestEntry, 1)
	go func() {
		var entries []iceberg.ManifestEntry
		for entry, err := range c.manifestEntries(t.Context(), fs, manifest, true, iceberg.ManifestEntryProjection{}) {
			assert.NoError(t, err)
			entries = append(entries, entry)
			if len(entries) == limit {
				break
			}
		}
		out <- entries
	}()

	return out
}

// gatedOpenIO counts opens of one file and holds each until release is closed.
type gatedOpenIO struct {
	iceio.IO
	path    string
	release chan struct{}
	opens   atomic.Int32
}

func (fs *gatedOpenIO) Open(ctx context.Context, name string) (iceio.File, error) {
	if name == fs.path {
		fs.opens.Add(1)
		<-fs.release
	}

	return fs.IO.Open(ctx, name)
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
