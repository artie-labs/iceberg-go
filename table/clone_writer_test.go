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
	"errors"
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"

	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/internal/uuid"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testCloneSnapshotID = int64(900)

func newTestCloneWriter(t *testing.T, fs iceio.WriteFileIO, version, maxEntries int, content iceberg.ManifestContent) (*cloneManifestBatchWriter, *[]string) {
	t.Helper()

	provider, err := LoadLocationProvider("mem://dst", nil)
	require.NoError(t, err)

	var paths []string

	return &cloneManifestBatchWriter{
		ctx:           t.Context(),
		dstVersion:    version,
		wfs:           fs,
		provider:      provider,
		commitUUID:    uuid.New(),
		dstSnapshotID: testCloneSnapshotID,
		spec:          *iceberg.UnpartitionedSpec,
		schema: iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true}),
		content:         content,
		maxEntries:      maxEntries,
		manifestCounter: &atomic.Int32{},
		recordPath:      func(p string) { paths = append(paths, p) },
	}, &paths
}

func testCloneDataEntry(t *testing.T, i int, configure func(*iceberg.DataFileBuilder)) cloneLiveEntry {
	t.Helper()

	fileSeq := int64(500 + i)

	return cloneLiveEntry{
		dataSeq: int64(100 + i),
		fileSeq: &fileSeq,
		file: mustBuildTestDataFile(t, iceberg.EntryContentData,
			fmt.Sprintf("mem://src/data/%d.parquet", i), iceberg.ParquetFile, configure),
	}
}

func TestCloneManifestBatchWriterRollsOverAndKeepsSequenceNumbers(t *testing.T) {
	for _, version := range []int{1, 2, 3} {
		for _, tt := range []struct {
			entries int
			want    []int32
		}{
			{entries: 0},
			{entries: 1, want: []int32{1}},
			{entries: 4, want: []int32{2, 2}}, // the final flush has nothing to write
			{entries: 5, want: []int32{2, 2, 1}},
		} {
			t.Run(fmt.Sprintf("v%d with %d entries", version, tt.entries), func(t *testing.T) {
				memFS := iceio.NewMemFS()
				w, paths := newTestCloneWriter(t, memFS, version, 2, iceberg.ManifestContentData)
				for i := range tt.entries {
					require.NoError(t, w.add(testCloneDataEntry(t, i, nil)))
				}
				require.NoError(t, w.flush())
				require.NoError(t, w.flush())

				var counts []int32
				var gotPaths []string
				next := 0
				for _, mf := range w.manifests {
					counts = append(counts, mf.AddedDataFiles())
					gotPaths = append(gotPaths, mf.FilePath())

					f, err := memFS.Open(t.Context(), mf.FilePath())
					require.NoError(t, err)
					info, err := f.Stat()
					require.NoError(t, err)
					require.NoError(t, f.Close())
					assert.Equal(t, info.Size(), mf.Length())
					if version >= 2 {
						assert.EqualValues(t, 100+next, mf.MinSequenceNumber())
					}

					for entry, err := range mf.Entries(t.Context(), memFS, false) {
						require.NoError(t, err)
						assert.Equal(t, iceberg.EntryStatusADDED, entry.Status())
						assert.Equal(t, testCloneSnapshotID, entry.SnapshotID())
						assert.Equal(t, fmt.Sprintf("mem://src/data/%d.parquet", next), entry.DataFile().FilePath())
						if version >= 2 {
							assert.EqualValues(t, 100+next, entry.DataSequenceNumber())
						} else {
							assert.EqualValues(t, -1, entry.DataSequenceNumber())
						}
						// Unset, so readers inherit the clone snapshot's sequence number.
						assert.Nil(t, entry.FileSequenceNumber())
						next++
					}
				}
				assert.Equal(t, tt.want, counts)
				assert.Equal(t, tt.entries, next)
				assert.Equal(t, *paths, gotPaths)
			})
		}
	}
}

func TestCloneManifestBatchWriterKeepsRowIDsAndDeleteContent(t *testing.T) {
	memFS := iceio.NewMemFS()

	data, _ := newTestCloneWriter(t, memFS, 3, 10, iceberg.ManifestContentData)
	require.NoError(t, data.add(testCloneDataEntry(t, 0, func(b *iceberg.DataFileBuilder) { b.FirstRowID(4000) })))
	require.NoError(t, data.flush())
	require.Len(t, data.manifests, 1)
	for entry, err := range data.manifests[0].Entries(t.Context(), memFS, false) {
		require.NoError(t, err)
		require.NotNil(t, entry.DataFile().FirstRowID())
		assert.EqualValues(t, 4000, *entry.DataFile().FirstRowID())
	}

	deletes, _ := newTestCloneWriter(t, memFS, 2, 10, iceberg.ManifestContentDeletes)
	require.NoError(t, deletes.add(cloneLiveEntry{
		dataSeq: 7,
		file: mustBuildTestDataFile(t, iceberg.EntryContentEqDeletes, "mem://src/data/eq.parquet", iceberg.ParquetFile,
			func(b *iceberg.DataFileBuilder) { b.EqualityFieldIDs([]int{1}) }),
	}))
	require.NoError(t, deletes.flush())
	require.Len(t, deletes.manifests, 1)
	assert.Equal(t, iceberg.ManifestContentDeletes, deletes.manifests[0].ManifestContent())
	for entry, err := range deletes.manifests[0].Entries(t.Context(), memFS, false) {
		require.NoError(t, err)
		assert.Equal(t, iceberg.EntryContentEqDeletes, entry.DataFile().ContentType())
		assert.Equal(t, []int{1}, entry.DataFile().EqualityFieldIDs())
		assert.EqualValues(t, 7, entry.DataSequenceNumber())
	}
}

// failingCloneFS fails the chosen operation and counts how often each created
// file is closed.
type failingCloneFS struct {
	*iceio.MemFS
	createErr, writeErr, closeErr error
	closes                        int
}

func (f *failingCloneFS) Create(ctx context.Context, name string) (iceio.FileWriter, error) {
	if f.createErr != nil {
		return nil, f.createErr
	}
	out, err := f.MemFS.Create(ctx, name)

	return &failingCloneFile{FileWriter: out, fs: f}, err
}

type failingCloneFile struct {
	iceio.FileWriter
	fs *failingCloneFS
}

func (f *failingCloneFile) Write(p []byte) (int, error) {
	if f.fs.writeErr != nil {
		return 0, f.fs.writeErr
	}

	return f.FileWriter.Write(p)
}

func (f *failingCloneFile) Close() error {
	f.fs.closes++

	return errors.Join(f.FileWriter.Close(), f.fs.closeErr)
}

func TestCloneManifestBatchWriterFailures(t *testing.T) {
	boom := errors.New("boom")

	t.Run("create failure records no path", func(t *testing.T) {
		fs := &failingCloneFS{MemFS: iceio.NewMemFS(), createErr: boom}
		w, paths := newTestCloneWriter(t, fs, 2, 10, iceberg.ManifestContentData)
		require.ErrorIs(t, w.add(testCloneDataEntry(t, 0, nil)), boom)
		w.abort()
		assert.Empty(t, *paths)
	})

	t.Run("open failure closes the file and records its path", func(t *testing.T) {
		fs := &failingCloneFS{MemFS: iceio.NewMemFS(), writeErr: boom}
		w, paths := newTestCloneWriter(t, fs, 2, 10, iceberg.ManifestContentData)
		require.ErrorIs(t, w.add(testCloneDataEntry(t, 0, nil)), boom)
		w.abort()
		assert.Equal(t, 1, fs.closes)
		assert.Len(t, *paths, 1)
	})

	t.Run("rejected entry leaves the file for abort to close once", func(t *testing.T) {
		fs := &failingCloneFS{MemFS: iceio.NewMemFS()}
		w, paths := newTestCloneWriter(t, fs, 2, 10, iceberg.ManifestContentDeletes)
		require.ErrorIs(t, w.add(testCloneDataEntry(t, 0, nil)), iceberg.ErrInvalidArgument)
		assert.Zero(t, fs.closes)
		w.abort()
		w.abort()
		assert.Equal(t, 1, fs.closes)
		assert.Len(t, *paths, 1)
		assert.Empty(t, w.manifests)
	})

	t.Run("close failure returns no manifest", func(t *testing.T) {
		fs := &failingCloneFS{MemFS: iceio.NewMemFS(), closeErr: boom}
		w, paths := newTestCloneWriter(t, fs, 2, 1, iceberg.ManifestContentData)
		require.ErrorIs(t, w.add(testCloneDataEntry(t, 0, nil)), boom)
		w.abort()
		assert.Equal(t, 1, fs.closes)
		assert.Len(t, *paths, 1)
		assert.Empty(t, w.manifests)
	})

	t.Run("canceled context creates no file", func(t *testing.T) {
		w, paths := newTestCloneWriter(t, iceio.NewMemFS(), 2, 10, iceberg.ManifestContentData)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		w.ctx = ctx
		require.ErrorIs(t, w.add(testCloneDataEntry(t, 0, nil)), context.Canceled)
		assert.Empty(t, *paths)
	})
}

func TestNewCloneSnapshotCfg(t *testing.T) {
	defaults := cloneSnapshotCfg{
		maxEntriesPerManifest: 10_000,
		maxConcurrency:        min(runtime.GOMAXPROCS(0), 8),
	}
	assert.Equal(t, defaults, newCloneSnapshotCfg(nil))
	assert.Equal(t, defaults, newCloneSnapshotCfg([]CloneSnapshotOption{
		nil,
		WithCloneMaxEntriesPerManifest(0),
		WithCloneMaxConcurrency(-1),
		WithCloneSnapshotProperties(nil),
	}))

	snapshotID := int64(42)
	fs := iceio.NewMemFS()
	props := iceberg.Properties{"a": "1"}
	got := newCloneSnapshotCfg([]CloneSnapshotOption{
		WithCloneSnapshotID(snapshotID),
		WithCloneSnapshotProperties(props),
		WithCloneSnapshotProperties(iceberg.Properties{"b": "2"}),
		WithCloneMaxEntriesPerManifest(3),
		WithCloneMaxConcurrency(20),
		WithCloneSourceFS(fs),
	})
	assert.Equal(t, cloneSnapshotCfg{
		snapshotID:            &snapshotID,
		snapshotProps:         iceberg.Properties{"a": "1", "b": "2"},
		maxEntriesPerManifest: 3,
		maxConcurrency:        20,
		sourceFS:              fs,
	}, got)
	assert.Equal(t, iceberg.Properties{"a": "1"}, props, "caller's properties must not be changed")
}
