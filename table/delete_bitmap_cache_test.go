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
	"bytes"
	"context"
	"path/filepath"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/artie-labs/iceberg-go/table/dv"
	"github.com/stretchr/testify/require"
)

// writeLocalPosDeleteFile writes a position delete file that deletes every
// step-th row below rows of each data path.
func writeLocalPosDeleteFile(tb testing.TB, path string, dataPaths []string, rows, step int64) iceberg.DataFile {
	tb.Helper()

	pathBuilder := array.NewStringBuilder(memory.DefaultAllocator)
	posBuilder := array.NewInt64Builder(memory.DefaultAllocator)
	var count int64
	for _, dataPath := range dataPaths {
		for pos := int64(0); pos < rows; pos += step {
			pathBuilder.Append(dataPath)
			posBuilder.Append(pos)
			count++
		}
	}
	paths, positions := pathBuilder.NewArray(), posBuilder.NewArray()
	pathBuilder.Release()
	posBuilder.Release()
	record := array.NewRecordBatch(PositionalDeleteArrowSchema, []arrow.Array{paths, positions}, count)
	paths.Release()
	positions.Release()
	tbl := array.NewTableFromRecords(PositionalDeleteArrowSchema, []arrow.RecordBatch{record})
	record.Release()
	defer tbl.Release()

	var buf bytes.Buffer
	require.NoError(tb, pqarrow.WriteTable(tbl, &buf, count, nil, pqarrow.DefaultWriterProps()))
	require.NoError(tb, iceio.LocalFS{}.WriteFile(context.Background(), path, buf.Bytes()))
	builder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
		path, iceberg.ParquetFile, nil, nil, nil, count, int64(buf.Len()))
	require.NoError(tb, err)

	return builder.Build()
}

func TestDeleteBitmapCache(t *testing.T) {
	dir := t.TempDir()
	dataA := &mockDataFile{path: "file:///data/a.parquet"}
	dataB := &mockDataFile{path: "file:///data/b.parquet"}
	deleteFile := writeLocalPosDeleteFile(t, filepath.Join(dir, "deletes.parquet"), []string{dataA.path}, 100, 2)

	loadPositionDeletes := func(t *testing.T, fs iceio.IO, cache *DeleteBitmapCache, files ...iceberg.DataFile) *dv.RoaringPositionBitmap {
		tasks := make([]FileScanTask, len(files))
		for i, file := range files {
			tasks[i] = FileScanTask{File: file, DeleteFiles: []iceberg.DataFile{deleteFile}}
		}
		loader := newLazyPositionDeleteLoader(fs, tasks)
		loader.cache = cache
		bitmap, err := loader.load(t.Context(), 0, dataA.path)
		require.NoError(t, err)

		return bitmap
	}

	t.Run("position deletes reused across scans", func(t *testing.T) {
		fs := &countingLazyDVOpenIO{}
		cache := NewDeleteBitmapCache(1 << 20)
		first := loadPositionDeletes(t, fs, cache, dataA)
		require.EqualValues(t, 50, first.Cardinality())
		opens := fs.opens.Load()

		second := loadPositionDeletes(t, fs, cache, dataA)
		require.Same(t, first, second)
		require.Equal(t, opens, fs.opens.Load())
	})

	t.Run("position deletes reread for new targets", func(t *testing.T) {
		fs := &countingLazyDVOpenIO{}
		cache := NewDeleteBitmapCache(1 << 20)
		loadPositionDeletes(t, fs, cache, dataA)
		opens := fs.opens.Load()

		bitmap := loadPositionDeletes(t, fs, cache, dataA, dataB)
		require.EqualValues(t, 50, bitmap.Cardinality())
		require.Greater(t, fs.opens.Load(), opens)

		opens = fs.opens.Load()
		loadPositionDeletes(t, fs, cache, dataA)
		require.Equal(t, opens, fs.opens.Load())
	})

	t.Run("evicts least recently used over budget", func(t *testing.T) {
		bitmap := dv.NewRoaringPositionBitmap()
		bitmap.Set(1)
		entry := map[string]*dv.RoaringPositionBitmap{"d": bitmap}
		fileA, fileB, fileC := &mockDataFile{path: "a"}, &mockDataFile{path: "b"}, &mockDataFile{path: "c"}
		entrySize := int64(2) + bitmap.SizeInBytes()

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
