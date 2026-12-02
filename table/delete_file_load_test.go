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
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type delayedOpenIO struct {
	*iceio.MemFS
	delay       time.Duration
	slowPath    string
	opens       atomic.Int64
	inFlight    atomic.Int64
	maxInFlight atomic.Int64
}

func (fs *delayedOpenIO) Open(_ context.Context, name string) (iceio.File, error) {
	fs.opens.Add(1)
	current := fs.inFlight.Add(1)
	for {
		seen := fs.maxInFlight.Load()
		if current <= seen || fs.maxInFlight.CompareAndSwap(seen, current) {
			break
		}
	}
	delay := fs.delay
	if name == fs.slowPath {
		delay *= 5
	}
	time.Sleep(delay)
	fs.inFlight.Add(-1)

	return fs.MemFS.Open(context.Background(), name)
}

func TestLazyPositionDeleteLoaderReadsTaskDeleteFilesConcurrently(t *testing.T) {
	newFixture := func(t *testing.T, missing ...string) (*delayedOpenIO, []FileScanTask) {
		fs := &delayedOpenIO{MemFS: iceio.NewMemFS(), delay: 10 * time.Millisecond}
		var deleteFiles []iceberg.DataFile
		for i := range 4 {
			path := fmt.Sprintf("mem://bucket/deletes/pos-%d.parquet", i)
			if !slices.Contains(missing, path) {
				writePosDeleteParquetToMemFS(t, fs.MemFS, path, fmt.Sprintf(
					`[{"file_path":"mem://bucket/data/a.parquet","pos":%d},`+
						`{"file_path":"mem://bucket/data/b.parquet","pos":%d}]`, i, i))
			}
			deleteFiles = append(deleteFiles, newPosDeleteFile(t, path, 2, 128))
		}

		return fs, []FileScanTask{
			{File: newLazyDataFile(t, "mem://bucket/data/a.parquet"), DeleteFiles: deleteFiles},
			{File: newLazyDataFile(t, "mem://bucket/data/b.parquet"), DeleteFiles: deleteFiles},
		}
	}

	t.Run("reads each file once and in parallel", func(t *testing.T) {
		fs, tasks := newFixture(t)
		loader := newLazyPositionDeleteLoader(fs, tasks)
		defer loader.release()

		for i, task := range tasks {
			bitmap, err := loader.load(t.Context(), i, task.File.FilePath())
			require.NoError(t, err)
			assert.Equal(t, int64(4), bitmap.Cardinality())
		}
		assert.Equal(t, int64(4), fs.opens.Load())
		assert.Greater(t, fs.maxInFlight.Load(), int64(1))
	})

	t.Run("returns the first error in file order", func(t *testing.T) {
		first := "mem://bucket/deletes/pos-1.parquet"
		fs, tasks := newFixture(t, first, "mem://bucket/deletes/pos-3.parquet")
		fs.slowPath = first
		loader := newLazyPositionDeleteLoader(fs, tasks)
		defer loader.release()

		_, err := loader.load(t.Context(), 0, tasks[0].File.FilePath())
		require.ErrorContains(t, err, "read position deletes from "+first)
		assert.NotErrorIs(t, err, context.Canceled)
	})
}

func TestLazyEqualityDeleteLoaderReadsTaskDeleteFilesConcurrently(t *testing.T) {
	tableSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	newFixture := func(t *testing.T, missing ...string) (*delayedOpenIO, []FileScanTask) {
		fs := &delayedOpenIO{MemFS: iceio.NewMemFS(), delay: 10 * time.Millisecond}
		var deleteFiles []iceberg.DataFile
		for i := range 4 {
			path := fmt.Sprintf("mem://bucket/deletes/eq-%d.parquet", i)
			if !slices.Contains(missing, path) {
				writeEqualityDeleteParquetToMemFS(t, fs.MemFS, path, fmt.Sprintf(`[{"id": %d}]`, i))
			}
			deleteFiles = append(deleteFiles, newEqualityDeleteSetAssemblyTestFile(t, path, []int{1}))
		}

		return fs, []FileScanTask{
			{EqualityDeleteFiles: deleteFiles},
			{EqualityDeleteFiles: deleteFiles},
		}
	}

	t.Run("reads each file once and in parallel", func(t *testing.T) {
		fs, tasks := newFixture(t)
		loader, err := newLazyEqualityDeleteLoader(fs, tableSchema, nil, nil, tasks)
		require.NoError(t, err)

		for _, task := range tasks {
			sets, err := loader.load(t.Context(), task)
			require.NoError(t, err)
			require.Len(t, sets, 1)
			assert.Len(t, sets[0].fileSets, 4)
		}
		assert.Equal(t, int64(4), fs.opens.Load())
		assert.Greater(t, fs.maxInFlight.Load(), int64(1))
	})

	t.Run("returns the first error in file order", func(t *testing.T) {
		first := "mem://bucket/deletes/eq-1.parquet"
		fs, tasks := newFixture(t, first, "mem://bucket/deletes/eq-3.parquet")
		fs.slowPath = first
		loader, err := newLazyEqualityDeleteLoader(fs, tableSchema, nil, nil, tasks)
		require.NoError(t, err)

		_, err = loader.load(t.Context(), tasks[0])
		require.ErrorContains(t, err, first)
		assert.NotErrorIs(t, err, context.Canceled)
	})
}
