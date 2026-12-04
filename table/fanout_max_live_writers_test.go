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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package table

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/stretchr/testify/require"
)

var errLiveCloseFailed = errors.New("close failed")

// liveCountingFS tracks how many parquet files are open at once.
type liveCountingFS struct {
	iceio.LocalFS

	mu         sync.Mutex
	open, peak int
	created    int
	failClose  int // fail the Close of the nth created file (1-based)
}

func (f *liveCountingFS) Create(ctx context.Context, name string) (iceio.FileWriter, error) {
	w, err := f.LocalFS.Create(ctx, name)
	if err != nil || !strings.HasSuffix(name, ".parquet") {
		return w, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.created++
	f.open++
	f.peak = max(f.peak, f.open)

	return &liveCountingFile{FileWriter: w, fs: f, fail: f.created == f.failClose}, nil
}

type liveCountingFile struct {
	iceio.FileWriter

	fs   *liveCountingFS
	fail bool
	once sync.Once
}

func (c *liveCountingFile) Close() error {
	c.once.Do(func() {
		c.fs.mu.Lock()
		c.fs.open--
		c.fs.mu.Unlock()
	})
	err := c.FileWriter.Close()
	if c.fail {
		return errLiveCloseFailed
	}

	return err
}

// writeInterleaved writes batches records that each hold two rows for every
// one of partitions partitions, in round-robin order, and returns the number
// of data files written and the peak of parquet files open at once.
func writeInterleaved(ctx context.Context, t *testing.T, partitions, batches int, props iceberg.Properties, opts ...WriteRecordOption) (files, peak int) {
	location := t.TempDir()
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String},
	)
	spec := partitionedSpec()
	meta, err := NewMetadata(schema, &spec, UnsortedSortOrder, location, props)
	require.NoError(t, err)
	fs := &liveCountingFS{}
	tbl := New(Identifier{"test", "live_writers"}, meta, filepath.Join(location, "metadata", "v1.metadata.json"),
		func(context.Context) (iceio.IO, error) { return fs, nil }, &sequentialCatalog{metadata: meta})
	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Metadata: writerFieldIDMeta("1")},
		{Name: "data", Type: arrow.BinaryTypes.String, Nullable: true, Metadata: writerFieldIDMeta("2")},
	}, nil)

	records := func(yield func(arrow.RecordBatch, error) bool) {
		for range batches {
			bldr := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
			for i := range 2 * partitions {
				bldr.Field(0).(*array.Int64Builder).Append(int64(i % partitions))
				bldr.Field(1).(*array.StringBuilder).Append("row")
			}
			rec := bldr.NewRecordBatch()
			bldr.Release()
			if !yield(rec, nil) {
				return
			}
		}
	}

	rows := map[string]int64{}
	for df, err := range WriteRecords(ctx, tbl, arrowSchema, records, opts...) {
		require.NoError(t, err)
		rows[fmt.Sprint(df.Partition())] += df.Count()
		files++
	}
	require.Len(t, rows, partitions)
	for part, n := range rows {
		require.Equal(t, int64(batches*2), n, part)
	}
	fs.mu.Lock()
	defer fs.mu.Unlock()

	return files, fs.peak
}

func TestFanoutMaxLiveWriters(t *testing.T) {
	const batches = 4
	capProps := iceberg.Properties{WriteFanoutMaxLiveWritersKey: "64"}
	for _, tc := range []struct {
		name       string
		partitions int
		props      iceberg.Properties
		opts       []WriteRecordOption
		maxPeak    int  // 0: not checked
		wantFiles  int  // 0: not checked
		moreFiles  bool // more files than partitions: the cost of the cap
	}{
		{name: "off by default", partitions: 256, wantFiles: 256},
		{
			name: "unparseable property is off", partitions: 256,
			props: iceberg.Properties{WriteFanoutMaxLiveWritersKey: "many"}, wantFiles: 256,
		},
		{name: "cap from property", partitions: 256, props: capProps, maxPeak: 64, moreFiles: true},
		{name: "cap from option", partitions: 256, opts: []WriteRecordOption{WithMaxLiveWriters(64)}, maxPeak: 64, moreFiles: true},
		{name: "under the cap", partitions: 32, opts: []WriteRecordOption{WithMaxLiveWriters(64)}, maxPeak: 32, wantFiles: 32},
		{
			name: "option removes the property cap", partitions: 256,
			props: capProps, opts: []WriteRecordOption{WithMaxLiveWriters(0)}, wantFiles: 256,
		},
		{
			name: "cap below workers", partitions: 64,
			opts:    []WriteRecordOption{WithMaxLiveWriters(2), WithMaxWriteWorkers(4)},
			maxPeak: 4,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := append([]WriteRecordOption{WithMaxWriteWorkers(2)}, tc.opts...)
			files, peak := writeInterleaved(t.Context(), t, tc.partitions, batches, tc.props, opts...)
			if tc.wantFiles > 0 {
				require.Equal(t, tc.wantFiles, files)
			}
			if tc.moreFiles {
				require.Greater(t, files, tc.partitions)
			}
			if tc.maxPeak > 0 {
				require.LessOrEqual(t, peak, tc.maxPeak)
			}
		})
	}
}

func TestFanoutMaxLiveWritersWorkerFloor(t *testing.T) {
	t.Run("cap of one with eight workers completes", func(t *testing.T) {
		// Without the one-slot-per-worker floor, workers evict each other's
		// new writer before it gets a row, and the write never finishes.
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		done := make(chan int, 1)
		go func() {
			defer close(done)
			_, peak := writeInterleaved(ctx, t, 64, 4, nil, WithMaxLiveWriters(1), WithMaxWriteWorkers(8))
			done <- peak
		}()
		select {
		case peak, ok := <-done:
			require.True(t, ok, "write failed")
			require.LessOrEqual(t, peak, 8)
		case <-ctx.Done():
			t.Fatal("write with a cap of one and eight workers did not finish")
		}
	})
}
