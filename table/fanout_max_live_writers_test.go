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

func TestFanoutMaxLiveWriters(t *testing.T) {
	const batches = 4
	for _, tc := range []struct {
		name       string
		partitions int
		opts       []WriteRecordOption
		maxPeak    int // 0: not checked
		wantFiles  int // 0: not checked
	}{
		{name: "default cap", partitions: 256, maxPeak: WriteFanoutMaxLiveWritersDefault},
		{name: "under the cap", partitions: 32, maxPeak: 32, wantFiles: 32},
		{name: "no cap", partitions: 256, opts: []WriteRecordOption{WithMaxLiveWriters(0)}, wantFiles: 256},
		{
			name: "cap below workers", partitions: 64,
			opts:    []WriteRecordOption{WithMaxLiveWriters(2), WithMaxWriteWorkers(4)},
			maxPeak: 4,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			location := t.TempDir()
			schema := iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
				iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String},
			)
			spec := partitionedSpec()
			meta, err := NewMetadata(schema, &spec, UnsortedSortOrder, location, nil)
			require.NoError(t, err)
			fs := &liveCountingFS{}
			tbl := New(Identifier{"test", "live_writers"}, meta, filepath.Join(location, "metadata", "v1.metadata.json"),
				func(context.Context) (iceio.IO, error) { return fs, nil }, &sequentialCatalog{metadata: meta})
			arrowSchema := arrow.NewSchema([]arrow.Field{
				{Name: "id", Type: arrow.PrimitiveTypes.Int64, Metadata: writerFieldIDMeta("1")},
				{Name: "data", Type: arrow.BinaryTypes.String, Nullable: true, Metadata: writerFieldIDMeta("2")},
			}, nil)

			// Every batch holds two rows for each partition, interleaved.
			records := func(yield func(arrow.RecordBatch, error) bool) {
				for range batches {
					bldr := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
					for i := range 2 * tc.partitions {
						bldr.Field(0).(*array.Int64Builder).Append(int64(i % tc.partitions))
						bldr.Field(1).(*array.StringBuilder).Append("row")
					}
					rec := bldr.NewRecordBatch()
					bldr.Release()
					if !yield(rec, nil) {
						return
					}
				}
			}

			opts := append([]WriteRecordOption{WithMaxWriteWorkers(2)}, tc.opts...)
			rows := map[string]int64{}
			var files int
			for df, err := range WriteRecords(t.Context(), tbl, arrowSchema, records, opts...) {
				require.NoError(t, err)
				rows[fmt.Sprint(df.Partition())] += df.Count()
				files++
			}
			require.Len(t, rows, tc.partitions)
			for part, n := range rows {
				require.Equal(t, int64(batches*2), n, part)
			}
			if tc.wantFiles > 0 {
				require.Equal(t, tc.wantFiles, files)
			}
			if tc.maxPeak > 0 {
				require.LessOrEqual(t, fs.peak, tc.maxPeak)
			}
		})
	}
}
