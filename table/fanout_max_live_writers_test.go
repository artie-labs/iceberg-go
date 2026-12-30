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
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/config"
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

// interleaved is the result of writeInterleaved: data files written, rows
// per partition and the peak of parquet files open at once.
type interleaved struct {
	files, peak int
	rows        map[string]int64
}

// writeInterleaved writes batches records that each hold two rows for every
// one of partitions partitions, in round-robin order, under location.
func writeInterleaved(ctx context.Context, location string, partitions, batches int, props iceberg.Properties, opts ...WriteRecordOption) (interleaved, error) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String},
	)
	spec := partitionedSpec()
	meta, err := NewMetadata(schema, &spec, UnsortedSortOrder, location, props)
	if err != nil {
		return interleaved{}, err
	}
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

	res := interleaved{rows: map[string]int64{}}
	for df, err := range WriteRecords(ctx, tbl, arrowSchema, records, opts...) {
		if err != nil {
			return interleaved{}, err
		}
		res.rows[fmt.Sprint(df.Partition())] += df.Count()
		res.files++
	}
	fs.mu.Lock()
	defer fs.mu.Unlock()
	res.peak = fs.peak

	return res, nil
}

func requireInterleavedRows(t *testing.T, res interleaved, partitions, batches int) {
	t.Helper()
	require.Len(t, res.rows, partitions)
	for part, n := range res.rows {
		require.Equal(t, int64(batches*2), n, part)
	}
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
			res, err := writeInterleaved(t.Context(), t.TempDir(), tc.partitions, batches, tc.props, opts...)
			require.NoError(t, err)
			requireInterleavedRows(t, res, tc.partitions, batches)
			files, peak := res.files, res.peak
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
		location := t.TempDir()
		type result struct {
			res interleaved
			err error
		}
		done := make(chan result, 1)
		go func() {
			res, err := writeInterleaved(ctx, location, 64, 4, nil, WithMaxLiveWriters(1), WithMaxWriteWorkers(8))
			done <- result{res, err}
		}()
		select {
		case r := <-done:
			require.NoError(t, r.err)
			requireInterleavedRows(t, r.res, 64, 4)
			require.LessOrEqual(t, r.res.peak, 8)
		case <-ctx.Done():
			t.Fatal("write with a cap of one and eight workers did not finish")
		}
	})
}

// readParquetRows counts every row of the parquet file at path, keyed by the
// values of all its columns.
func readParquetRows(t *testing.T, path string, seen map[string]int) {
	t.Helper()
	rdr, err := file.OpenParquetFile(path, false)
	require.NoError(t, err)
	defer rdr.Close()
	arrowRdr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	require.NoError(t, err)
	tbl, err := arrowRdr.ReadTable(t.Context())
	require.NoError(t, err)
	defer tbl.Release()
	rec := array.NewTableReader(tbl, -1)
	defer rec.Release()
	for rec.Next() {
		batch := rec.RecordBatch()
		for i := range int(batch.NumRows()) {
			var key strings.Builder
			for _, col := range batch.Columns() {
				key.WriteString(col.ValueStr(i) + "/")
			}
			seen[key.String()]++
		}
	}
	require.NoError(t, rec.Err())
}

func TestFanoutMaxLiveWritersDeletes(t *testing.T) {
	const capN, passes, rowsPerBatch = 4, 4, 8
	capProps := iceberg.Properties{PropertyFormatVersion: "2", WriteFanoutMaxLiveWritersKey: strconv.Itoa(capN)}

	t.Run("position deletes", func(t *testing.T) {
		const partitions = 32
		schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true})
		spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
			FieldID: 1000, SourceIDs: []int{1}, Name: "id", Transform: iceberg.IdentityTransform{},
		})
		location := t.TempDir()
		meta, err := NewMetadata(schema, &spec, UnsortedSortOrder, location, capProps)
		require.NoError(t, err)
		mb, err := MetadataBuilderFromBase(meta, "")
		require.NoError(t, err)

		// Each pass revisits every partition, so a cap below partitions
		// evicts writers between passes.
		contexts := map[string]partitionContext{}
		var batches []arrow.RecordBatch
		pathBldr := array.NewStringBuilder(memory.DefaultAllocator)
		posBldr := array.NewInt64Builder(memory.DefaultAllocator)
		for pass := range passes {
			for part := range partitions {
				path := fmt.Sprintf("%s/data/id=%02d/f.parquet", location, part)
				contexts[path] = partitionContext{partitionData: map[int]any{1000: int32(part)}, specID: 0}
				for row := range rowsPerBatch {
					pathBldr.Append(path)
					posBldr.Append(int64(pass*rowsPerBatch + row))
				}
				batches = append(batches, array.NewRecordBatch(PositionalDeleteArrowSchema,
					[]arrow.Array{pathBldr.NewArray(), posBldr.NewArray()}, rowsPerBatch))
			}
		}
		itr := func(yield func(arrow.RecordBatch, error) bool) {
			for _, batch := range batches {
				if !yield(batch, nil) {
					return
				}
			}
		}

		fs := &liveCountingFS{}
		seen := map[string]int{}
		files := 0
		for df, err := range positionDeleteRecordsToDataFiles(t.Context(), location, mb, contexts,
			recordWritingArgs{sc: PositionalDeleteArrowSchema, itr: itr, fs: fs}) {
			require.NoError(t, err)
			readParquetRows(t, df.FilePath(), seen)
			files++
		}
		require.Len(t, seen, partitions*passes*rowsPerBatch)
		for key, n := range seen {
			require.Equal(t, 1, n, key)
		}
		require.Greater(t, files, partitions)
		require.LessOrEqual(t, fs.peak, capN)
	})

	t.Run("equality deletes", func(t *testing.T) {
		bound := max(capN, config.EnvConfig.MaxWorkers)
		partitions := 4 * bound
		schema := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
			iceberg.NestedField{ID: 2, Name: "part", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		)
		spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
			FieldID: 1000, SourceIDs: []int{2}, Name: "part", Transform: iceberg.IdentityTransform{},
		})
		location := t.TempDir()
		meta, err := NewMetadata(schema, &spec, UnsortedSortOrder, location, capProps)
		require.NoError(t, err)
		fs := &liveCountingFS{}
		tbl := New(Identifier{"test", "live_eq_deletes"}, meta, filepath.Join(location, "metadata", "v1.metadata.json"),
			func(context.Context) (iceio.IO, error) { return fs, nil }, &sequentialCatalog{metadata: meta})
		arrowSchema := arrow.NewSchema([]arrow.Field{
			{Name: "id", Type: arrow.PrimitiveTypes.Int64, Metadata: writerFieldIDMeta("1")},
			{Name: "part", Type: arrow.PrimitiveTypes.Int32, Metadata: writerFieldIDMeta("2")},
		}, nil)
		records := func(yield func(arrow.RecordBatch, error) bool) {
			for pass := range passes {
				// Start each pass at another partition. Workers visit partitions in
				// row order, so passes that run in step would share every writer
				// and never evict one.
				start := pass * partitions / passes
				bldr := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
				for i := range partitions * rowsPerBatch {
					bldr.Field(0).(*array.Int64Builder).Append(int64(pass*partitions*rowsPerBatch + i))
					bldr.Field(1).(*array.Int32Builder).Append(int32((start + i) % partitions))
				}
				rec := bldr.NewRecordBatch()
				bldr.Release()
				if !yield(rec, nil) {
					return
				}
			}
		}

		files, err := tbl.NewTransaction().WriteEqualityDeletes(t.Context(), []int{1}, records)
		require.NoError(t, err)
		seen := map[string]int{}
		for _, df := range files {
			readParquetRows(t, df.FilePath(), seen)
		}
		require.Len(t, seen, passes*partitions*rowsPerBatch)
		for key, n := range seen {
			require.Equal(t, 1, n, key)
		}
		require.Greater(t, len(files), partitions)
		require.LessOrEqual(t, fs.peak, bound)
	})
}
