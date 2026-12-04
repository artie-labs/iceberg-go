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
	"fmt"
	"io/fs"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/stretchr/testify/require"
)

// remoteIO serves MemFS files as an object store would: each ReadAt waits
// for latency and the files do not report as regular files.
type remoteIO struct {
	*iceio.MemFS
	latency time.Duration
	reads   atomic.Int64
	bytes   atomic.Int64
}

type remoteFile struct {
	iceio.File
	io *remoteIO
}

type remoteFileInfo struct{ fs.FileInfo }

func (remoteFileInfo) Mode() fs.FileMode { return fs.ModeIrregular }

func (r *remoteIO) Open(ctx context.Context, name string) (iceio.File, error) {
	f, err := r.MemFS.Open(ctx, name)
	if err != nil {
		return nil, err
	}

	return remoteFile{File: f, io: r}, nil
}

func (f remoteFile) ReadAt(p []byte, off int64) (int, error) {
	f.io.reads.Add(1)
	f.io.bytes.Add(int64(len(p)))
	time.Sleep(f.io.latency)

	return f.File.ReadAt(p, off)
}

func (f remoteFile) Stat() (fs.FileInfo, error) {
	info, err := f.File.Stat()

	return remoteFileInfo{info}, err
}

// coalesceScanFixture writes one file of columns struct columns, each with a
// string and an int64 leaf, to a remoteIO.
func coalesceScanFixture(tb testing.TB, columns, rowGroups, rowsPerGroup int, latency time.Duration) (Metadata, *remoteIO, []FileScanTask) {
	tb.Helper()
	metadata, err := NewMetadata(benchmarkScanSchema(columns), iceberg.UnpartitionedSpec,
		UnsortedSortOrder, "mem://bench/table", nil)
	require.NoError(tb, err)
	arrowSchema, err := SchemaToArrowSchemaWithOptions(metadata.CurrentSchema(), ArrowSchemaOptions{IncludeFieldIDs: true})
	require.NoError(tb, err)
	record := mustLoadRecordBatchFromJSON(arrowSchema, benchmarkScanJSON(rowGroups*rowsPerGroup, columns))
	defer record.Release()
	tbl := array.NewTableFromRecords(arrowSchema, []arrow.RecordBatch{record})
	defer tbl.Release()

	var buf bytes.Buffer
	require.NoError(tb, pqarrow.WriteTable(tbl, &buf, int64(rowsPerGroup),
		parquet.NewWriterProperties(parquet.WithMaxRowGroupLength(int64(rowsPerGroup))),
		pqarrow.DefaultWriterProps()))
	const path = "mem://bench/table/data.parquet"
	rio := &remoteIO{MemFS: iceio.NewMemFS(), latency: latency}
	require.NoError(tb, rio.WriteFile(tb.Context(), path, buf.Bytes()))
	df, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
		path, iceberg.ParquetFile, nil, nil, nil, record.NumRows(), int64(buf.Len()))
	require.NoError(tb, err)

	return metadata, rio, []FileScanTask{{File: df.Build()}}
}

func scanCoalesced(tb testing.TB, metadata Metadata, rio *remoteIO, tasks []FileScanTask, projected *iceberg.Schema, coalesce bool) arrow.Table {
	tb.Helper()
	scan := &arrowScan{
		metadata:        metadata,
		fs:              rio,
		projectedSchema: projected,
		boundRowFilter:  iceberg.AlwaysTrue{},
		rowLimit:        -1,
		concurrency:     1,
		options:         iceberg.Properties{ParquetCoalesceReadsKey: strconv.FormatBool(coalesce)},
	}
	sc, records, err := scan.GetRecords(tb.Context(), tasks)
	require.NoError(tb, err)
	var batches []arrow.RecordBatch
	for rec, err := range records {
		require.NoError(tb, err)
		batches = append(batches, rec)
	}
	defer func() {
		for _, rec := range batches {
			rec.Release()
		}
	}()

	return array.NewTableFromRecords(sc, batches)
}

func TestArrowScanCoalescedReads(t *testing.T) {
	// The size of the tail the reader fetches for the footer. A larger file
	// has chunks served from inside the tail and one that crosses its start.
	const tailReadSize = 512 << 10
	for _, file := range []struct {
		name                    string
		rowGroups, rowsPerGroup int
		large                   bool
	}{
		{name: "small file", rowGroups: 3, rowsPerGroup: 100},
		{name: "file larger than the tail read", rowGroups: 8, rowsPerGroup: 4096, large: true},
	} {
		t.Run(file.name, func(t *testing.T) {
			metadata, rio, tasks := coalesceScanFixture(t, 6, file.rowGroups, file.rowsPerGroup, 0)
			require.Equal(t, file.large, tasks[0].File.FileSizeBytes() > tailReadSize)
			projection, err := metadata.CurrentSchema().Select(true, "field_1", "field_4.count")
			require.NoError(t, err)

			for _, tc := range []struct {
				name      string
				projected *iceberg.Schema
			}{
				{name: "all columns", projected: metadata.CurrentSchema()},
				{name: "projection", projected: projection},
			} {
				t.Run(tc.name, func(t *testing.T) {
					rio.reads.Store(0)
					want := scanCoalesced(t, metadata, rio, tasks, tc.projected, false)
					defer want.Release()
					directReads := rio.reads.Swap(0)

					got := scanCoalesced(t, metadata, rio, tasks, tc.projected, true)
					defer got.Release()
					coalescedReads := rio.reads.Load()

					require.Equal(t, int64(file.rowGroups*file.rowsPerGroup), got.NumRows())
					require.True(t, array.TableEqual(want, got), "coalesced scan returned different rows")
					require.Less(t, coalescedReads, directReads)
				})
			}
		})
	}
}

func BenchmarkArrowScanCoalescedReads(b *testing.B) {
	const (
		columns      = 16
		rowGroups    = 4
		rowsPerGroup = 4096
	)
	metadata, rio, tasks := coalesceScanFixture(b, columns, rowGroups, rowsPerGroup, 5*time.Millisecond)
	projection, err := metadata.CurrentSchema().Select(true, "field_0", "field_5", "field_10.count")
	if err != nil {
		b.Fatal(err)
	}

	for _, proj := range []struct {
		name   string
		schema *iceberg.Schema
	}{
		{name: "all", schema: metadata.CurrentSchema()},
		{name: "sparse", schema: projection},
	} {
		for _, coalesce := range []bool{false, true} {
			b.Run(fmt.Sprintf("columns=%s/coalesce=%t", proj.name, coalesce), func(b *testing.B) {
				rio.reads.Store(0)
				for b.Loop() {
					scanCoalesced(b, metadata, rio, tasks, proj.schema, coalesce).Release()
				}
				b.ReportMetric(float64(rio.reads.Load())/float64(b.N), "reads/op")
			})
		}
	}
}
