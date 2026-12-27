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

package internal_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	_ "github.com/artie-labs/iceberg-go/io/gocloud/s3"
	"github.com/artie-labs/iceberg-go/table/internal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const sizedOpenLocation = "s3://bucket/data.parquet"

type fakeS3Stats struct {
	fullGets, rangeGets, bytesSent atomic.Int64
}

type countingWriter struct {
	http.ResponseWriter
	n *atomic.Int64
}

func (w countingWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	w.n.Add(int64(n))

	return n, err
}

// newFakeS3 serves data at sizedOpenLocation over plain S3 GETs, with Range
// support, waiting latency before each response.
func newFakeS3(tb testing.TB, data []byte, latency time.Duration) (iceio.IO, *fakeS3Stats) {
	tb.Helper()
	stats := &fakeS3Stats{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(latency)
		if r.Header.Get("Range") == "" {
			stats.fullGets.Add(1)
		} else {
			stats.rangeGets.Add(1)
		}
		http.ServeContent(countingWriter{w, &stats.bytesSent}, r, "", time.Time{}, bytes.NewReader(data))
	}))
	tb.Cleanup(srv.Close)

	fs, err := iceio.LoadFS(context.Background(), map[string]string{
		iceio.S3EndpointURL:     srv.URL,
		iceio.S3Region:          "us-east-1",
		iceio.S3AccessKeyID:     "key",
		iceio.S3SecretAccessKey: "secret",
	}, sizedOpenLocation)
	require.NoError(tb, err)

	return fs, stats
}

func int64Parquet(tb testing.TB, rows int) []byte {
	tb.Helper()
	schema := arrow.NewSchema([]arrow.Field{{
		Name: "id", Type: arrow.PrimitiveTypes.Int64,
		Metadata: arrow.MetadataFrom(map[string]string{"PARQUET:field_id": "1"}),
	}}, nil)
	bldr := array.NewInt64Builder(memory.DefaultAllocator)
	defer bldr.Release()
	for i := range rows {
		bldr.Append(int64(i))
	}
	col := bldr.NewArray()
	defer col.Release()
	rec := array.NewRecordBatch(schema, []arrow.Array{col}, int64(rows))
	defer rec.Release()

	var buf bytes.Buffer
	w, err := pqarrow.NewFileWriter(schema, &buf,
		parquet.NewWriterProperties(parquet.WithDictionaryDefault(false)), pqarrow.DefaultWriterProps())
	require.NoError(tb, err)
	require.NoError(tb, w.Write(rec))
	require.NoError(tb, w.Close())

	return buf.Bytes()
}

func sizedOpenSource(tb testing.TB, fs iceio.IO, size int64) internal.FileSource {
	tb.Helper()
	builder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
		sizedOpenLocation, iceberg.ParquetFile, nil, nil, nil, 1, size)
	require.NoError(tb, err)
	src, err := internal.GetFile(context.Background(), fs, builder.Build(), false)
	require.NoError(tb, err)

	return src
}

// boundedIO never reads past the size given to OpenSized.
type boundedIO struct{ *iceio.MemFS }

type boundedFile struct {
	iceio.File
	*io.SectionReader
}

func (f boundedFile) Read(p []byte) (int, error)              { return f.SectionReader.Read(p) }
func (f boundedFile) ReadAt(p []byte, off int64) (int, error) { return f.SectionReader.ReadAt(p, off) }

func (f boundedFile) Seek(off int64, whence int) (int64, error) {
	return f.SectionReader.Seek(off, whence)
}

func (b boundedIO) OpenSized(ctx context.Context, name string, size int64) (iceio.File, error) {
	f, err := b.Open(ctx, name)
	if err != nil {
		return nil, err
	}

	return boundedFile{f, io.NewSectionReader(f, 0, size)}, nil
}

func TestParquetGetReaderSizedOpen(t *testing.T) {
	data := int64Parquet(t, 1000)
	size := int64(len(data))

	for _, tc := range []struct {
		name      string
		size      int64
		fullGets  int64
		rangeGets int64
	}{
		// One tail read serves the footer and the column chunk. After a wrong
		// size, every read opens the file by the store's size.
		{name: "exact size", size: size, rangeGets: 2},
		{name: "stale larger size falls back", size: size + 100, fullGets: 2, rangeGets: 4},
		{name: "stale smaller size falls back", size: size - 100, fullGets: 2, rangeGets: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, stats := newFakeS3(t, data, 0)
			src := sizedOpenSource(t, fs, tc.size)
			// The second read takes the cached footer and parses nothing.
			ctx := internal.WithParquetMetadataCache(context.Background())
			for range 2 {
				rdr, err := src.GetReader(ctx)
				require.NoError(t, err)
				tbl, err := rdr.ReadTable(ctx)
				require.NoError(t, err)
				assert.EqualValues(t, 1000, tbl.NumRows())
				tbl.Release()
				require.NoError(t, rdr.Close())
			}
			assert.Equal(t, tc.fullGets, stats.fullGets.Load())
			assert.Equal(t, tc.rangeGets, stats.rangeGets.Load())
		})
	}

	t.Run("cached footer of a file with a wrong size", func(t *testing.T) {
		fs := boundedIO{iceio.NewMemFS()}
		require.NoError(t, fs.WriteFile(t.Context(), sizedOpenLocation, data))
		src := sizedOpenSource(t, fs, 3000)
		ctx := internal.WithParquetMetadataCache(t.Context())
		for range 2 {
			rdr, err := src.GetReader(ctx)
			require.NoError(t, err)
			tbl, err := rdr.ReadTable(ctx)
			require.NoError(t, err)
			assert.EqualValues(t, 1000, tbl.NumRows())
			tbl.Release()
			require.NoError(t, rdr.Close())
		}
	})

	t.Run("large file cold open", func(t *testing.T) {
		data := int64Parquet(t, 100_000)
		require.Greater(t, len(data), 512<<10)
		fs, stats := newFakeS3(t, data, 0)
		src := sizedOpenSource(t, fs, int64(len(data)))
		rdr, err := src.GetReader(context.Background())
		require.NoError(t, err)
		require.NoError(t, rdr.Close())
		assert.Zero(t, stats.fullGets.Load())
		assert.Equal(t, int64(1), stats.rangeGets.Load())
	})
}

func BenchmarkParquetGetReaderS3(b *testing.B) {
	for _, tc := range []struct {
		name string
		rows int
	}{
		{name: "size=small", rows: 1000},
		{name: "size=large", rows: 1 << 20},
	} {
		b.Run(tc.name, func(b *testing.B) {
			data := int64Parquet(b, tc.rows)
			fs, stats := newFakeS3(b, data, 5*time.Millisecond)
			src := sizedOpenSource(b, fs, int64(len(data)))
			ctx := context.Background()

			for b.Loop() {
				rdr, err := src.GetReader(ctx)
				if err != nil {
					b.Fatal(err)
				}
				if err := rdr.Close(); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(stats.fullGets.Load()+stats.rangeGets.Load())/float64(b.N), "gets/op")
			b.ReportMetric(float64(stats.bytesSent.Load())/float64(b.N), "sent-B/op")
		})
	}
}
