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

package dv

import (
	"bytes"
	"context"
	"fmt"
	iofs "io/fs"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	_ "github.com/artie-labs/iceberg-go/io/gocloud/s3"
	"github.com/artie-labs/iceberg-go/puffin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const sizedOpenDVLocation = "s3://bucket/dv.puffin"

type dvFakeS3Stats struct {
	fullGets, rangeGets, bytesSent atomic.Int64
}

type dvCountingWriter struct {
	http.ResponseWriter
	n *atomic.Int64
}

func (w dvCountingWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	w.n.Add(int64(n))

	return n, err
}

// newDVFakeS3 serves data at sizedOpenDVLocation over plain S3 GETs, with Range support.
func newDVFakeS3(tb testing.TB, data []byte) (iceio.IO, *dvFakeS3Stats) {
	tb.Helper()
	stats := &dvFakeS3Stats{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if data == nil {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`<Error><Code>NoSuchKey</Code></Error>`))

			return
		}
		if r.Header.Get("Range") == "" {
			stats.fullGets.Add(1)
		} else {
			stats.rangeGets.Add(1)
		}
		http.ServeContent(dvCountingWriter{w, &stats.bytesSent}, r, "", time.Time{}, bytes.NewReader(data))
	}))
	tb.Cleanup(srv.Close)

	fs, err := iceio.LoadFS(context.Background(), map[string]string{
		iceio.S3EndpointURL:     srv.URL,
		iceio.S3Region:          "us-east-1",
		iceio.S3AccessKeyID:     "key",
		iceio.S3SecretAccessKey: "secret",
	}, sizedOpenDVLocation)
	require.NoError(tb, err)

	return fs, stats
}

type sizedDVFile struct {
	*mockDVFile
	size int64
}

func (f sizedDVFile) FileSizeBytes() int64 { return f.size }

// sizedOpenDVPuffin returns a Puffin file holding one single-position DV blob
// per position, and the manifest entries that address them.
func sizedOpenDVPuffin(tb testing.TB, positions ...uint64) ([]byte, []*mockDVFile) {
	tb.Helper()
	var buf bytes.Buffer
	writer, err := puffin.NewWriter(&buf)
	require.NoError(tb, err)

	files := make([]*mockDVFile, len(positions))
	for i, pos := range positions {
		bitmap := NewRoaringPositionBitmap()
		bitmap.Set(pos)
		data, err := SerializeDV(bitmap)
		require.NoError(tb, err)

		referencedDataFile := fmt.Sprintf("data-%03d.parquet", i)
		meta, err := writer.AddBlob(puffin.BlobMetadataInput{
			Type:           puffin.BlobTypeDeletionVector,
			SnapshotID:     -1,
			SequenceNumber: -1,
			Fields:         []int32{iceberg.RowPositionFieldID},
			Properties: map[string]string{
				dvReferencedDataFileProperty: referencedDataFile,
				dvCardinalityProperty:        "1",
			},
		}, data)
		require.NoError(tb, err)

		offset, size := meta.Offset, meta.Length
		files[i] = newDVTestFile(sizedOpenDVLocation, 1, &offset, &size)
		files[i].referencedDataFile = new(referencedDataFile)
	}
	require.NoError(tb, writer.Finish())

	return buf.Bytes(), files
}

func withFileSize(files []*mockDVFile, size int64) []iceberg.DataFile {
	out := make([]iceberg.DataFile, len(files))
	for i, f := range files {
		out[i] = sizedDVFile{mockDVFile: f, size: size}
	}

	return out
}

func TestReadDVsSizedOpen(t *testing.T) {
	positions := []uint64{3, 7}
	data, files := sizedOpenDVPuffin(t, positions...)
	size := int64(len(data))
	lastBlobEnd := *files[1].contentOffset + *files[1].contentSizeInBytes

	for _, tc := range []struct {
		name     string
		read     func(context.Context, iceio.IO, []iceberg.DataFile) ([]*RoaringPositionBitmap, error)
		size     int64
		fullGets int64
	}{
		{name: "ReadDVs exact size", read: ReadDVs, size: size},
		{name: "ReadDVsDirect exact size", read: ReadDVsDirect, size: size},
		{name: "ReadDVs stale larger size falls back", read: ReadDVs, size: size + 100, fullGets: 1},
		{name: "ReadDVs stale smaller size falls back", read: ReadDVs, size: size - 10, fullGets: 1},
		{name: "ReadDVs stale size under header magic falls back", read: ReadDVs, size: 3, fullGets: 1},
		{name: "ReadDVsDirect stale size inside last blob falls back", read: ReadDVsDirect, size: lastBlobEnd - 1, fullGets: 1},
		{name: "ReadDVsDirect stale larger size needs no fallback", read: ReadDVsDirect, size: size + 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, stats := newDVFakeS3(t, data)
			bitmaps, err := tc.read(t.Context(), fs, withFileSize(files, tc.size))
			require.NoError(t, err)
			require.Len(t, bitmaps, len(positions))
			for i, pos := range positions {
				assert.Equal(t, []uint64{pos}, slices.Collect(bitmaps[i].Positions()))
			}
			assert.Equal(t, tc.fullGets, stats.fullGets.Load())
		})
	}

	t.Run("blob past end of file with inflated size", func(t *testing.T) {
		fs, stats := newDVFakeS3(t, data)
		past := *files[1]
		past.contentOffset = new(size - 2)
		_, err := ReadDVsDirect(t.Context(), fs, withFileSize([]*mockDVFile{files[0], &past}, size+100))
		require.ErrorIs(t, err, ErrInvalidDeletionVector)
		require.ErrorContains(t, err, "extends past end of file")
		assert.Equal(t, int64(1), stats.fullGets.Load())
	})

	t.Run("missing object", func(t *testing.T) {
		fs, _ := newDVFakeS3(t, nil)
		_, err := ReadDVs(t.Context(), fs, withFileSize(files, size))
		require.ErrorIs(t, err, iofs.ErrNotExist)
		require.ErrorContains(t, err, "open DV file "+sizedOpenDVLocation)
	})

	t.Run("canceled context skips fallback", func(t *testing.T) {
		fs, stats := newDVFakeS3(t, data)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := ReadDVs(ctx, fs, withFileSize(files, size+100))
		require.Error(t, err)
		assert.Positive(t, stats.rangeGets.Load())
		assert.Equal(t, int64(0), stats.fullGets.Load())
	})
}

func BenchmarkReadDVsS3(b *testing.B) {
	data, files := sizedOpenDVPuffin(b, 3, 7)
	dvFiles := withFileSize(files, int64(len(data)))

	for _, bc := range []struct {
		name string
		read func(context.Context, iceio.IO, []iceberg.DataFile) ([]*RoaringPositionBitmap, error)
	}{
		{name: "ReadDVs", read: ReadDVs},
		{name: "ReadDVsDirect", read: ReadDVsDirect},
	} {
		b.Run(bc.name, func(b *testing.B) {
			fs, stats := newDVFakeS3(b, data)
			ctx := context.Background()
			for b.Loop() {
				if _, err := bc.read(ctx, fs, dvFiles); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(stats.fullGets.Load()+stats.rangeGets.Load())/float64(b.N), "gets/op")
			b.ReportMetric(float64(stats.bytesSent.Load())/float64(b.N), "sent-B/op")
		})
	}
}
