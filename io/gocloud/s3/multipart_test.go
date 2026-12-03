// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package s3

import (
	"bytes"
	"fmt"
	stdio "io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/artie-labs/iceberg-go/internal/schemes"
	"github.com/artie-labs/iceberg-go/io"
	"github.com/artie-labs/iceberg-go/io/gocloud/blobfs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gocloud.dev/blob"
)

// fakeMultipartS3 accepts uploads and records each part's size and the most
// parts in flight at once. Each request waits latency plus its size divided
// by bytesPerSec, like one connection to S3.
type fakeMultipartS3 struct {
	latency     time.Duration
	bytesPerSec int64

	mu          sync.Mutex
	inFlight    int
	maxInFlight int
	partSizes   []int64
}

func (f *fakeMultipartS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	switch {
	case r.Method == http.MethodPost && q.Has("uploads"):
		_, _ = w.Write([]byte(`<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>key</Key><UploadId>upload</UploadId></InitiateMultipartUploadResult>`))
	case r.Method == http.MethodPost:
		_, _ = stdio.Copy(stdio.Discard, r.Body)
		_, _ = w.Write([]byte(`<CompleteMultipartUploadResult><Bucket>bucket</Bucket><Key>key</Key><ETag>"done"</ETag></CompleteMultipartUploadResult>`))
	case r.Method == http.MethodPut:
		isPart := q.Has("partNumber")
		f.mu.Lock()
		if isPart {
			f.inFlight++
			f.maxInFlight = max(f.maxInFlight, f.inFlight)
		}
		f.mu.Unlock()
		n, _ := stdio.Copy(stdio.Discard, r.Body)
		if decoded, err := strconv.ParseInt(r.Header.Get("X-Amz-Decoded-Content-Length"), 10, 64); err == nil {
			n = decoded
		}
		time.Sleep(f.latency + time.Duration(n*int64(time.Second)/f.bytesPerSec))
		f.mu.Lock()
		if isPart {
			f.inFlight--
			f.partSizes = append(f.partSizes, n)
		}
		f.mu.Unlock()
		w.Header().Set("ETag", `"part"`)
	case r.Method == http.MethodDelete:
		w.WriteHeader(http.StatusNoContent)
	}
}

func fakeS3Props(url string) map[string]string {
	return map[string]string{
		io.S3EndpointURL:     url,
		io.S3Region:          "us-east-1",
		io.S3AccessKeyID:     "key",
		io.S3SecretAccessKey: "secret",
	}
}

func writeFile(tb testing.TB, fsys io.IO, data []byte) {
	tb.Helper()
	w, err := fsys.(io.WriteFileIO).Create(tb.Context(), "s3://bucket/data/file.parquet")
	require.NoError(tb, err)
	_, err = w.Write(data)
	require.NoError(tb, err)
	require.NoError(tb, w.Close())
}

func writeToFakeS3(tb testing.TB, fake *fakeMultipartS3, opts *blob.WriterOptions, data []byte) {
	tb.Helper()
	srv := httptest.NewServer(fake)
	defer srv.Close()
	parsed, err := url.Parse("s3://bucket/data")
	require.NoError(tb, err)
	bucket, err := createS3Bucket(tb.Context(), parsed, fakeS3Props(srv.URL))
	require.NoError(tb, err)
	writeFile(tb, blobfs.NewWithWriterOptions(tb.Context(), bucket, blobfs.DefaultObjectLocationExtractor(parsed.Host, schemes.S3...), opts), data)
}

func TestS3WriterOptions(t *testing.T) {
	t.Run("writer options reach the multipart upload", func(t *testing.T) {
		fake := &fakeMultipartS3{latency: 500 * time.Millisecond, bytesPerSec: 1 << 30}
		writeToFakeS3(t, fake, &blob.WriterOptions{BufferSize: 5 << 20, MaxConcurrency: 3}, bytes.Repeat([]byte{1}, 40<<20))

		require.Len(t, fake.partSizes, 8)
		for _, n := range fake.partSizes {
			assert.EqualValues(t, 5<<20, n)
		}
		assert.Equal(t, 3, fake.maxInFlight)
	})

	t.Run("LoadFS sends more than 5 parts at a time", func(t *testing.T) {
		fake := &fakeMultipartS3{latency: 500 * time.Millisecond, bytesPerSec: 1 << 30}
		srv := httptest.NewServer(fake)
		defer srv.Close()
		fsys, err := io.LoadFS(t.Context(), fakeS3Props(srv.URL), "s3://bucket/data")
		require.NoError(t, err)
		writeFile(t, fsys, bytes.Repeat([]byte{1}, 64<<20))

		assert.Greater(t, fake.maxInFlight, 5)
	})
}

// BenchmarkS3MultipartUpload writes one file in a single Write to a fake S3
// with 20ms request latency, 100 MiB/s per connection and no total bandwidth
// limit. The 32 MiB file fits in one round of parts either way; the 128 MiB
// file needs fewer rounds with 8 parts at a time.
func BenchmarkS3MultipartUpload(b *testing.B) {
	for _, size := range []int{32 << 20, 128 << 20} {
		data := bytes.Repeat([]byte{1}, size)
		for _, concurrency := range []int{5, 8} {
			b.Run(fmt.Sprintf("size=%dMiB/concurrency=%d", size>>20, concurrency), func(b *testing.B) {
				b.SetBytes(int64(size))
				for b.Loop() {
					writeToFakeS3(b, &fakeMultipartS3{latency: 20 * time.Millisecond, bytesPerSec: 100 << 20}, &blob.WriterOptions{MaxConcurrency: concurrency}, data)
				}
			})
		}
	}
}
