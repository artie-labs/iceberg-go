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
	stdio "io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/artie-labs/iceberg-go/io"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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

func writeToFakeS3(tb testing.TB, fake *fakeMultipartS3, props map[string]string, data []byte) {
	tb.Helper()
	srv := httptest.NewServer(fake)
	defer srv.Close()
	all := map[string]string{
		io.S3EndpointURL:     srv.URL,
		io.S3Region:          "us-east-1",
		io.S3AccessKeyID:     "key",
		io.S3SecretAccessKey: "secret",
	}
	for k, v := range props {
		all[k] = v
	}
	fsys, err := io.LoadFS(tb.Context(), all, "s3://bucket/data")
	require.NoError(tb, err)
	w, err := fsys.(io.WriteFileIO).Create(tb.Context(), "s3://bucket/data/file.parquet")
	require.NoError(tb, err)
	_, err = w.Write(data)
	require.NoError(tb, err)
	require.NoError(tb, w.Close())
}

func TestS3WriterOptions(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		opts, err := s3WriterOptions(nil)
		require.NoError(t, err)
		assert.Equal(t, defaultS3MultipartPartSize, opts.BufferSize)
		assert.Equal(t, defaultS3MultipartConcurrency, opts.MaxConcurrency)
	})

	for name, props := range map[string]map[string]string{
		"part size below 5 MiB":  {io.S3MultipartPartSize: "1048576"},
		"part size not a number": {io.S3MultipartPartSize: "big"},
		"zero threads":           {io.S3MultipartNumThreads: "0"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := s3WriterOptions(props)
			assert.Error(t, err)
		})
	}

	t.Run("properties reach the multipart upload", func(t *testing.T) {
		fake := &fakeMultipartS3{latency: 50 * time.Millisecond, bytesPerSec: 1 << 30}
		props := map[string]string{io.S3MultipartPartSize: strconv.Itoa(5 << 20), io.S3MultipartNumThreads: "3"}
		writeToFakeS3(t, fake, props, bytes.Repeat([]byte{1}, 40<<20))

		require.Len(t, fake.partSizes, 8)
		for _, n := range fake.partSizes {
			assert.EqualValues(t, 5<<20, n)
		}
		assert.Equal(t, 3, fake.maxInFlight)
	})
}

// BenchmarkS3MultipartUpload writes one 128 MiB file to a fake S3 with 20ms
// request latency and 100 MiB/s per connection.
func BenchmarkS3MultipartUpload(b *testing.B) {
	data := bytes.Repeat([]byte{1}, 128<<20)
	for _, bc := range []struct {
		name  string
		props map[string]string
	}{
		{"part=8MiB/threads=5", map[string]string{io.S3MultipartPartSize: strconv.Itoa(8 << 20), io.S3MultipartNumThreads: "5"}},
		{"default", nil},
		{"part=16MiB/threads=8", map[string]string{io.S3MultipartPartSize: strconv.Itoa(16 << 20), io.S3MultipartNumThreads: "8"}},
	} {
		b.Run(bc.name, func(b *testing.B) {
			b.SetBytes(int64(len(data)))
			for b.Loop() {
				writeToFakeS3(b, &fakeMultipartS3{latency: 20 * time.Millisecond, bytesPerSec: 100 << 20}, bc.props, data)
			}
		})
	}
}
