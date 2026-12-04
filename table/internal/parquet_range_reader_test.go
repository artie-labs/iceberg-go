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

package internal

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/stretchr/testify/require"
)

type fakeRangeFile struct {
	iceio.File
	data    []byte
	reads   atomic.Int64
	bytes   atomic.Int64
	failAt  int64
	blockAt int64
	gate    chan struct{}
}

var errFakeRead = errors.New("fake read failed")

func (f *fakeRangeFile) ReadAt(p []byte, off int64) (int, error) {
	f.reads.Add(1)
	f.bytes.Add(int64(len(p)))
	if off == f.blockAt && f.gate != nil {
		<-f.gate
	}
	if off == f.failAt {
		return 0, errFakeRead
	}

	return copy(p, f.data[off:]), nil
}

func (f *fakeRangeFile) Close() error { return nil }

func newFakeRangeFile(size int) *fakeRangeFile {
	f := &fakeRangeFile{data: make([]byte, size), failAt: -1, blockAt: -1}
	for i := range f.data {
		f.data[i] = byte(i)
	}

	return f
}

// testCoalescer plans groups in order, each a list of chunk ranges.
func testCoalescer(f iceio.File, groups ...[]byteRange) (*coalescingReader, []*coalesceGroup) {
	r := &coalescingReader{File: f, sem: make(chan struct{}, coalesceConcurrency), groups: map[int64]*coalesceGroup{}}
	var planned []*coalesceGroup
	for i, ranges := range groups {
		g := &coalesceGroup{ranges: ranges}
		for _, rg := range ranges {
			g.size += rg.end - rg.start
			r.groups[rg.start] = g
		}
		if i > 0 {
			planned[i-1].next = g
		}
		planned = append(planned, g)
	}

	return r, planned
}

func readChunk(t *testing.T, r *coalescingReader, f *fakeRangeFile, rg byteRange) error {
	t.Helper()
	p := make([]byte, rg.end-rg.start)
	n, err := r.ReadAt(p, rg.start)
	if err == nil {
		require.Equal(t, len(p), n)
		require.Equal(t, f.data[rg.start:rg.end], p)
	}

	return err
}

func TestMergeRanges(t *testing.T) {
	for _, tc := range []struct {
		name   string
		ranges []byteRange
		want   []byteRange
	}{
		{name: "gap at limit", ranges: []byteRange{{0, 10}, {10 + coalesceMaxGap, 20 + coalesceMaxGap}}, want: []byteRange{{0, 20 + coalesceMaxGap}}},
		{name: "gap over limit", ranges: []byteRange{{0, 10}, {11 + coalesceMaxGap, 20 + coalesceMaxGap}}, want: []byteRange{{0, 10}, {11 + coalesceMaxGap, 20 + coalesceMaxGap}}},
		{name: "size at cap", ranges: []byteRange{{0, 10}, {10, coalesceMaxSize}}, want: []byteRange{{0, coalesceMaxSize}}},
		{name: "size over cap", ranges: []byteRange{{0, 10}, {10, coalesceMaxSize + 1}}, want: []byteRange{{0, 10}, {10, coalesceMaxSize + 1}}},
		{name: "overlap and containment", ranges: []byteRange{{0, 100}, {50, 150}, {60, 70}}, want: []byteRange{{0, 150}}},
		{name: "unsorted", ranges: []byteRange{{100, 200}, {0, 50}}, want: []byteRange{{0, 200}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got []byteRange
			parts := 0
			for _, m := range mergeRanges(tc.ranges) {
				got = append(got, m.byteRange)
				parts += len(m.parts)
			}
			require.Equal(t, tc.want, got)
			require.Equal(t, len(tc.ranges), parts)
		})
	}
}

func TestCoalescingReader(t *testing.T) {
	far := int64(coalesceMaxGap + 100)
	t.Run("group split into several requests", func(t *testing.T) {
		f := newFakeRangeFile(int(far) + 200)
		chunks := []byteRange{{0, 10}, {20, 40}, {far, far + 50}}
		r, _ := testCoalescer(f, chunks)
		for _, rg := range chunks {
			require.NoError(t, readChunk(t, r, f, rg))
		}
		require.NoError(t, r.Close())
		require.Equal(t, int64(2), f.reads.Load())
	})

	t.Run("failed request falls back to the file", func(t *testing.T) {
		f := newFakeRangeFile(int(far) + 200)
		f.failAt = far
		r, _ := testCoalescer(f, []byteRange{{0, 10}, {far, far + 50}})
		require.NoError(t, readChunk(t, r, f, byteRange{0, 10}))
		require.ErrorIs(t, readChunk(t, r, f, byteRange{far, far + 50}), errFakeRead)
		require.Equal(t, int64(3), f.reads.Load())
	})

	t.Run("read larger than the chunk falls back to the file", func(t *testing.T) {
		f := newFakeRangeFile(100)
		r, _ := testCoalescer(f, []byteRange{{0, 10}})
		require.NoError(t, readChunk(t, r, f, byteRange{0, 30}))
		require.Equal(t, int64(2), f.reads.Load())
	})

	t.Run("unplanned read goes to the file", func(t *testing.T) {
		f := newFakeRangeFile(100)
		r, _ := testCoalescer(f, []byteRange{{0, 10}})
		require.NoError(t, readChunk(t, r, f, byteRange{50, 60}))
		require.Equal(t, int64(1), f.reads.Load())
	})

	t.Run("read ahead stays within budget", func(t *testing.T) {
		f := newFakeRangeFile(100)
		r, groups := testCoalescer(f, []byteRange{{0, 10}}, []byteRange{{10, 20}}, []byteRange{{20, 30}}, []byteRange{{30, 40}})
		groups[1].size = coalesceReadAheadBytes - 1
		groups[2].size = 1
		require.NoError(t, readChunk(t, r, f, byteRange{0, 10}))
		require.NoError(t, r.Close())
		require.True(t, groups[1].started.Load())
		require.True(t, groups[2].started.Load())
		require.False(t, groups[3].started.Load())
		require.Equal(t, int64(3), f.reads.Load())
	})

	t.Run("close waits for read ahead", func(t *testing.T) {
		f := newFakeRangeFile(100)
		f.blockAt, f.gate = 10, make(chan struct{})
		r, _ := testCoalescer(f, []byteRange{{0, 10}}, []byteRange{{10, 20}})
		require.NoError(t, readChunk(t, r, f, byteRange{0, 10}))
		done := make(chan error)
		go func() { done <- r.Close() }()
		select {
		case <-done:
			t.Fatal("Close returned while a read ahead was in flight")
		case <-time.After(50 * time.Millisecond):
		}
		close(f.gate)
		require.NoError(t, <-done)
	})
}

func readTail(t *testing.T, r *tailReader, f *fakeRangeFile, off, length int64) error {
	t.Helper()
	p := make([]byte, length)
	n, err := r.ReadAt(p, off)
	if err == nil {
		require.Equal(t, len(p), n)
		require.Equal(t, f.data[off:off+length], p)
	}

	return err
}

func TestTailReader(t *testing.T) {
	const large = 2 * tailFetchSize
	t.Run("footer reads take one fetch", func(t *testing.T) {
		f := newFakeRangeFile(large)
		r := &tailReader{File: f, size: large}
		require.NoError(t, readTail(t, r, f, large-8, 8))
		require.NoError(t, readTail(t, r, f, large-1000, 992))
		require.Equal(t, int64(1), f.reads.Load())
	})

	t.Run("small file served whole", func(t *testing.T) {
		f := newFakeRangeFile(1000)
		r := &tailReader{File: f, size: 1000}
		require.NoError(t, readTail(t, r, f, 0, 100))
		require.NoError(t, readTail(t, r, f, 500, 100))
		require.NoError(t, readTail(t, r, f, 992, 8))
		require.Equal(t, int64(1), f.reads.Load())
	})

	t.Run("read not ending at end of file does not fetch", func(t *testing.T) {
		f := newFakeRangeFile(large)
		r := &tailReader{File: f, size: large}
		require.NoError(t, readTail(t, r, f, large-100, 50))
		require.Equal(t, int64(1), f.reads.Load())
		require.Nil(t, r.buf.Load())
	})

	t.Run("read straddling the tail fetches only its part before the tail", func(t *testing.T) {
		f := newFakeRangeFile(large)
		r := &tailReader{File: f, size: large}
		require.NoError(t, readTail(t, r, f, large-8, 8))
		require.NoError(t, readTail(t, r, f, tailFetchSize-10, 20))
		require.Equal(t, int64(2), f.reads.Load())
		require.Equal(t, int64(tailFetchSize+10), f.bytes.Load())
	})

	t.Run("short fetch serves the bytes it got", func(t *testing.T) {
		f := newFakeRangeFile(1000)
		r := &tailReader{File: f, size: 1100}
		require.NoError(t, readTail(t, r, f, 0, 100))
		require.NoError(t, readTail(t, r, f, 900, 100))
		require.Equal(t, int64(1), f.reads.Load())
	})

	t.Run("failed fetch falls back to the file", func(t *testing.T) {
		f := newFakeRangeFile(large)
		f.failAt = large - tailFetchSize
		r := &tailReader{File: f, size: large}
		require.NoError(t, readTail(t, r, f, large-8, 8))
		require.NoError(t, readTail(t, r, f, large-8, 8))
		require.Equal(t, int64(3), f.reads.Load())
	})
}

func TestCoalesceReadsKeyValidation(t *testing.T) {
	for _, tc := range []struct {
		value string
		valid bool
	}{
		{value: "false", valid: true},
		{value: "true", valid: true},
		{value: "yes", valid: false},
	} {
		t.Run(tc.value, func(t *testing.T) {
			err := ValidateParquetReadProperties(iceberg.Properties{ParquetCoalesceReadsKey: tc.value})
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
			}
		})
	}
}
