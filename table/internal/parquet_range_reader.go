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
	"cmp"
	"context"
	"math"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/apache/arrow-go/v18/parquet/metadata"
	iceio "github.com/artie-labs/iceberg-go/io"
)

const (
	// ParquetCoalesceReadsKey turns on fetching all projected column chunks of
	// a row group at once, merging nearby ranges and reading them concurrently,
	// and fetching the following row groups ahead of the reader. It also
	// reads the footer, or all of a small file, with one request for the
	// last 512 KiB.
	// It only applies to files that are not local regular files.
	ParquetCoalesceReadsKey     = "read.parquet.coalesce-reads.enabled"
	ParquetCoalesceReadsDefault = true

	// The gap and concurrency match object_store's coalesce defaults.
	coalesceMaxGap      = 1 << 20
	coalesceConcurrency = 10
	// Merged requests stay under this size.
	coalesceMaxSize = 8 << 20
	// Row groups after the one being read are fetched ahead while their
	// planned bytes fit in this budget.
	coalesceReadAheadBytes = 32 << 20
	// Matches iceberg-rust's default metadata size hint.
	tailFetchSize = 512 << 10
)

type byteRange struct{ start, end int64 }

type indexRange struct {
	end  int64
	once sync.Once
	data []byte
}

type coalesceGroup struct {
	once    sync.Once
	started atomic.Bool
	ranges  []byteRange
	size    int64
	next    *coalesceGroup
	chunks  map[int64][]byte
}

// coalescingReader serves the column chunk reads of a planned scan from
// buffers it fetches one row group at a time. The first read of a planned
// chunk fetches every planned chunk of that row group, and starts fetching
// the following row groups in the background. Other reads, and reads whose
// fetch failed, go to the underlying file.
type coalescingReader struct {
	iceio.File

	mu       sync.Mutex
	groups   map[int64]*coalesceGroup
	indexes  map[int64]*indexRange
	sem      chan struct{}
	inflight sync.WaitGroup
}

func newCoalescingReader(ctx context.Context, f iceio.File) iceio.File {
	if !TablePropertiesFromContext(ctx).GetBool(ParquetCoalesceReadsKey, ParquetCoalesceReadsDefault) {
		return f
	}
	info, err := f.Stat()
	if err != nil || info == nil || info.Mode().IsRegular() {
		return f
	}
	if info.Size() > 0 {
		f = &tailReader{File: f, size: info.Size()}
	}

	return &coalescingReader{File: f, sem: make(chan struct{}, coalesceConcurrency)}
}

// tailReader serves reads in the last tailFetchSize bytes of a file from one
// buffered request. It fetches on the first read that ends at the end of the
// file, as the footer read does, or on any read of a file that fits in the
// buffer. A read that ends in the buffer takes only its part before the buffer
// from the file. Other reads, and reads after a failed fetch, go to the file.
type tailReader struct {
	iceio.File

	size int64
	once sync.Once
	buf  atomic.Pointer[[]byte]
}

func (r *tailReader) ReadAt(p []byte, off int64) (int, error) {
	start := r.size - min(r.size, tailFetchSize)
	end := off + int64(len(p))
	if end == r.size || r.size <= tailFetchSize {
		r.once.Do(func() {
			buf := make([]byte, r.size-start)
			// A short read keeps what it got, which a stale larger size causes.
			if got, _ := r.File.ReadAt(buf, start); got > 0 {
				buf = buf[:got]
				r.buf.Store(&buf)
			}
		})
	}
	buf := r.buf.Load()
	if buf == nil || end <= start || end > start+int64(len(*buf)) {
		return r.File.ReadAt(p, off)
	}
	if off >= start {
		return copy(p, (*buf)[off-start:]), nil
	}
	if n, err := r.File.ReadAt(p[:start-off], off); n < int(start-off) {
		return n, err
	}

	return int(start-off) + copy(p[start-off:], *buf), nil
}

// plan replaces the planned chunks with the given leaf columns of the given
// row groups. Nil cols or rowGroups means all.
func (r *coalescingReader) plan(meta *metadata.FileMetaData, cols, rowGroups []int) {
	groups := make(map[int64]*coalesceGroup)
	var prev *coalesceGroup
	for _, rg := range orAll(rowGroups, meta.NumRowGroups()) {
		rgMeta := meta.RowGroup(rg)
		g := &coalesceGroup{}
		for _, c := range orAll(cols, meta.Schema.NumColumns()) {
			col, err := rgMeta.ColumnChunk(c)
			if err != nil || col.TotalCompressedSize() <= 0 {
				continue
			}
			start := col.DataPageOffset()
			if col.HasDictionaryPage() && col.DictionaryPageOffset() > 0 && start > col.DictionaryPageOffset() {
				start = col.DictionaryPageOffset()
			}
			g.ranges = append(g.ranges, byteRange{start, start + col.TotalCompressedSize()})
			g.size += col.TotalCompressedSize()
			groups[start] = g
		}
		if len(g.ranges) == 0 {
			continue
		}
		if prev != nil {
			prev.next = g
		}
		prev = g
	}

	r.mu.Lock()
	r.groups = groups
	r.mu.Unlock()
}

func orAll(idx []int, n int) []int {
	if idx != nil {
		return idx
	}
	idx = make([]int, n)
	for i := range idx {
		idx[i] = i
	}

	return idx
}

func (r *coalescingReader) ReadAt(p []byte, off int64) (int, error) {
	if r.readIndex(p, off) {
		return len(p), nil
	}
	r.mu.Lock()
	g := r.groups[off]
	r.mu.Unlock()
	if g == nil {
		return r.File.ReadAt(p, off)
	}

	var ahead int64
	for n := g.next; n != nil && ahead+n.size <= coalesceReadAheadBytes; n = n.next {
		ahead += n.size
		if n.started.CompareAndSwap(false, true) {
			r.inflight.Go(func() { r.load(n) })
		}
	}
	r.load(g)

	r.mu.Lock()
	data, ok := g.chunks[off]
	delete(g.chunks, off)
	if r.groups[off] == g {
		delete(r.groups, off)
	}
	r.mu.Unlock()
	if !ok || len(data) < len(p) {
		return r.File.ReadAt(p, off)
	}

	return copy(p, data), nil
}

func (r *coalescingReader) Close() error {
	r.inflight.Wait()

	return r.File.Close()
}

func (r *coalescingReader) load(g *coalesceGroup) {
	g.once.Do(func() { r.fetch(g) })
}

// fetch buffers the planned chunks of g. A failed request leaves its chunks
// out, so their reads go to the file and report its error.
func (r *coalescingReader) fetch(g *coalesceGroup) {
	chunks := make(map[int64][]byte, len(g.ranges))
	var wg sync.WaitGroup
	for _, m := range mergeRanges(g.ranges) {
		wg.Go(func() {
			r.sem <- struct{}{}
			defer func() { <-r.sem }()
			buf := make([]byte, m.end-m.start)
			if n, _ := r.File.ReadAt(buf, m.start); n < len(buf) {
				return
			}
			r.mu.Lock()
			defer r.mu.Unlock()
			for _, part := range m.parts {
				chunks[part.start] = buf[part.start-m.start : part.end-m.start]
			}
		})
	}
	wg.Wait()
	g.chunks = chunks
}

type mergedRange struct {
	byteRange
	parts []byteRange
}

// mergeRanges sorts ranges and merges those at most coalesceMaxGap apart,
// as long as the merged range stays within coalesceMaxSize.
func mergeRanges(ranges []byteRange) []mergedRange {
	sorted := slices.Clone(ranges)
	slices.SortFunc(sorted, func(a, b byteRange) int { return cmp.Compare(a.start, b.start) })

	var merged []mergedRange
	for _, rg := range sorted {
		if n := len(merged); n > 0 {
			last := &merged[n-1]
			end := max(last.end, rg.end)
			if rg.start-last.end <= coalesceMaxGap && end-last.start <= coalesceMaxSize {
				last.end = end
				last.parts = append(last.parts, rg)

				continue
			}
		}
		merged = append(merged, mergedRange{rg, []byteRange{rg}})
	}

	return merged
}

// planOffsetIndex plans the offset index range of each given row group, as
// arrow reads it: over all columns. Each range is fetched once and kept, since
// every column reads it again at each seek.
func (r *coalescingReader) planOffsetIndex(meta *metadata.FileMetaData, rowGroups []int) {
	indexes := make(map[int64]*indexRange)
	for _, rg := range orAll(rowGroups, meta.NumRowGroups()) {
		rgMeta := meta.RowGroup(rg)
		start, end := int64(math.MaxInt64), int64(-1)
		for c := range rgMeta.NumColumns() {
			if loc, ok := rgMeta.OffsetIndexLocation(c); ok {
				start = min(start, loc.Offset)
				end = max(end, loc.Offset+int64(loc.Length))
			}
		}
		if end > start {
			indexes[start] = &indexRange{end: end}
		}
	}

	r.mu.Lock()
	r.indexes = indexes
	r.mu.Unlock()
}

func (r *coalescingReader) readIndex(p []byte, off int64) bool {
	r.mu.Lock()
	idx := r.indexes[off]
	r.mu.Unlock()
	if idx == nil || off+int64(len(p)) > idx.end {
		return false
	}
	idx.once.Do(func() {
		buf := make([]byte, idx.end-off)
		if n, _ := r.File.ReadAt(buf, off); n == len(buf) {
			idx.data = buf
		}
	})

	return copy(p, idx.data) == len(p)
}
