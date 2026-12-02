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
	"io"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/apache/arrow-go/v18/parquet/metadata"
	iceio "github.com/artie-labs/iceberg-go/io"
	"golang.org/x/sync/errgroup"
)

const (
	// ParquetCoalesceReadsKey turns on fetching all projected column chunks of
	// a row group at once, merging nearby ranges and reading them concurrently,
	// and fetching the following row groups ahead of the reader.
	// It only applies to files that are not local regular files.
	ParquetCoalesceReadsKey     = "read.parquet.coalesce-reads.enabled"
	ParquetCoalesceReadsDefault = true

	// The gap and concurrency match object_store's coalesce defaults.
	coalesceMaxGap      = 1 << 20
	coalesceMaxSize     = 8 << 20
	coalesceConcurrency = 10
	// Row groups after the one being read are fetched ahead while their
	// planned bytes stay under this budget. The next one is always fetched.
	coalesceReadAheadBytes = 32 << 20
)

type byteRange struct{ start, end int64 }

type coalesceGroup struct {
	once    sync.Once
	started atomic.Bool
	err     error
	ranges  []byteRange
	size    int64
	next    *coalesceGroup
	chunks  map[int64][]byte
}

// coalescingReader serves the column chunk reads of a planned scan from
// buffers it fetches one row group at a time. The first read of a planned
// chunk fetches every planned chunk of that row group, and starts fetching
// the following row groups in the background. Other reads go to the
// underlying file.
type coalescingReader struct {
	iceio.File

	mu       sync.Mutex
	groups   map[int64]*coalesceGroup
	sem      chan struct{}
	inflight sync.WaitGroup
}

func newCoalescingReader(ctx context.Context, f iceio.File) iceio.File {
	if !TablePropertiesFromContext(ctx).GetBool(ParquetCoalesceReadsKey, ParquetCoalesceReadsDefault) {
		return f
	}
	if info, err := f.Stat(); err != nil || info == nil || info.Mode().IsRegular() {
		return f
	}

	return &coalescingReader{File: f, sem: make(chan struct{}, coalesceConcurrency)}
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
	r.mu.Lock()
	g := r.groups[off]
	r.mu.Unlock()
	if g == nil {
		return r.File.ReadAt(p, off)
	}

	var ahead int64
	for n := g.next; n != nil && ahead < coalesceReadAheadBytes; n = n.next {
		ahead += n.size
		if n.started.CompareAndSwap(false, true) {
			r.inflight.Go(func() { r.load(n) })
		}
	}
	r.load(g)
	if g.err != nil {
		return 0, g.err
	}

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
	g.once.Do(func() { g.err = r.fetch(g) })
}

func (r *coalescingReader) fetch(g *coalesceGroup) error {
	chunks := make(map[int64][]byte, len(g.ranges))
	var eg errgroup.Group
	for _, m := range mergeRanges(g.ranges) {
		eg.Go(func() error {
			r.sem <- struct{}{}
			defer func() { <-r.sem }()
			buf := make([]byte, m.end-m.start)
			if n, err := r.File.ReadAt(buf, m.start); n < len(buf) {
				return cmp.Or(err, io.ErrUnexpectedEOF)
			}
			r.mu.Lock()
			defer r.mu.Unlock()
			for _, part := range m.parts {
				chunks[part.start] = buf[part.start-m.start : part.end-m.start]
			}

			return nil
		})
	}
	err := eg.Wait()
	g.chunks = chunks

	return err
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
