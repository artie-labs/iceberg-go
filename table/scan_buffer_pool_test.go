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

package table

import (
	"context"
	"iter"
	"math"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"weak"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
)

// poisonOnFree counts allocations and overwrites buffers when they are freed,
// so a read after Release returns garbage instead of the old values.
type poisonOnFree struct {
	under   memory.Allocator
	allocs  atomic.Int64
	largest atomic.Int64
}

func (p *poisonOnFree) Allocate(n int) []byte {
	p.allocs.Add(1)
	for size := int64(n); ; {
		if old := p.largest.Load(); size <= old || p.largest.CompareAndSwap(old, size) {
			break
		}
	}

	return p.under.Allocate(n)
}

func (p *poisonOnFree) Reallocate(n int, b []byte) []byte {
	nb := p.Allocate(n)
	copy(nb, b)
	p.Free(b)

	return nb
}

func (p *poisonOnFree) Free(b []byte) {
	for i := range b {
		b[i] = 0xAB
	}
	p.under.Free(b)
}

// PoisonScanBufferPool overwrites pooled buffers as they're freed until t ends, so a use after release shows up.
func PoisonScanBufferPool(t *testing.T) *poisonOnFree {
	pool := &poisonOnFree{under: &bufferPool{}}
	prev := scanBufferPool
	scanBufferPool = pool
	t.Cleanup(func() { scanBufferPool = prev })

	return pool
}

func (p *poisonOnFree) Allocs() int64 { return p.allocs.Load() }

// Largest returns the size in bytes of the largest buffer requested so far.
func (p *poisonOnFree) Largest() int64 { return p.largest.Load() }

func TestScanWithPooledBuffers(t *testing.T) {
	const files, rowsPerFile = 8, 256
	tbl, tasks := newReorderScanFixture(t, filepath.ToSlash(t.TempDir()), files, rowsPerFile, &reorderGateIO{})

	pool := PoisonScanBufferPool(t)

	scanIDs := func(opts ...ScanOption) []int64 {
		_, records, err := tbl.Scan(append(opts, WithMaxConcurrency(4), WithArrowBatchSize(64))...).ReadTasks(context.Background(), tasks)
		require.NoError(t, err)
		var ids []int64
		for rec, err := range records {
			require.NoError(t, err)
			ids = append(ids, rec.Column(0).(*array.Int64).Int64Values()...)
			rec.Release()
		}

		return ids
	}

	want := scanIDs()
	require.Len(t, want, files*rowsPerFile)
	require.Zero(t, pool.allocs.Load(), "a default scan must not use the pool")

	for range 3 {
		require.Equal(t, want, scanIDs(WithPooledBuffers()))
		got := scanIDs(WithPooledBuffers(), WithUnordered())
		slices.Sort(got)
		require.Equal(t, want, got)
	}
	require.Positive(t, pool.allocs.Load())
}

func TestBufferPool(t *testing.T) {
	p := &bufferPool{}
	b := p.Allocate(100)
	require.Len(t, b, 100)
	require.Equal(t, 100, cap(b))
	for i := range b {
		b[i] = 0xff
	}

	// Same size class: reuses the array and zeroes the new tail.
	grown := p.Reallocate(110, b)
	require.Same(t, &b[0], &grown[0])
	require.Len(t, grown, 110)
	require.Equal(t, make([]byte, 10), grown[100:])

	// Next class: new array, old bytes copied, tail zeroed.
	moved := p.Reallocate(200, grown)
	require.Len(t, moved, 200)
	require.Equal(t, byte(0xff), moved[99])
	require.Equal(t, make([]byte, 100), moved[100:])
	for i := range moved {
		moved[i] = 0xff
	}
	p.Free(moved)

	// A reused buffer comes back zeroed. sync.Pool may drop items, so retry.
	for range 100 {
		got := p.Allocate(195)
		require.Equal(t, make([]byte, 195), got)
		p.Free(got)
	}
}

func TestBufferPoolSizeClass(t *testing.T) {
	prevClass, prevSize := -1, 0
	for n := 1; n <= 1<<16; n++ {
		class, size := sizeClass(n)
		require.GreaterOrEqual(t, size, n)
		if n > 16 {
			require.LessOrEqual(t, size-n, size/5, "n=%d", n)
		}
		// Free looks the class up again from the size the caller asked for, and
		// every buffer in a class must have the same size.
		if class == prevClass {
			require.Equal(t, prevSize, size)
		} else {
			require.Greater(t, class, prevClass)
			require.Equal(t, prevSize+1, n)
		}
		prevClass, prevSize = class, size
	}
	class, _ := sizeClass(math.MaxInt)
	require.Less(t, class, len(bufferPool{}.pools))
}

// A record the caller keeps must stay intact while other scans reuse buffers,
// including when its own scan stopped early or was cancelled.
func TestPooledScanRetainedRecords(t *testing.T) {
	const files, rowsPerFile = 8, 256
	tbl, tasks := newReorderScanFixture(t, filepath.ToSlash(t.TempDir()), files, rowsPerFile, &reorderGateIO{})
	PoisonScanBufferPool(t)
	payload := strings.Repeat("x", 256)

	scan := func(ctx context.Context) iter.Seq2[arrow.RecordBatch, error] {
		_, records, err := tbl.Scan(WithPooledBuffers(), WithUnordered(), WithMaxConcurrency(4), WithArrowBatchSize(64)).ReadTasks(ctx, tasks)
		require.NoError(t, err)

		return records
	}

	var kept []arrow.RecordBatch
	var ids [][]int64
	keep := func(rec arrow.RecordBatch) {
		kept = append(kept, rec)
		ids = append(ids, slices.Clone(rec.Column(0).(*array.Int64).Int64Values()))
	}

	for rec, err := range scan(t.Context()) { // early exit
		require.NoError(t, err)
		keep(rec)
		if len(kept) == 3 {
			break
		}
	}

	ctx, cancel := context.WithCancel(t.Context())
	var scanErr error
	for rec, err := range scan(ctx) {
		if err != nil {
			scanErr = err

			break
		}
		keep(rec)
		cancel()
	}
	cancel()
	require.ErrorIs(t, scanErr, context.Canceled, "a cancelled scan must not look complete")

	for range 3 {
		var rows int64
		for rec, err := range scan(t.Context()) {
			require.NoError(t, err)
			rows += rec.NumRows()
			rec.Release()
		}
		require.EqualValues(t, files*rowsPerFile, rows)
	}

	for i, rec := range kept {
		require.Equal(t, ids[i], rec.Column(0).(*array.Int64).Int64Values())
		data := rec.Column(1).(*array.String)
		for row := range data.Len() {
			require.Equal(t, payload, data.Value(row))
		}
		rec.Release()
	}
}

// One wide batch must not pin its buffers for the life of the process.
func TestBufferPoolReleasesOversizedBuffers(t *testing.T) {
	p := &bufferPool{}
	b := p.Allocate(64 << 20)
	ref := weak.Make(&b[0])
	p.Free(b)
	b = nil
	runtime.GC()
	runtime.GC()
	require.Nil(t, ref.Value(), "two GC cycles must empty the pool")
}
