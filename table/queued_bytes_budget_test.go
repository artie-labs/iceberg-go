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
	"fmt"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	tblutils "github.com/artie-labs/iceberg-go/table/internal"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
)

// gatedOpenFormat holds every file open until gate is closed.
type gatedOpenFormat struct {
	tblutils.FileFormat
	gate <-chan struct{}
}

func (f gatedOpenFormat) NewFileWriter(ctx context.Context, fs iceio.WriteFileIO, partValues map[int]any, info tblutils.WriteFileInfo, sc *arrow.Schema) (tblutils.FileWriter, error) {
	select {
	case <-f.gate:
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	return f.FileFormat.NewFileWriter(ctx, fs, partValues, info, sc)
}

var budgetTestSchema = arrow.NewSchema([]arrow.Field{
	{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
	{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
}, nil)

func countWritten(outputCh chan iceberg.DataFile) int64 {
	close(outputCh)
	var n int64
	for df := range outputCh {
		n += df.Count()
	}

	return n
}

func (s *RollingDataWriterTestSuite) budgetFactory(budget string) *writerFactory {
	factory, _ := newTestWriterFactory(s.T(), filepath.ToSlash(s.T().TempDir()), budgetTestSchema, 1<<20,
		iceberg.Properties{"write.max-queued-bytes": budget})

	return factory
}

func (s *RollingDataWriterTestSuite) TestQueuedBytesBudgetBlocksProducers() {
	const rows, batches = 100, 20
	probe := s.buildRecord(budgetTestSchema, rows)
	batchBytes := recordNBytes(probe)
	probe.Release()

	factory := s.budgetFactory(strconv.FormatInt(4*batchBytes, 10))
	gate := make(chan struct{})
	factory.format = gatedOpenFormat{FileFormat: factory.format, gate: gate}

	outputCh := make(chan iceberg.DataFile, batches)
	var writers []*RollingDataWriter
	for _, part := range []string{"a", "b"} {
		w, err := factory.getOrCreateRollingDataWriter(s.ctx, part, map[int]any{1000: part}, outputCh, factory.currentSpec)
		s.Require().NoError(err)
		writers = append(writers, w)
	}

	var accepted atomic.Int64
	fed := make(chan error, 1)
	go func() {
		for i := range batches {
			rec := s.buildRecord(budgetTestSchema, rows)
			err := writers[i%len(writers)].Add(rec)
			rec.Release()
			if err != nil {
				fed <- err

				return
			}
			accepted.Add(1)
		}
		fed <- nil
	}()

	s.Eventually(func() bool {
		before := accepted.Load()
		time.Sleep(50 * time.Millisecond)

		return before > 0 && accepted.Load() == before
	}, 5*time.Second, time.Millisecond)
	// Each stream parks in the open holding one dequeued batch; the queued
	// rest share the 4-batch budget.
	s.LessOrEqual(accepted.Load(), int64(4+len(writers)))

	close(gate)
	s.Require().NoError(<-fed)
	s.Require().NoError(factory.closeAll())
	s.Equal(int64(rows*batches), countWritten(outputCh))
	s.True(factory.queueBudget.TryAcquire(factory.queueBudgetBytes), "all budget returned")
	s.Zero(s.mem.(*memory.CheckedAllocator).CurrentAlloc())
}

func (s *RollingDataWriterTestSuite) TestQueuedBytesBudget() {
	writeAll := func(factory *writerFactory, rows, batches int) {
		outputCh := make(chan iceberg.DataFile, batches)
		w, err := factory.getOrCreateRollingDataWriter(s.ctx, "", nil, outputCh, factory.currentSpec)
		s.Require().NoError(err)
		for range batches {
			rec := s.buildRecord(budgetTestSchema, rows)
			s.Require().NoError(w.Add(rec))
			rec.Release()
		}
		s.Require().NoError(factory.closeAll())
		s.Equal(int64(rows*batches), countWritten(outputCh))
		s.Zero(s.mem.(*memory.CheckedAllocator).CurrentAlloc())
	}

	s.Run("oversized batch is clamped to the budget", func() {
		factory := s.budgetFactory("1024")
		writeAll(factory, 2000, 3)
		s.True(factory.queueBudget.TryAcquire(1024), "all budget returned")
	})

	s.Run("zero turns the budget off", func() {
		factory := s.budgetFactory("0")
		s.Nil(factory.queueBudget)
		writeAll(factory, 100, 3)
	})

	s.Run("stream error is not masked by the cancel", func() {
		rec := s.buildRecord(budgetTestSchema, 100)
		defer rec.Release()
		factory := s.budgetFactory(strconv.FormatInt(recordNBytes(rec), 10))
		openGate := make(chan struct{})
		var inOpen atomic.Bool
		factory.format = gatedFailFormat{FileFormat: factory.format, openGate: openGate, inOpen: &inOpen}
		w, err := factory.getOrCreateRollingDataWriter(s.ctx, "", nil, make(chan iceberg.DataFile, 1), factory.currentSpec)
		s.Require().NoError(err)

		s.Require().NoError(w.Add(rec))
		s.Eventually(inOpen.Load, 5*time.Second, time.Millisecond)
		s.Require().NoError(w.Add(rec)) // takes the whole budget

		parked := make(chan error, 1)
		go func() { parked <- w.Add(rec) }()
		s.Never(func() bool { return len(parked) > 0 }, 50*time.Millisecond, 5*time.Millisecond)

		close(openGate)
		s.ErrorContains(<-parked, "simulated open failure")
		_ = factory.closeAll()
		s.True(factory.queueBudget.TryAcquire(factory.queueBudgetBytes), "all budget returned")
	})

	s.Run("every parked producer and the close report the stream error", func() {
		const producers = 8
		rec := s.buildRecord(budgetTestSchema, 100)
		defer rec.Release()
		factory := s.budgetFactory(strconv.FormatInt(recordNBytes(rec), 10))
		openGate := make(chan struct{})
		var inOpen atomic.Bool
		factory.format = gatedFailFormat{FileFormat: factory.format, openGate: openGate, inOpen: &inOpen}
		w, err := factory.getOrCreateRollingDataWriter(s.ctx, "", nil, make(chan iceberg.DataFile, 1), factory.currentSpec)
		s.Require().NoError(err)

		s.Require().NoError(w.Add(rec))
		s.Eventually(inOpen.Load, 5*time.Second, time.Millisecond)
		s.Require().NoError(w.Add(rec)) // takes the whole budget

		errs := make([]error, producers)
		var returned atomic.Int64
		var g errgroup.Group
		for i := range producers {
			g.Go(func() error {
				errs[i] = w.Add(rec)
				returned.Add(1)

				return errs[i]
			})
		}
		s.Never(func() bool { return returned.Load() > 0 }, 50*time.Millisecond, 5*time.Millisecond)

		close(openGate)
		s.ErrorContains(g.Wait(), "simulated open failure")
		for i, err := range errs {
			s.ErrorContains(err, "simulated open failure", "producer %d", i)
		}
		s.ErrorContains(factory.closeAll(), "simulated open failure")
		s.True(factory.queueBudget.TryAcquire(factory.queueBudgetBytes), "all budget returned")
	})
}

// BenchmarkQueuedBytesBudget feeds batches round-robin to partition writers
// whose file opens are held, so every batch the producer gets past Add stays
// queued. The gate opens once the producer stalls for 500ms or is done;
// peak-heap-MiB is the peak while it was closed.
func BenchmarkQueuedBytesBudget(b *testing.B) {
	const partitions, batches = 4, 64
	sc := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil)
	for _, budget := range []string{"0", strconv.Itoa(WriteMaxQueuedBytesDefault)} {
		for _, mib := range []int{8, 16, 32} {
			b.Run(fmt.Sprintf("budget_%s/batch_%dMiB", budget, mib), func(b *testing.B) {
				var peak uint64
				for b.Loop() {
					peak = max(peak, feedGatedWriters(b, sc, budget, partitions, batches, mib<<20/8))
				}
				b.ReportMetric(float64(peak)/(1<<20), "peak-heap-MiB")
			})
		}
	}
}

func feedGatedWriters(b *testing.B, sc *arrow.Schema, budget string, partitions, batches, rows int) uint64 {
	runtime.GC()
	factory, _ := newTestWriterFactory(b, filepath.ToSlash(b.TempDir()), sc, 1<<30,
		iceberg.Properties{WriteMaxQueuedBytesKey: budget})
	gate := make(chan struct{})
	openGate := sync.OnceFunc(func() { close(gate) })
	defer openGate()
	factory.format = gatedOpenFormat{FileFormat: factory.format, gate: gate}

	out := make(chan iceberg.DataFile, batches)
	writers := make([]*RollingDataWriter, partitions)
	for i := range writers {
		w, err := factory.getOrCreateRollingDataWriter(context.Background(), strconv.Itoa(i), map[int]any{1000: int32(i)}, out, factory.currentSpec)
		require.NoError(b, err)
		writers[i] = w
	}

	var fed atomic.Int64
	feedErr := make(chan error, 1)
	go func() {
		bldr := array.NewInt64Builder(memory.DefaultAllocator)
		defer bldr.Release()
		for i := range batches {
			bldr.Reserve(rows)
			for j := range rows {
				bldr.UnsafeAppend(int64(j))
			}
			col := bldr.NewArray()
			rec := array.NewRecordBatch(sc, []arrow.Array{col}, int64(rows))
			col.Release()
			err := writers[i%partitions].Add(rec)
			rec.Release()
			if err != nil {
				feedErr <- err

				return
			}
			fed.Add(1)
		}
		feedErr <- nil
	}()

	var peak uint64
	var ms runtime.MemStats
	last, lastChange := int64(-1), time.Now()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		<-ticker.C
		runtime.ReadMemStats(&ms)
		peak = max(peak, ms.HeapInuse)
		if n := fed.Load(); n != last {
			last, lastChange = n, time.Now()
		}
		if last == int64(batches) || time.Since(lastChange) > 500*time.Millisecond {
			break
		}
	}
	openGate()
	require.NoError(b, <-feedErr)
	require.NoError(b, factory.closeAll())

	return peak
}

// BenchmarkQueuedBytesBudgetSlicedInput feeds zero-copy slices of one large
// batch, as array.NewTableReader does for big table chunks. Each slice
// weighs as its whole parent, so this measures the throughput cost of that.
func BenchmarkQueuedBytesBudgetSlicedInput(b *testing.B) {
	const partitions, parentRows, sliceRows = 4, 32 << 20, 64 << 10
	sc := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil)
	bldr := array.NewInt64Builder(memory.DefaultAllocator)
	defer bldr.Release()
	bldr.Reserve(parentRows)
	for i := range parentRows {
		bldr.UnsafeAppend(int64(i))
	}
	col := bldr.NewArray()
	parent := array.NewRecordBatch(sc, []arrow.Array{col}, parentRows)
	col.Release()
	defer parent.Release()

	for _, budget := range []string{"0", strconv.Itoa(WriteMaxQueuedBytesDefault)} {
		b.Run("budget_"+budget, func(b *testing.B) {
			for b.Loop() {
				factory, _ := newTestWriterFactory(b, filepath.ToSlash(b.TempDir()), sc, 1<<30,
					iceberg.Properties{WriteMaxQueuedBytesKey: budget})
				out := make(chan iceberg.DataFile, partitions)
				for i := range parentRows / sliceRows {
					w, err := factory.getOrCreateRollingDataWriter(context.Background(), strconv.Itoa(i%partitions), map[int]any{1000: int32(i % partitions)}, out, factory.currentSpec)
					require.NoError(b, err)
					slice := parent.NewSlice(int64(i*sliceRows), int64((i+1)*sliceRows))
					err = w.Add(slice)
					slice.Release()
					require.NoError(b, err)
				}
				require.NoError(b, factory.closeAll())
			}
		})
	}
}
