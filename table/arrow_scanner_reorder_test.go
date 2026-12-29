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
	"errors"
	"fmt"
	"iter"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	tblutils "github.com/artie-labs/iceberg-go/table/internal"
	"github.com/stretchr/testify/require"
)

type reorderGateIO struct {
	iceio.LocalFS

	mu         sync.Mutex
	headPath   string
	gate       chan struct{}
	createGate chan struct{}
	closes     chan<- struct{}
	released   bool
	closed     int
	opened     int
}

func (g *reorderGateIO) arm(headPath string, closes chan<- struct{}) {
	g.mu.Lock()
	defer g.mu.Unlock()

	g.headPath = headPath
	g.gate = make(chan struct{})
	g.closes = closes
	g.released = false
	g.closed = 0
}

func (g *reorderGateIO) Open(_ context.Context, name string) (iceio.File, error) {
	g.mu.Lock()
	g.opened++
	headPath, gate := g.headPath, g.gate
	g.mu.Unlock()

	if gate != nil && name == headPath {
		<-gate
	}

	f, err := g.LocalFS.Open(context.Background(), name)
	if err != nil {
		return nil, err
	}

	return &reorderCountingFile{File: f, owner: g}, nil
}

func (g *reorderGateIO) armCreate() {
	g.mu.Lock()
	defer g.mu.Unlock()

	g.createGate = make(chan struct{})
}

func (g *reorderGateIO) Create(ctx context.Context, name string) (iceio.FileWriter, error) {
	g.mu.Lock()
	gate := g.createGate
	g.mu.Unlock()

	if gate != nil {
		<-gate
	}

	return g.LocalFS.Create(ctx, name)
}

func (g *reorderGateIO) releaseCreate() {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.createGate != nil {
		close(g.createGate)
		g.createGate = nil
	}
}

func (g *reorderGateIO) noteClose() {
	g.mu.Lock()
	defer g.mu.Unlock()

	g.closed++
	if g.closes != nil {
		select {
		case g.closes <- struct{}{}:
		default:
		}
	}
}

func (g *reorderGateIO) gatedCloses() int {
	g.mu.Lock()
	defer g.mu.Unlock()

	return g.closed
}

func (g *reorderGateIO) opens() int {
	g.mu.Lock()
	defer g.mu.Unlock()

	return g.opened
}

func (g *reorderGateIO) release() {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.released {
		return
	}
	g.released = true
	close(g.gate)
}

type reorderCountingFile struct {
	iceio.File

	owner *reorderGateIO
	once  sync.Once
}

func (f *reorderCountingFile) Close() error {
	f.once.Do(f.owner.noteClose)

	return f.File.Close()
}

func newReorderScanFixture(tb testing.TB, dir string, files, rowsPerFile int, fs iceio.IO) (*Table, []FileScanTask) {
	tb.Helper()

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String, Required: true},
	)
	arrowSchema, err := SchemaToArrowSchemaWithOptions(schema, ArrowSchemaOptions{IncludeFieldIDs: true})
	require.NoError(tb, err)

	meta, err := NewMetadata(schema, iceberg.UnpartitionedSpec, UnsortedSortOrder, dir,
		iceberg.Properties{PropertyFormatVersion: "2", ParquetCompressionKey: "uncompressed"})
	require.NoError(tb, err)

	payload := strings.Repeat("x", 256)
	tasks := make([]FileScanTask, files)
	for i := range files {
		path := fmt.Sprintf("%s/data/file-%03d.parquet", dir, i)
		tasks[i].File = writeReorderDataFile(tb, arrowSchema, path, i*rowsPerFile, rowsPerFile, payload)
	}

	tbl := New(Identifier{"db", "reorder_heap"}, meta, dir+"/metadata/v1.metadata.json",
		func(context.Context) (iceio.IO, error) { return fs, nil }, nil)

	return tbl, tasks
}

func writeReorderDataFile(tb testing.TB, arrowSchema *arrow.Schema, path string, firstID, rows int, payload string) iceberg.DataFile {
	tb.Helper()

	mem := memory.DefaultAllocator
	idBldr := array.NewInt64Builder(mem)
	defer idBldr.Release()
	dataBldr := array.NewStringBuilder(mem)
	defer dataBldr.Release()
	for i := range rows {
		idBldr.Append(int64(firstID + i))
		dataBldr.Append(payload)
	}
	idArr := idBldr.NewArray()
	defer idArr.Release()
	dataArr := dataBldr.NewArray()
	defer dataArr.Release()

	rec := array.NewRecordBatch(arrowSchema, []arrow.Array{idArr, dataArr}, int64(rows))
	defer rec.Release()
	arrowTable := array.NewTableFromRecords(arrowSchema, []arrow.RecordBatch{rec})
	defer arrowTable.Release()

	fw, err := iceio.LocalFS{}.Create(context.Background(), path)
	require.NoError(tb, err)
	defer fw.Close()
	require.NoError(tb, pqarrow.WriteTable(arrowTable, fw, int64(rows),
		parquet.NewWriterProperties(parquet.WithStats(true)), pqarrow.DefaultWriterProps()))

	info, err := os.Stat(path)
	require.NoError(tb, err)

	bldr, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
		path, iceberg.ParquetFile, nil, nil, nil, int64(rows), info.Size())
	require.NoError(tb, err)

	return bldr.Build()
}

func TestScanTaskChannelCapacity(t *testing.T) {
	for _, tc := range []struct {
		name         string
		taskCount    int
		numWorkers   int
		wantCapacity int
	}{
		{name: "empty", taskCount: 0, numWorkers: 0, wantCapacity: 0},
		{name: "single task", taskCount: 1, numWorkers: 1, wantCapacity: 1},
		{name: "fewer tasks than capacity", taskCount: 3, numWorkers: 3, wantCapacity: 3},
		{name: "many tasks", taskCount: 100_000, numWorkers: 4, wantCapacity: 8},
		{name: "single worker", taskCount: 100_000, numWorkers: 1, wantCapacity: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			queue := newScanTaskChannel(tc.taskCount, tc.numWorkers)
			require.Equal(t, tc.wantCapacity, cap(queue))
		})
	}
}

func TestArrowScanReorderHeapBoundedWhileHeadTaskLags(t *testing.T) {
	const (
		files       = 32
		rowsPerFile = 256
		numWorkers  = 4
	)

	synctest.Test(t, func(t *testing.T) {
		dir := filepath.ToSlash(t.TempDir())
		gateIO := &reorderGateIO{}
		tbl, tasks := newReorderScanFixture(t, dir, files, rowsPerFile, gateIO)
		gateIO.arm(tasks[0].File.FilePath(), nil)

		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		ctx := compute.WithAllocator(context.Background(), mem)
		_, records, err := tbl.Scan(WithMaxConcurrency(numWorkers)).ReadTasks(ctx, tasks)
		require.NoError(t, err)

		type scanResult struct {
			rows int64
			err  error
		}
		done := make(chan scanResult, 1)
		go func() {
			var rows int64
			for rec, err := range records {
				if err != nil {
					done <- scanResult{rows: rows, err: err}

					return
				}
				rows += rec.NumRows()
				rec.Release()
			}
			done <- scanResult{rows: rows}
		}()

		synctest.Wait()

		held := gateIO.gatedCloses()
		bound := (numWorkers - 1) * maxInFlightTasksPerWorker
		if held > bound {
			t.Errorf("scan completed %d of the %d out-of-order tasks while task 0 was gated, %d bytes in Arrow buffers, bound is (numWorkers - 1) x maxInFlightTasksPerWorker = %d x %d = %d",
				held, files-1, mem.CurrentAlloc(), numWorkers-1, maxInFlightTasksPerWorker, bound)
		}

		gateIO.release()
		result := <-done
		require.NoError(t, result.err)
		require.Equal(t, int64(files*rowsPerFile), result.rows)
		mem.AssertSize(t, 0)
	})
}

func TestArrowScanOrderedOpensNextFileWhileWaitingForCredit(t *testing.T) {
	const (
		files       = 32
		rowsPerFile = 256
		numWorkers  = 4
	)

	synctest.Test(t, func(t *testing.T) {
		dir := filepath.ToSlash(t.TempDir())
		gateIO := &reorderGateIO{}
		tbl, tasks := newReorderScanFixture(t, dir, files, rowsPerFile, gateIO)
		gateIO.arm(tasks[0].File.FilePath(), nil)

		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		ctx := compute.WithAllocator(context.Background(), mem)
		_, records, err := tbl.Scan(WithMaxConcurrency(numWorkers)).ReadTasks(ctx, tasks)
		require.NoError(t, err)
		done := countRows(records)

		synctest.Wait()
		if got, want := gateIO.gatedCloses(), numWorkers-1; got != want {
			t.Errorf("%d tasks fully read while task 0 was gated, want %d", got, want)
		}
		// Task 0, plus on each other worker the file it read and the next one
		// it opened while it waits for its credit.
		if got, want := gateIO.opens(), 2*numWorkers-1; got != want {
			t.Errorf("%d files opened while task 0 was gated, want %d", got, want)
		}

		gateIO.release()
		result := <-done
		require.NoError(t, result.err)
		require.Equal(t, int64(files*rowsPerFile), result.rows)
		mem.AssertSize(t, 0)
	})
}

func TestArrowScanRowLimitIgnoresErrorsAheadOfItsTurn(t *testing.T) {
	const (
		files       = 16
		rowsPerFile = 256
		numWorkers  = 4
	)

	synctest.Test(t, func(t *testing.T) {
		dir := filepath.ToSlash(t.TempDir())
		gateIO := &reorderGateIO{}
		tbl, tasks := newReorderScanFixture(t, dir, files, rowsPerFile, gateIO)
		gateIO.arm(tasks[0].File.FilePath(), nil)
		// Opened early by a worker that waits for its turn, past the limit.
		require.NoError(t, os.Remove(tasks[numWorkers+1].File.FilePath()))

		_, records, err := tbl.Scan(WithMaxConcurrency(numWorkers), WithLimit(10)).ReadTasks(context.Background(), tasks)
		require.NoError(t, err)
		done := countRows(records)

		synctest.Wait()
		gateIO.release()
		result := <-done
		require.NoError(t, result.err)
		require.Equal(t, int64(10), result.rows)
	})
}

func TestArrowScanOrderedDroppedFilesHandOffCredit(t *testing.T) {
	const (
		files       = 16
		rowsPerFile = 256
		numWorkers  = 4
	)

	synctest.Test(t, func(t *testing.T) {
		dir := filepath.ToSlash(t.TempDir())
		tbl, tasks := newReorderScanFixture(t, dir, files, rowsPerFile, iceio.LocalFS{})
		for i := 1; i < files; i += 2 {
			tasks[i].Residual = iceberg.AlwaysFalse{}
		}

		_, records, err := tbl.Scan(WithMaxConcurrency(numWorkers)).ReadTasks(context.Background(), tasks)
		require.NoError(t, err)
		result := <-countRows(records)
		require.NoError(t, result.err)
		require.Equal(t, int64(files/2*rowsPerFile), result.rows)
	})
}

// Tasks near the end of the scan that send no rows must still send their last
// record. If one does not, the later tasks fit in the window, every worker
// exits and the scan ends without an error but with their rows gone.
func TestArrowScanOrderedTailTasksWithoutRowsKeepExactRows(t *testing.T) {
	const (
		files       = 16
		rowsPerFile = 4
		numWorkers  = 4
	)

	for _, tc := range []struct {
		name     string
		residual iceberg.BooleanExpression
	}{
		{name: "dropped files", residual: iceberg.AlwaysFalse{}},
		{name: "pruned row groups", residual: iceberg.LessThan(iceberg.Reference("id"), int64(-1))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				dir := filepath.ToSlash(t.TempDir())
				gateIO := &reorderGateIO{}
				tbl, tasks := newReorderScanFixture(t, dir, files, rowsPerFile, gateIO)
				gateIO.arm(tasks[0].File.FilePath(), nil)

				var want []int64
				for i := range files {
					if i >= files-numWorkers && i < files-1 {
						tasks[i].Residual = tc.residual

						continue
					}
					for r := range rowsPerFile {
						want = append(want, int64(i*rowsPerFile+r))
					}
				}

				_, records, err := tbl.Scan(WithMaxConcurrency(numWorkers)).ReadTasks(t.Context(), tasks)
				require.NoError(t, err)
				type result struct {
					ids []int64
					err error
				}
				done := make(chan result, 1)
				go func() {
					var got result
					for rec, err := range records {
						if err != nil {
							got.err = err

							break
						}
						got.ids = append(got.ids, rec.Column(0).(*array.Int64).Int64Values()...)
						rec.Release()
					}
					done <- got
				}()

				synctest.Wait()
				gateIO.release()
				got := <-done
				require.NoError(t, got.err)
				require.Equal(t, want, got.ids)
			})
		})
	}
}

type rowCount struct {
	rows int64
	err  error
}

func countRows(records iter.Seq2[arrow.RecordBatch, error]) <-chan rowCount {
	done := make(chan rowCount, 1)
	go func() {
		var rows int64
		for rec, err := range records {
			if err != nil {
				done <- rowCount{rows: rows, err: err}

				return
			}
			rows += rec.NumRows()
			rec.Release()
		}
		done <- rowCount{rows: rows}
	}()

	return done
}

func TestArrowScanReorderCancelWhileWorkersWaitForTaskCredits(t *testing.T) {
	const (
		files       = 16
		rowsPerFile = 256
		numWorkers  = 4
	)

	synctest.Test(t, func(t *testing.T) {
		// With the first task gated, each other worker reads one file and opens
		// the next, so these tasks also fill and block the producer.
		require.Greater(t, files, 2*numWorkers-1+cap(newScanTaskChannel(files, numWorkers)))

		dir := filepath.ToSlash(t.TempDir())
		gateIO := &reorderGateIO{}
		tbl, tasks := newReorderScanFixture(t, dir, files, rowsPerFile, gateIO)
		gateIO.arm(tasks[0].File.FilePath(), nil)

		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		ctx, cancel := context.WithCancel(compute.WithAllocator(context.Background(), mem))
		defer cancel()
		_, records, err := tbl.Scan(WithMaxConcurrency(numWorkers)).ReadTasks(ctx, tasks)
		require.NoError(t, err)

		done := make(chan error, 1)
		go func() {
			for rec, err := range records {
				if err != nil {
					done <- err

					return
				}
				rec.Release()
			}
			done <- nil
		}()

		synctest.Wait()
		require.Equal(t, numWorkers-1, gateIO.gatedCloses())

		cancel()
		require.ErrorIs(t, <-done, context.Canceled)

		gateIO.release()
		synctest.Wait()
		mem.AssertSize(t, 0)
	})
}

func TestRecordSinkHandsOffCreditOnce(t *testing.T) {
	ctx := context.Background()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	head := tblutils.Enumerated[FileScanTask]{Index: 0}
	next := tblutils.Enumerated[FileScanTask]{Index: 1}

	t.Run("last record carries the credit", func(t *testing.T) {
		out := make(chan enumeratedRecord, 4)
		sink := newRecordSink(out, newTaskWindow(1))
		require.NoError(t, sink.reserve(ctx, head.Index))
		require.NoError(t, sink.reserve(canceled, head.Index))
		sink.send(enumeratedRecord{Task: head, Record: tblutils.Enumerated[arrow.RecordBatch]{Index: 0}})
		sink.send(enumeratedRecord{Task: head, Record: tblutils.Enumerated[arrow.RecordBatch]{Index: 1, Last: true}})
		sink.fail(ctx, head, errors.New("close failed"))
		first, last, afterLast := <-out, <-out, <-out
		require.Nil(t, first.credits)
		require.NotNil(t, last.credits)
		require.Nil(t, afterLast.credits)

		require.ErrorIs(t, sink.reserve(canceled, next.Index), context.Canceled)
		last.credits.release()
		require.NoError(t, sink.reserve(ctx, next.Index))
	})

	t.Run("fail waits for the task's turn", func(t *testing.T) {
		out := make(chan enumeratedRecord, 4)
		window := newTaskWindow(1)
		require.NoError(t, newRecordSink(out, window).reserve(ctx, head.Index))
		sink := newRecordSink(out, window)
		sink.fail(canceled, next, errors.New("open failed"))
		require.Empty(t, out)

		window.release()
		sink.fail(ctx, next, errors.New("open failed"))
		failed := <-out
		require.Error(t, failed.Err)
		require.NotNil(t, failed.credits)
	})
}

func TestExecuteCompactionGroupRecordPipelineBounded(t *testing.T) {
	const (
		files                 = 32
		rowsPerFile           = 256
		numWorkers            = 4
		recordBatchBufferSize = 2
	)

	synctest.Test(t, func(t *testing.T) {
		dir := filepath.ToSlash(t.TempDir())
		gateIO := &reorderGateIO{}
		tbl, tasks := newReorderScanFixture(t, dir, files, rowsPerFile, gateIO)
		gateIO.arm(tasks[0].File.FilePath(), nil)
		gateIO.armCreate()

		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		ctx := compute.WithAllocator(context.Background(), mem)

		type groupResult struct {
			result CompactionGroupResult
			err    error
		}
		done := make(chan groupResult, 1)
		go func() {
			result, err := ExecuteCompactionGroup(ctx, tbl,
				CompactionTaskGroup{PartitionKey: "unpartitioned", Tasks: tasks},
				WithCompactionScanConcurrency(numWorkers),
				WithCompactionRecordBatchBufferSize(recordBatchBufferSize))
			done <- groupResult{result: result, err: err}
		}()

		synctest.Wait()
		if got, want := gateIO.gatedCloses(), (numWorkers-1)*maxInFlightTasksPerWorker; got != want {
			t.Errorf("%d tasks fully read while task 0 was gated in Open, want (workers - 1) x maxInFlightTasksPerWorker = %d", got, want)
		}

		gateIO.release()
		synctest.Wait()
		if got, want := gateIO.gatedCloses(), numWorkers*maxInFlightTasksPerWorker+recordBatchBufferSize+2; got != want {
			t.Errorf("%d tasks fully read while the writer was gated in Create, want workers x maxInFlightTasksPerWorker + recordBatchBufferSize + 2 = %d", got, want)
		}

		gateIO.releaseCreate()
		res := <-done
		require.NoError(t, res.err)
		var rows int64
		for _, df := range res.result.NewDataFiles {
			rows += df.Count()
		}
		require.Equal(t, int64(files*rowsPerFile), rows)
		mem.AssertSize(t, 0)
	})
}

// Bin-pack compaction writes rows in input order even when a later file is read first. Mixed files would widen the
// bounds of every row group, so scans could skip fewer of them.
func TestBinPackCompactionKeepsInputOrder(t *testing.T) {
	const files, rowsPerFile = 8, 16
	synctest.Test(t, func(t *testing.T) {
		gateIO := &reorderGateIO{}
		tbl, tasks := newReorderScanFixture(t, filepath.ToSlash(t.TempDir()), files, rowsPerFile, gateIO)
		gateIO.arm(tasks[0].File.FilePath(), nil)

		var result CompactionGroupResult
		var err error
		done := make(chan struct{})
		go func() {
			defer close(done)
			result, err = ExecuteCompactionGroup(t.Context(), tbl, CompactionTaskGroup{Tasks: tasks}, WithCompactionScanConcurrency(files))
		}()
		synctest.Wait()
		gateIO.release()
		<-done
		require.NoError(t, err)
		require.Len(t, result.NewDataFiles, 1)

		_, records, err := tbl.Scan().ReadTasks(t.Context(), []FileScanTask{{File: result.NewDataFiles[0], Length: result.NewDataFiles[0].FileSizeBytes()}})
		require.NoError(t, err)
		var ids []int64
		for record, err := range records {
			require.NoError(t, err)
			ids = append(ids, record.Column(0).(*array.Int64).Int64Values()...)
			record.Release()
		}
		require.Len(t, ids, files*rowsPerFile)
		require.True(t, slices.IsSorted(ids), "rows of different input files are mixed")
	})
}
