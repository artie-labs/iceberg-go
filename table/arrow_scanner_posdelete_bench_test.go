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
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/arrow/scalar"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	tblutils "github.com/artie-labs/iceberg-go/table/internal"
)

func BenchmarkReadDeletesWithFilePathFilter(b *testing.B) {
	const (
		numPaths    = 1_000
		rowsPerPath = 1_024
	)

	memFS, deleteFile, pathNames := benchmarkPositionDeleteFileWithPaths(b, numPaths, rowsPerPath)
	ctx := tblutils.WithTableProperties(context.Background(), iceberg.Properties{
		ParquetBatchSizeKey: "65536",
	})

	b.Run("all paths", func(b *testing.B) {
		benchmarkReadDeletesWithFilePathFilter(b, ctx, memFS, deleteFile, nil)
	})
	for _, targetCount := range []int{1, 10, 100, 200, 201, 1_000} {
		b.Run(fmt.Sprintf("targets=%d", targetCount), func(b *testing.B) {
			targets := make(map[string]struct{}, targetCount)
			for _, path := range pathNames[:targetCount] {
				targets[path] = struct{}{}
			}

			benchmarkReadDeletesWithFilePathFilter(b, ctx, memFS, deleteFile, targets)
		})
	}
}

func benchmarkReadDeletesWithFilePathFilter(
	b *testing.B,
	ctx context.Context,
	fs iceio.IO,
	dataFile iceberg.DataFile,
	targets map[string]struct{},
) {
	b.Helper()
	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		deletes, err := readDeletesForPaths(ctx, fs, dataFile, targets)
		if err != nil {
			b.Fatal(err)
		}
		releasePosDeletes(deletes)
	}
}

func benchmarkPositionDeleteFileWithPaths(b *testing.B, numPaths, rowsPerPath int) (*iceio.MemFS, iceberg.DataFile, []string) {
	b.Helper()

	mem := memory.DefaultAllocator
	pathNames := make([]string, numPaths)
	for i := range numPaths {
		pathNames[i] = fmt.Sprintf("mem://bucket/data/data-%04d.parquet", i)
	}

	pathBuilder := array.NewStringBuilder(mem)
	posBuilder := array.NewInt64Builder(mem)
	for pathIdx, path := range pathNames {
		for pos := range rowsPerPath {
			pathBuilder.Append(path)
			posBuilder.Append(int64(pathIdx*rowsPerPath + pos))
		}
	}
	paths := pathBuilder.NewStringArray()
	pathBuilder.Release()
	positions := posBuilder.NewInt64Array()
	posBuilder.Release()
	record := array.NewRecordBatch(PositionalDeleteArrowSchema,
		[]arrow.Array{paths, positions}, int64(numPaths*rowsPerPath))
	paths.Release()
	positions.Release()
	defer record.Release()
	tbl := array.NewTableFromRecords(PositionalDeleteArrowSchema, []arrow.RecordBatch{record})
	defer tbl.Release()

	deletePath := "mem://bucket/deletes/file-path-filter-benchmark.parquet"
	memFS := iceio.NewMemFS()
	fw, err := memFS.Create(context.Background(), deletePath)
	if err != nil {
		b.Fatal(err)
	}
	if err := pqarrow.WriteTable(tbl, fw, int64(rowsPerPath),
		parquet.NewWriterProperties(
			parquet.WithStats(true),
			parquet.WithMaxRowGroupLength(int64(rowsPerPath)),
		),
		pqarrow.DefaultWriterProps()); err != nil {
		_ = fw.Close()
		b.Fatal(err)
	}
	if err := fw.Close(); err != nil {
		b.Fatal(err)
	}

	builder, err := iceberg.NewDataFileBuilder(
		*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
		deletePath, iceberg.ParquetFile, nil, nil, nil,
		int64(numPaths*rowsPerPath), 128)
	if err != nil {
		b.Fatal(err)
	}

	return memFS, builder.Build(), pathNames
}

func BenchmarkReadDeletesProjected(b *testing.B) {
	for _, numRows := range []int{100_000, 1_000_000} {
		b.Run(fmt.Sprintf("rows=%d", numRows), func(b *testing.B) {
			memFS, dataFile := benchmarkPositionDeleteFile(b, numRows)
			ctx := tblutils.WithTableProperties(context.Background(), iceberg.Properties{
				ParquetBatchSizeKey: "65536",
			})

			b.Run("before", func(b *testing.B) {
				benchmarkReadDeletes(b, ctx, memFS, dataFile, readDeletesBefore)
			})
			b.Run("after", func(b *testing.B) {
				benchmarkReadDeletes(b, ctx, memFS, dataFile, readDeletesAfter)
			})
		})
	}
}

func benchmarkReadDeletes(
	b *testing.B,
	ctx context.Context,
	memFS *iceio.MemFS,
	dataFile iceberg.DataFile,
	read func(context.Context, iceio.IO, iceberg.DataFile) (map[string]*arrow.Chunked, error),
) {
	b.Helper()
	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		deletes, err := read(ctx, memFS, dataFile)
		if err != nil {
			b.Fatal(err)
		}
		releasePosDeletes(deletes)
	}
}

func readDeletesAfter(ctx context.Context, fs iceio.IO, dataFile iceberg.DataFile) (map[string]*arrow.Chunked, error) {
	return readDeletesForPaths(ctx, fs, dataFile, nil)
}

func benchmarkPositionDeleteFile(b *testing.B, numRows int) (*iceio.MemFS, iceberg.DataFile) {
	b.Helper()

	mem := memory.DefaultAllocator
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "file_path", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "pos", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "unused", Type: arrow.BinaryTypes.String, Nullable: false},
	}, nil)
	pathBuilder := array.NewStringBuilder(mem)
	posBuilder := array.NewInt64Builder(mem)
	unusedBuilder := array.NewStringBuilder(mem)
	unusedValue := strings.Repeat("unused-value-", 16)
	for i := range numRows {
		pathBuilder.Append("mem://bucket/data/data.parquet")
		posBuilder.Append(int64(i))
		unusedBuilder.Append(unusedValue)
	}
	paths := pathBuilder.NewStringArray()
	pathBuilder.Release()
	positions := posBuilder.NewInt64Array()
	posBuilder.Release()
	unused := unusedBuilder.NewStringArray()
	unusedBuilder.Release()
	record := array.NewRecordBatch(schema, []arrow.Array{paths, positions, unused}, int64(numRows))
	paths.Release()
	positions.Release()
	unused.Release()
	defer record.Release()
	tbl := array.NewTableFromRecords(schema, []arrow.RecordBatch{record})
	defer tbl.Release()

	deletePath := "mem://bucket/deletes/benchmark.parquet"
	memFS := iceio.NewMemFS()
	fw, err := memFS.Create(context.Background(), deletePath)
	if err != nil {
		b.Fatal(err)
	}
	if err := pqarrow.WriteTable(tbl, fw, int64(numRows),
		parquet.NewWriterProperties(parquet.WithStats(true)),
		pqarrow.DefaultWriterProps()); err != nil {
		_ = fw.Close()
		b.Fatal(err)
	}
	if err := fw.Close(); err != nil {
		b.Fatal(err)
	}

	builder, err := iceberg.NewDataFileBuilder(
		*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
		deletePath, iceberg.ParquetFile, nil, nil, nil, int64(numRows), 128)
	if err != nil {
		b.Fatal(err)
	}

	return memFS, builder.Build()
}

func readDeletesBefore(ctx context.Context, fs iceio.IO, dataFile iceberg.DataFile) (_ map[string]*arrow.Chunked, err error) {
	src, err := tblutils.GetFile(ctx, fs, dataFile, true)
	if err != nil {
		return nil, err
	}
	rdr, err := src.GetReader(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rdr.Close() }()

	tbl, err := rdr.ReadTable(ctx)
	if err != nil {
		return nil, err
	}
	defer tbl.Release()
	tbl, err = array.UnifyTableDicts(compute.GetAllocator(ctx), tbl)
	if err != nil {
		return nil, err
	}
	defer tbl.Release()

	filePathIndex, posIndex, err := tblutils.PositionDeleteColumnIndices(tbl.Schema())
	if err != nil {
		return nil, err
	}

	return groupPosDeletesByFilePath(ctx, tbl.Column(filePathIndex).Data(), tbl.Column(posIndex).Data())
}

func BenchmarkGroupPosDeletesByFilePath(b *testing.B) {
	const numRows = 1_000_000
	const maxBeforePaths = 1_000
	chunkConfigs := []struct {
		name           string
		filePathChunks int
		posChunks      int
	}{
		{name: "1x1", filePathChunks: 1, posChunks: 1},
		{name: "64x65", filePathChunks: 64, posChunks: 65},
	}

	for _, numPaths := range []int{1, 10, 100, 1_000, 10_000} {
		for _, chunks := range chunkConfigs {
			b.Run(fmt.Sprintf("rows=%d/paths=%d/chunks=%s", numRows, numPaths, chunks.name), func(b *testing.B) {
				mem := memory.DefaultAllocator
				pathNames := make([]string, numPaths)
				for i := range numPaths {
					pathNames[i] = fmt.Sprintf("file-%05d.parquet", i)
				}

				filePaths := make([]string, numRows)
				positions := make([]int64, numRows)
				for i := range numRows {
					filePaths[i] = pathNames[i%numPaths]
					positions[i] = int64(i)
				}

				filePathChunks := makeStringChunks(mem, filePaths, chunks.filePathChunks)
				filePathCol := arrow.NewChunked(arrow.BinaryTypes.String, filePathChunks)
				defer func() {
					filePathCol.Release()
					for _, chunk := range filePathChunks {
						chunk.Release()
					}
				}()

				posChunks := makeInt64Chunks(mem, positions, chunks.posChunks)
				posCol := arrow.NewChunked(arrow.PrimitiveTypes.Int64, posChunks)
				defer func() {
					posCol.Release()
					for _, chunk := range posChunks {
						chunk.Release()
					}
				}()

				ctx := compute.WithAllocator(context.Background(), mem)
				b.Run("before", func(b *testing.B) {
					if numPaths > maxBeforePaths {
						b.Skipf("the old implementation would scan about %d rows per iteration", numRows*numPaths)
					}
					benchmarkGroupPosDeletesByFilePath(b, ctx, filePathCol, posCol, groupPosDeletesByFilePathBefore)
				})
				b.Run("after", func(b *testing.B) {
					benchmarkGroupPosDeletesByFilePath(b, ctx, filePathCol, posCol, groupPosDeletesByFilePath)
				})
			})
		}
	}
}

// Position delete files are sorted by (file_path, pos), so rows for one data
// file arrive as one run.
func BenchmarkGroupPosDeletesByFilePathSorted(b *testing.B) {
	const (
		numRows        = 1_000_000
		filePathChunks = 64
		posChunks      = 65
	)
	mem := memory.DefaultAllocator
	ctx := compute.WithAllocator(context.Background(), mem)

	// 250k and 1M paths give runs of 4 rows and 1 row.
	for _, numPaths := range []int{1, 100, 1_000, 10_000, 250_000, 1_000_000} {
		pathNames := make([]string, numPaths)
		for i := range numPaths {
			pathNames[i] = fmt.Sprintf("s3://bucket/table/data/%07d.parquet", i)
		}
		everyTenth := make(map[string]struct{})
		for i := 0; i < numPaths; i += 10 {
			everyTenth[pathNames[i]] = struct{}{}
		}
		filePaths := make([]string, numRows)
		indexes := make([]int32, numRows)
		positions := make([]int64, numRows)
		for i := range numRows {
			pathIdx := i * numPaths / numRows
			filePaths[i] = pathNames[pathIdx]
			indexes[i] = int32(pathIdx)
			positions[i] = int64(i)
		}

		posChunkArrs := makeInt64Chunks(mem, positions, posChunks)
		posCol := arrow.NewChunked(arrow.PrimitiveTypes.Int64, posChunkArrs)

		stringChunks := makeStringChunks(mem, filePaths, filePathChunks)
		stringCol := arrow.NewChunked(arrow.BinaryTypes.String, stringChunks)

		dictType := &arrow.DictionaryType{
			IndexType: arrow.PrimitiveTypes.Int32,
			ValueType: arrow.BinaryTypes.String,
		}
		dictionary := stringArray(mem, pathNames...)
		boundaries := benchmarkChunkBoundaries(numRows, filePathChunks)
		dictChunks := make([]arrow.Array, filePathChunks)
		for i := range filePathChunks {
			chunkIndexes := int32Array(mem, indexes[boundaries[i]:boundaries[i+1]]...)
			dictChunks[i] = array.NewDictionaryArray(dictType, chunkIndexes, dictionary)
			chunkIndexes.Release()
		}
		dictionary.Release()
		dictCol := arrow.NewChunked(dictType, dictChunks)

		for _, layout := range []struct {
			name string
			col  *arrow.Chunked
		}{
			{name: "string", col: stringCol},
			{name: "dictionary", col: dictCol},
		} {
			for _, targets := range []struct {
				name string
				set  map[string]struct{}
			}{
				{name: "none"},
				{name: "tenth", set: everyTenth},
				{name: "absent", set: map[string]struct{}{"s3://bucket/table/data/absent.parquet": {}}},
			} {
				name := fmt.Sprintf("rows=%d/paths=%d/layout=%s/targets=%s", numRows, numPaths, layout.name, targets.name)
				b.Run(name, func(b *testing.B) {
					benchmarkGroupPosDeletesByFilePath(b, ctx, layout.col, posCol, groupPosDeletesForTargets(targets.set))
				})
			}
		}

		for _, col := range []*arrow.Chunked{posCol, stringCol, dictCol} {
			col.Release()
		}
		for _, chunks := range [][]arrow.Array{posChunkArrs, stringChunks, dictChunks} {
			for _, chunk := range chunks {
				chunk.Release()
			}
		}
	}

	// 8 one-row runs, then one long run, repeated.
	for _, longRun := range []int{1024, 4096} {
		filePaths := make([]string, 0, numRows)
		positions := make([]int64, numRows)
		for i := 0; len(filePaths) < numRows; i++ {
			name := fmt.Sprintf("s3://bucket/table/data/%07d.parquet", i)
			count := 1
			if i%9 == 8 {
				count = longRun
			}
			for range min(count, numRows-len(filePaths)) {
				filePaths = append(filePaths, name)
			}
		}
		for i := range numRows {
			positions[i] = int64(i)
		}

		posChunkArrs := makeInt64Chunks(mem, positions, posChunks)
		posCol := arrow.NewChunked(arrow.PrimitiveTypes.Int64, posChunkArrs)
		stringChunks := makeStringChunks(mem, filePaths, filePathChunks)
		stringCol := arrow.NewChunked(arrow.BinaryTypes.String, stringChunks)

		name := fmt.Sprintf("rows=%d/mixed=8x1+1x%d/layout=string/targets=none", numRows, longRun)
		b.Run(name, func(b *testing.B) {
			benchmarkGroupPosDeletesByFilePath(b, ctx, stringCol, posCol, groupPosDeletesForTargets(nil))
		})

		posCol.Release()
		stringCol.Release()
		for _, chunk := range append(posChunkArrs, stringChunks...) {
			chunk.Release()
		}
	}
}

func groupPosDeletesForTargets(targets map[string]struct{}) func(context.Context, *arrow.Chunked, *arrow.Chunked) (map[string]*arrow.Chunked, error) {
	return func(ctx context.Context, filePathCol, posCol *arrow.Chunked) (map[string]*arrow.Chunked, error) {
		acc := newPosDeleteAccumulator(ctx, targets)
		if err := acc.appendChunked(ctx, filePathCol, posCol); err != nil {
			acc.release()

			return nil, err
		}

		return acc.finish(), nil
	}
}

func benchmarkGroupPosDeletesByFilePath(
	b *testing.B,
	ctx context.Context,
	filePathCol, posCol *arrow.Chunked,
	group func(context.Context, *arrow.Chunked, *arrow.Chunked) (map[string]*arrow.Chunked, error),
) {
	b.Helper()
	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		deletes, err := group(ctx, filePathCol, posCol)
		if err != nil {
			b.Fatal(err)
		}
		releasePosDeletes(deletes)
	}
}

// groupPosDeletesByFilePathBefore is the scan-per-path implementation that
// was replaced by groupPosDeletesByFilePath. Keep it in the benchmark so
// before/after numbers remain reproducible from a single checkout.
func groupPosDeletesByFilePathBefore(ctx context.Context, filePathCol, posCol *arrow.Chunked) (map[string]*arrow.Chunked, error) {
	filePaths := compute.NewDatum(filePathCol)
	unique, err := compute.Unique(ctx, filePaths)
	filePaths.Release()
	if err != nil {
		return nil, err
	}

	result, ok := unique.(*compute.ArrayDatum)
	if !ok {
		unique.Release()

		return nil, fmt.Errorf("unique file_path result is %s", unique.Kind())
	}

	uniquePaths := result.MakeArray()
	unique.Release()
	defer uniquePaths.Release()

	paths, err := tblutils.FilePathValues(uniquePaths)
	if err != nil {
		return nil, err
	}

	results := make(map[string]*arrow.Chunked, uniquePaths.Len())
	for i := range uniquePaths.Len() {
		sc, err := scalar.GetScalar(uniquePaths, i)
		if err != nil {
			releasePosDeletes(results)

			return nil, err
		}
		scDatum := compute.NewDatum(sc)
		if releasable, ok := sc.(scalar.Releasable); ok {
			releasable.Release()
		}

		mask, err := compute.CallFunction(ctx, "equal", nil,
			compute.NewDatumWithoutOwning(filePathCol), scDatum)
		scDatum.Release()
		if err != nil {
			releasePosDeletes(results)

			return nil, err
		}

		filtered, err := compute.Filter(ctx, compute.NewDatumWithoutOwning(posCol),
			mask, *compute.DefaultFilterOptions())
		mask.Release()
		if err != nil {
			releasePosDeletes(results)

			return nil, err
		}

		filteredChunked, ok := filtered.(*compute.ChunkedDatum)
		if !ok {
			filtered.Release()
			releasePosDeletes(results)

			return nil, fmt.Errorf("filtered position delete result is %s", filtered.Kind())
		}
		filteredChunked.Value.Retain()
		results[paths.Value(i)] = filteredChunked.Value
		filtered.Release()
	}

	return results, nil
}

func makeStringChunks(mem memory.Allocator, values []string, numChunks int) []arrow.Array {
	boundaries := benchmarkChunkBoundaries(len(values), numChunks)
	chunks := make([]arrow.Array, numChunks)
	for i := range numChunks {
		chunks[i] = stringArray(mem, values[boundaries[i]:boundaries[i+1]]...)
	}

	return chunks
}

func makeInt64Chunks(mem memory.Allocator, values []int64, numChunks int) []arrow.Array {
	boundaries := benchmarkChunkBoundaries(len(values), numChunks)
	chunks := make([]arrow.Array, numChunks)
	for i := range numChunks {
		chunks[i] = int64Array(mem, values[boundaries[i]:boundaries[i+1]]...)
	}

	return chunks
}

func benchmarkChunkBoundaries(length, numChunks int) []int {
	boundaries := make([]int, numChunks+1)
	for i := range boundaries {
		boundaries[i] = i * length / numChunks
	}

	return boundaries
}

func BenchmarkProcessPositionalDeletes(b *testing.B) {
	const numRows = 64 * 1024
	deleteHeavy := benchmarkPositionalDeleteSet(numRows, numRows-1)
	allDeleted := benchmarkPositionalDeleteSet(numRows)

	for _, tc := range []struct {
		name    string
		deletes set[int64]
	}{
		{name: "clean", deletes: set[int64]{numRows: {}}},
		{name: "partial", deletes: set[int64]{numRows / 2: {}}},
		{name: "delete-heavy", deletes: deleteHeavy},
		{name: "all-deleted", deletes: allDeleted},
	} {
		b.Run(tc.name, func(b *testing.B) {
			batch := benchmarkPositionalDeleteBatch(memory.DefaultAllocator, numRows)
			defer batch.Release()

			ctx := context.Background()
			b.ReportAllocs()
			b.ResetTimer()

			for b.Loop() {
				process := processPositionalDeletes(ctx, tc.deletes, (&rowPositionSource{}).cursor())
				batch.Retain()
				out, err := process(batch)
				if err != nil {
					b.Fatal(err)
				}
				out.Release()
			}
		})
	}
}

func BenchmarkCollectPosDeletes(b *testing.B) {
	for _, tc := range []struct {
		name      string
		numRows   int
		numChunks int
		position  func(i int) int64
	}{
		{name: "rows=8/sorted", numRows: 8, numChunks: 1, position: func(i int) int64 { return int64(i) }},
		{name: "rows=1M/chunks=16/sorted", numRows: 1_000_000, numChunks: 16, position: func(i int) int64 { return int64(i) }},
		{name: "rows=1M/chunks=16/duplicate", numRows: 1_000_000, numChunks: 16, position: func(int) int64 { return 0 }},
		{name: "rows=1M/chunks=16/shuffled", numRows: 1_000_000, numChunks: 16, position: func(i int) int64 { return int64(i*7919) % 1_000_000 }},
		{name: "rows=1M/two-buckets", numRows: 1_000_000, numChunks: 4, position: func(i int) int64 { return 1<<32 - 500_000 + int64(i) }},
	} {
		b.Run(tc.name, func(b *testing.B) {
			values := make([]int64, tc.numRows)
			for i := range values {
				values[i] = tc.position(i)
			}
			chunks := makeInt64Chunks(memory.DefaultAllocator, values, tc.numChunks)
			posCol := arrow.NewChunked(arrow.PrimitiveTypes.Int64, chunks)
			defer func() {
				posCol.Release()
				for _, chunk := range chunks {
					chunk.Release()
				}
			}()

			b.Run("positions", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if _, err := collectPosDeletePositions(positionDeletes{posCol}); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run("bitmap", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if _, err := collectPosDeleteBitmap(positionDeletes{posCol}); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

func benchmarkPositionalDeleteSet(numRows int64, survivors ...int64) set[int64] {
	deletes := make(set[int64], int(numRows))
	for i := range numRows {
		deletes[i] = struct{}{}
	}
	for _, pos := range survivors {
		delete(deletes, pos)
	}

	return deletes
}

func benchmarkPositionalDeleteBatch(mem memory.Allocator, numRows int64) arrow.RecordBatch {
	bldr := array.NewInt64Builder(mem)
	defer bldr.Release()
	bldr.Reserve(int(numRows))
	for i := range numRows {
		bldr.Append(i)
	}

	values := bldr.NewArray()
	defer values.Release()

	schema := arrow.NewSchema([]arrow.Field{{
		Name: "value", Type: arrow.PrimitiveTypes.Int64, Nullable: false,
	}}, nil)

	return array.NewRecordBatch(schema, []arrow.Array{values}, numRows)
}
