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
	"io/fs"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/artie-labs/iceberg-go/table/dv"
	"github.com/stretchr/testify/require"
)

// writeGroupedIDParquet writes ids [0, groups*rowsPerGroup) in row groups of
// rowsPerGroup rows, so each id equals its file position.
func writeGroupedIDParquet(tb testing.TB, path string, groups, rowsPerGroup int, count int64) iceberg.DataFile {
	tb.Helper()

	arrSchema := arrow.NewSchema([]arrow.Field{{
		Name:     "id",
		Type:     arrow.PrimitiveTypes.Int64,
		Metadata: arrow.MetadataFrom(map[string]string{ArrowParquetFieldIDKey: "1"}),
	}}, nil)
	bldr := array.NewInt64Builder(memory.DefaultAllocator)
	defer bldr.Release()
	for i := range groups * rowsPerGroup {
		bldr.Append(int64(i))
	}
	col := bldr.NewArray()
	defer col.Release()
	rec := array.NewRecordBatch(arrSchema, []arrow.Array{col}, int64(col.Len()))
	defer rec.Release()
	tbl := array.NewTableFromRecords(arrSchema, []arrow.RecordBatch{rec})
	defer tbl.Release()

	fs := iceio.LocalFS{}
	fo, err := fs.Create(context.Background(), path)
	require.NoError(tb, err)
	props := parquet.NewWriterProperties(parquet.WithMaxRowGroupLength(int64(rowsPerGroup)))
	// WriteTable closes fo.
	require.NoError(tb, pqarrow.WriteTable(tbl, fo, int64(rowsPerGroup), props, pqarrow.DefaultWriterProps()))

	return &mockDataFile{path: path, contentType: iceberg.EntryContentData, format: iceberg.ParquetFile, count: count}
}

func writeDeletionVector(tb testing.TB, dataPath string, positions []int64) iceberg.DataFile {
	tb.Helper()

	w := dv.NewDVWriter(iceio.LocalFS{}, func(int32) *iceberg.PartitionSpec { return iceberg.UnpartitionedSpec })
	require.NoError(tb, w.Add(dataPath, positions, 0, nil))
	files, err := w.Flush(context.Background(), dataPath+".puffin")
	require.NoError(tb, err)
	require.Len(tb, files, 1)

	return files[0]
}

func writePositionDeletes(tb testing.TB, dataPath string, positions []int64) iceberg.DataFile {
	tb.Helper()

	bldr := array.NewRecordBuilder(memory.DefaultAllocator, PositionalDeleteArrowSchema)
	defer bldr.Release()
	for _, p := range positions {
		bldr.Field(0).(*array.StringBuilder).Append(dataPath)
		bldr.Field(1).(*array.Int64Builder).Append(p)
	}
	rec := bldr.NewRecordBatch()
	defer rec.Release()
	tbl := array.NewTableFromRecords(PositionalDeleteArrowSchema, []arrow.RecordBatch{rec})
	defer tbl.Release()
	deletePath := dataPath + ".deletes.parquet"
	fo, err := iceio.LocalFS{}.Create(context.Background(), deletePath)
	require.NoError(tb, err)
	require.NoError(tb, pqarrow.WriteTable(tbl, fo, tbl.NumRows(), nil, pqarrow.DefaultWriterProps()))

	builder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
		deletePath, iceberg.ParquetFile, nil, nil, nil, int64(len(positions)), 1024)
	require.NoError(tb, err)

	return builder.Build()
}

func positionRange(start, end int64) []int64 {
	out := make([]int64, 0, end-start)
	for p := start; p < end; p++ {
		out = append(out, p)
	}

	return out
}

func newDeletedRowGroupsScan(tb testing.TB) *arrowScan {
	tb.Helper()

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true})
	meta, err := NewMetadata(schema, iceberg.UnpartitionedSpec, UnsortedSortOrder, tb.TempDir(),
		iceberg.Properties{PropertyFormatVersion: "3"})
	require.NoError(tb, err)

	return &arrowScan{
		fs:              iceio.LocalFS{},
		metadata:        meta,
		scanSchema:      schema,
		projectedSchema: schema,
		boundRowFilter:  iceberg.AlwaysTrue{},
		rowLimit:        -1,
		concurrency:     1,
	}
}

func scanIDs(tb testing.TB, scan *arrowScan, tasks []FileScanTask) []int64 {
	tb.Helper()

	_, records, err := scan.GetRecords(context.Background(), tasks)
	require.NoError(tb, err)
	var ids []int64
	for rec, err := range records {
		require.NoError(tb, err)
		col := rec.Column(0).(*array.Int64)
		ids = append(ids, col.Int64Values()...)
		rec.Release()
	}
	slices.Sort(ids)

	return ids
}

func TestScanSkipsFullyDeletedRowGroups(t *testing.T) {
	t.Run("deletion vector drops a whole group and part of the next", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "data.parquet")
		data := writeGroupedIDParquet(t, path, 4, 10, 40)
		deletes := append(positionRange(10, 20), 25)
		dvFile := writeDeletionVector(t, path, deletes)

		got := scanIDs(t, newDeletedRowGroupsScan(t),
			[]FileScanTask{{File: data, DeletionVectorFiles: []iceberg.DataFile{dvFile}}})

		want := slices.DeleteFunc(positionRange(0, 40), func(p int64) bool { return slices.Contains(deletes, p) })
		require.Equal(t, want, got)
	})

	t.Run("position deletes drop a whole group and part of the next", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "data.parquet")
		data := writeGroupedIDParquet(t, path, 4, 10, 40)
		deletes := append(positionRange(10, 20), 25)

		got := scanIDs(t, newDeletedRowGroupsScan(t), []FileScanTask{{
			File:        data,
			DeleteFiles: []iceberg.DataFile{writePositionDeletes(t, path, deletes)},
		}})

		want := slices.DeleteFunc(positionRange(0, 40), func(p int64) bool { return slices.Contains(deletes, p) })
		require.Equal(t, want, got)
	})

	t.Run("deletion vector with a group pruned by statistics", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "data.parquet")
		data := writeGroupedIDParquet(t, path, 4, 10, 40)
		deletes := append(positionRange(10, 20), 25, 33)
		dvFile := writeDeletionVector(t, path, deletes)
		scan := newDeletedRowGroupsScan(t)
		filter, err := iceberg.BindExpr(scan.scanSchema, iceberg.GreaterThanEqual(iceberg.Reference("id"), int64(10)), true)
		require.NoError(t, err)
		scan.boundRowFilter = filter

		got := scanIDs(t, scan, []FileScanTask{{File: data, DeletionVectorFiles: []iceberg.DataFile{dvFile}}})

		want := slices.DeleteFunc(positionRange(20, 40), func(p int64) bool { return slices.Contains(deletes, p) })
		require.Equal(t, want, got)
	})

	t.Run("every group deleted, next task still read", func(t *testing.T) {
		dir := t.TempDir()
		deletedPath := filepath.Join(dir, "deleted.parquet")
		deleted := writeGroupedIDParquet(t, deletedPath, 4, 10, 40)
		dvFile := writeDeletionVector(t, deletedPath, positionRange(0, 40))
		kept := writeGroupedIDParquet(t, filepath.Join(dir, "kept.parquet"), 2, 10, 20)

		got := scanIDs(t, newDeletedRowGroupsScan(t), []FileScanTask{
			{File: deleted, DeletionVectorFiles: []iceberg.DataFile{dvFile}},
			{File: kept},
		})

		require.Equal(t, positionRange(0, 20), got)
	})

	t.Run("deletion vector keeps rows past a stale row count", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "data.parquet")
		data := writeGroupedIDParquet(t, path, 4, 10, 20)
		dvFile := writeDeletionVector(t, path, positionRange(10, 40))

		got := scanIDs(t, newDeletedRowGroupsScan(t),
			[]FileScanTask{{File: data, DeletionVectorFiles: []iceberg.DataFile{dvFile}}})

		require.Equal(t, append(positionRange(0, 10), positionRange(20, 40)...), got)
	})
}

func TestScanSkipsFullyDeletedFiles(t *testing.T) {
	// The fully deleted file does not exist, so the scan fails if it opens it.
	missingFile := func(dir string) iceberg.DataFile {
		return &mockDataFile{path: filepath.Join(dir, "missing.parquet"), contentType: iceberg.EntryContentData, format: iceberg.ParquetFile, count: 40}
	}

	t.Run("deletion vector covers a file, next file partly deleted", func(t *testing.T) {
		dir := t.TempDir()
		deleted := missingFile(dir)
		keptPath := filepath.Join(dir, "kept.parquet")
		kept := writeGroupedIDParquet(t, keptPath, 2, 10, 20)

		got := scanIDs(t, newDeletedRowGroupsScan(t), []FileScanTask{
			{File: deleted, DeletionVectorFiles: []iceberg.DataFile{writeDeletionVector(t, deleted.FilePath(), positionRange(0, 40))}},
			{File: kept, DeletionVectorFiles: []iceberg.DataFile{writeDeletionVector(t, keptPath, []int64{3})}},
		})

		require.Equal(t, slices.Delete(positionRange(0, 20), 3, 4), got)
	})

	t.Run("position deletes cover a file, next file partly deleted", func(t *testing.T) {
		dir := t.TempDir()
		deleted := missingFile(dir)
		keptPath := filepath.Join(dir, "kept.parquet")
		kept := writeGroupedIDParquet(t, keptPath, 2, 10, 20)

		got := scanIDs(t, newDeletedRowGroupsScan(t), []FileScanTask{
			{File: deleted, DeleteFiles: []iceberg.DataFile{writePositionDeletes(t, deleted.FilePath(), positionRange(0, 40))}},
			{File: kept, DeleteFiles: []iceberg.DataFile{writePositionDeletes(t, keptPath, []int64{3})}},
		})

		require.Equal(t, slices.Delete(positionRange(0, 20), 3, 4), got)
	})

	t.Run("zero row count still reads the file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "data.parquet")
		data := writeGroupedIDParquet(t, path, 2, 10, 0)

		got := scanIDs(t, newDeletedRowGroupsScan(t),
			[]FileScanTask{{File: data, DeletionVectorFiles: []iceberg.DataFile{writeDeletionVector(t, path, positionRange(0, 20))}}})

		require.Equal(t, positionRange(0, 20), got)
	})

	t.Run("enough deletes with a gap still reads the file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "data.parquet")
		data := writeGroupedIDParquet(t, path, 2, 10, 20)
		deletes := append(positionRange(0, 10), positionRange(11, 21)...)

		got := scanIDs(t, newDeletedRowGroupsScan(t),
			[]FileScanTask{{File: data, DeletionVectorFiles: []iceberg.DataFile{writeDeletionVector(t, path, deletes)}}})

		require.Equal(t, []int64{10}, got)
	})

	t.Run("deletion vector over a stale row count drops the rows past it", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "data.parquet")
		data := writeGroupedIDParquet(t, path, 4, 10, 20)

		got := scanIDs(t, newDeletedRowGroupsScan(t),
			[]FileScanTask{{File: data, DeletionVectorFiles: []iceberg.DataFile{writeDeletionVector(t, path, positionRange(0, 20))}}})

		require.Empty(t, got)
	})

	t.Run("position deletes over a stale row count drop the rows past it", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "data.parquet")
		data := writeGroupedIDParquet(t, path, 4, 10, 20)

		got := scanIDs(t, newDeletedRowGroupsScan(t),
			[]FileScanTask{{File: data, DeleteFiles: []iceberg.DataFile{writePositionDeletes(t, path, positionRange(0, 20))}}})

		require.Empty(t, got)
	})

	t.Run("non-Parquet file is still opened", func(t *testing.T) {
		deleted := missingFile(t.TempDir())
		deleted.(*mockDataFile).format = iceberg.OrcFile

		err := scanErr(newDeletedRowGroupsScan(t), []FileScanTask{
			{File: deleted, DeletionVectorFiles: []iceberg.DataFile{writeDeletionVector(t, deleted.FilePath(), positionRange(0, 40))}},
		})

		require.ErrorContains(t, err, "unsupported data file format")
	})

	t.Run("row lineage projection still opens the file", func(t *testing.T) {
		deleted := missingFile(t.TempDir())
		scan := newDeletedRowGroupsScan(t)
		scan.projectedSchema = iceberg.SchemaWithRowLineage(scan.projectedSchema)

		err := scanErr(scan, []FileScanTask{
			{File: deleted, DeletionVectorFiles: []iceberg.DataFile{writeDeletionVector(t, deleted.FilePath(), positionRange(0, 40))}},
		})

		require.ErrorIs(t, err, fs.ErrNotExist)
	})
}

func scanErr(scan *arrowScan, tasks []FileScanTask) error {
	_, records, err := scan.GetRecords(context.Background(), tasks)
	if err != nil {
		return err
	}
	for rec, err := range records {
		if err != nil {
			return err
		}
		rec.Release()
	}

	return nil
}

// BenchmarkArrowScanFullyDeletedFiles scans many small files whose deletes
// cover every row, next to one partly deleted file.
func BenchmarkArrowScanFullyDeletedFiles(b *testing.B) {
	const (
		files  = 64
		rows   = 1024
		partly = files - 1
	)
	dir := b.TempDir()
	dvTasks := make([]FileScanTask, 0, files)
	posTasks := make([]FileScanTask, 0, files)
	for i := range files {
		path := filepath.Join(dir, strconv.Itoa(i)+".parquet")
		data := writeGroupedIDParquet(b, path, 1, rows, rows)
		deletes := positionRange(0, rows)
		if i == partly {
			deletes = positionRange(0, rows/2)
		}
		dvTasks = append(dvTasks, FileScanTask{File: data, DeletionVectorFiles: []iceberg.DataFile{writeDeletionVector(b, path, deletes)}})
		posTasks = append(posTasks, FileScanTask{File: data, DeleteFiles: []iceberg.DataFile{writePositionDeletes(b, path, deletes)}})
	}

	b.Run("dv", func(b *testing.B) { benchmarkScanRows(b, dvTasks, rows/2) })
	b.Run("pos", func(b *testing.B) { benchmarkScanRows(b, posTasks, rows/2) })
}

func BenchmarkArrowScanFullyDeletedRowGroups(b *testing.B) {
	const (
		groups       = 16
		rowsPerGroup = 32768
		rowCount     = groups * rowsPerGroup
	)
	dir := b.TempDir()
	for _, tc := range []struct {
		name    string
		deletes []int64
	}{
		{name: "most_groups_deleted", deletes: positionRange(0, rowCount-2*rowsPerGroup)},
		{name: "sparse_deletes", deletes: slices.DeleteFunc(positionRange(0, rowCount), func(p int64) bool { return p%100 != 0 })},
		{name: "one_group_plus_sparse", deletes: slices.DeleteFunc(positionRange(0, rowCount), func(p int64) bool { return p >= rowsPerGroup && p%100 != 0 })},
	} {
		path := filepath.Join(dir, tc.name+".parquet")
		data := writeGroupedIDParquet(b, path, groups, rowsPerGroup, rowCount)
		wantRows := rowCount - len(tc.deletes)
		b.Run(tc.name+"/dv", func(b *testing.B) {
			benchmarkScanRows(b, []FileScanTask{{File: data, DeletionVectorFiles: []iceberg.DataFile{writeDeletionVector(b, path, tc.deletes)}}}, wantRows)
		})
		b.Run(tc.name+"/pos", func(b *testing.B) {
			benchmarkScanRows(b, []FileScanTask{{File: data, DeleteFiles: []iceberg.DataFile{writePositionDeletes(b, path, tc.deletes)}}}, wantRows)
		})
	}
}

func benchmarkScanRows(b *testing.B, tasks []FileScanTask, wantRows int) {
	scan := newDeletedRowGroupsScan(b)
	b.ReportAllocs()
	for b.Loop() {
		_, records, err := scan.GetRecords(context.Background(), tasks)
		if err != nil {
			b.Fatal(err)
		}
		var rows int
		for rec, err := range records {
			if err != nil {
				b.Fatal(err)
			}
			rows += int(rec.NumRows())
			rec.Release()
		}
		if rows != wantRows {
			b.Fatalf("got %d rows, want %d", rows, wantRows)
		}
	}
}
