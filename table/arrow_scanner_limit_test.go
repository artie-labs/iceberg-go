// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package table

import (
	"bytes"
	"context"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/stretchr/testify/require"
)

// writeLimitTestFile writes values start..start+count-1 to path in row
// groups of rowGroupRows and returns the file with its split offsets.
func writeLimitTestFile(t *testing.T, fs *iceio.MemFS, path string, start, count, rowGroupRows int) iceberg.DataFile {
	t.Helper()

	arrowSchema := arrow.NewSchema([]arrow.Field{{
		Name:     "value",
		Type:     arrow.PrimitiveTypes.Int64,
		Metadata: arrow.MetadataFrom(map[string]string{ArrowParquetFieldIDKey: "1"}),
	}}, nil)
	bldr := array.NewInt64Builder(memory.DefaultAllocator)
	defer bldr.Release()
	for i := range count {
		bldr.Append(int64(start + i))
	}
	values := bldr.NewArray()
	defer values.Release()
	rec := array.NewRecordBatch(arrowSchema, []arrow.Array{values}, int64(count))
	defer rec.Release()
	tbl := array.NewTableFromRecords(arrowSchema, []arrow.RecordBatch{rec})
	defer tbl.Release()

	var buf bytes.Buffer
	require.NoError(t, pqarrow.WriteTable(tbl, &buf, int64(rowGroupRows),
		parquet.NewWriterProperties(parquet.WithStats(true)), pqarrow.DefaultWriterProps()))
	require.NoError(t, fs.WriteFile(context.Background(), path, buf.Bytes()))

	rdr, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	offsets := make([]int64, rdr.NumRowGroups())
	for i := range offsets {
		offsets[i] = rdr.MetaData().RowGroup(i).FileOffset()
	}
	require.NoError(t, rdr.Close())

	builder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
		path, iceberg.ParquetFile, nil, nil, nil, int64(count), int64(buf.Len()))
	require.NoError(t, err)

	return builder.SplitOffsets(offsets).Build()
}

func TestArrowScanRowLimitBatchSize(t *testing.T) {
	schema := iceberg.NewSchema(1, iceberg.NestedField{
		ID: 1, Name: "value", Type: iceberg.PrimitiveTypes.Int64,
	})
	metadata, err := NewMetadata(schema, iceberg.UnpartitionedSpec,
		UnsortedSortOrder, "mem://bucket/table", nil)
	require.NoError(t, err)

	fs := iceio.NewMemFS()
	fileA := writeLimitTestFile(t, fs, "mem://bucket/data/a.parquet", 0, 5000, 5000)
	fileB := writeLimitTestFile(t, fs, "mem://bucket/data/b.parquet", 5000, 5000, 5000)
	twoFiles := []FileScanTask{{File: fileA}, {File: fileB}}

	splitFile := writeLimitTestFile(t, fs, "mem://bucket/data/split.parquet", 0, 5000, 2500)
	splitTasks, split := splitParquetScanTask(
		FileScanTask{File: splitFile, Length: splitFile.FileSizeBytes()}, 1)
	require.True(t, split)
	require.Len(t, splitTasks, 2)

	const deletePath = "mem://bucket/deletes/a.parquet"
	writePosDeleteParquetToMemFS(t, fs, deletePath,
		`[{"file_path":"mem://bucket/data/a.parquet","pos":0},{"file_path":"mem://bucket/data/a.parquet","pos":2500}]`)
	withDeletes := []FileScanTask{
		{File: fileA, DeleteFiles: []iceberg.DataFile{newPosDeleteFile(t, deletePath, 2, 128)}},
		{File: fileB},
	}

	valueFilter, err := iceberg.BindExpr(schema,
		iceberg.GreaterThanEqual(iceberg.Reference("value"), int64(0)), true)
	require.NoError(t, err)

	valueRange := func(from, to int64) []int64 {
		var out []int64
		for v := from; v < to; v++ {
			out = append(out, v)
		}

		return out
	}
	deletedValues := append(valueRange(1, 2500), valueRange(2501, 3002)...)

	for _, tc := range []struct {
		name           string
		tasks          []FileScanTask
		filter         iceberg.BooleanExpression
		limit          int64
		arrowBatchSize int
		wantBatchSize  int64
		want           []int64
	}{
		{name: "tiny limit uses the floor", tasks: twoFiles, limit: 10, wantBatchSize: 1024, want: valueRange(0, 10)},
		{name: "limit smaller than a batch", tasks: twoFiles, limit: 3000, wantBatchSize: 4096, want: valueRange(0, 3000)},
		{name: "limit spanning files", tasks: twoFiles, limit: 6000, wantBatchSize: 8192, want: valueRange(0, 6000)},
		{name: "split tasks", tasks: splitTasks, limit: 2600, wantBatchSize: 4096, want: valueRange(0, 2600)},
		{name: "explicit batch size kept", tasks: twoFiles, limit: 3000, arrowBatchSize: 4000, want: valueRange(0, 3000)},
		{name: "deletes keep configured size", tasks: withDeletes, limit: 3000, want: deletedValues},
		{name: "row filter keeps configured size", tasks: twoFiles, filter: valueFilter, limit: 3000, want: valueRange(0, 3000)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)
			ctx := compute.WithAllocator(t.Context(), mem)

			filter := tc.filter
			if filter == nil {
				filter = iceberg.AlwaysTrue{}
			}
			scan := &arrowScan{
				metadata:        metadata,
				fs:              fs,
				scanSchema:      schema,
				projectedSchema: schema,
				boundRowFilter:  filter,
				caseSensitive:   true,
				rowLimit:        tc.limit,
				arrowBatchSize:  tc.arrowBatchSize,
				concurrency:     2,
			}
			_, records, err := scan.GetRecords(ctx, tc.tasks)
			require.NoError(t, err)

			var got []int64
			for rec, err := range records {
				require.NoError(t, err)
				got = append(got, rec.Column(0).(*array.Int64).Int64Values()...)
				rec.Release()
			}

			var batchSize int64
			if scan.limitedReadConfig != nil {
				batchSize = scan.limitedReadConfig.BatchSize
			}
			require.Equal(t, tc.wantBatchSize, batchSize)
			require.Equal(t, tc.want, got)
		})
	}
}
