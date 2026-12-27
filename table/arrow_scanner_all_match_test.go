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
	"path/filepath"
	"strconv"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/stretchr/testify/require"
)

// writeAllMatchParquet writes rows in row groups of four.
func writeAllMatchParquet(t *testing.T, arrowSchema *arrow.Schema, rows string, opts ...parquet.WriterProperty) iceberg.DataFile {
	rec := mustLoadRecordBatchFromJSON(arrowSchema, rows)
	defer rec.Release()
	tbl := array.NewTableFromRecords(arrowSchema, []arrow.RecordBatch{rec})
	defer tbl.Release()

	var buf bytes.Buffer
	opts = append([]parquet.WriterProperty{parquet.WithStats(true), parquet.WithMaxRowGroupLength(4)}, opts...)
	props := parquet.NewWriterProperties(opts...)
	require.NoError(t, pqarrow.WriteTable(tbl, &buf, 4, props, pqarrow.DefaultWriterProps()))

	path := filepath.Join(t.TempDir(), "data.parquet")
	require.NoError(t, iceio.LocalFS{}.WriteFile(context.Background(), path, buf.Bytes()))
	builder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
		path, iceberg.ParquetFile, nil, nil, nil, rec.NumRows(), int64(buf.Len()))
	require.NoError(t, err)

	return builder.Build()
}

func scanAllMatch(t *testing.T, schema *iceberg.Schema, filter iceberg.BooleanExpression, batchSize int, task FileScanTask) ([]int64, error) {
	metadata, err := NewMetadata(schema, iceberg.UnpartitionedSpec, UnsortedSortOrder, t.TempDir(), nil)
	require.NoError(t, err)
	bound, err := iceberg.BindExpr(schema, filter, true)
	require.NoError(t, err)
	scan := &arrowScan{
		fs:              iceio.LocalFS{},
		metadata:        metadata,
		scanSchema:      schema,
		projectedSchema: schema,
		boundRowFilter:  bound,
		caseSensitive:   true,
		rowLimit:        -1,
		concurrency:     1,
		arrowBatchSize:  batchSize,
	}
	_, records, err := scan.GetRecords(context.Background(), []FileScanTask{task})
	if err != nil {
		return nil, err
	}

	var ids []int64
	for r, err := range records {
		if err != nil {
			return nil, err
		}
		ids = append(ids, r.Column(0).(*array.Int64).Int64Values()...)
		r.Release()
	}

	return ids, nil
}

func TestScanSkipsFilterOnlyForProvenRowGroups(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "x", Type: iceberg.PrimitiveTypes.Int64},
	)
	arrowSchema, err := SchemaToArrowSchema(schema, nil, true, false)
	require.NoError(t, err)

	// The first group has a null above the literal, the second is proven, the
	// third holds the literal.
	data := writeAllMatchParquet(t, arrowSchema, `[
		{"id": 0, "x": 10}, {"id": 1, "x": null}, {"id": 2, "x": 11}, {"id": 3, "x": 12},
		{"id": 4, "x": 20}, {"id": 5, "x": 21}, {"id": 6, "x": 22}, {"id": 7, "x": 23},
		{"id": 8, "x": 5}, {"id": 9, "x": 30}, {"id": 10, "x": 31}, {"id": 11, "x": 32}
	]`)
	filter := iceberg.NotEqualTo(iceberg.Reference("x"), int64(5))

	for _, batchSize := range []int{2, 3, 4} {
		t.Run("batch size "+strconv.Itoa(batchSize), func(t *testing.T) {
			ids, err := scanAllMatch(t, schema, filter, batchSize, FileScanTask{File: data})
			require.NoError(t, err)
			require.Equal(t, []int64{0, 2, 3, 4, 5, 6, 7, 9, 10, 11}, ids)
		})
		t.Run("batch size "+strconv.Itoa(batchSize)+" with position deletes", func(t *testing.T) {
			task := FileScanTask{File: data, DeleteFiles: []iceberg.DataFile{
				writePositionDeletes(t, data.FilePath(), []int64{3, 5}),
			}}
			ids, err := scanAllMatch(t, schema, filter, batchSize, task)
			require.NoError(t, err)
			require.Equal(t, []int64{0, 2, 4, 6, 7, 9, 10, 11}, ids)
		})
	}
}

// Statistics may only save work: a scan returns the same rows without them,
// whatever the filter and wherever the nulls and NaNs are.
func TestScanFilterSameRowsWithoutStatistics(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "s", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 3, Name: "f", Type: iceberg.PrimitiveTypes.Float64},
	)
	arrowSchema, err := SchemaToArrowSchema(schema, nil, true, false)
	require.NoError(t, err)
	// After the first group, one group has nulls beside values, one has none,
	// one has only nulls and one has a NaN.
	const rows = `[
		{"id": 0, "s": "a", "f": 1}, {"id": 1, "s": "b", "f": 2}, {"id": 2, "s": "b", "f": 3}, {"id": 3, "s": null, "f": null},
		{"id": 4, "s": "b", "f": 5}, {"id": 5, "s": null, "f": null}, {"id": 6, "s": "c", "f": 6}, {"id": 7, "s": "c", "f": 7},
		{"id": 8, "s": "b", "f": 5}, {"id": 9, "s": "b", "f": 5}, {"id": 10, "s": "b", "f": 5}, {"id": 11, "s": "b", "f": 5},
		{"id": 12, "s": null, "f": null}, {"id": 13, "s": null, "f": null}, {"id": 14, "s": null, "f": null}, {"id": 15, "s": null, "f": null},
		{"id": 16, "s": "d", "f": 8}, {"id": 17, "s": "d", "f": "NaN"}, {"id": 18, "s": "da", "f": 9}, {"id": 19, "s": "db", "f": 9}
	]`
	withStats := writeAllMatchParquet(t, arrowSchema, rows)
	without := writeAllMatchParquet(t, arrowSchema, rows, parquet.WithStats(false), parquet.WithDictionaryDefault(false))

	s, f := iceberg.Reference("s"), iceberg.Reference("f")
	for _, filter := range []iceberg.BooleanExpression{
		iceberg.IsNull(s), iceberg.NotNull(s), iceberg.IsNaN(f), iceberg.NotNaN(f),
		iceberg.EqualTo(s, "b"), iceberg.NotEqualTo(s, "a"), iceberg.EqualTo(f, 5.0), iceberg.NotEqualTo(f, 1.0),
		iceberg.LessThan(f, 100.0), iceberg.LessThanEqual(f, 5.0), iceberg.GreaterThan(f, 0.0), iceberg.GreaterThanEqual(f, 5.0),
		iceberg.StartsWith(s, "b"), iceberg.StartsWith(s, "d"), iceberg.NotStartsWith(s, "a"), iceberg.NotStartsWith(s, "x"),
		iceberg.IsIn(s, "b", "c"), iceberg.NotIn(s, "a", "x"),
		iceberg.IsIn(f, 5.0, 6.0), iceberg.NotIn(f, 1.0, 100.0),
	} {
		t.Run(filter.String(), func(t *testing.T) {
			want, err := scanAllMatch(t, schema, filter, 2, FileScanTask{File: without})
			require.NoError(t, err)
			got, err := scanAllMatch(t, schema, filter, 2, FileScanTask{File: withStats})
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}
}

func TestScanAllMatchKeepsFilterTypeErrors(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "x", Type: iceberg.PrimitiveTypes.Timestamp},
	)
	fieldID := func(id string) arrow.Metadata {
		return arrow.NewMetadata([]string{ArrowParquetFieldIDKey}, []string{id})
	}
	// Millisecond values: statistics read as raw microseconds would prove
	// x < 500000, but they are scaled, so no row matches.
	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Metadata: fieldID("1")},
		{Name: "x", Type: &arrow.TimestampType{Unit: arrow.Millisecond}, Nullable: true, Metadata: fieldID("2")},
	}, nil)
	data := writeAllMatchParquet(t, arrowSchema, `[
		{"id": 0, "x": "1000"}, {"id": 1, "x": "1001"}, {"id": 2, "x": "1002"}, {"id": 3, "x": "1003"},
		{"id": 4, "x": "1004"}, {"id": 5, "x": "1005"}, {"id": 6, "x": "1006"}, {"id": 7, "x": "1007"}
	]`)

	t.Run("timestamp in milliseconds", func(t *testing.T) {
		ids, err := scanAllMatch(t, schema, iceberg.LessThan(iceberg.Reference("x"), int64(500000)), 4, FileScanTask{File: data})
		require.NoError(t, err)
		require.Empty(t, ids)
	})
	t.Run("timestamp in milliseconds all match", func(t *testing.T) {
		ids, err := scanAllMatch(t, schema, iceberg.LessThan(iceberg.Reference("x"), int64(2_000_000)), 4, FileScanTask{File: data})
		require.NoError(t, err)
		require.Equal(t, []int64{0, 1, 2, 3, 4, 5, 6, 7}, ids)
	})
}
