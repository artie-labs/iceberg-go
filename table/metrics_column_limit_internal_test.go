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
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/artie-labs/iceberg-go/table/internal"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestComputeStatsPlanInferredColumnLimit(t *testing.T) {
	truncate := internal.MetricsMode{Typ: internal.MetricModeTruncate, Len: 16}
	counts := internal.MetricsMode{Typ: internal.MetricModeCounts}
	full := internal.MetricsMode{Typ: internal.MetricModeFull}
	none := internal.MetricsMode{Typ: internal.MetricModeNone}

	// modes gives field_i (ID i+1) truncate before limit and none after.
	modes := func(n, limit int) map[int]internal.MetricsMode {
		out := make(map[int]internal.MetricsMode, n)
		for i := range n {
			out[i+1] = none
			if i < limit {
				out[i+1] = truncate
			}
		}

		return out
	}
	with := func(m map[int]internal.MetricsMode, id int, mode internal.MetricsMode) map[int]internal.MetricsMode {
		m[id] = mode

		return m
	}
	// withStruct is modes(150, 100) for wideSchemaWithStruct(pos).
	withStruct := func(pos int, mode internal.MetricsMode) map[int]internal.MetricsMode {
		m := modes(150, 100)
		delete(m, pos+1)
		m[1001], m[1002] = mode, mode

		return m
	}
	key := MetricsMaxInferredColumnDefaultsKey

	for _, tt := range []struct {
		name   string
		schema *iceberg.Schema
		props  iceberg.Properties
		exempt map[int]struct{}
		want   map[int]internal.MetricsMode
	}{
		{name: "no props", schema: benchmarkMetricsSchema(150), want: modes(150, 100)},
		{
			name: "explicit truncate(16)", schema: benchmarkMetricsSchema(150),
			props: iceberg.Properties{DefaultWriteMetricsModeKey: "truncate(16)"}, want: modes(150, 150),
		},
		{name: "exactly 100 columns", schema: benchmarkMetricsSchema(100), want: modes(100, 100)},
		{name: "limit 120", schema: benchmarkMetricsSchema(150), props: iceberg.Properties{key: "120"}, want: modes(150, 120)},
		{name: "limit 0", schema: benchmarkMetricsSchema(150), props: iceberg.Properties{key: "0"}, want: modes(150, 0)},
		{name: "negative limit", schema: benchmarkMetricsSchema(150), props: iceberg.Properties{key: "-5"}, want: modes(150, 100)},
		{name: "invalid limit", schema: benchmarkMetricsSchema(150), props: iceberg.Properties{key: "abc"}, want: modes(150, 100)},
		{
			name: "column override wins", schema: benchmarkMetricsSchema(150),
			props: iceberg.Properties{MetricsModeColumnConfPrefix + ".field_120": "full"},
			want:  with(modes(150, 100), 121, full),
		},
		{
			name: "exempt column", schema: benchmarkMetricsSchema(150),
			exempt: map[int]struct{}{121: {}}, want: with(modes(150, 100), 121, truncate),
		},
		{
			name: "explicit none with exempt column", schema: benchmarkMetricsSchema(150),
			props:  iceberg.Properties{DefaultWriteMetricsModeKey: "none"},
			exempt: map[int]struct{}{121: {}}, want: modes(150, 0),
		},
		{
			name: "struct past the limit", schema: wideSchemaWithStruct(120),
			want: withStruct(120, none),
		},
		{
			name: "struct before the limit", schema: wideSchemaWithStruct(5),
			want: withStruct(5, counts),
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			plan, err := computeStatsPlanFor(tt.schema, tt.props, tt.exempt)
			require.NoError(t, err)
			require.Len(t, plan, len(tt.want))
			for id, mode := range tt.want {
				assert.Equal(t, mode, plan[id].Mode, "field %d", id)
			}
		})
	}
}

// wideSchemaWithStruct is benchmarkMetricsSchema(150) with field_<pos>
// replaced by a struct of two strings with IDs 1001 and 1002.
func wideSchemaWithStruct(pos int) *iceberg.Schema {
	fields := benchmarkMetricsSchema(150).Fields()
	fields[pos] = iceberg.NestedField{ID: 1000, Name: "nested", Type: &iceberg.StructType{FieldList: []iceberg.NestedField{
		{ID: 1001, Name: "a", Type: iceberg.PrimitiveTypes.String},
		{ID: 1002, Name: "b", Type: iceberg.PrimitiveTypes.String},
	}}}

	return iceberg.NewSchema(0, fields...)
}

// wideTableBatch builds rows of sc where every row of field_i holds "v<i>".
func wideTableBatch(t testing.TB, sc *iceberg.Schema, rows int) arrow.RecordBatch {
	t.Helper()
	arrSchema, err := SchemaToArrowSchema(sc, nil, true, false)
	require.NoError(t, err)
	bldr := array.NewRecordBuilder(memory.DefaultAllocator, arrSchema)
	defer bldr.Release()
	for i := range arrSchema.NumFields() {
		for range rows {
			bldr.Field(i).(*array.StringBuilder).Append(fmt.Sprintf("v%d", i))
		}
	}

	return bldr.NewRecordBatch()
}

func wideTableMeta(t *testing.T, spec iceberg.PartitionSpec, order SortOrder) (*MetadataBuilder, *iceberg.Schema) {
	t.Helper()
	meta, err := NewMetadata(benchmarkMetricsSchema(150), &spec, order, filepath.ToSlash(t.TempDir()), nil)
	require.NoError(t, err)
	builder, err := MetadataBuilderFromBase(meta, "")
	require.NoError(t, err)

	return builder, meta.CurrentSchema()
}

func TestMetricsColumnLimitKeepsPartitionAndSortColumns(t *testing.T) {
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{121}, FieldID: 1000, Transform: iceberg.IdentityTransform{}, Name: "p",
	})
	partitioned, sc := wideTableMeta(t, spec, UnsortedSortOrder)
	batch := wideTableBatch(t, sc, 3)
	defer batch.Release()
	tbl := array.NewTableFromRecords(batch.Schema(), []arrow.RecordBatch{batch})
	defer tbl.Release()
	var buf bytes.Buffer
	require.NoError(t, pqarrow.WriteTable(tbl, &buf, 3, parquet.NewWriterProperties(), pqarrow.DefaultWriterProps()))
	path := filepath.Join(t.TempDir(), "f.parquet")
	require.NoError(t, os.WriteFile(path, buf.Bytes(), 0o644))

	for _, tt := range []struct {
		name    string
		convert func(t *testing.T) iceberg.DataFile
	}{
		{"add files", func(t *testing.T) iceberg.DataFile {
			files, err := filesToDataFiles(t.Context(), iceio.LocalFS{}, partitioned, []string{path}, 1, nil, tableMetricsExemptIDs(partitioned))
			require.NoError(t, err)

			return files[0]
		}},
		{"FileToDataFile", func(t *testing.T) iceberg.DataFile {
			df, err := FileToDataFile(t.Context(), iceio.LocalFS{}, path, sc, spec, 0, nil)
			require.NoError(t, err)

			return df
		}},
		{"DataFileFromMetadata", func(t *testing.T) iceberg.DataFile {
			rdr, err := file.OpenParquetFile(path, false)
			require.NoError(t, err)
			defer rdr.Close()
			df, err := DataFileFromMetadata(DataFileArgs{
				Schema: sc, Spec: spec, Format: iceberg.ParquetFile, Metadata: rdr.MetaData(), FilePath: path,
				FileSize: int64(buf.Len()), Content: iceberg.EntryContentData, FormatVersion: 2,
			})
			require.NoError(t, err)

			return df
		}},
	} {
		t.Run(tt.name+" infers a partition value past the limit", func(t *testing.T) {
			df := tt.convert(t)
			assert.Equal(t, "v120", df.Partition()[1000])
			assert.NotContains(t, df.ValueCounts(), 141)
		})
	}

	order, err := NewSortOrder(1, []SortField{{
		SourceIDs: []int{131}, Transform: iceberg.IdentityTransform{}, Direction: SortASC, NullOrder: NullsFirst,
	}})
	require.NoError(t, err)
	sorted, _ := wideTableMeta(t, *iceberg.UnpartitionedSpec, order)
	for _, tt := range []struct {
		name  string
		write func(t *testing.T) iceberg.DataFile
	}{
		{"rolling writer", func(t *testing.T) iceberg.DataFile {
			var files []iceberg.DataFile
			for df, err := range recordsToDataFiles(t.Context(), sorted.loc, sorted, recordWritingArgs{
				sc:  batch.Schema(),
				itr: func(yield func(arrow.RecordBatch, error) bool) { yield(batch, nil) },
				fs:  iceio.LocalFS{},
			}) {
				require.NoError(t, err)
				files = append(files, df)
			}
			require.Len(t, files, 1)

			return files[0]
		}},
		{"data file writer", func(t *testing.T) iceberg.DataFile {
			w, err := newDataFileWriter(sorted.loc, iceio.LocalFS{}, sorted, nil)
			require.NoError(t, err)
			df, err := w.writeFile(t.Context(), nil, WriteTask{
				UUID: uuid.New(), FileCount: 1, Schema: sc, Batches: []arrow.RecordBatch{batch},
			})
			require.NoError(t, err)

			return df
		}},
	} {
		t.Run(tt.name+" keeps sort column bounds past the limit", func(t *testing.T) {
			df := tt.write(t)
			for _, id := range []int{1, 100, 131} {
				assert.Contains(t, df.LowerBoundValues(), id)
			}
			assert.NotContains(t, df.LowerBoundValues(), 101)
			assert.NotContains(t, df.ValueCounts(), 141)
		})
	}
}
