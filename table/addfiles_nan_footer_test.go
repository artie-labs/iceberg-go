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

package table_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

// writeNaNFooterParquet writes two row groups (ids 1,2 then 3,4) and puts a
// NaN min or max into the footer stats of column col in row group nanRG, as a
// foreign writer might. The data pages are unchanged.
func writeNaNFooterParquet(t *testing.T, path string, values [2][2]float64, col string, nanRG int, nanMin bool) {
	t.Helper()

	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "f", Type: arrow.PrimitiveTypes.Float32, Nullable: true},
		{Name: "d", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
	}, nil)
	bldr := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer bldr.Release()
	for rg, vals := range values {
		for i, v := range vals {
			bldr.Field(0).(*array.Int64Builder).Append(int64(rg*2 + i + 1))
			bldr.Field(1).(*array.Float32Builder).Append(float32(v))
			bldr.Field(2).(*array.Float64Builder).Append(v)
		}
	}
	rec := bldr.NewRecordBatch()
	defer rec.Release()
	arrTbl := array.NewTableFromRecords(arrowSchema, []arrow.RecordBatch{rec})
	defer arrTbl.Release()

	var buf bytes.Buffer
	require.NoError(t, pqarrow.WriteTable(arrTbl, &buf, 2, parquet.NewWriterProperties(), pqarrow.DefaultWriterProps()))

	raw := buf.Bytes()
	footerLen := int(binary.LittleEndian.Uint32(raw[len(raw)-8:]))
	footerStart := len(raw) - 8 - footerLen
	meta, err := metadata.NewFileMetaData(raw[footerStart:len(raw)-8], nil)
	require.NoError(t, err)
	require.Len(t, meta.RowGroups, 2)

	var nan []byte
	if col == "f" {
		nan = binary.LittleEndian.AppendUint32(nil, math.Float32bits(float32(math.NaN())))
	} else {
		nan = binary.LittleEndian.AppendUint64(nil, math.Float64bits(math.NaN()))
	}
	found := false
	for _, cc := range meta.RowGroups[nanRG].Columns {
		if cc.MetaData.GetPathInSchema()[0] != col {
			continue
		}
		stats := cc.MetaData.Statistics
		if nanMin {
			stats.Min, stats.MinValue = nan, nan
		} else {
			stats.Max, stats.MaxValue = nan, nan
		}
		found = true
	}
	require.True(t, found)

	var footer bytes.Buffer
	_, err = meta.WriteTo(&footer, nil)
	require.NoError(t, err)

	out := append([]byte{}, raw[:footerStart]...)
	out = append(out, footer.Bytes()...)
	out = binary.LittleEndian.AppendUint32(out, uint32(footer.Len()))
	out = append(out, "PAR1"...)
	require.NoError(t, os.WriteFile(path, out, 0o644))
}

func requireNaNFooterStat(t *testing.T, path, col string, nanRG int, nanMin bool) {
	t.Helper()

	rdr, err := file.OpenParquetFile(path, false)
	require.NoError(t, err)
	defer rdr.Close()
	require.EqualValues(t, 4, rdr.NumRows())

	colIdx := rdr.MetaData().Schema.ColumnIndexByName(col)
	chunk, err := rdr.MetaData().RowGroup(nanRG).ColumnChunk(colIdx)
	require.NoError(t, err)
	stats, err := chunk.Statistics()
	require.NoError(t, err)

	var lo, hi float64
	switch s := stats.(type) {
	case *metadata.Float32Statistics:
		lo, hi = float64(s.Min()), float64(s.Max())
	case *metadata.Float64Statistics:
		lo, hi = s.Min(), s.Max()
	default:
		t.Fatalf("unexpected stats type %T", stats)
	}
	if nanMin {
		require.True(t, math.IsNaN(lo), "footer min should decode as NaN")
	} else {
		require.True(t, math.IsNaN(hi), "footer max should decode as NaN")
	}
}

func newNaNFooterTable(t *testing.T, spec iceberg.PartitionSpec) *table.Table {
	t.Helper()

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "f", Type: iceberg.PrimitiveTypes.Float32},
		iceberg.NestedField{ID: 3, Name: "d", Type: iceberg.PrimitiveTypes.Float64},
	)
	location := filepath.ToSlash(t.TempDir())
	meta, err := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, location,
		iceberg.Properties{table.PropertyFormatVersion: "2"})
	require.NoError(t, err)

	metaLoc := location + "/metadata/v1.metadata.json"
	fsF := func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }
	cat := &concurrentTestCatalog{metadata: meta, location: metaLoc, fsF: fsF}

	return table.New(table.Identifier{"db", "nan_footer"}, meta, metaLoc, fsF, cat)
}

// TestAddFilesNaNFooterBoundsDoNotPruneRows adds a file whose footer has a NaN
// float bound, commits, and reads back. A NaN bound must not narrow the file
// bounds, or a filtered scan skips the file and silently loses rows.
func TestAddFilesNaNFooterBoundsDoNotPruneRows(t *testing.T) {
	small, big := [2]float64{1, 2}, [2]float64{100, 200}

	tests := []struct {
		name    string
		col     string
		fieldID int
		values  [2][2]float64
		nanRG   int
		nanMin  bool
		filter  iceberg.BooleanExpression
		wantIDs []int64
	}{
		{
			name: "double NaN min in first row group", col: "d", fieldID: 3,
			values: [2][2]float64{small, big}, nanRG: 0, nanMin: true,
			filter: iceberg.LessThan(iceberg.Reference("d"), 50.0), wantIDs: []int64{1, 2},
		},
		{
			name: "double NaN min in last row group", col: "d", fieldID: 3,
			values: [2][2]float64{big, small}, nanRG: 1, nanMin: true,
			filter: iceberg.LessThan(iceberg.Reference("d"), 50.0), wantIDs: []int64{3, 4},
		},
		{
			name: "float NaN min only", col: "f", fieldID: 2,
			values: [2][2]float64{small, big}, nanRG: 0, nanMin: true,
			filter: iceberg.LessThan(iceberg.Reference("f"), float32(50)), wantIDs: []int64{1, 2},
		},
		{
			name: "float NaN max only", col: "f", fieldID: 2,
			values: [2][2]float64{big, small}, nanRG: 0, nanMin: false,
			filter: iceberg.GreaterThan(iceberg.Reference("f"), float32(150)), wantIDs: []int64{2},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			path := filepath.Join(t.TempDir(), "nan.parquet")
			writeNaNFooterParquet(t, path, tt.values, tt.col, tt.nanRG, tt.nanMin)
			requireNaNFooterStat(t, path, tt.col, tt.nanRG, tt.nanMin)

			tbl := newNaNFooterTable(t, *iceberg.UnpartitionedSpec)
			txn := tbl.NewTransaction()
			require.NoError(t, txn.AddDataFilesByPath(ctx, []string{path}, nil, false))
			tbl, err := txn.Commit(ctx)
			require.NoError(t, err)

			tasks, err := tbl.Scan().PlanFiles(ctx)
			require.NoError(t, err)
			require.Len(t, tasks, 1)
			df := tasks[0].File
			require.NotContains(t, df.LowerBoundValues(), tt.fieldID)
			require.NotContains(t, df.UpperBoundValues(), tt.fieldID)
			require.NotContains(t, df.NullValueCounts(), tt.fieldID)
			require.EqualValues(t, 4, df.ValueCounts()[tt.fieldID])
			require.Contains(t, df.LowerBoundValues(), 1)

			require.Equal(t, tt.wantIDs, scanIDsWithCheckedAlloc(t, tbl, tt.filter))
		})
	}

	t.Run("identity partition on NaN column fails without a commit", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "nan.parquet")
		writeNaNFooterParquet(t, path, [2][2]float64{{1, 1}, {1, 1}}, "d", 0, true)

		spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
			SourceIDs: []int{3}, FieldID: 1000, Name: "d", Transform: iceberg.IdentityTransform{},
		})
		tbl := newNaNFooterTable(t, spec)
		txn := tbl.NewTransaction()
		err := txn.AddDataFilesByPath(t.Context(), []string{path}, nil, false)
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
		require.Nil(t, tbl.CurrentSnapshot())
	})
}
