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
	"fmt"
	"path/filepath"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
)

func BenchmarkArrowScanNoPhysicalLeaves(b *testing.B) {
	const (
		rowCount     = 65536
		payloadCount = 4
	)

	fields := []iceberg.NestedField{{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true}}
	for i := range payloadCount {
		fields = append(fields, iceberg.NestedField{
			ID: i + 2, Name: fmt.Sprintf("payload_%d", i), Type: iceberg.PrimitiveTypes.String,
		})
	}
	schema := iceberg.NewSchema(0, fields...)
	arrowSchema, err := SchemaToArrowSchema(schema, nil, true, false)
	if err != nil {
		b.Fatal(err)
	}

	builder := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	for row := range rowCount {
		builder.Field(0).(*array.Int64Builder).Append(int64(row))
		for i := range payloadCount {
			builder.Field(i + 1).(*array.StringBuilder).Append(fmt.Sprintf("payload-%d-%d", i, row))
		}
	}
	record := builder.NewRecordBatch()
	builder.Release()
	tbl := array.NewTableFromRecords(arrowSchema, []arrow.RecordBatch{record})
	record.Release()
	defer tbl.Release()

	var buf bytes.Buffer
	if err := pqarrow.WriteTable(tbl, &buf, rowCount, parquet.NewWriterProperties(), pqarrow.DefaultWriterProps()); err != nil {
		b.Fatal(err)
	}
	path := filepath.Join(b.TempDir(), "data.parquet")
	fs := iceio.LocalFS{}
	if err := fs.WriteFile(b.Context(), path, buf.Bytes()); err != nil {
		b.Fatal(err)
	}

	dataFile, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
		path, iceberg.ParquetFile, nil, nil, nil, rowCount, int64(buf.Len()))
	if err != nil {
		b.Fatal(err)
	}
	tasks := []FileScanTask{{File: dataFile.Build()}}

	metadata, err := NewMetadata(schema, iceberg.UnpartitionedSpec, UnsortedSortOrder, "mem://carrier-benchmark", nil)
	if err != nil {
		b.Fatal(err)
	}

	for _, tc := range []struct {
		name      string
		projected *iceberg.Schema
	}{
		{name: "row_position_only", projected: iceberg.SchemaWithRowPositionColumns(iceberg.NewSchema(0), false, true)},
		{name: "missing_column", projected: iceberg.NewSchema(0,
			iceberg.NestedField{ID: 100, Name: "added", Type: iceberg.PrimitiveTypes.String})},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				scan := &arrowScan{
					fs:              fs,
					metadata:        metadata,
					scanSchema:      metadata.CurrentSchema(),
					projectedSchema: tc.projected,
					boundRowFilter:  iceberg.AlwaysTrue{},
					rowLimit:        -1,
					concurrency:     1,
				}
				_, records, err := scan.GetRecords(b.Context(), tasks)
				if err != nil {
					b.Fatal(err)
				}

				var rows int64
				for record, err := range records {
					if err != nil {
						b.Fatal(err)
					}
					rows += record.NumRows()
					record.Release()
				}
				if rows != rowCount {
					b.Fatalf("unexpected row count: got %d, want %d", rows, rowCount)
				}
			}
		})
	}
}
