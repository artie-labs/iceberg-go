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

package internal

import (
	"slices"
	"strconv"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
)

type parquetWriteBenchColumn struct {
	name string
	ice  iceberg.PrimitiveType
	arr  arrow.DataType
}

func BenchmarkParquetWriteBatchSize(b *testing.B) {
	const rows = 1 << 17
	fixed := []parquetWriteBenchColumn{
		{"id", iceberg.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Int64},
		{"qty", iceberg.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int32},
		{"price", iceberg.PrimitiveTypes.Float64, arrow.PrimitiveTypes.Float64},
		{"ts", iceberg.PrimitiveTypes.TimestampTz, &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}},
		{"flag", iceberg.PrimitiveTypes.Bool, arrow.FixedWidthTypes.Boolean},
		{"amount", iceberg.MustDecimalTypeOf(18, 2), &arrow.Decimal128Type{Precision: 18, Scale: 2}},
	}
	for _, tc := range []struct {
		name    string
		columns []parquetWriteBenchColumn
	}{
		{name: "fixed_width", columns: fixed},
		{name: "with_string", columns: append(slices.Clone(fixed),
			parquetWriteBenchColumn{"name", iceberg.PrimitiveTypes.String, arrow.BinaryTypes.String})},
	} {
		b.Run(tc.name, func(b *testing.B) {
			icebergFields := make([]iceberg.NestedField, len(tc.columns))
			arrowFields := make([]arrow.Field, len(tc.columns))
			statsCols := make(map[int]StatisticsCollector, len(tc.columns))
			for i, c := range tc.columns {
				icebergFields[i] = iceberg.NestedField{ID: i + 1, Name: c.name, Type: c.ice}
				statsCols[i+1] = StatisticsCollector{
					FieldID: i + 1, IcebergTyp: c.ice, ColName: c.name,
					Mode: MetricsMode{Typ: MetricModeCounts},
				}
				arrowFields[i] = arrow.Field{
					Name: c.name, Type: c.arr, Nullable: true,
					Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{strconv.Itoa(i + 1)}),
				}
			}
			fileSchema := iceberg.NewSchema(0, icebergFields...)
			arrowSchema := arrow.NewSchema(arrowFields, nil)
			rec := parquetWriteBenchRecord(arrowSchema, rows)
			defer rec.Release()

			format := parquetFormat{}
			writeProps := format.GetWriteProperties(iceberg.Properties{})
			fs := iceio.NewMemFS()
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				name := "file-" + strconv.Itoa(i) + ".parquet"
				writer, err := format.NewFileWriter(b.Context(), fs, nil, WriteFileInfo{
					FileSchema: fileSchema,
					Spec:       *iceberg.UnpartitionedSpec,
					FileName:   name,
					StatsCols:  statsCols,
					WriteProps: writeProps,
					Content:    iceberg.EntryContentData,
				}, arrowSchema)
				if err != nil {
					b.Fatal(err)
				}
				if err := writer.Write(rec); err != nil {
					b.Fatal(err)
				}
				if _, err := writer.Close(); err != nil {
					b.Fatal(err)
				}
				if err := fs.Remove(b.Context(), name); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func parquetWriteBenchRecord(sc *arrow.Schema, rows int) arrow.RecordBatch {
	bldr := array.NewRecordBuilder(memory.DefaultAllocator, sc)
	defer bldr.Release()
	for i := range rows {
		for c, fb := range bldr.Fields() {
			v := int64(i*7919 + c*104729)
			switch fb := fb.(type) {
			case *array.Int64Builder:
				fb.Append(v)
			case *array.Int32Builder:
				fb.Append(int32(v % 1000))
			case *array.Float64Builder:
				fb.Append(float64(v) / 100)
			case *array.TimestampBuilder:
				fb.Append(arrow.Timestamp(1_700_000_000_000_000 + v*1000))
			case *array.BooleanBuilder:
				fb.Append(i%3 == 0)
			case *array.Decimal128Builder:
				fb.Append(decimal128.FromI64(v))
			case *array.StringBuilder:
				fb.Append("name-" + strconv.Itoa(i%5000))
			default:
				panic("unexpected builder " + fb.Type().String())
			}
		}
	}

	return bldr.NewRecordBatch()
}
