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
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
)

func pageIndexBenchShape(name string) (*iceberg.Schema, arrow.RecordBatch) {
	var (
		fields      []iceberg.NestedField
		arrowFields []arrow.Field
		rows        int
	)
	switch name {
	case "narrow", "strings":
		typ, arrowTyp, cols := iceberg.Type(iceberg.PrimitiveTypes.Int64), arrow.DataType(arrow.PrimitiveTypes.Int64), 8
		rows = 200_000
		if name == "strings" {
			typ, arrowTyp, rows = iceberg.PrimitiveTypes.String, arrow.BinaryTypes.String, 50_000
		}
		for i := range cols {
			fields = append(fields, iceberg.NestedField{ID: i + 1, Name: "c" + strconv.Itoa(i), Type: typ, Required: true})
			arrowFields = append(arrowFields, compressionField(i+1, "c"+strconv.Itoa(i), arrowTyp))
		}
	case "nested":
		rows = 100_000
		fields = []iceberg.NestedField{{ID: 1, Name: "l", Type: iceberg.NewListType(2, iceberg.PrimitiveTypes.Int64, true), Required: true}}
		arrowFields = []arrow.Field{compressionField(1, "l", arrow.ListOfField(compressionField(2, "element", arrow.PrimitiveTypes.Int64)))}
	}

	b := array.NewRecordBuilder(memory.DefaultAllocator, arrow.NewSchema(arrowFields, nil))
	defer b.Release()
	pad := strings.Repeat("x", 240)
	for r := range rows {
		for c, f := range b.Fields() {
			switch f := f.(type) {
			case *array.Int64Builder:
				f.Append(int64(r*(c+1) + c))
			case *array.StringBuilder:
				f.Append(fmt.Sprintf("%016d", r*(c+1)) + pad)
			case *array.ListBuilder:
				f.Append(true)
				for j := range r % 8 {
					f.ValueBuilder().(*array.Int64Builder).Append(int64(r + j))
				}
			}
		}
	}

	return iceberg.NewSchema(0, fields...), b.NewRecordBatch()
}

func BenchmarkParquetWritePageIndex(b *testing.B) {
	for _, shape := range []string{"narrow", "strings", "nested"} {
		sc, batch := pageIndexBenchShape(shape)
		for _, enabled := range []string{"true", "false"} {
			b.Run(fmt.Sprintf("shape=%s/page_index=%s", shape, enabled), func(b *testing.B) {
				props := iceberg.Properties{ParquetPageIndexEnabledKey: enabled}
				b.ReportAllocs()
				var size int64
				for b.Loop() {
					size = writePageIndexFile(b, iceio.NewMemFS(), sc, props, batch).FileSizeBytes()
				}
				b.ReportMetric(float64(size), "file-bytes")
			})
		}
		batch.Release()
	}
}
