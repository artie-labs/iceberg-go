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
	"path/filepath"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
	icebergio "github.com/artie-labs/iceberg-go/io"
)

func BenchmarkWriteRecordsFlatInput(b *testing.B) {
	const (
		columns    = 100
		batches    = 32
		stringCols = columns / 2
	)

	fields := make([]iceberg.NestedField, columns)
	for i := range fields {
		typ := iceberg.Type(iceberg.PrimitiveTypes.Int64)
		if i < stringCols {
			typ = iceberg.PrimitiveTypes.String
		}
		fields[i] = iceberg.NestedField{ID: i + 1, Name: fmt.Sprintf("col_%d", i), Type: typ}
	}
	schema := iceberg.NewSchema(0, fields...)

	for _, batchRows := range []int{128, 1000} {
		for _, withIDs := range []bool{false, true} {
			b.Run(fmt.Sprintf("batch_rows=%d/field_ids=%t", batchRows, withIDs), func(b *testing.B) {
				arrowSchema, err := SchemaToArrowSchemaWithOptions(schema, ArrowSchemaOptions{IncludeFieldIDs: withIDs})
				if err != nil {
					b.Fatal(err)
				}

				builder := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
				for c := range columns {
					for r := range batchRows {
						if c < stringCols {
							builder.Field(c).(*array.StringBuilder).Append(fmt.Sprintf("v%d", r%64))
						} else {
							builder.Field(c).(*array.Int64Builder).Append(int64(r))
						}
					}
				}
				record := builder.NewRecordBatch()
				builder.Release()
				defer record.Release()

				loc := filepath.ToSlash(b.TempDir())
				spec := iceberg.NewPartitionSpec()
				meta, err := NewMetadata(schema, &spec, UnsortedSortOrder, loc, iceberg.Properties{})
				if err != nil {
					b.Fatal(err)
				}
				tbl := New(Identifier{"bench", "flat_input"}, meta, filepath.Join(loc, "metadata", "v1.metadata.json"),
					func(context.Context) (icebergio.IO, error) { return icebergio.LocalFS{}, nil }, nil)

				records := func(yield func(arrow.RecordBatch, error) bool) {
					for range batches {
						record.Retain()
						if !yield(record, nil) {
							return
						}
					}
				}

				b.ReportAllocs()
				for b.Loop() {
					for _, err := range WriteRecords(b.Context(), tbl, arrowSchema, records) {
						if err != nil {
							b.Fatal(err)
						}
					}
				}
			})
		}
	}
}

func BenchmarkWriteRecordsNestedInput(b *testing.B) {
	const (
		columns = 20
		batches = 32
	)

	fields := make([]iceberg.NestedField, 0, columns)
	nextID := columns + 1
	id := func() int {
		nextID++

		return nextID - 1
	}
	for i := range columns {
		var typ iceberg.Type
		switch i % 3 {
		case 0:
			typ = &iceberg.StructType{FieldList: []iceberg.NestedField{
				{ID: id(), Name: "a", Type: iceberg.PrimitiveTypes.Int64},
				{ID: id(), Name: "b", Type: iceberg.PrimitiveTypes.String},
			}}
		case 1:
			typ = &iceberg.ListType{ElementID: id(), Element: &iceberg.StructType{FieldList: []iceberg.NestedField{
				{ID: id(), Name: "a", Type: iceberg.PrimitiveTypes.Int64},
			}}}
		default:
			typ = &iceberg.MapType{
				KeyID: id(), KeyType: iceberg.PrimitiveTypes.String,
				ValueID: id(), ValueType: iceberg.PrimitiveTypes.Int64,
			}
		}
		fields = append(fields, iceberg.NestedField{ID: i + 1, Name: fmt.Sprintf("col_%d", i), Type: typ})
	}
	schema := iceberg.NewSchema(0, fields...)
	arrowSchema, err := SchemaToArrowSchemaWithOptions(schema, ArrowSchemaOptions{})
	if err != nil {
		b.Fatal(err)
	}

	for _, batchRows := range []int{128, 1000} {
		b.Run(fmt.Sprintf("batch_rows=%d", batchRows), func(b *testing.B) {
			builder := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
			for c := range columns {
				for r := range batchRows {
					switch bldr := builder.Field(c).(type) {
					case *array.StructBuilder:
						bldr.Append(true)
						bldr.FieldBuilder(0).(*array.Int64Builder).Append(int64(r))
						bldr.FieldBuilder(1).(*array.StringBuilder).Append(fmt.Sprintf("v%d", r%64))
					case *array.ListBuilder:
						bldr.Append(true)
						elem := bldr.ValueBuilder().(*array.StructBuilder)
						elem.Append(true)
						elem.FieldBuilder(0).(*array.Int64Builder).Append(int64(r))
					case *array.MapBuilder:
						bldr.Append(true)
						bldr.KeyBuilder().(*array.StringBuilder).Append(fmt.Sprintf("k%d", r%8))
						bldr.ItemBuilder().(*array.Int64Builder).Append(int64(r))
					}
				}
			}
			record := builder.NewRecordBatch()
			builder.Release()
			defer record.Release()

			loc := filepath.ToSlash(b.TempDir())
			spec := iceberg.NewPartitionSpec()
			meta, err := NewMetadata(schema, &spec, UnsortedSortOrder, loc, iceberg.Properties{})
			if err != nil {
				b.Fatal(err)
			}
			tbl := New(Identifier{"bench", "nested_input"}, meta, filepath.Join(loc, "metadata", "v1.metadata.json"),
				func(context.Context) (icebergio.IO, error) { return icebergio.LocalFS{}, nil }, nil)

			records := func(yield func(arrow.RecordBatch, error) bool) {
				for range batches {
					record.Retain()
					if !yield(record, nil) {
						return
					}
				}
			}

			b.ReportAllocs()
			for b.Loop() {
				for _, err := range WriteRecords(b.Context(), tbl, arrowSchema, records) {
					if err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}
