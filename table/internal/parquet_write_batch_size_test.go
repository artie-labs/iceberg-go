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
	"bytes"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/artie-labs/iceberg-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGetWritePropertiesBatchSizeBySchema(t *testing.T) {
	for _, tt := range []struct {
		name  string
		typ   arrow.DataType
		props iceberg.Properties
		want  int64
	}{
		{name: "int64", typ: arrow.PrimitiveTypes.Int64, want: 1024},
		{name: "decimal", typ: &arrow.Decimal128Type{Precision: 38, Scale: 2}, want: 1024},
		{name: "uuid", typ: extensions.NewUUIDType(), want: 1024},
		{name: "page row limit", typ: arrow.PrimitiveTypes.Int64, props: iceberg.Properties{ParquetPageRowLimitKey: "100"}, want: 100},
		{name: "wide fixed", typ: &arrow.FixedSizeBinaryType{ByteWidth: 64}, want: 32},
		{name: "string", typ: arrow.BinaryTypes.String, want: 32},
		{name: "string below page row limit", typ: arrow.BinaryTypes.String, props: iceberg.Properties{ParquetPageRowLimitKey: "7"}, want: 7},
		{name: "struct", typ: arrow.StructOf(arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int64}), want: 32},
		{name: "list", typ: arrow.ListOf(arrow.PrimitiveTypes.Int64), want: 32},
	} {
		t.Run(tt.name, func(t *testing.T) {
			sc := arrow.NewSchema([]arrow.Field{
				{Name: "id", Type: arrow.PrimitiveTypes.Int32},
				{Name: "v", Type: tt.typ, Nullable: true},
			}, nil)
			wp, err := getWriteProperties(parquetFormat{}.GetWriteProperties(tt.props), sc, writeArrowProps(memory.DefaultAllocator))
			require.NoError(t, err)
			assert.Equal(t, tt.want, wp.WriteBatchSize())
		})
	}
}

func TestGetWritePropertiesKeepsLargeValuePagesNearPageSize(t *testing.T) {
	// With a 1024-row batch, 10 KiB values would make 10 MiB pages.
	const valueSize = 10 * 1024
	for _, tt := range []struct {
		name  string
		build func(mem memory.Allocator) arrow.Array
	}{
		{name: "string", build: func(mem memory.Allocator) arrow.Array {
			bldr := array.NewStringBuilder(mem)
			defer bldr.Release()
			value := string(bytes.Repeat([]byte("x"), valueSize))
			for range 4000 {
				bldr.Append(value)
			}

			return bldr.NewArray()
		}},
		{name: "fixed", build: func(mem memory.Allocator) arrow.Array {
			bldr := array.NewFixedSizeBinaryBuilder(mem, &arrow.FixedSizeBinaryType{ByteWidth: valueSize})
			defer bldr.Release()
			value := bytes.Repeat([]byte("x"), valueSize)
			for range 4000 {
				bldr.Append(value)
			}

			return bldr.NewArray()
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			col := tt.build(memory.DefaultAllocator)
			defer col.Release()
			sc := arrow.NewSchema([]arrow.Field{{Name: "payload", Type: col.DataType()}}, nil)
			rec := array.NewRecordBatch(sc, []arrow.Array{col}, int64(col.Len()))
			defer rec.Release()

			arrProps := writeArrowProps(memory.DefaultAllocator)
			wp, err := getWriteProperties(parquetFormat{}.GetWriteProperties(iceberg.Properties{
				ParquetCompressionKey: "uncompressed",
				ParquetDictEnabledKey: "false",
			}), sc, arrProps)
			require.NoError(t, err)

			var buf bytes.Buffer
			w, err := pqarrow.NewFileWriter(sc, &buf, wp, arrProps)
			require.NoError(t, err)
			require.NoError(t, w.Write(rec))
			require.NoError(t, w.Close())

			rdr, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
			require.NoError(t, err)
			pages, err := rdr.RowGroup(0).GetColumnPageReader(0)
			require.NoError(t, err)
			maxPage := 0
			for pages.Next() {
				maxPage = max(maxPage, len(pages.Page().Data()))
			}
			require.NoError(t, pages.Err())
			assert.LessOrEqual(t, maxPage, 2*ParquetPageSizeBytesDefault)
		})
	}
}
