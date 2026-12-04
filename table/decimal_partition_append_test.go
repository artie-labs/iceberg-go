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
	"context"
	"path/filepath"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

func TestAppendTwoDecimalPartitionFields(t *testing.T) {
	for _, tt := range []struct {
		name   string
		bPrec  int32
		fields []iceberg.PartitionField
	}{
		{
			name:  "one precision",
			bPrec: 10,
			fields: []iceberg.PartitionField{
				{SourceIDs: []int{2}, FieldID: 1000, Name: "a_trunc", Transform: iceberg.TruncateTransform{Width: 4}},
				{SourceIDs: []int{2}, FieldID: 1001, Name: "a", Transform: iceberg.IdentityTransform{}},
			},
		},
		{
			name:  "different precision",
			bPrec: 12,
			fields: []iceberg.PartitionField{
				{SourceIDs: []int{2}, FieldID: 1000, Name: "a", Transform: iceberg.IdentityTransform{}},
				{SourceIDs: []int{3}, FieldID: 1001, Name: "b", Transform: iceberg.IdentityTransform{}},
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			schema := iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
				iceberg.NestedField{ID: 2, Name: "a", Type: iceberg.MustDecimalTypeOf(10, 2)},
				iceberg.NestedField{ID: 3, Name: "b", Type: iceberg.MustDecimalTypeOf(int(tt.bPrec), 2)},
			)
			spec := iceberg.NewPartitionSpecID(0, tt.fields...)

			location := filepath.ToSlash(t.TempDir())
			meta, err := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, location,
				iceberg.Properties{table.PropertyFormatVersion: "2"})
			require.NoError(t, err)
			metaLoc := location + "/metadata/v1.metadata.json"
			fsF := func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }
			tbl := table.New(table.Identifier{"db", "dec"}, meta, metaLoc, fsF,
				&concurrentTestCatalog{metadata: meta, location: metaLoc, fsF: fsF})

			arrowSchema := arrow.NewSchema([]arrow.Field{
				{Name: "id", Type: arrow.PrimitiveTypes.Int64},
				{Name: "a", Type: &arrow.Decimal128Type{Precision: 10, Scale: 2}, Nullable: true},
				{Name: "b", Type: &arrow.Decimal128Type{Precision: tt.bPrec, Scale: 2}, Nullable: true},
			}, nil)
			bldr := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
			defer bldr.Release()
			bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2}, nil)
			bldr.Field(1).(*array.Decimal128Builder).AppendValues([]decimal128.Num{decimal128.FromI64(1050), decimal128.FromI64(-525)}, nil)
			bldr.Field(2).(*array.Decimal128Builder).AppendValues([]decimal128.Num{decimal128.FromI64(7), decimal128.FromI64(8)}, nil)
			rec := bldr.NewRecordBatch()
			defer rec.Release()

			rdr, err := array.NewRecordReader(arrowSchema, []arrow.RecordBatch{rec})
			require.NoError(t, err)
			defer rdr.Release()

			tbl, err = tbl.Append(t.Context(), rdr, nil)
			require.NoError(t, err)

			out, err := tbl.Scan().ToArrowTable(t.Context())
			require.NoError(t, err)
			defer out.Release()
			require.EqualValues(t, 2, out.NumRows())

			filter := iceberg.EqualTo(iceberg.Reference("a"), iceberg.Decimal{Val: decimal128.FromI64(-525), Scale: 2})
			require.Equal(t, []int64{2}, scanIDsWithCheckedAlloc(t, tbl, filter))
		})
	}
}
