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
	"strconv"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/artie-labs/iceberg-go"
	"github.com/stretchr/testify/require"
)

var pageIndexTestSchema = iceberg.NewSchema(0,
	iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: true},
	iceberg.NestedField{ID: 3, Name: "opt", Type: iceberg.PrimitiveTypes.Int32},
	iceberg.NestedField{ID: 4, Name: "dec", Type: iceberg.MustDecimalTypeOf(9, 2), Required: true},
	iceberg.NestedField{ID: 5, Name: "s", Required: true, Type: &iceberg.StructType{FieldList: []iceberg.NestedField{
		{ID: 6, Name: "inner", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	}}},
)

func fieldIDMeta(id int) arrow.Metadata {
	return arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{strconv.Itoa(id)})
}

// writePageIndexFile writes one 1000-row group whose pages hold 100 rows each.
// Row i has id i, name "k%04d", dec i/100 and s.inner i; opt is null on rows 900-999.
func writePageIndexFile(t *testing.T, opts ...parquet.WriterProperty) *file.Reader {
	t.Helper()

	innerField := arrow.Field{Name: "inner", Type: arrow.PrimitiveTypes.Int64, Metadata: fieldIDMeta(6)}
	sc := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Metadata: fieldIDMeta(1)},
		{Name: "name", Type: arrow.BinaryTypes.String, Metadata: fieldIDMeta(2)},
		{Name: "opt", Type: arrow.PrimitiveTypes.Int32, Nullable: true, Metadata: fieldIDMeta(3)},
		{Name: "dec", Type: &arrow.Decimal128Type{Precision: 9, Scale: 2}, Metadata: fieldIDMeta(4)},
		{Name: "s", Type: arrow.StructOf(innerField), Metadata: fieldIDMeta(5)},
	}, nil)

	bldr := array.NewRecordBuilder(memory.DefaultAllocator, sc)
	defer bldr.Release()
	for i := range int64(1000) {
		bldr.Field(0).(*array.Int64Builder).Append(i)
		bldr.Field(1).(*array.StringBuilder).Append(fmt.Sprintf("k%04d", i))
		if i >= 900 {
			bldr.Field(2).AppendNull()
		} else {
			bldr.Field(2).(*array.Int32Builder).Append(int32(i))
		}
		bldr.Field(3).(*array.Decimal128Builder).Append(decimal128.FromI64(i))
		sb := bldr.Field(4).(*array.StructBuilder)
		sb.Append(true)
		sb.FieldBuilder(0).(*array.Int64Builder).Append(i)
	}
	rec := bldr.NewRecordBatch()
	defer rec.Release()

	props := parquet.NewWriterProperties(append([]parquet.WriterProperty{
		parquet.WithPageIndexEnabled(true),
		parquet.WithDataPageSize(1),
		parquet.WithBatchSize(100),
		parquet.WithDictionaryDefault(false),
		parquet.WithStats(true),
		parquet.WithStoreDecimalAsInteger(true),
	}, opts...)...)
	var buf bytes.Buffer
	w, err := pqarrow.NewFileWriter(sc, &buf, props, pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, w.Write(rec))
	require.NoError(t, w.Close())

	rdr, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = rdr.Close() })
	require.Equal(t, 1, rdr.NumRowGroups())

	return rdr
}

func pageIndexFieldIDs(rdr *file.Reader) map[int]int {
	sc := rdr.MetaData().Schema
	out := make(map[int]int, sc.NumColumns())
	for i := range sc.NumColumns() {
		out[int(sc.Column(i).SchemaNode().FieldID())] = i
	}

	return out
}

func evalPageRowRanges(t *testing.T, rdr *file.Reader, fieldIDToCol map[int]int, expr iceberg.BooleanExpression) []rowRange {
	t.Helper()

	rewritten, err := iceberg.RewriteNotExpr(expr)
	require.NoError(t, err)
	bound, err := iceberg.BindExpr(pageIndexTestSchema, rewritten, true)
	require.NoError(t, err)
	idx, err := rdr.GetPageIndexReader().RowGroup(0)
	require.NoError(t, err)

	ranges, err := pageRowRanges(bound, collectSortedInSets(bound), rdr.MetaData().RowGroup(0), idx, fieldIDToCol)
	require.NoError(t, err)

	return ranges
}

func TestPageRowRanges(t *testing.T) {
	rdr := writePageIndexFile(t)
	fieldIDToCol := pageIndexFieldIDs(rdr)
	all := []rowRange{{0, 1000}}
	id := iceberg.Reference("id")
	dec := func(unscaled int64) iceberg.Decimal {
		return iceberg.Decimal{Val: decimal128.FromI64(unscaled), Scale: 2}
	}

	t.Run("ten pages per column", func(t *testing.T) {
		idx, err := rdr.GetPageIndexReader().RowGroup(0)
		require.NoError(t, err)
		for col := range rdr.MetaData().Schema.NumColumns() {
			oi, err := idx.GetOffsetIndex(col)
			require.NoError(t, err)
			require.Len(t, oi.GetPageLocations(), 10, "column %d", col)
		}
	})

	cases := []struct {
		name string
		expr iceberg.BooleanExpression
		want []rowRange
	}{
		{"eq", iceberg.EqualTo(id, int64(250)), []rowRange{{200, 300}}},
		{"lt", iceberg.LessThan(id, int64(150)), []rowRange{{0, 200}}},
		{"gte", iceberg.GreaterThanEqual(id, int64(950)), []rowRange{{900, 1000}}},
		{"and range", iceberg.NewAnd(iceberg.GreaterThanEqual(id, int64(120)), iceberg.LessThan(id, int64(330))), []rowRange{{100, 400}}},
		{"in", iceberg.IsIn(id, int64(5), int64(505)), []rowRange{{0, 100}, {500, 600}}},
		{"or", iceberg.NewOr(iceberg.LessThan(id, int64(50)), iceberg.GreaterThanEqual(id, int64(950))), []rowRange{{0, 100}, {900, 1000}}},
		{"no match", iceberg.EqualTo(id, int64(5000)), nil},
		{"not", iceberg.NewNot(iceberg.GreaterThanEqual(id, int64(100))), []rowRange{{0, 100}}},
		{"is null", iceberg.IsNull(iceberg.Reference("opt")), []rowRange{{900, 1000}}},
		{"not null", iceberg.NotNull(iceberg.Reference("opt")), []rowRange{{0, 900}}},
		{"gte skips null page", iceberg.GreaterThanEqual(iceberg.Reference("opt"), int32(850)), []rowRange{{800, 900}}},
		{"starts with", iceberg.StartsWith(iceberg.Reference("name"), "k05"), []rowRange{{500, 600}}},
		{"decimal eq", iceberg.EqualTo(iceberg.Reference("dec"), dec(730)), []rowRange{{700, 800}}},
		{"struct leaf", iceberg.EqualTo(iceberg.Reference("s.inner"), int64(410)), []rowRange{{400, 500}}},
		{"always true", iceberg.AlwaysTrue{}, all},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, evalPageRowRanges(t, rdr, fieldIDToCol, tc.expr))
		})
	}

	t.Run("missing field id", func(t *testing.T) {
		got := evalPageRowRanges(t, rdr, map[int]int{2: fieldIDToCol[2]}, iceberg.EqualTo(id, int64(250)))
		require.Equal(t, all, got)
	})

	t.Run("bounds that do not decode", func(t *testing.T) {
		got := evalPageRowRanges(t, rdr, map[int]int{3: fieldIDToCol[1]}, iceberg.EqualTo(iceberg.Reference("opt"), int32(5)))
		require.Equal(t, all, got)
	})

	t.Run("decimal twice on one reader", func(t *testing.T) {
		idx, err := rdr.GetPageIndexReader().RowGroup(0)
		require.NoError(t, err)
		bound, err := iceberg.BindExpr(pageIndexTestSchema, iceberg.EqualTo(iceberg.Reference("dec"), dec(730)), true)
		require.NoError(t, err)
		for range 2 {
			got, err := pageRowRanges(bound, nil, rdr.MetaData().RowGroup(0), idx, fieldIDToCol)
			require.NoError(t, err)
			require.Equal(t, []rowRange{{700, 800}}, got)
		}
	})

	t.Run("no page index", func(t *testing.T) {
		noIdx := writePageIndexFile(t, parquet.WithPageIndexEnabled(false))
		got := evalPageRowRanges(t, noIdx, pageIndexFieldIDs(noIdx), iceberg.EqualTo(id, int64(250)))
		require.Equal(t, all, got)
	})

	t.Run("no page index on one column", func(t *testing.T) {
		noID := writePageIndexFile(t, parquet.WithPageIndexEnabledFor("id", false))
		expr := iceberg.NewAnd(iceberg.EqualTo(id, int64(250)), iceberg.StartsWith(iceberg.Reference("name"), "k05"))
		got := evalPageRowRanges(t, noID, pageIndexFieldIDs(noID), expr)
		require.Equal(t, []rowRange{{500, 600}}, got)
	})
}

func TestRowRangeOps(t *testing.T) {
	cases := []struct {
		name    string
		a, b    []rowRange
		and, or []rowRange
	}{
		{"one wide, many narrow", []rowRange{{1, 5}}, []rowRange{{1, 2}, {3, 6}}, []rowRange{{1, 2}, {3, 5}}, []rowRange{{1, 6}}},
		{
			"misaligned",
			[]rowRange{{0, 10}, {20, 30}, {40, 50}},
			[]rowRange{{5, 25}, {28, 45}},
			[]rowRange{{5, 10}, {20, 25}, {28, 30}, {40, 45}},
			[]rowRange{{0, 50}},
		},
		{"touching", []rowRange{{0, 10}}, []rowRange{{10, 20}}, nil, []rowRange{{0, 20}}},
		{"disjoint", []rowRange{{0, 5}, {30, 40}}, []rowRange{{10, 20}}, nil, []rowRange{{0, 5}, {10, 20}, {30, 40}}},
		{"one side empty", nil, []rowRange{{0, 5}}, nil, []rowRange{{0, 5}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.and, intersectRanges(tc.a, tc.b))
			require.Equal(t, tc.and, intersectRanges(tc.b, tc.a))
			require.Equal(t, tc.or, unionRanges(tc.a, tc.b))
			require.Equal(t, tc.or, unionRanges(tc.b, tc.a))
		})
	}
}
