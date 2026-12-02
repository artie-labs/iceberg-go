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

package table_test

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

func TestScanMissingNestedChildKeepsParentValidity(t *testing.T) {
	cases := []struct {
		name     string
		typ      iceberg.Type
		data     string
		addPath  []string
		selected string
		matcher  bool
		check    func(t *testing.T, col arrow.Array)
	}{
		{
			name: "struct",
			typ: iceberg.NewStructType(
				iceberg.NestedField{ID: 2, Name: "a", Type: iceberg.PrimitiveTypes.String},
				iceberg.NestedField{ID: 3, Name: "b", Type: iceberg.PrimitiveTypes.String},
			),
			data:     `[{"n":1,"payload":null},{"n":1,"payload":{"a":"y","b":"x"}},{"n":1,"payload":{"a":null,"b":null}}]`,
			addPath:  []string{"payload", "c"},
			selected: "payload.c",
			matcher:  true,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, []bool{true, false, false}, nulls(col))
			},
		},
		{
			name: "struct_in_struct",
			typ: iceberg.NewStructType(
				iceberg.NestedField{ID: 2, Name: "inner", Type: iceberg.NewStructType(
					iceberg.NestedField{ID: 4, Name: "a", Type: iceberg.PrimitiveTypes.String},
				)},
				iceberg.NestedField{ID: 3, Name: "n", Type: iceberg.PrimitiveTypes.Int64},
			),
			data:     `[{"n":1,"payload":{"inner":null,"n":1}},{"n":1,"payload":{"inner":{"a":"x"},"n":2}},{"n":1,"payload":null}]`,
			addPath:  []string{"payload", "inner", "c"},
			selected: "payload.inner.c",
			matcher:  true,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, []bool{false, false, true}, nulls(col))
				inner := col.(*array.Struct).Field(0)
				require.True(t, inner.IsNull(0))
				require.False(t, inner.IsNull(1))
			},
		},
		{
			name: "list_of_struct",
			typ: iceberg.NewListType(2, iceberg.NewStructType(
				iceberg.NestedField{ID: 3, Name: "a", Type: iceberg.PrimitiveTypes.Int64},
			), false),
			data:     `[{"n":1,"payload":null},{"n":1,"payload":[]},{"n":1,"payload":[null,{"a":1}]}]`,
			addPath:  []string{"payload", "element", "c"},
			selected: "payload.element.c",
			check: func(t *testing.T, col arrow.Array) {
				list := col.(*array.List)
				require.Equal(t, []bool{true, false, false}, nulls(list))
				start, end := list.ValueOffsets(1)
				require.Zero(t, end-start)
				start, end = list.ValueOffsets(2)
				require.EqualValues(t, 2, end-start)
				require.True(t, list.ListValues().IsNull(int(start)))
				require.False(t, list.ListValues().IsNull(int(start)+1))
			},
		},
		{
			name: "map_value_struct",
			typ: iceberg.NewMapType(2, iceberg.PrimitiveTypes.String, 3, iceberg.NewStructType(
				iceberg.NestedField{ID: 4, Name: "a", Type: iceberg.PrimitiveTypes.Int64},
			), false),
			data:     `[{"n":1,"payload":null},{"n":1,"payload":[]},{"n":1,"payload":[{"key":"k","value":null},{"key":"k2","value":{"a":1}}]}]`,
			addPath:  []string{"payload", "value", "c"},
			selected: "payload.value.c",
			check: func(t *testing.T, col arrow.Array) {
				m := col.(*array.Map)
				require.Equal(t, []bool{true, false, false}, nulls(m))
				start, end := m.ValueOffsets(1)
				require.Zero(t, end-start)
				start, end = m.ValueOffsets(2)
				require.EqualValues(t, 2, end-start)
				require.True(t, m.Items().IsNull(int(start)))
				require.False(t, m.Items().IsNull(int(start)+1))
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			loc := filepath.ToSlash(t.TempDir())
			sc := iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "payload", Type: tc.typ},
				iceberg.NestedField{ID: 10, Name: "n", Type: iceberg.PrimitiveTypes.Int64})
			meta, err := table.NewMetadata(sc, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, loc,
				iceberg.Properties{table.WriteDeleteModeKey: table.WriteModeMergeOnRead})
			require.NoError(t, err)
			tbl := table.New(table.Identifier{"db", "carrier"}, meta, loc+"/metadata/v1.metadata.json",
				func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, &rowDeltaCatalog{metadata: meta})
			arrSc, err := table.SchemaToArrowSchema(sc, nil, false, false)
			require.NoError(t, err)
			path := loc + "/data/old.parquet"
			writeParquetFile(t, path, arrSc, tc.data)
			tx := tbl.NewTransaction()
			require.NoError(t, tx.AddDataFilesByPath(ctx, []string{path}, nil, false))
			tbl, err = tx.Commit(ctx)
			require.NoError(t, err)
			tx = tbl.NewTransaction()
			require.NoError(t, tx.UpdateSchema(true, false).AddColumn(tc.addPath, iceberg.PrimitiveTypes.String, "", false, nil).Commit())
			tbl, err = tx.Commit(ctx)
			require.NoError(t, err)

			_, records, err := tbl.Scan(table.WithSelectedFields(tc.selected)).ToArrowRecords(ctx)
			require.NoError(t, err)
			var rows int64
			for rec, err := range records {
				require.NoError(t, err)
				require.EqualValues(t, 1, rec.NumCols())
				require.EqualValues(t, 3, rec.NumRows())
				tc.check(t, rec.Column(0))
				rows += rec.NumRows()
				rec.Release()
			}
			require.EqualValues(t, 3, rows)
			if !tc.matcher {
				return
			}

			// Merge-on-read delete matchers see the same parent validity.
			calls := 0
			matcher := func(_ context.Context, batch arrow.RecordBatch) (*array.Boolean, error) {
				calls++
				tc.check(t, batch.Column(0))
				bldr := array.NewBooleanBuilder(memory.DefaultAllocator)
				defer bldr.Release()
				bldr.AppendValues(make([]bool, batch.NumRows()), nil)

				return bldr.NewBooleanArray(), nil
			}
			_, err = tbl.Delete(ctx, iceberg.IsNull(iceberg.Reference(tc.selected)), nil,
				table.WithDeleteRowMatcher([]string{tc.selected}, matcher))
			require.NoError(t, err)
			require.Equal(t, 1, calls)
		})
	}
}

func nulls(col arrow.Array) []bool {
	out := make([]bool, col.Len())
	for i := range out {
		out[i] = col.IsNull(i)
	}

	return out
}
