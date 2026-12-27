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

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

// Each partition writes a batch of "b" and then a batch with only empty values. The file's bounds must cover both, or a
// delete of "b" drops the whole file and a filter for the empty value skips it.
func TestEmptyValuesAreInFileBounds(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	nested := iceberg.NewStructType(iceberg.NestedField{ID: 6, Name: "x", Type: iceberg.PrimitiveTypes.String})
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "p", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 3, Name: "str", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 4, Name: "st", Type: nested},
		iceberg.NestedField{ID: 5, Name: "bin", Type: iceberg.PrimitiveTypes.Binary},
	)
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1000, Name: "p", Transform: iceberg.IdentityTransform{}})
	arrowSchema, err := table.SchemaToArrowSchema(schema, nil, true, false)
	require.NoError(t, err)
	data, err := array.TableFromJSON(mem, arrowSchema, []string{`[
		{"id": 1, "p": 1, "str": "b", "st": {"x": "b"}, "bin": "Yg=="}, {"id": 2, "p": 2, "str": "b", "st": {"x": "b"}, "bin": "Yg=="},
		{"id": 3, "p": 1, "str": "", "st": {"x": ""}, "bin": ""}, {"id": 4, "p": 2, "str": "", "st": {"x": ""}, "bin": ""}
	]`})
	require.NoError(t, err)
	defer data.Release()

	newTable := func(t *testing.T, mode string) *table.Table {
		location := filepath.ToSlash(t.TempDir())
		meta, err := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, location, iceberg.Properties{
			table.PropertyFormatVersion: "2", table.WriteDeleteModeKey: mode,
		})
		require.NoError(t, err)
		tbl := table.New(table.Identifier{"db", "empty_values"}, meta, location+"/metadata/v1.metadata.json",
			func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, &rowDeltaCatalog{metadata: meta})
		tbl, err = tbl.AppendTable(compute.WithAllocator(t.Context(), mem), data, 2, nil)
		require.NoError(t, err)

		return tbl
	}
	ids := func(t *testing.T, tbl *table.Table, opts ...table.ScanOption) []int64 {
		_, batches, err := tbl.Scan(opts...).ToArrowRecords(t.Context())
		require.NoError(t, err)
		var got []int64
		for batch, err := range batches {
			require.NoError(t, err)
			got = append(got, batch.Column(0).(*array.Int64).Int64Values()...)
			batch.Release()
		}

		return got
	}
	filters := map[string]func(string) iceberg.BooleanExpression{
		"str":  func(v string) iceberg.BooleanExpression { return iceberg.EqualTo(iceberg.Reference("str"), v) },
		"st.x": func(v string) iceberg.BooleanExpression { return iceberg.EqualTo(iceberg.Reference("st.x"), v) },
		"bin":  func(v string) iceberg.BooleanExpression { return iceberg.EqualTo(iceberg.Reference("bin"), []byte(v)) },
	}
	for column, equal := range filters {
		t.Run("scan "+column, func(t *testing.T) {
			require.ElementsMatch(t, []int64{3, 4}, ids(t, newTable(t, table.WriteModeCopyOnWrite), table.WithRowFilter(equal(""))))
		})
		for _, mode := range []string{table.WriteModeCopyOnWrite, table.WriteModeMergeOnRead} {
			t.Run("delete "+column+" "+mode, func(t *testing.T) {
				tbl, err := newTable(t, mode).Delete(t.Context(), equal("b"), nil)
				require.NoError(t, err)
				require.ElementsMatch(t, []int64{3, 4}, ids(t, tbl))
			})
		}
	}
}
