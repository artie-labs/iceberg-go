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
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
	"github.com/stretchr/testify/require"
)

func TestWriteProjection(t *testing.T) {
	idName := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String},
	)
	withID := func(f arrow.Field, id string) arrow.Field {
		f.Metadata = arrow.NewMetadata([]string{ArrowParquetFieldIDKey, "comment"}, []string{id, "extra"})

		return f
	}
	id := arrow.Field{Name: "id", Type: arrow.PrimitiveTypes.Int64}
	name := arrow.Field{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true}
	values := map[arrow.Type]string{
		arrow.INT32:     `[1, 2, 3]`,
		arrow.INT64:     `[1, 2, 3]`,
		arrow.STRING:    `["a", null, "c"]`,
		arrow.TIMESTAMP: `[1001, null, 3999]`,
	}

	tests := []struct {
		name      string
		table     *iceberg.Schema
		input     []arrow.Field
		values    []string
		provided  *iceberg.Schema
		exact     bool
		wantReuse bool
	}{
		{name: "no field ids", table: idName, input: []arrow.Field{id, name}, wantReuse: true},
		{name: "matching field ids", table: idName, input: []arrow.Field{withID(id, "1"), withID(name, "2")}, wantReuse: true},
		{name: "exact target schema", table: idName, exact: true},
		{
			name: "required column with nulls", table: idName,
			input:     []arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true}, name},
			values:    []string{`[1, null, 3]`, `["a", "b", "c"]`},
			wantReuse: true,
		},
		{name: "wrong field id", table: idName, input: []arrow.Field{withID(id, "2"), withID(name, "1")}},
		{name: "reordered columns", table: idName, input: []arrow.Field{name, id}},
		{
			name: "type not equal", table: idName,
			input: []arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int32}, name},
		},
		{
			name: "duplicate name", table: idName, provided: idName,
			input:  []arrow.Field{id, {Name: "id", Type: arrow.BinaryTypes.String, Nullable: true}},
			values: []string{`[1, 2, 3]`, `["a", "b", "c"]`},
		},
		{
			name: "extra column", table: idName, provided: idName,
			input: []arrow.Field{id, name, {Name: "extra", Type: arrow.PrimitiveTypes.Int64, Nullable: true}},
		},
		{
			name: "missing optional column",
			table: iceberg.NewSchema(0, append(idName.Fields(),
				iceberg.NestedField{ID: 3, Name: "note", Type: iceberg.PrimitiveTypes.String})...),
			input: []arrow.Field{id, name},
		},
		{
			name: "missing write-default column",
			table: iceberg.NewSchema(0, append(idName.Fields(),
				iceberg.NestedField{ID: 3, Name: "category", Type: iceberg.PrimitiveTypes.Int64, Required: true, WriteDefault: int64(42)})...),
			input: []arrow.Field{id, name},
		},
		{
			name: "sanitized name",
			table: iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "a.b", Type: iceberg.PrimitiveTypes.Int64, Required: true}),
			input: []arrow.Field{{Name: "a.b", Type: arrow.PrimitiveTypes.Int64}},
		},
		{
			name: "ns timestamp downcast",
			table: iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp}),
			input: []arrow.Field{{Name: "ts", Type: arrow.FixedWidthTypes.Timestamp_ns, Nullable: true}},
			provided: iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp}),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			ctx := compute.WithAllocator(t.Context(), mem)

			requested, err := iceberg.SanitizeColumnNames(tt.table)
			require.NoError(t, err)
			target, err := SchemaToArrowSchemaWithOptions(requested, ArrowSchemaOptions{IncludeFieldIDs: true})
			require.NoError(t, err)

			inputSchema := arrow.NewSchema(tt.input, nil)
			if tt.exact {
				inputSchema = target
			}
			provided := tt.provided
			if provided == nil {
				provided, err = ArrowSchemaToIcebergWithOptions(inputSchema, ArrowToIcebergOptions{
					NameMapping: tt.table.NameMapping(),
					TableSchema: tt.table,
				})
				require.NoError(t, err)
			}

			cols := make([]arrow.Array, inputSchema.NumFields())
			for i, f := range inputSchema.Fields() {
				vals := values[f.Type.ID()]
				if tt.values != nil {
					vals = tt.values[i]
				}
				cols[i], _, err = array.FromJSON(mem, f.Type, strings.NewReader(vals))
				require.NoError(t, err)
				defer cols[i].Release()
			}
			batch := array.NewRecordBatch(inputSchema, cols, 3)
			defer batch.Release()

			opts := SchemaOptions{DowncastTimestamp: true, IncludeFieldIDs: true, UseWriteDefault: true}
			p := writeProjection{requested: requested, provided: provided, target: target, opts: opts}
			got, gotErr := p.project(ctx, batch)
			require.Equal(t, tt.wantReuse, p.reuse)

			want, wantErr := toRequestedSchema(ctx, requested, provided, batch, opts, target)
			if wantErr != nil {
				require.Error(t, gotErr)

				return
			}
			require.NoError(t, gotErr)
			defer got.Release()
			defer want.Release()

			require.True(t, array.RecordEqual(want, got))
			require.True(t, arrowSchemaEqual(want.Schema(), got.Schema()),
				"want %s, got %s", want.Schema(), got.Schema())
			if tt.exact {
				require.Same(t, batch, got)
			}
			if tt.wantReuse {
				for i := range got.Columns() {
					require.Same(t, batch.Column(i), got.Column(i))
				}
			}
		})
	}
}

func TestWriteProjectionRecomputesOnSchemaChange(t *testing.T) {
	requested := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64})
	target, err := SchemaToArrowSchemaWithOptions(requested, ArrowSchemaOptions{IncludeFieldIDs: true})
	require.NoError(t, err)

	for _, tc := range []struct {
		name      string
		types     []arrow.DataType
		wantReuse []bool
	}{
		{
			name:      "matching then mismatched",
			types:     []arrow.DataType{arrow.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Int32},
			wantReuse: []bool{true, false},
		},
		{
			name:      "mismatched then matching",
			types:     []arrow.DataType{arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int64},
			wantReuse: []bool{false, true},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := writeProjection{requested: requested, provided: requested, target: target}
			for i, typ := range tc.types {
				sc := arrow.NewSchema([]arrow.Field{{Name: "id", Type: typ, Nullable: true}}, nil)
				batch, _, err := array.RecordFromJSON(memory.DefaultAllocator, sc, strings.NewReader(`[{"id": 1}]`))
				require.NoError(t, err)
				defer batch.Release()

				out, err := p.project(t.Context(), batch)
				require.NoError(t, err)
				defer out.Release()
				require.Equal(t, tc.wantReuse[i], p.reuse)
				require.True(t, arrow.TypeEqual(arrow.PrimitiveTypes.Int64, out.Column(0).DataType()))
			}
		})
	}
}
