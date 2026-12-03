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
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	pqschema "github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/artie-labs/iceberg-go"
	icebergio "github.com/artie-labs/iceberg-go/io"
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

func nestedWriteSchema() *iceberg.Schema {
	return iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "point", Type: &iceberg.StructType{FieldList: []iceberg.NestedField{
			{ID: 5, Name: "x", Type: iceberg.PrimitiveTypes.Float64, Required: true},
			{ID: 6, Name: "label", Type: iceberg.PrimitiveTypes.String, Doc: "point label"},
		}}},
		iceberg.NestedField{ID: 3, Name: "events", Type: &iceberg.ListType{
			ElementID: 7,
			Element: &iceberg.StructType{FieldList: []iceberg.NestedField{
				{ID: 8, Name: "at", Type: iceberg.PrimitiveTypes.Int64, Required: true},
				{ID: 9, Name: "kind", Type: iceberg.PrimitiveTypes.String},
			}},
		}},
		iceberg.NestedField{ID: 4, Name: "tags", Type: &iceberg.MapType{
			KeyID: 10, KeyType: iceberg.PrimitiveTypes.String,
			ValueID: 11, ValueType: iceberg.PrimitiveTypes.String,
		}},
	)
}

const nestedWriteRows = `[
	{"id": 1, "point": {"x": 1.5, "label": "a"}, "events": [{"at": 10, "kind": "k"}], "tags": [{"key": "a", "value": "b"}]},
	{"id": 2, "point": null, "events": null, "tags": null},
	{"id": 3, "point": {"x": 2.5, "label": null}, "events": [], "tags": []},
	{"id": 4, "point": {"x": 3.5, "label": "d"}, "events": [{"at": 11, "kind": null}, {"at": 12, "kind": "z"}], "tags": [{"key": "c", "value": null}]}
]`

func TestWriteProjectionNested(t *testing.T) {
	table := nestedWriteSchema()
	plain, err := SchemaToArrowSchemaWithOptions(table, ArrowSchemaOptions{})
	require.NoError(t, err)
	withIDs, err := SchemaToArrowSchemaWithOptions(table, ArrowSchemaOptions{IncludeFieldIDs: true})
	require.NoError(t, err)
	withField := func(sc *arrow.Schema, i int, f arrow.Field) *arrow.Schema {
		fields := sc.Fields()
		fields[i] = f

		return arrow.NewSchema(fields, nil)
	}
	point := func(x arrow.Field, rest ...arrow.Field) arrow.Field {
		return arrow.Field{Name: "point", Type: arrow.StructOf(append([]arrow.Field{x}, rest...)...), Nullable: true}
	}
	label := arrow.Field{Name: "label", Type: arrow.BinaryTypes.String, Nullable: true}
	nestedIDsOnly := withIDs.Fields()
	for i := range nestedIDsOnly {
		nestedIDsOnly[i].Metadata = arrow.Metadata{}
	}

	idMeta := func(id string) arrow.Metadata {
		return arrow.NewMetadata([]string{ArrowParquetFieldIDKey}, []string{id})
	}

	tests := []struct {
		name      string
		input     *arrow.Schema
		offset    int64
		wantReuse bool
	}{
		{name: "struct, list and map", input: plain, wantReuse: true},
		{name: "nulls with offset", input: plain, offset: 1, wantReuse: true},
		{name: "matching nested field ids", input: arrow.NewSchema(nestedIDsOnly, nil), wantReuse: true},
		{
			name: "wrong nested field id",
			input: withField(withIDs, 1, point(
				arrow.Field{Name: "x", Type: arrow.PrimitiveTypes.Float64, Metadata: idMeta("6")},
				arrow.Field{Name: "label", Type: arrow.BinaryTypes.String, Nullable: true, Metadata: idMeta("5")})),
		},
		{
			name:  "nested type promotion",
			input: withField(plain, 1, point(arrow.Field{Name: "x", Type: arrow.PrimitiveTypes.Float32}, label)),
		},
		{
			name:  "missing nested field",
			input: withField(plain, 1, point(arrow.Field{Name: "x", Type: arrow.PrimitiveTypes.Float64})),
		},
		{
			name: "large list",
			input: withField(plain, 2, arrow.Field{
				Name: "events", Nullable: true,
				Type: arrow.LargeListOf(plain.Field(2).Type.(*arrow.ListType).Elem()),
			}),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			ctx := compute.WithAllocator(t.Context(), mem)

			requested, inputSchema := table, tt.input
			target, err := SchemaToArrowSchemaWithOptions(requested, ArrowSchemaOptions{IncludeFieldIDs: true})
			require.NoError(t, err)
			provided, err := ArrowSchemaToIcebergWithOptions(inputSchema, ArrowToIcebergOptions{
				NameMapping: requested.NameMapping(),
				TableSchema: requested,
			})
			require.NoError(t, err)

			full, _, err := array.RecordFromJSON(mem, inputSchema, strings.NewReader(nestedWriteRows))
			require.NoError(t, err)
			defer full.Release()
			batch := full.NewSlice(tt.offset, full.NumRows())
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
			require.True(t, arrowSchemaEqual(want.Schema(), got.Schema()))
		})
	}
}

func TestReusableNested(t *testing.T) {
	tests := []struct {
		name string
		typ  arrow.DataType
		want bool
	}{
		{name: "struct of leaves", typ: arrow.StructOf(arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int64}), want: true},
		{name: "extension in struct", typ: arrow.StructOf(arrow.Field{Name: "u", Type: extensions.NewUUIDType()})},
		{name: "extension in list", typ: arrow.ListOf(extensions.NewUUIDType())},
		{
			name: "dictionary in list",
			typ:  arrow.ListOf(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, reusableNested(tt.typ, tt.typ))
		})
	}
}

func TestWriteRecordsNestedFieldIDs(t *testing.T) {
	t.Run("sliced batch keeps field ids and values", func(t *testing.T) {
		schema := nestedWriteSchema()
		input, err := SchemaToArrowSchemaWithOptions(schema, ArrowSchemaOptions{})
		require.NoError(t, err)
		full, _, err := array.RecordFromJSON(memory.DefaultAllocator, input, strings.NewReader(nestedWriteRows))
		require.NoError(t, err)
		defer full.Release()
		batch := full.NewSlice(1, full.NumRows())
		defer batch.Release()

		loc := filepath.ToSlash(t.TempDir())
		spec := iceberg.NewPartitionSpec()
		meta, err := NewMetadata(schema, &spec, UnsortedSortOrder, loc, iceberg.Properties{})
		require.NoError(t, err)
		tbl := New(Identifier{"test", "nested"}, meta, filepath.Join(loc, "metadata", "v1.metadata.json"),
			func(context.Context) (icebergio.IO, error) { return icebergio.LocalFS{}, nil }, nil)

		records := func(yield func(arrow.RecordBatch, error) bool) {
			batch.Retain()
			yield(batch, nil)
		}
		var files []iceberg.DataFile
		for df, err := range WriteRecords(t.Context(), tbl, input, records) {
			require.NoError(t, err)
			files = append(files, df)
		}
		require.Len(t, files, 1)
		require.EqualValues(t, 3, files[0].Count())

		rdr, err := file.OpenParquetFile(files[0].FilePath(), false)
		require.NoError(t, err)
		defer rdr.Close()

		got := map[string]int32{}
		var walk func(prefix string, n pqschema.Node)
		walk = func(prefix string, n pqschema.Node) {
			path := prefix + n.Name()
			if n.FieldID() >= 0 {
				got[path] = n.FieldID()
			}
			if g, ok := n.(*pqschema.GroupNode); ok {
				for i := range g.NumFields() {
					walk(path+".", g.Field(i))
				}
			}
		}
		root := rdr.MetaData().Schema.Root()
		for i := range root.NumFields() {
			walk("", root.Field(i))
		}
		require.Equal(t, map[string]int32{
			"id": 1, "point": 2, "events": 3, "tags": 4, "point.x": 5, "point.label": 6,
			"events.list.element": 7, "events.list.element.at": 8, "events.list.element.kind": 9,
			"tags.key_value.key": 10, "tags.key_value.value": 11,
		}, got)

		fr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
		require.NoError(t, err)
		tab, err := fr.ReadTable(t.Context())
		require.NoError(t, err)
		defer tab.Release()
		require.EqualValues(t, batch.NumRows(), tab.NumRows())
		for c := range int(tab.NumCols()) {
			gotCol, err := array.Concatenate(tab.Column(c).Data().Chunks(), memory.DefaultAllocator)
			require.NoError(t, err)
			defer gotCol.Release()
			wantJSON, err := batch.Column(c).MarshalJSON()
			require.NoError(t, err)
			gotJSON, err := gotCol.MarshalJSON()
			require.NoError(t, err)
			require.JSONEq(t, string(wantJSON), string(gotJSON), "column %s", tab.Schema().Field(c).Name)
		}
	})
}
