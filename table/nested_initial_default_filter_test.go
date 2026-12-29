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
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

func TestScanNestedInitialDefaultRespectsParentValidity(t *testing.T) {
	for _, requiredParent := range []bool{false, true} {
		name := "optional parent"
		if requiredParent {
			name = "required parent"
		}
		t.Run(name, func(t *testing.T) {
			oldSchema := iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
				iceberg.NestedField{
					ID: 2, Name: "loc", Required: requiredParent,
					Type: iceberg.NewStructType(
						iceberg.NestedField{ID: 3, Name: "city", Type: iceberg.PrimitiveTypes.String},
					),
				},
			)
			tbl := newEqDeleteReadTestTableWithSchema(t, oldSchema,
				iceberg.Properties{table.PropertyFormatVersion: "3"})
			fileSchema, err := table.SchemaToArrowSchema(oldSchema, nil, false, false)
			require.NoError(t, err)
			dataPath := tbl.Location() + "/data/before-nested-default.parquet"
			rows := `[{"id":1,"loc":{"city":"Berlin"}}]`
			if !requiredParent {
				rows = `[{"id":1,"loc":{"city":"Berlin"}},{"id":2,"loc":null}]`
			}
			writeParquetFile(t, dataPath, fileSchema, rows)

			tx := tbl.NewTransaction()
			require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
			tbl, err = tx.Commit(t.Context())
			require.NoError(t, err)

			tx = tbl.NewTransaction()
			require.NoError(t, tx.UpdateSchema(true, false).
				AddColumn([]string{"loc", "country"}, iceberg.PrimitiveTypes.String, "", false, iceberg.StringLiteral("DE")).
				Commit())
			tbl, err = tx.Commit(t.Context())
			require.NoError(t, err)

			filterIDs := func(filter iceberg.BooleanExpression) []int64 {
				t.Helper()
				result, scanErr := tbl.Scan(
					table.WithRowFilter(filter), table.WithSelectedFields("id")).ToArrowTable(t.Context())
				require.NoError(t, scanErr)
				defer result.Release()
				ids := make([]int64, 0, int(result.NumRows()))
				for _, chunk := range result.Column(0).Data().Chunks() {
					values := chunk.(*array.Int64)
					for i := range values.Len() {
						ids = append(ids, values.Value(i))
					}
				}
				slices.Sort(ids)

				return ids
			}

			country := iceberg.Reference("loc.country")
			require.Equal(t, []int64{1}, filterIDs(iceberg.EqualTo(country, "DE")))
			require.Equal(t, []int64{1}, filterIDs(iceberg.NotEqualTo(country, "FR")))
			require.Equal(t, []int64{1}, filterIDs(iceberg.NewNot(iceberg.EqualTo(country, "FR"))))
			require.Empty(t, filterIDs(iceberg.NewNot(iceberg.EqualTo(country, "DE"))))
			if !requiredParent {
				require.Equal(t, []int64{2}, filterIDs(iceberg.IsNull(country)))
				require.Equal(t, []int64{1}, filterIDs(iceberg.NotNull(country)))

				// A merge-on-read delete must use the defaulted child as its
				// row predicate, while retaining the row with a null parent.
				tx = tbl.NewTransaction()
				require.NoError(t, tx.SetProperties(iceberg.Properties{
					table.WriteDeleteModeKey: table.WriteModeMergeOnRead,
				}))
				tbl, err = tx.Commit(t.Context())
				require.NoError(t, err)
				tbl, err = tbl.Delete(t.Context(), iceberg.EqualTo(country, "DE"), nil)
				require.NoError(t, err)
				require.Equal(t, []int64{2}, filterIDs(iceberg.AlwaysTrue{}))
			}
		})
	}
}

func TestCopyOnWriteDeleteNestedInitialDefault(t *testing.T) {
	oldSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{
			ID: 2, Name: "loc",
			Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 3, Name: "city", Type: iceberg.PrimitiveTypes.String},
			),
		},
	)
	tbl := newEqDeleteReadTestTableWithSchema(t, oldSchema, iceberg.Properties{
		table.PropertyFormatVersion: "2",
	})
	fileSchema, err := table.SchemaToArrowSchema(oldSchema, nil, false, false)
	require.NoError(t, err)
	dataPath := tbl.Location() + "/data/copy-on-write-nested-default.parquet"
	writeParquetFile(t, dataPath, fileSchema,
		`[{"id":1,"loc":{"city":"Berlin"}},{"id":2,"loc":null}]`)

	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)
	// Keep this file from before v3 so copy-on-write filters rows while reading it.
	tbl = upgradeToV3(t, tbl)

	tx = tbl.NewTransaction()
	require.NoError(t, tx.UpdateSchema(true, false).
		AddColumn([]string{"loc", "country"}, iceberg.PrimitiveTypes.String, "", false, iceberg.StringLiteral("DE")).
		Commit())
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)
	tx = tbl.NewTransaction()
	require.NoError(t, tx.SetProperties(iceberg.Properties{
		table.WriteDeleteModeKey: table.WriteModeCopyOnWrite,
	}))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)

	tbl, err = tbl.Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("loc.country"), "DE"), nil)
	require.NoError(t, err)
	result, err := tbl.Scan(table.WithRowFilter(iceberg.AlwaysTrue{}), table.WithSelectedFields("id")).ToArrowTable(t.Context())
	require.NoError(t, err)
	defer result.Release()
	require.EqualValues(t, 1, result.NumRows())
	chunk := result.Column(0).Data().Chunks()[0].(*array.Int64)
	require.EqualValues(t, 2, chunk.Value(0))
}

// The filter on a missing nested field reads the whole file. It must still read nanosecond timestamps into the
// table's microsecond column, and leave out a column without a field ID in a file that has IDs on others.
func TestNestedInitialDefaultFilterReadsFileLikeOtherScans(t *testing.T) {
	newTable := func(t *testing.T, note arrow.Metadata) *table.Table {
		t.Helper()
		tbl := newEqDeleteReadTestTableWithSchema(t, iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
			iceberg.NestedField{ID: 2, Name: "loc", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 5, Name: "city", Type: iceberg.PrimitiveTypes.String},
			)},
			iceberg.NestedField{ID: 3, Name: "ts", Type: iceberg.PrimitiveTypes.TimestampTz},
			iceberg.NestedField{ID: 4, Name: "note", Type: iceberg.PrimitiveTypes.String},
		), nameMappingProperties(t, iceberg.NameMapping{{FieldID: new(4), Names: []string{"note"}}}))
		path := tbl.Location() + "/data/file.parquet"
		writeParquetFile(t, path, arrow.NewSchema([]arrow.Field{
			{Name: "note", Type: arrow.BinaryTypes.String, Nullable: true, Metadata: note},
			{Name: "id", Type: arrow.PrimitiveTypes.Int64, Metadata: parquetFieldID("1")},
			{Name: "loc", Type: arrow.StructOf(
				arrow.Field{Name: "city", Type: arrow.BinaryTypes.String, Nullable: true, Metadata: parquetFieldID("5")},
			), Nullable: true, Metadata: parquetFieldID("2")},
			{Name: "ts", Type: &arrow.TimestampType{Unit: arrow.Nanosecond, TimeZone: "UTC"}, Nullable: true, Metadata: parquetFieldID("3")},
		}, nil), `[{"note":"n","id":1,"loc":{"city":"Berlin"},"ts":"2024-06-15 12:30:00.123456789Z"},
			{"note":"n","id":2,"loc":null,"ts":null}]`)
		file, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData, path,
			iceberg.ParquetFile, nil, nil, nil, 2, mustFileSize(t, path))
		require.NoError(t, err)
		tx := tbl.NewTransaction()
		require.NoError(t, tx.AddDataFiles(t.Context(), []iceberg.DataFile{file.Build()}, nil))
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)
		tbl = upgradeToV3(t, tbl)
		tx = tbl.NewTransaction()
		require.NoError(t, tx.SetProperties(iceberg.Properties{table.WriteDeleteModeKey: table.WriteModeMergeOnRead}))
		require.NoError(t, tx.UpdateSchema(true, false).
			AddColumn([]string{"loc", "country"}, iceberg.PrimitiveTypes.String, "", false, iceberg.StringLiteral("DE")).
			Commit())
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)

		return tbl
	}
	germany := iceberg.EqualTo(iceberg.Reference("loc.country"), "DE")
	scan := func(t *testing.T, tbl *table.Table, filter iceberg.BooleanExpression, fields ...string) string {
		t.Helper()

		return scanToJSON(t, tbl.Scan(table.WithRowFilter(filter), table.WithSelectedFields(fields...)))
	}

	t.Run("nanosecond timestamp, scan", func(t *testing.T) {
		tbl := newTable(t, parquetFieldID("4"))
		require.JSONEq(t, `[{"id":1}]`, scan(t, tbl, germany, "id"))
		require.JSONEq(t, `[{"id":1,"ts":"2024-06-15T12:30:00.123456Z"}]`, scan(t, tbl, germany, "id", "ts"))
	})
	t.Run("nanosecond timestamp, delete", func(t *testing.T) {
		tbl, err := newTable(t, parquetFieldID("4")).Delete(t.Context(), germany, nil)
		require.NoError(t, err)
		require.JSONEq(t, `[{"id":2}]`, scan(t, tbl, iceberg.AlwaysTrue{}, "id"))
	})
	t.Run("nanosecond timestamp, row matcher", func(t *testing.T) {
		all := func(_ context.Context, batch arrow.RecordBatch) (*array.Boolean, error) {
			mask := array.NewBooleanBuilder(memory.DefaultAllocator)
			defer mask.Release()
			for range batch.NumRows() {
				mask.Append(true)
			}

			return mask.NewBooleanArray(), nil
		}
		tbl, err := newTable(t, parquetFieldID("4")).Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("id"), int64(1)), nil,
			table.WithDeleteRowMatcher([]string{"id", "ts"}, all))
		require.NoError(t, err)
		require.JSONEq(t, `[{"id":2}]`, scan(t, tbl, iceberg.AlwaysTrue{}, "id"))
	})
	t.Run("column without a field ID, scan", func(t *testing.T) {
		tbl := newTable(t, arrow.Metadata{})
		require.JSONEq(t, `[{"id":1,"note":null}]`, scan(t, tbl, iceberg.EqualTo(iceberg.Reference("id"), int64(1)), "id", "note"))
		require.JSONEq(t, `[{"id":1,"note":null}]`, scan(t, tbl, germany, "id", "note"))
	})
	t.Run("column without a field ID, delete", func(t *testing.T) {
		tbl, err := newTable(t, arrow.Metadata{}).Delete(t.Context(),
			iceberg.NewAnd(germany, iceberg.EqualTo(iceberg.Reference("note"), "n")), nil)
		require.NoError(t, err)
		require.JSONEq(t, `[{"id":1},{"id":2}]`, scan(t, tbl, iceberg.AlwaysTrue{}, "id"))
	})
}
