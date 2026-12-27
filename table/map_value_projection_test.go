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
	"testing"

	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

// Reading only some fields of a map's value struct must keep the map, and a rewrite must not write it as null.
func TestMapValueStructPartialRead(t *testing.T) {
	newTable := func(t *testing.T) *table.Table {
		t.Helper()
		schema := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
			iceberg.NestedField{ID: 2, Name: "m", Type: iceberg.NewMapType(3, iceberg.PrimitiveTypes.String, 4, iceberg.NewStructType(
				iceberg.NestedField{ID: 5, Name: "a", Type: iceberg.PrimitiveTypes.String},
				iceberg.NestedField{ID: 6, Name: "b", Type: iceberg.PrimitiveTypes.String},
			), false)},
		)
		tbl := newEqDeleteReadTestTableWithSchema(t, schema, iceberg.Properties{table.WriteDeleteModeKey: table.WriteModeCopyOnWrite})
		arrowSchema, err := table.SchemaToArrowSchema(tbl.Schema(), nil, true, false)
		require.NoError(t, err)
		path := tbl.Location() + "/data/file.parquet"
		writeParquetFile(t, path, arrowSchema, `[{"id":1,"m":[{"key":"k","value":{"a":"x","b":"y"}}]},{"id":2,"m":[{"key":"k","value":{"a":"z","b":"y"}}]}]`)
		file, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData, path,
			iceberg.ParquetFile, nil, nil, nil, 2, mustFileSize(t, path))
		require.NoError(t, err)
		tx := tbl.NewTransaction()
		require.NoError(t, tx.AddDataFiles(t.Context(), []iceberg.DataFile{file.Build()}, nil))
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)

		return tbl
	}
	want := `[{"id":1,"m":[{"key":"k","value":{"a":"x"}}]},{"id":2,"m":[{"key":"k","value":{"a":"z"}}]}]`

	t.Run("select one value field", func(t *testing.T) {
		require.JSONEq(t, want, scanToJSON(t, newTable(t).Scan(table.WithSelectedFields("id", "m.value.a"))))
	})
	t.Run("value field dropped", func(t *testing.T) {
		tbl := newTable(t)
		tx := tbl.NewTransaction()
		require.NoError(t, tx.UpdateSchema(true, true).DeleteColumn([]string{"m", "value", "b"}).Commit())
		tbl, err := tx.Commit(t.Context())
		require.NoError(t, err)
		require.JSONEq(t, want, scanToJSON(t, tbl.Scan()))

		tbl, err = tbl.Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil)
		require.NoError(t, err)
		require.JSONEq(t, `[{"id":1,"m":[{"key":"k","value":{"a":"x"}}]}]`, scanToJSON(t, tbl.Scan()))
	})
}
