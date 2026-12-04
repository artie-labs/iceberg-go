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
	"fmt"
	"path"
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

// TestDataManifestPrefetchRoundTripKeepsSequenceNumbers commits data and
// equality deletes in turn, so each data manifest has its own sequence number
// and each delete applies to only some of the files. Data entries inherit the
// sequence number of their manifest, so bytes served for the wrong manifest
// apply the deletes to the wrong rows.
func TestDataManifestPrefetchRoundTripKeepsSequenceNumbers(t *testing.T) {
	tbl := newEqDeleteReadTestTable(t)
	arrowSc, err := table.SchemaToArrowSchema(tbl.Metadata().CurrentSchema(), nil, false, false)
	require.NoError(t, err)
	delArrowSc, err := table.SchemaToArrowSchema(
		iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true}),
		nil, true, false)
	require.NoError(t, err)

	appendRows := func(name, rows string) {
		path := tbl.Location() + "/data/" + name + ".parquet"
		writeParquetFile(t, path, arrowSc, rows)
		tx := tbl.NewTransaction()
		require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{path}, nil, false))
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)
	}
	deleteID := func(id int64) {
		path := fmt.Sprintf("%s/data/eq-del-%d.parquet", tbl.Location(), id)
		writeParquetFile(t, path, delArrowSc, fmt.Sprintf(`[{"id": %d}]`, id))
		builder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentEqDeletes,
			path, iceberg.ParquetFile, nil, nil, nil, 1, 256)
		require.NoError(t, err)
		builder.EqualityFieldIDs([]int{1})
		tx := tbl.NewTransaction()
		rd := tx.NewRowDelta(nil)
		rd.AddDeletes(builder.Build())
		require.NoError(t, rd.Commit(t.Context()))
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)
	}

	appendRows("a", `[{"id": 1, "data": "a"}, {"id": 2, "data": "a"}, {"id": 3, "data": "a"}]`)
	deleteID(2)
	appendRows("b", `[{"id": 2, "data": "b"}, {"id": 4, "data": "b"}]`)
	deleteID(4)
	appendRows("c", `[{"id": 4, "data": "c"}, {"id": 5, "data": "c"}]`)

	manifests, err := tbl.CurrentSnapshot().Manifests(t.Context(), iceio.LocalFS{})
	require.NoError(t, err)
	var dataManifests, deleteManifests int
	for _, m := range manifests {
		if m.ManifestContent() == iceberg.ManifestContentData {
			dataManifests++
		} else {
			deleteManifests++
		}
	}
	require.Equal(t, 3, dataManifests)
	require.Equal(t, 2, deleteManifests)

	readRows := func(t *testing.T, concurrency int) []string {
		_, itr, err := tbl.Scan(table.WithMaxConcurrency(concurrency)).ToArrowRecords(t.Context())
		require.NoError(t, err)
		var rows []string
		for rec, err := range itr {
			require.NoError(t, err)
			ids := rec.Column(rec.Schema().FieldIndices("id")[0]).(*array.Int64)
			data := rec.Column(rec.Schema().FieldIndices("data")[0]).(*array.String)
			for i := range ids.Len() {
				rows = append(rows, fmt.Sprintf("%d:%s", ids.Value(i), data.Value(i)))
			}
			rec.Release()
		}
		slices.Sort(rows)

		return rows
	}
	planFiles := func(t *testing.T, concurrency int) []string {
		tasks, err := tbl.Scan(table.WithMaxConcurrency(concurrency)).PlanFiles(t.Context())
		require.NoError(t, err)
		var out []string
		for _, task := range tasks {
			require.NotNil(t, task.DataSequenceNumber)
			var eq []string
			for _, f := range task.EqualityDeleteFiles {
				eq = append(eq, path.Base(f.FilePath()))
			}
			out = append(out, fmt.Sprintf("%s seq=%d eq=%v", path.Base(task.File.FilePath()), *task.DataSequenceNumber, eq))
		}

		return out
	}

	var serialPlan []string
	t.Run("serial", func(t *testing.T) {
		require.Equal(t, []string{"1:a", "2:b", "3:a", "4:c", "5:c"}, readRows(t, 1))
		serialPlan = planFiles(t, 1)
		require.Equal(t, []string{
			"c.parquet seq=5 eq=[]",
			"b.parquet seq=3 eq=[eq-del-4.parquet]",
			"a.parquet seq=1 eq=[eq-del-2.parquet eq-del-4.parquet]",
		}, serialPlan)
	})
	// Concurrency 3 leaves one slot for the prefetch, 8 leaves enough for all.
	for _, concurrency := range []int{3, 8} {
		t.Run(fmt.Sprintf("concurrency_%d", concurrency), func(t *testing.T) {
			require.Equal(t, []string{"1:a", "2:b", "3:a", "4:c", "5:c"}, readRows(t, concurrency))
			require.Equal(t, serialPlan, planFiles(t, concurrency))
		})
	}
}
