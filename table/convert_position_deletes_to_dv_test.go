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
	"os"
	"strings"
	"testing"

	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

func TestConvertPositionDeletesToDeletionVectors(t *testing.T) {
	deleteIDs := func(t *testing.T, tbl *table.Table, ids ...int64) *table.Table {
		t.Helper()
		tbl, err := tbl.Delete(t.Context(), iceberg.IsIn(iceberg.Reference("id"), ids...), nil)
		require.NoError(t, err)

		return tbl
	}
	upgrade := func(t *testing.T, tbl *table.Table) *table.Table {
		t.Helper()
		tx := tbl.NewTransaction()
		require.NoError(t, tx.UpgradeFormatVersion(3))
		tbl, err := tx.Commit(t.Context())
		require.NoError(t, err)

		return tbl
	}
	convert := func(t *testing.T, tbl *table.Table) *table.PositionDeleteToDVResult {
		t.Helper()
		before := idsInTable(t, tbl)
		result, err := tbl.ConvertPositionDeletesToDeletionVectors(t.Context())
		require.NoError(t, err)
		require.NotNil(t, result.Table)
		require.Equal(t, before, idsInTable(t, result.Table))
		require.Zero(t, liveDeleteFileCount(t, result.Table, iceberg.EntryContentPosDeletes))

		return result
	}

	t.Run("file-scoped deletes on two data files", func(t *testing.T) {
		tbl := appendRows(t, newMergeOnReadTestTableVersion(t, "2"), `[{"id":1,"data":"a"},{"id":2,"data":"b"}]`)
		tbl = appendRows(t, tbl, `[{"id":3,"data":"c"},{"id":4,"data":"d"}]`)
		tbl = upgrade(t, deleteIDs(t, tbl, 2, 4))
		removed := liveDeleteFileCount(t, tbl, iceberg.EntryContentPosDeletes)
		require.Positive(t, removed)

		result := convert(t, tbl)
		require.Equal(t, []int64{1, 3}, idsInTable(t, result.Table))
		require.Equal(t, removed, result.RemovedPositionDeleteFiles)
		require.Equal(t, 2, result.AddedDeletionVectors)
		require.Equal(t, 2, liveDVCount(t, result.Table))
		require.Equal(t, table.OpReplace, result.Table.CurrentSnapshot().Summary.Operation)
	})

	t.Run("shared unscoped delete file", func(t *testing.T) {
		tbl := appendRows(t, newMergeOnReadTestTableVersion(t, "2"), `[{"id":1,"data":"a"},{"id":2,"data":"b"}]`)
		tbl = appendRows(t, tbl, `[{"id":3,"data":"c"},{"id":4,"data":"d"}]`)
		tbl = upgrade(t, addSharedPositionDelete(t, tbl, 0))
		require.Equal(t, []int64{2, 4}, idsInTable(t, tbl))

		result := convert(t, tbl)
		require.Equal(t, 1, result.RemovedPositionDeleteFiles)
		require.Equal(t, 2, result.AddedDeletionVectors)
		require.Equal(t, 2, liveDVCount(t, result.Table))
	})

	t.Run("no position deletes", func(t *testing.T) {
		tbl := appendRows(t, newMergeOnReadTestTableVersion(t, "3"), `[{"id":1,"data":"a"}]`)

		result := convert(t, tbl)
		require.Equal(t, tbl.CurrentSnapshot().SnapshotID, result.Table.CurrentSnapshot().SnapshotID)
		require.Zero(t, result.RemovedPositionDeleteFiles)
		require.Zero(t, result.AddedDeletionVectors)
	})

	t.Run("v2 table", func(t *testing.T) {
		tbl := appendRows(t, newMergeOnReadTestTableVersion(t, "2"), `[{"id":1,"data":"a"}]`)

		_, err := tbl.ConvertPositionDeletesToDeletionVectors(t.Context())
		require.ErrorIs(t, err, iceberg.ErrNotImplemented)
	})
}

// addSharedPositionDelete commits one position delete file without
// referenced_data_file that deletes pos in every data file.
func addSharedPositionDelete(t *testing.T, tbl *table.Table, pos int64) *table.Table {
	t.Helper()

	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	rows := make([]string, len(tasks))
	for i, task := range tasks {
		rows[i] = fmt.Sprintf(`{"file_path":%q,"pos":%d}`, task.File.FilePath(), pos)
	}
	path := tbl.Location() + "/data/shared-position-delete.parquet"
	writeParquetFile(t, path, table.PositionalDeleteArrowSchema, "["+strings.Join(rows, ",")+"]")
	info, err := os.Stat(path)
	require.NoError(t, err)
	builder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
		path, iceberg.ParquetFile, nil, nil, nil, int64(len(tasks)), info.Size())
	require.NoError(t, err)

	tx := tbl.NewTransaction()
	require.NoError(t, tx.NewRowDelta(nil).AddDeletes(builder.Build()).Commit(t.Context()))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)

	return tbl
}
