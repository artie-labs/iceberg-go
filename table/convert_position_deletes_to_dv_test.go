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
		require.NoError(t, tx.RemoveProperties([]string{table.DefaultNameMappingKey}))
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
		require.Equal(t, tbl.Properties()[table.DefaultNameMappingKey],
			result.Table.Properties()[table.DefaultNameMappingKey])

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

	t.Run("deletes at different sequence numbers", func(t *testing.T) {
		tbl := appendRows(t, newMergeOnReadTestTableVersion(t, "2"),
			`[{"id":1,"data":"a"},{"id":2,"data":"b"},{"id":3,"data":"c"}]`)
		tbl = deleteIDs(t, tbl, 1)
		tbl = deleteIDs(t, tbl, 2)
		firstSeq := tbl.CurrentSnapshot().SequenceNumber
		tbl = appendRows(t, tbl, `[{"id":4,"data":"d"},{"id":5,"data":"e"}]`)
		tbl = deleteIDs(t, tbl, 4)
		secondSeq := tbl.CurrentSnapshot().SequenceNumber
		tbl = upgrade(t, tbl)
		require.Equal(t, 3, liveDeleteFileCount(t, tbl, iceberg.EntryContentPosDeletes))

		result := convert(t, tbl)
		require.Equal(t, []int64{3, 5}, idsInTable(t, result.Table))
		require.Equal(t, 3, result.RemovedPositionDeleteFiles)
		require.Equal(t, 2, result.AddedDeletionVectors)
		var seqs []int64
		for _, dv := range liveDVEntries(t, result.Table) {
			seqs = append(seqs, dv.DataSequenceNumber())
		}
		require.ElementsMatch(t, []int64{firstSeq, secondSeq}, seqs)
	})

	t.Run("existing deletion vector supersedes delete file", func(t *testing.T) {
		tbl := appendRows(t, newMergeOnReadTestTableVersion(t, "2"),
			`[{"id":1,"data":"a"},{"id":2,"data":"b"},{"id":3,"data":"c"}]`)
		tbl = upgrade(t, addSharedPositionDelete(t, tbl, 0))
		tbl = deleteIDs(t, tbl, 2)
		require.Equal(t, 1, liveDeleteFileCount(t, tbl, iceberg.EntryContentPosDeletes))
		dvsBefore := liveDVEntries(t, tbl)
		require.Len(t, dvsBefore, 1)

		result := convert(t, tbl)
		require.Equal(t, []int64{3}, idsInTable(t, result.Table))
		require.Equal(t, 1, result.RemovedPositionDeleteFiles)
		require.Zero(t, result.AddedDeletionVectors)
		dvsAfter := liveDVEntries(t, result.Table)
		require.Len(t, dvsAfter, 1)
		require.Equal(t, dvsBefore[0].DataFile().FilePath(), dvsAfter[0].DataFile().FilePath())
		require.Equal(t, table.OpReplace, result.Table.CurrentSnapshot().Summary.Operation)
	})

	t.Run("partitioned table", func(t *testing.T) {
		tbl := appendRows(t, newPartitionedMergeOnReadTestTableVersion(t, "2"),
			`[{"id":1,"category":"x"},{"id":2,"category":"x"},{"id":3,"category":"y"},{"id":4,"category":"y"}]`)
		tbl = upgrade(t, deleteIDs(t, tbl, 1, 4))

		result := convert(t, tbl)
		require.Equal(t, []int64{2, 3}, idsInTable(t, result.Table))
		require.Equal(t, 2, result.AddedDeletionVectors)
		tasks, err := result.Table.Scan().PlanFiles(t.Context())
		require.NoError(t, err)
		partitions := make(map[string]map[int]any)
		for _, task := range tasks {
			partitions[task.File.FilePath()] = task.File.Partition()
		}
		dvs := liveDVEntries(t, result.Table)
		require.Len(t, dvs, 2)
		for _, entry := range dvs {
			dv := entry.DataFile()
			require.Equal(t, partitions[*dv.ReferencedDataFile()], dv.Partition())
		}
	})

	t.Run("deletion vector next to shared delete file", func(t *testing.T) {
		tbl := appendRows(t, newMergeOnReadTestTableVersion(t, "2"), `[{"id":1,"data":"a"},{"id":2,"data":"b"}]`)
		tbl = appendRows(t, tbl, `[{"id":3,"data":"c"},{"id":4,"data":"d"}]`)
		tbl = deleteIDs(t, upgrade(t, addSharedPositionDelete(t, tbl, 0)), 2)
		require.Equal(t, []int64{4}, idsInTable(t, tbl))
		require.Equal(t, 1, liveDVCount(t, tbl))

		result := convert(t, tbl)
		require.Equal(t, 1, result.RemovedPositionDeleteFiles)
		require.Equal(t, 1, result.AddedDeletionVectors)
		require.Equal(t, 2, liveDVCount(t, result.Table))
	})

	t.Run("equality deletes stay live", func(t *testing.T) {
		tbl := appendRows(t, newMergeOnReadTestTableVersion(t, "2"),
			`[{"id":1,"data":"a"},{"id":2,"data":"b"},{"id":3,"data":"c"}]`)
		tbl = upgrade(t, deleteIDs(t, tbl, 1))
		tbl = appendEqualityDelete(t, tbl, []int{1}, `[{"id":3}]`)

		result := convert(t, tbl)
		require.Equal(t, []int64{2}, idsInTable(t, result.Table))
		require.Equal(t, 1, liveDeleteFileCount(t, result.Table, iceberg.EntryContentEqDeletes))
	})

	t.Run("transaction on a branch leaves main untouched", func(t *testing.T) {
		ctx := t.Context()
		tbl := appendRows(t, newMergeOnReadTestTableVersion(t, "2"), `[{"id":1,"data":"a"},{"id":2,"data":"b"}]`)
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 3)
		tbl = deleteIDs(t, tbl, 1)
		tx, err := tbl.NewTransactionOnBranch(branchPlanningRef)
		require.NoError(t, err)
		require.NoError(t, tx.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil))
		tbl, err = tx.Commit(ctx)
		require.NoError(t, err)
		tbl = upgrade(t, tbl)

		tx, err = tbl.NewTransactionOnBranch(branchPlanningRef)
		require.NoError(t, err)
		result, err := tx.ConvertPositionDeletesToDeletionVectors(ctx)
		require.NoError(t, err)
		require.Nil(t, result.Table)
		require.Equal(t, 1, result.RemovedPositionDeleteFiles)
		require.Equal(t, 1, result.AddedDeletionVectors)
		tbl, err = tx.Commit(ctx)
		require.NoError(t, err)

		require.Equal(t, []int64{1, 3}, idsOnRef(t, tbl, branchPlanningRef))
		require.Equal(t, 1, liveDVCountOnRef(t, tbl, branchPlanningRef))
		require.Equal(t, []int64{2}, idsOnRef(t, tbl, table.MainBranch))
		require.Equal(t, 1, liveDeleteFileCount(t, tbl, iceberg.EntryContentPosDeletes))
		require.Zero(t, liveDVCount(t, tbl))
	})

	t.Run("concurrent commit fails and a rerun succeeds", func(t *testing.T) {
		cases := []struct {
			name       string
			commit     func(t *testing.T, tbl *table.Table) *table.Table
			ids        []int64
			posDeletes int
			added      int
		}{
			{
				name: "append",
				commit: func(t *testing.T, tbl *table.Table) *table.Table {
					return appendRows(t, tbl, `[{"id":4,"data":"d"}]`)
				},
				ids:        []int64{2, 3, 4},
				posDeletes: 1,
				added:      1,
			},
			{
				name: "delete on the same data file",
				commit: func(t *testing.T, tbl *table.Table) *table.Table {
					return deleteIDs(t, tbl, 2)
				},
				ids: []int64{3},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				tbl := appendRows(t, newMergeOnReadTestTableVersion(t, "2"),
					`[{"id":1,"data":"a"},{"id":2,"data":"b"},{"id":3,"data":"c"}]`)
				tbl = upgrade(t, deleteIDs(t, tbl, 1))
				concurrent := tc.commit(t, tbl)

				_, err := tbl.ConvertPositionDeletesToDeletionVectors(t.Context())
				require.ErrorIs(t, err, table.ErrCommitFailed)

				require.NoError(t, tbl.Refresh(t.Context()))
				require.Equal(t, concurrent.CurrentSnapshot().SnapshotID, tbl.CurrentSnapshot().SnapshotID)
				require.Equal(t, tc.ids, idsInTable(t, tbl))
				require.Equal(t, tc.posDeletes, liveDeleteFileCount(t, tbl, iceberg.EntryContentPosDeletes))

				result := convert(t, tbl)
				require.Equal(t, tc.ids, idsInTable(t, result.Table))
				require.Equal(t, tc.posDeletes, result.RemovedPositionDeleteFiles)
				require.Equal(t, tc.added, result.AddedDeletionVectors)
				require.Equal(t, 1, liveDVCount(t, result.Table))
			})
		}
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

func liveDVEntries(t *testing.T, tbl *table.Table) []iceberg.ManifestEntry {
	t.Helper()

	fs, err := tbl.FS(t.Context())
	require.NoError(t, err)
	manifests, err := tbl.CurrentSnapshot().Manifests(t.Context(), fs)
	require.NoError(t, err)

	var entries []iceberg.ManifestEntry
	for _, manifest := range manifests {
		for entry, err := range manifest.Entries(t.Context(), fs, true) {
			require.NoError(t, err)
			if table.IsDeletionVector(entry.DataFile()) {
				entries = append(entries, entry)
			}
		}
	}

	return entries
}
