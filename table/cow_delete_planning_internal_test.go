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
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/artie-labs/iceberg-go/table/dv"
	"github.com/stretchr/testify/require"
)

func morDelete(t *testing.T, tbl *Table, filter iceberg.BooleanExpression) *Table {
	t.Helper()

	txn := tbl.NewTransaction()
	require.NoError(t, txn.Delete(t.Context(), filter, nil))
	tbl, err := txn.Commit(t.Context())
	require.NoError(t, err)

	return tbl
}

func dataFilesByPartition(t *testing.T, tbl *Table) map[string]iceberg.ManifestEntry {
	t.Helper()

	files := make(map[string]iceberg.ManifestEntry)
	for entry, err := range tbl.CurrentSnapshot().entries(t.Context(), iceio.LocalFS{}, iceberg.ManifestContentData, true) {
		require.NoError(t, err)
		region, _ := entry.DataFile().Partition()[1000].(string)
		files[region] = entry
	}

	return files
}

// Scans refuse a deletion vector with another partition than its data file. A copy-on-write rewrite of the file
// must refuse it too: a rewrite that skipped it would bring its rows back.
func TestCopyOnWriteDeleteRefusesDeletionVectorOfOtherPartition(t *testing.T) {
	region, id := iceberg.Reference("region"), iceberg.Reference("id")
	tbl := regionTestTable(t, iceberg.Properties{PropertyFormatVersion: "3", WriteDeleteModeKey: WriteModeCopyOnWrite})
	east := dataFilesByPartition(t, tbl)["east"].DataFile()
	writer := dv.NewDVWriter(iceio.LocalFS{}, func(id int32) *iceberg.PartitionSpec { return tbl.Metadata().PartitionSpecByID(int(id)) })
	require.NoError(t, writer.Add(east.FilePath(), []int64{0}, east.SpecID(), map[int]any{1000: "north"}))
	deletes, err := writer.Flush(t.Context(), tbl.Location()+"/data/dv.puffin")
	require.NoError(t, err)

	// RowDelta refuses such a file, so commit it as an older or another writer could have.
	txn := tbl.NewTransaction()
	producer := newFastAppendFilesProducer(OpOverwrite, txn, iceio.LocalFS{}, nil, nil)
	for _, file := range deletes {
		producer.appendDeleteFile(file)
	}
	updates, reqs, err := producer.commit(t.Context())
	require.NoError(t, err)
	require.NoError(t, txn.apply(updates, reqs))
	tbl, err = txn.Commit(t.Context())
	require.NoError(t, err)

	_, err = tbl.Scan().PlanFiles(t.Context())
	require.ErrorIs(t, err, ErrInvalidMetadata)
	err = tbl.NewTransaction().Delete(t.Context(), iceberg.NewAnd(iceberg.EqualTo(region, "east"), iceberg.EqualTo(id, int64(2))), nil)
	require.ErrorIs(t, err, ErrInvalidMetadata)
}

// A copy-on-write rewrite of east still drops the row an
// earlier merge-on-read delete removed, while the delete in west keeps applying.
func TestCopyOnWriteDeleteAppliesDeletesOfRewrittenPartition(t *testing.T) {
	region, id := iceberg.Reference("region"), iceberg.Reference("id")
	for _, version := range []string{"2", "3"} {
		t.Run("v"+version, func(t *testing.T) {
			tbl := regionTestTable(t, iceberg.Properties{PropertyFormatVersion: version, WriteDeleteModeKey: WriteModeMergeOnRead})
			tbl = morDelete(t, tbl, iceberg.NewAnd(iceberg.EqualTo(region, "west"), iceberg.EqualTo(id, int64(3))))
			tbl = morDelete(t, tbl, iceberg.NewAnd(iceberg.EqualTo(region, "east"), iceberg.EqualTo(id, int64(2))))

			txn := tbl.NewTransaction()
			require.NoError(t, txn.SetProperties(iceberg.Properties{WriteDeleteModeKey: WriteModeCopyOnWrite}))
			require.NoError(t, txn.Delete(t.Context(), iceberg.NewAnd(iceberg.EqualTo(region, "east"), iceberg.EqualTo(id, int64(1))), nil))
			tbl, err := txn.Commit(t.Context())
			require.NoError(t, err)

			require.Equal(t, []string{"1:west"}, scanIDAndColumn(t, tbl))
		})
	}
}

// A copy-on-write delete that drops a file whole on v3 removes that file's deletion vector with it, since a DV
// left behind would reference a removed file, and leaves the DV of the other partition alone.
func TestCopyOnWriteDeleteDropsDeletionVectorOfRemovedFile(t *testing.T) {
	region, id := iceberg.Reference("region"), iceberg.Reference("id")
	tbl := regionTestTable(t, iceberg.Properties{PropertyFormatVersion: "3", WriteDeleteModeKey: WriteModeMergeOnRead})
	tbl = morDelete(t, tbl, iceberg.NewAnd(iceberg.EqualTo(region, "west"), iceberg.EqualTo(id, int64(3))))
	tbl = morDelete(t, tbl, iceberg.NewAnd(iceberg.EqualTo(region, "east"), iceberg.EqualTo(id, int64(2))))
	files := dataFilesByPartition(t, tbl)
	eastPath, westPath := files["east"].DataFile().FilePath(), files["west"].DataFile().FilePath()

	txn := tbl.NewTransaction()
	require.NoError(t, txn.SetProperties(iceberg.Properties{WriteDeleteModeKey: WriteModeCopyOnWrite}))
	require.NoError(t, txn.Delete(t.Context(), iceberg.EqualTo(region, "east"), nil))
	tbl, err := txn.Commit(t.Context())
	require.NoError(t, err)

	var dvTargets []string
	for entry, err := range tbl.CurrentSnapshot().entries(t.Context(), iceio.LocalFS{}, iceberg.ManifestContentDeletes, true) {
		require.NoError(t, err)
		if IsDeletionVector(entry.DataFile()) {
			dvTargets = append(dvTargets, *entry.DataFile().ReferencedDataFile())
		}
	}
	require.NotContains(t, dvTargets, eastPath)
	require.Equal(t, []string{westPath}, dvTargets)
	require.Equal(t, []string{"1:west"}, scanIDAndColumn(t, tbl))
}

// Once the source column of a partition field is dropped, rewritten manifests store null for its partition value.
// The deletion vectors and data files written before must still match those written after.
func TestDeletionVectorsMatchAfterPartitionSourceIsDropped(t *testing.T) {
	id := iceberg.Reference("id")
	for _, mode := range []string{WriteModeMergeOnRead, WriteModeCopyOnWrite} {
		t.Run(mode, func(t *testing.T) {
			tbl := regionTestTable(t, iceberg.Properties{PropertyFormatVersion: "3", WriteDeleteModeKey: WriteModeMergeOnRead})
			tbl = morDelete(t, tbl, iceberg.EqualTo(id, int64(2)))
			for _, change := range []func(*Transaction) error{
				func(txn *Transaction) error { return txn.UpdateSpec(true).RemoveField("region").Commit() },
				func(txn *Transaction) error {
					return txn.UpdateSchema(true, false).DeleteColumn([]string{"region"}).Commit()
				},
				func(txn *Transaction) error { return txn.SetProperties(iceberg.Properties{WriteDeleteModeKey: mode}) },
				func(txn *Transaction) error { return txn.Delete(t.Context(), iceberg.EqualTo(id, int64(3)), nil) },
			} {
				txn := tbl.NewTransaction()
				require.NoError(t, change(txn))
				var err error
				tbl, err = txn.Commit(t.Context())
				require.NoError(t, err)
			}

			_, records, err := tbl.Scan().ToArrowRecords(t.Context())
			require.NoError(t, err)
			var ids []int64
			for rec, err := range records {
				require.NoError(t, err)
				ids = append(ids, rec.Column(0).(*array.Int64).Int64Values()...)
				rec.Release()
			}
			require.Equal(t, []int64{1, 1}, ids)
		})
	}
}
