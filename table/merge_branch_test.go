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
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// noParquetReadFS wraps LocalFS and counts (and rejects) any Open call on a
// Parquet file while armed, proving MergeBranch performs zero data-file reads.
type noParquetReadFS struct {
	iceio.LocalFS
	t            *testing.T
	armed        atomic.Bool
	parquetOpens atomic.Int64
}

func (f *noParquetReadFS) Open(ctx context.Context, name string) (iceio.File, error) {
	if f.armed.Load() && strings.HasSuffix(name, ".parquet") {
		f.parquetOpens.Add(1)
		f.t.Errorf("unexpected Parquet file read during file-level branch merge: %s", name)
	}

	return f.LocalFS.Open(ctx, name)
}

func wrapTableNoParquetReads(t *testing.T, tbl *table.Table) (*table.Table, *noParquetReadFS) {
	t.Helper()

	guard := &noParquetReadFS{t: t}
	guard.armed.Store(true)
	fsF := func(context.Context) (iceio.IO, error) { return guard, nil }
	cat := &concurrentTestCatalog{
		metadata: tbl.Metadata(),
		location: tbl.MetadataLocation(),
		fsF:      fsF,
	}

	return table.New(tbl.Identifier(), tbl.Metadata(), tbl.MetadataLocation(), fsF, cat), guard
}

func buildFileScopedPosDelete(t *testing.T, deletePath, referencedDataPath string) iceberg.DataFile {
	t.Helper()

	b, err := iceberg.NewDataFileBuilder(
		*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
		deletePath, iceberg.ParquetFile, nil, nil, nil, 1, 256)
	require.NoError(t, err)
	b.ReferencedDataFile(referencedDataPath)

	return b.Build()
}

func buildPartitionScopedPosDelete(t *testing.T, deletePath string) iceberg.DataFile {
	t.Helper()

	b, err := iceberg.NewDataFileBuilder(
		*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
		deletePath, iceberg.ParquetFile, nil, nil, nil, 1, 256)
	require.NoError(t, err)

	return b.Build()
}

func commitRowDeltaDeletes(t *testing.T, tbl *table.Table, ref string, deletes ...iceberg.DataFile) *table.Table {
	t.Helper()

	tx, err := tbl.NewTransactionOnBranch(ref)
	require.NoError(t, err)
	rd := tx.NewRowDelta(nil)
	rd.AddDeletes(deletes...)
	require.NoError(t, rd.Commit(t.Context()))
	committed, err := tx.Commit(t.Context())
	require.NoError(t, err)

	return committed
}

func updateTableMetadata(t *testing.T, tbl *table.Table, mutate func(*table.MetadataBuilder) error) *table.Table {
	t.Helper()

	b, err := table.MetadataBuilderFromBase(tbl.Metadata(), tbl.MetadataLocation())
	require.NoError(t, err)
	require.NoError(t, mutate(b))
	meta, err := b.Build()
	require.NoError(t, err)
	cat := &concurrentTestCatalog{metadata: meta, location: tbl.MetadataLocation(), fsF: branchPlanningFS}

	return table.New(tbl.Identifier(), meta, tbl.MetadataLocation(), branchPlanningFS, cat)
}

func TestMergeBranchFastForward(t *testing.T) {
	t.Run("main unchanged fast-forwards cleanly", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
		baseID := tbl.CurrentSnapshot().SnapshotID
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 2)
		sourceID := tbl.SnapshotByName(branchPlanningRef).SnapshotID

		tx := tbl.NewTransaction()
		res, err := tx.MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, iceberg.Properties{"ignored": "ff"})
		require.NoError(t, err)
		require.True(t, res.FastForwarded)
		assert.Equal(t, baseID, res.BaseSnapshotID)
		assert.Equal(t, sourceID, res.SourceSnapshotID)
		assert.Equal(t, sourceID, res.TargetSnapshotID)
		assert.Zero(t, res.AddedDataFiles)

		merged, err := tx.Commit(t.Context())
		require.NoError(t, err)
		assert.Equal(t, sourceID, merged.CurrentSnapshot().SnapshotID)
		assert.Equal(t, sourceID, merged.SnapshotByName(branchPlanningRef).SnapshotID)
		assert.ElementsMatch(t, []int64{1, 2}, idsOnRef(t, merged, table.MainBranch))
	})

	t.Run("preserves target branch retention", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
		baseID := tbl.CurrentSnapshot().SnapshotID
		tbl = updateTableMetadata(t, tbl, func(b *table.MetadataBuilder) error {
			return b.SetSnapshotRef("qa", baseID, table.BranchRef,
				table.WithMaxRefAgeMs(10_000),
				table.WithMaxSnapshotAgeMs(20_000),
				table.WithMinSnapshotsToKeep(4))
		})
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 2)
		sourceID := tbl.SnapshotByName(branchPlanningRef).SnapshotID

		tx, err := tbl.NewTransactionOnBranch("qa")
		require.NoError(t, err)
		res, err := tx.MergeBranch(t.Context(), "qa", branchPlanningRef, nil)
		require.NoError(t, err)
		assert.True(t, res.FastForwarded)
		merged, err := tx.Commit(t.Context())
		require.NoError(t, err)

		assert.Equal(t, sourceID, merged.SnapshotByName("qa").SnapshotID)
		var found bool
		for name, ref := range merged.Metadata().Refs() {
			if name == "qa" {
				found = true
				require.NotNil(t, ref.MaxRefAgeMs)
				require.NotNil(t, ref.MaxSnapshotAgeMs)
				require.NotNil(t, ref.MinSnapshotsToKeep)
				assert.Equal(t, int64(10_000), *ref.MaxRefAgeMs)
				assert.Equal(t, int64(20_000), *ref.MaxSnapshotAgeMs)
				assert.Equal(t, 4, *ref.MinSnapshotsToKeep)
			}
		}
		assert.True(t, found)
	})

	t.Run("empty main fast-forwards to source", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), branchPlanningRef, 7)
		require.Nil(t, tbl.CurrentSnapshot())
		sourceID := tbl.SnapshotByName(branchPlanningRef).SnapshotID

		tx := tbl.NewTransaction()
		res, err := tx.MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.NoError(t, err)
		assert.True(t, res.FastForwarded)
		assert.Equal(t, int64(0), res.BaseSnapshotID)
		assert.Equal(t, sourceID, res.TargetSnapshotID)

		merged, err := tx.Commit(t.Context())
		require.NoError(t, err)
		assert.Equal(t, sourceID, merged.CurrentSnapshot().SnapshotID)
		assert.ElementsMatch(t, []int64{7}, idsOnRef(t, merged, table.MainBranch))
	})

	t.Run("source already ancestor of target is no-op", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
		baseID := tbl.CurrentSnapshot().SnapshotID
		tbl = updateTableMetadata(t, tbl, func(b *table.MetadataBuilder) error {
			return b.SetSnapshotRef(branchPlanningRef, baseID, table.BranchRef)
		})
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 2)
		mainID := tbl.CurrentSnapshot().SnapshotID

		tx := tbl.NewTransaction()
		res, err := tx.MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.NoError(t, err)
		assert.False(t, res.FastForwarded)
		assert.Equal(t, baseID, res.BaseSnapshotID)
		assert.Equal(t, baseID, res.SourceSnapshotID)
		assert.Equal(t, mainID, res.TargetSnapshotID)
		assert.Zero(t, res.AddedDataFiles)

		merged, err := tx.Commit(t.Context())
		require.NoError(t, err)
		assert.Equal(t, mainID, merged.CurrentSnapshot().SnapshotID)
		assert.ElementsMatch(t, []int64{1, 2}, idsOnRef(t, merged, table.MainBranch))
	})
}

func TestMergeBranchDisjointAppendAndAppendZeroParquetReads(t *testing.T) {
	tbl := newBranchPlanningTable(t, nil)
	tbl = appendRowsOnRef(t, tbl, table.MainBranch, 1) // A
	tbl = appendRowsOnRef(t, tbl, table.MainBranch, 2) // B
	tbl = appendRowsOnRef(t, tbl, table.MainBranch, 3) // C
	lcaID := tbl.CurrentSnapshot().SnapshotID

	tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 4) // B'
	sourceID := tbl.SnapshotByName(branchPlanningRef).SnapshotID

	tbl = appendRowsOnRef(t, tbl, table.MainBranch, 5) // D
	targetBefore := tbl.CurrentSnapshot().SnapshotID
	require.NotContains(t, tbl.Metadata().Properties(), table.DefaultNameMappingKey)

	guardedTbl, guard := wrapTableNoParquetReads(t, tbl)
	tx := guardedTbl.NewTransaction()
	res, err := tx.MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, iceberg.Properties{"merge-tag": "disjoint-append"})
	require.NoError(t, err)
	assert.False(t, res.FastForwarded)
	assert.Equal(t, lcaID, res.BaseSnapshotID)
	assert.Equal(t, sourceID, res.SourceSnapshotID)
	assert.Equal(t, 1, res.AddedDataFiles)
	assert.Zero(t, res.RemovedDataFiles)
	assert.Zero(t, res.AddedDeleteFiles)
	assert.Zero(t, res.RemovedDeleteFiles)

	merged, err := tx.Commit(t.Context())
	require.NoError(t, err)
	assert.Zero(t, guard.parquetOpens.Load(), "file-level merge must never open Parquet data files")
	guard.armed.Store(false)

	newHead := merged.CurrentSnapshot()
	require.NotNil(t, newHead)
	assert.Equal(t, res.TargetSnapshotID, newHead.SnapshotID)
	assert.NotEqual(t, targetBefore, newHead.SnapshotID)
	assert.Equal(t, targetBefore, *newHead.ParentSnapshotID)
	assert.Equal(t, table.OpAppend, newHead.Summary.Operation)
	assert.Equal(t, "disjoint-append", newHead.Summary.Properties["merge-tag"])
	assert.NotContains(t, merged.Metadata().Properties(), table.DefaultNameMappingKey)

	dataPaths, deletePaths := liveFilesOnRef(t, merged, table.MainBranch)
	assert.Len(t, dataPaths, 5)
	assert.Empty(t, deletePaths)
	assert.ElementsMatch(t, []int64{1, 2, 3, 4, 5}, idsOnRef(t, merged, table.MainBranch))
	assert.ElementsMatch(t, []int64{1, 2, 3, 4}, idsOnRef(t, merged, branchPlanningRef))
}

func TestMergeBranchDisjointOverwriteAndAppend(t *testing.T) {
	tbl := newBranchPlanningTable(t, nil)
	tbl = appendRowsOnRef(t, tbl, table.MainBranch, 1) // A
	tbl = appendRowsOnRef(t, tbl, table.MainBranch, 2) // B
	tbl = appendRowsOnRef(t, tbl, table.MainBranch, 3) // C
	lcaID := tbl.CurrentSnapshot().SnapshotID

	// Branch replaces file B (id=2) with file B' (id=20).
	branchTx, err := tbl.NewTransactionOnBranch(branchPlanningRef)
	require.NoError(t, err)
	rdr := idRecordReader(t, tbl, 20)
	require.NoError(t, branchTx.Overwrite(t.Context(), rdr, nil,
		table.WithOverwriteFilter(iceberg.EqualTo(iceberg.Reference("id"), int64(2)))))
	rdr.Release()
	tbl, err = branchTx.Commit(t.Context())
	require.NoError(t, err)
	sourceID := tbl.SnapshotByName(branchPlanningRef).SnapshotID
	require.ElementsMatch(t, []int64{1, 3, 20}, idsOnRef(t, tbl, branchPlanningRef))

	// Main concurrently appends file D (id=4).
	tbl = appendRowsOnRef(t, tbl, table.MainBranch, 4)
	require.ElementsMatch(t, []int64{1, 2, 3, 4}, idsOnRef(t, tbl, table.MainBranch))

	guardedTbl, guard := wrapTableNoParquetReads(t, tbl)
	tx := guardedTbl.NewTransaction()
	res, err := tx.MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, iceberg.Properties{"merge-op": "overwrite-append"})
	require.NoError(t, err)
	assert.False(t, res.FastForwarded)
	assert.Equal(t, lcaID, res.BaseSnapshotID)
	assert.Equal(t, sourceID, res.SourceSnapshotID)
	assert.Equal(t, 1, res.AddedDataFiles)
	assert.Equal(t, 1, res.RemovedDataFiles)
	assert.Zero(t, res.AddedDeleteFiles)
	assert.Zero(t, res.RemovedDeleteFiles)

	merged, err := tx.Commit(t.Context())
	require.NoError(t, err)
	assert.Zero(t, guard.parquetOpens.Load(), "file-level merge must never open Parquet data files")
	guard.armed.Store(false)

	assert.Equal(t, table.OpOverwrite, merged.CurrentSnapshot().Summary.Operation)
	assert.Equal(t, "overwrite-append", merged.CurrentSnapshot().Summary.Properties["merge-op"])
	dataPaths, _ := liveFilesOnRef(t, merged, table.MainBranch)
	assert.Len(t, dataPaths, 4)
	assert.ElementsMatch(t, []int64{1, 3, 4, 20}, idsOnRef(t, merged, table.MainBranch))
	assert.ElementsMatch(t, []int64{1, 3, 20}, idsOnRef(t, merged, branchPlanningRef))
}

func TestMergeBranchDisjointPosDeleteAndAppend(t *testing.T) {
	tbl := newBranchPlanningTable(t, nil)
	tbl = appendRowsOnRef(t, tbl, table.MainBranch, 1) // A
	tbl = appendRowsOnRef(t, tbl, table.MainBranch, 2) // B
	basePaths, _ := liveFilesOnRef(t, tbl, table.MainBranch)
	require.Len(t, basePaths, 2)

	posDelPath := tbl.Location() + "/data/pos-del-b.parquet"
	tbl = commitRowDeltaDeletes(t, tbl, branchPlanningRef, buildFileScopedPosDelete(t, posDelPath, basePaths[1]))
	tbl = appendRowsOnRef(t, tbl, table.MainBranch, 3) // D

	tx := tbl.NewTransaction()
	res, err := tx.MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
	require.NoError(t, err)
	assert.False(t, res.FastForwarded)
	assert.Equal(t, 1, res.AddedDeleteFiles)
	assert.Zero(t, res.AddedDataFiles)

	merged, err := tx.Commit(t.Context())
	require.NoError(t, err)
	assert.Equal(t, table.OpOverwrite, merged.CurrentSnapshot().Summary.Operation)
	dataPaths, deletePaths := liveFilesOnRef(t, merged, table.MainBranch)
	assert.Len(t, dataPaths, 3)
	assert.Equal(t, []string{posDelPath}, deletePaths)
}

func TestMergeBranchNonMainTargetRetentionAndRetry(t *testing.T) {
	tbl := newBranchPlanningTable(t, cherryPickRetryProps())
	tbl = appendRowsOnRef(t, tbl, table.MainBranch, 1)
	lcaID := tbl.CurrentSnapshot().SnapshotID

	tbl = updateTableMetadata(t, tbl, func(b *table.MetadataBuilder) error {
		return b.SetSnapshotRef("qa", lcaID, table.BranchRef,
			table.WithMaxRefAgeMs(11_000),
			table.WithMaxSnapshotAgeMs(22_000),
			table.WithMinSnapshotsToKeep(5))
	})
	tbl = appendRowsOnRef(t, tbl, "qa", 2)
	tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 3)

	// Stage merge on qa, then advance unrelated main before committing.
	tx, err := tbl.NewTransactionOnBranch("qa")
	require.NoError(t, err)
	res, err := tx.MergeBranch(t.Context(), "qa", branchPlanningRef, nil)
	require.NoError(t, err)
	assert.Equal(t, lcaID, res.BaseSnapshotID)
	assert.Equal(t, 1, res.AddedDataFiles)

	mainAdvanced := appendRowsOnRef(t, tbl, table.MainBranch, 99)
	merged, err := tx.Commit(t.Context())
	require.NoError(t, err)

	assert.Equal(t, mainAdvanced.CurrentSnapshot().SnapshotID, merged.CurrentSnapshot().SnapshotID)
	assert.ElementsMatch(t, []int64{1, 99}, idsOnRef(t, merged, table.MainBranch))
	assert.ElementsMatch(t, []int64{1, 2, 3}, idsOnRef(t, merged, "qa"))
	for name, ref := range merged.Metadata().Refs() {
		if name == "qa" {
			require.NotNil(t, ref.MaxRefAgeMs)
			assert.Equal(t, int64(11_000), *ref.MaxRefAgeMs)
			assert.Equal(t, int64(22_000), *ref.MaxSnapshotAgeMs)
			assert.Equal(t, 5, *ref.MinSnapshotsToKeep)
		}
	}

	// Re-merging the same un-rebased feature branch fails closed instead of
	// duplicating the already-merged file onto qa.
	merged = appendRowsOnRef(t, merged, branchPlanningRef, 4)
	_, err = merged.NewTransaction().MergeBranch(t.Context(), "qa", branchPlanningRef, nil)
	require.ErrorIs(t, err, table.ErrBranchMergeConflict)

	// Default transaction targeting non-main branch qa with a fresh branch
	// forked from qa's head updates qa without moving main.
	qaHead := merged.SnapshotByName("qa").SnapshotID
	merged = updateTableMetadata(t, merged, func(b *table.MetadataBuilder) error {
		return b.SetSnapshotRef("feature-2", qaHead, table.BranchRef)
	})
	merged = appendRowsOnRef(t, merged, "feature-2", 4)
	merged = appendRowsOnRef(t, merged, "qa", 5)
	mainHead := merged.CurrentSnapshot().SnapshotID

	defaultTx := merged.NewTransaction()
	res2, err := defaultTx.MergeBranch(t.Context(), "qa", "feature-2", nil)
	require.NoError(t, err)
	assert.False(t, res2.FastForwarded)
	assert.Equal(t, qaHead, res2.BaseSnapshotID)
	assert.Equal(t, 1, res2.AddedDataFiles)
	merged2, err := defaultTx.Commit(t.Context())
	require.NoError(t, err)
	assert.Equal(t, mainHead, merged2.CurrentSnapshot().SnapshotID)
	assert.ElementsMatch(t, []int64{1, 2, 3, 4, 5}, idsOnRef(t, merged2, "qa"))
}

func TestMergeBranchConflicts(t *testing.T) {
	t.Run("both sides remove or replace same file", func(t *testing.T) {
		tbl := newBranchPlanningTable(t, nil)
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 1)
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 2) // B

		// Feature replaces B.
		ftx, err := tbl.NewTransactionOnBranch(branchPlanningRef)
		require.NoError(t, err)
		rdr := idRecordReader(t, tbl, 21)
		require.NoError(t, ftx.Overwrite(t.Context(), rdr, nil,
			table.WithOverwriteFilter(iceberg.EqualTo(iceberg.Reference("id"), int64(2)))))
		rdr.Release()
		tbl, err = ftx.Commit(t.Context())
		require.NoError(t, err)

		// Main also replaces B.
		mtx := tbl.NewTransaction()
		rdr2 := idRecordReader(t, tbl, 22)
		require.NoError(t, mtx.Overwrite(t.Context(), rdr2, nil,
			table.WithOverwriteFilter(iceberg.EqualTo(iceberg.Reference("id"), int64(2)))))
		rdr2.Release()
		tbl, err = mtx.Commit(t.Context())
		require.NoError(t, err)

		mainBefore := tbl.CurrentSnapshot().SnapshotID
		tx := tbl.NewTransaction()
		_, err = tx.MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.ErrorIs(t, err, table.ErrBranchMergeConflict)
		assert.Equal(t, mainBefore, tbl.CurrentSnapshot().SnapshotID)
		assert.ElementsMatch(t, []int64{1, 22}, idsOnRef(t, tbl, table.MainBranch))
	})

	t.Run("duplicate added file path on both branches", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 2)
		branchPath := branchOnlyDataPath(t, tbl)

		importTx := tbl.NewTransaction()
		require.NoError(t, importTx.AddDataFilesByPath(t.Context(), []string{branchPath}, nil, false))
		var err error
		tbl, err = importTx.Commit(t.Context())
		require.NoError(t, err)

		mainBefore := tbl.CurrentSnapshot().SnapshotID
		_, err = tbl.NewTransaction().MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.ErrorIs(t, err, table.ErrBranchMergeConflict)
		assert.Equal(t, mainBefore, tbl.CurrentSnapshot().SnapshotID)
	})

	t.Run("branch adds position delete for file removed on main", func(t *testing.T) {
		tbl := newBranchPlanningTable(t, nil)
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 1) // A
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 2) // B
		pathsA, _ := liveFilesOnRef(t, tbl, table.MainBranch)
		require.Len(t, pathsA, 2)

		// Identify file B by scanning which path is removed when deleting id=2 on a scratch branch, or just delete id=2 on main after recording paths.
		tblBefore := tbl
		mtx := tbl.NewTransaction()
		require.NoError(t, mtx.Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil))
		tbl, err := mtx.Commit(t.Context())
		require.NoError(t, err)

		// Find which path main removed.
		pathsAfter, _ := liveFilesOnRef(t, tbl, table.MainBranch)
		require.Len(t, pathsAfter, 1)
		var removedB string
		for _, p := range pathsA {
			if p != pathsAfter[0] {
				removedB = p
			}
		}
		require.NotEmpty(t, removedB)

		// Fork feature from LCA (tblBefore's head) and add a pos-delete for B.
		lcaID := tblBefore.CurrentSnapshot().SnapshotID
		tbl = updateTableMetadata(t, tbl, func(b *table.MetadataBuilder) error {
			return b.SetSnapshotRef(branchPlanningRef, lcaID, table.BranchRef)
		})
		tbl = commitRowDeltaDeletes(t, tbl, branchPlanningRef,
			buildFileScopedPosDelete(t, tbl.Location()+"/data/pos-del-b.parquet", removedB))

		mainBefore := tbl.CurrentSnapshot().SnapshotID
		_, err = tbl.NewTransaction().MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.ErrorIs(t, err, table.ErrBranchMergeConflict)
		assert.Contains(t, err.Error(), removedB)
		assert.Equal(t, mainBefore, tbl.CurrentSnapshot().SnapshotID)
	})

	t.Run("main adds position delete for file removed on branch", func(t *testing.T) {
		tbl := newBranchPlanningTable(t, nil)
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 1) // A
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 2) // B
		pathsBefore, _ := liveFilesOnRef(t, tbl, table.MainBranch)

		ftx, err := tbl.NewTransactionOnBranch(branchPlanningRef)
		require.NoError(t, err)
		require.NoError(t, ftx.Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil))
		tbl, err = ftx.Commit(t.Context())
		require.NoError(t, err)

		branchPaths, _ := liveFilesOnRef(t, tbl, branchPlanningRef)
		require.Len(t, branchPaths, 1)
		var removedB string
		for _, p := range pathsBefore {
			if p != branchPaths[0] {
				removedB = p
			}
		}
		require.NotEmpty(t, removedB)

		tbl = commitRowDeltaDeletes(t, tbl, table.MainBranch,
			buildFileScopedPosDelete(t, tbl.Location()+"/data/main-pos-del-b.parquet", removedB))

		mainBefore := tbl.CurrentSnapshot().SnapshotID
		_, err = tbl.NewTransaction().MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.ErrorIs(t, err, table.ErrBranchMergeConflict)
		assert.Equal(t, mainBefore, tbl.CurrentSnapshot().SnapshotID)
	})

	t.Run("partition-scoped position delete conflicts with removed file in same partition", func(t *testing.T) {
		tbl := newBranchPlanningTable(t, nil)
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 1)
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 2)
		lcaID := tbl.CurrentSnapshot().SnapshotID

		mtx := tbl.NewTransaction()
		require.NoError(t, mtx.Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil))
		tbl, err := mtx.Commit(t.Context())
		require.NoError(t, err)

		tbl = updateTableMetadata(t, tbl, func(b *table.MetadataBuilder) error {
			return b.SetSnapshotRef(branchPlanningRef, lcaID, table.BranchRef)
		})
		tbl = commitRowDeltaDeletes(t, tbl, branchPlanningRef,
			buildPartitionScopedPosDelete(t, tbl.Location()+"/data/part-pos-del.parquet"))

		_, err = tbl.NewTransaction().MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.ErrorIs(t, err, table.ErrBranchMergeConflict)
		assert.Contains(t, err.Error(), "partition-scoped")
	})

	t.Run("concurrent equality delete on branch while main adds data", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
		tbl = commitRowDeltaDeletes(t, tbl, branchPlanningRef,
			buildEqDeleteFile(t, tbl.Location()+"/data/eq-del-branch.parquet", []int{1}))
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 2)

		mainBefore := tbl.CurrentSnapshot().SnapshotID
		_, err := tbl.NewTransaction().MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.ErrorIs(t, err, table.ErrBranchMergeConflict)
		assert.Contains(t, err.Error(), "equality delete")
		assert.Equal(t, mainBefore, tbl.CurrentSnapshot().SnapshotID)
	})

	t.Run("concurrent equality delete on main while branch adds data", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 2)
		tbl = commitRowDeltaDeletes(t, tbl, table.MainBranch,
			buildEqDeleteFile(t, tbl.Location()+"/data/eq-del-main.parquet", []int{1}))

		mainBefore := tbl.CurrentSnapshot().SnapshotID
		_, err := tbl.NewTransaction().MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.ErrorIs(t, err, table.ErrBranchMergeConflict)
		assert.Contains(t, err.Error(), "equality delete")
		assert.Equal(t, mainBefore, tbl.CurrentSnapshot().SnapshotID)
	})

	t.Run("source equality delete after source added data file fails closed", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 2)
		lcaID := tbl.CurrentSnapshot().SnapshotID

		// Main only removes file 2 (does not add data).
		mtx := tbl.NewTransaction()
		require.NoError(t, mtx.Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil))
		tbl, err := mtx.Commit(t.Context())
		require.NoError(t, err)

		// Source forks from LCA, appends data (seq N), then adds eq-delete (seq N+1).
		tbl = updateTableMetadata(t, tbl, func(b *table.MetadataBuilder) error {
			return b.SetSnapshotRef(branchPlanningRef, lcaID, table.BranchRef)
		})
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 3)
		tbl = commitRowDeltaDeletes(t, tbl, branchPlanningRef,
			buildEqDeleteFile(t, tbl.Location()+"/data/eq-del-after-data.parquet", []int{1}))

		_, err = tbl.NewTransaction().MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.ErrorIs(t, err, table.ErrBranchMergeConflict)
		assert.Contains(t, err.Error(), "sequence ordering")
	})

	t.Run("expired common ancestor fails closed", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
		lcaID := tbl.CurrentSnapshot().SnapshotID
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 2)
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 3)

		// Expire the LCA snapshot so ancestry cannot prove a complete diff.
		expireTx := tbl.NewTransaction()
		require.NoError(t, expireTx.ExpireSnapshots(
			t.Context(),
			table.WithExpireSnapshotIDs(lcaID),
			table.WithPostCommit(false),
		))
		var err error
		tbl, err = expireTx.Commit(t.Context())
		require.NoError(t, err)
		require.Nil(t, tbl.SnapshotByID(lcaID))

		mainBefore := tbl.CurrentSnapshot().SnapshotID
		_, err = tbl.NewTransaction().MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.ErrorIs(t, err, table.ErrBranchMergeConflict)
		assert.Contains(t, err.Error(), "incomplete snapshot ancestry")
		assert.Equal(t, mainBefore, tbl.CurrentSnapshot().SnapshotID)
	})

	t.Run("disjoint root branches with no common ancestor fail closed", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), branchPlanningRef, 1)
		require.Nil(t, tbl.CurrentSnapshot())
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 2)
		require.Nil(t, tbl.CurrentSnapshot().ParentSnapshotID)
		require.Nil(t, tbl.SnapshotByName(branchPlanningRef).ParentSnapshotID)

		_, err := tbl.NewTransaction().MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.ErrorIs(t, err, table.ErrBranchMergeConflict)
		assert.Contains(t, err.Error(), "no common ancestor")
	})

	t.Run("overlapping file-scoped position deletes with new data (MoR update vs update/delete) fail closed", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
		paths, _ := liveFilesOnRef(t, tbl, table.MainBranch)
		require.Len(t, paths, 1)
		baseFile := paths[0]
		lcaID := tbl.CurrentSnapshot().SnapshotID
		tbl = updateTableMetadata(t, tbl, func(b *table.MetadataBuilder) error {
			return b.SetSnapshotRef(branchPlanningRef, lcaID, table.BranchRef)
		})

		// Target MoR update: pos-delete on baseFile + new data file.
		tbl = commitRowDeltaDeletes(t, tbl, table.MainBranch, buildFileScopedPosDelete(t, tbl.Location()+"/data/tgt-pos.parquet", baseFile))
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 10)
		// Source MoR delete (or update) on same baseFile: must fail closed so target version doesn't silently survive/duplicate.
		tbl = commitRowDeltaDeletes(t, tbl, branchPlanningRef, buildFileScopedPosDelete(t, tbl.Location()+"/data/src-pos.parquet", baseFile))

		_, err := tbl.NewTransaction().MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.ErrorIs(t, err, table.ErrBranchMergeConflict)
		assert.Contains(t, err.Error(), "position delete")
	})

	t.Run("overlapping partition-scoped position delete with peer position delete and new data fails closed", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
		paths, _ := liveFilesOnRef(t, tbl, table.MainBranch)
		require.Len(t, paths, 1)
		baseFile := paths[0]
		lcaID := tbl.CurrentSnapshot().SnapshotID
		tbl = updateTableMetadata(t, tbl, func(b *table.MetadataBuilder) error {
			return b.SetSnapshotRef(branchPlanningRef, lcaID, table.BranchRef)
		})

		tbl = commitRowDeltaDeletes(t, tbl, table.MainBranch, buildFileScopedPosDelete(t, tbl.Location()+"/data/tgt-pos2.parquet", baseFile))
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 20)
		tbl = commitRowDeltaDeletes(t, tbl, branchPlanningRef, buildPartitionScopedPosDelete(t, tbl.Location()+"/data/src-part-pos.parquet"))

		_, err := tbl.NewTransaction().MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.ErrorIs(t, err, table.ErrBranchMergeConflict)
		assert.Contains(t, err.Error(), "position delete")
	})

	t.Run("pure position deletes on both branches without added data succeed", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
		paths, _ := liveFilesOnRef(t, tbl, table.MainBranch)
		require.Len(t, paths, 1)
		baseFile := paths[0]
		lcaID := tbl.CurrentSnapshot().SnapshotID
		tbl = updateTableMetadata(t, tbl, func(b *table.MetadataBuilder) error {
			return b.SetSnapshotRef(branchPlanningRef, lcaID, table.BranchRef)
		})

		tbl = commitRowDeltaDeletes(t, tbl, table.MainBranch, buildFileScopedPosDelete(t, tbl.Location()+"/data/tgt-del-only.parquet", baseFile))
		tbl = commitRowDeltaDeletes(t, tbl, branchPlanningRef, buildFileScopedPosDelete(t, tbl.Location()+"/data/src-del-only.parquet", baseFile))

		tx := tbl.NewTransaction()
		res, err := tx.MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.NoError(t, err)
		assert.Equal(t, 1, res.AddedDeleteFiles)
		_, err = tx.Commit(t.Context())
		require.NoError(t, err)
	})

	t.Run("source equality-delete upsert vs target position delete fails closed", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
		paths, _ := liveFilesOnRef(t, tbl, table.MainBranch)
		require.Len(t, paths, 1)
		baseFile := paths[0]
		lcaID := tbl.CurrentSnapshot().SnapshotID
		tbl = updateTableMetadata(t, tbl, func(b *table.MetadataBuilder) error {
			return b.SetSnapshotRef(branchPlanningRef, lcaID, table.BranchRef)
		})

		// Source commits eq-delete then data (upsert); target adds position delete on baseFile.
		tbl = commitRowDeltaDeletes(t, tbl, branchPlanningRef,
			buildEqDeleteFile(t, tbl.Location()+"/data/src-eq-upsert.parquet", []int{1}))
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 10)
		tbl = commitRowDeltaDeletes(t, tbl, table.MainBranch,
			buildFileScopedPosDelete(t, tbl.Location()+"/data/tgt-pos-del.parquet", baseFile))

		_, err := tbl.NewTransaction().MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.ErrorIs(t, err, table.ErrBranchMergeConflict)
		assert.Contains(t, err.Error(), "equality delete")
	})

	t.Run("target equality-delete upsert vs source position delete fails closed", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
		paths, _ := liveFilesOnRef(t, tbl, table.MainBranch)
		require.Len(t, paths, 1)
		baseFile := paths[0]
		lcaID := tbl.CurrentSnapshot().SnapshotID
		tbl = updateTableMetadata(t, tbl, func(b *table.MetadataBuilder) error {
			return b.SetSnapshotRef(branchPlanningRef, lcaID, table.BranchRef)
		})

		// Target commits eq-delete then data (upsert); source adds position delete on baseFile.
		tbl = commitRowDeltaDeletes(t, tbl, table.MainBranch,
			buildEqDeleteFile(t, tbl.Location()+"/data/tgt-eq-upsert.parquet", []int{1}))
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 10)
		tbl = commitRowDeltaDeletes(t, tbl, branchPlanningRef,
			buildFileScopedPosDelete(t, tbl.Location()+"/data/src-pos-del.parquet", baseFile))

		_, err := tbl.NewTransaction().MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.ErrorIs(t, err, table.ErrBranchMergeConflict)
		assert.Contains(t, err.Error(), "equality delete")
	})

	t.Run("source equality-delete upsert vs target removed data file fails closed", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
		lcaID := tbl.CurrentSnapshot().SnapshotID
		tbl = updateTableMetadata(t, tbl, func(b *table.MetadataBuilder) error {
			return b.SetSnapshotRef(branchPlanningRef, lcaID, table.BranchRef)
		})

		// Source commits eq-delete then data (upsert); target removes the base data file.
		tbl = commitRowDeltaDeletes(t, tbl, branchPlanningRef,
			buildEqDeleteFile(t, tbl.Location()+"/data/src-eq-rm.parquet", []int{1}))
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 10)
		dt := tbl.NewTransaction()
		require.NoError(t, dt.Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("id"), int64(1)), nil))
		var err error
		tbl, err = dt.Commit(t.Context())
		require.NoError(t, err)

		_, err = tbl.NewTransaction().MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.ErrorIs(t, err, table.ErrBranchMergeConflict)
		assert.Contains(t, err.Error(), "equality delete")
	})

	t.Run("target equality-delete upsert vs source removed data file fails closed", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
		lcaID := tbl.CurrentSnapshot().SnapshotID
		tbl = updateTableMetadata(t, tbl, func(b *table.MetadataBuilder) error {
			return b.SetSnapshotRef(branchPlanningRef, lcaID, table.BranchRef)
		})

		// Target commits eq-delete then data (upsert); source removes the base data file.
		tbl = commitRowDeltaDeletes(t, tbl, table.MainBranch,
			buildEqDeleteFile(t, tbl.Location()+"/data/tgt-eq-rm.parquet", []int{1}))
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 10)
		dt, err := tbl.NewTransactionOnBranch(branchPlanningRef)
		require.NoError(t, err)
		require.NoError(t, dt.Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("id"), int64(1)), nil))
		tbl, err = dt.Commit(t.Context())
		require.NoError(t, err)

		_, err = tbl.NewTransaction().MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.ErrorIs(t, err, table.ErrBranchMergeConflict)
		assert.Contains(t, err.Error(), "equality delete")
	})
}

func TestMergeBranchConcurrentRefMovesPinned(t *testing.T) {
	t.Run("concurrent target move rejected by AssertRefSnapshotID", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, cherryPickRetryProps()), table.MainBranch, 1)
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 2)
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 3)

		stale := tbl.NewTransaction()
		_, err := stale.MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.NoError(t, err)

		// Concurrent commit advances main before stale commits.
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 4)
		_, err = stale.Commit(t.Context())
		require.ErrorIs(t, err, table.ErrCommitFailed)
		require.ErrorIs(t, err, table.ErrTransactionUnusable)
		assert.ElementsMatch(t, []int64{1, 3, 4}, idsOnRef(t, tbl, table.MainBranch))
	})

	t.Run("concurrent source move rejected by AssertRefSnapshotID", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, cherryPickRetryProps()), table.MainBranch, 1)
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 2)
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 3)

		stale := tbl.NewTransaction()
		_, err := stale.MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.NoError(t, err)

		// Concurrent commit advances source branch before stale commits.
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 5)
		_, err = stale.Commit(t.Context())
		require.ErrorIs(t, err, table.ErrCommitFailed)
		require.ErrorIs(t, err, table.ErrTransactionUnusable)
		assert.ElementsMatch(t, []int64{1, 3}, idsOnRef(t, tbl, table.MainBranch))
	})
}

func TestMergeBranchInvalidRefs(t *testing.T) {
	tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
	snapID := tbl.CurrentSnapshot().SnapshotID
	tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 2)
	tbl = updateTableMetadata(t, tbl, func(b *table.MetadataBuilder) error {
		return b.SetSnapshotRef("release", snapID, table.TagRef)
	})

	for _, tc := range []struct {
		name           string
		target, source string
	}{
		{"tag as target", "release", branchPlanningRef},
		{"tag as source", table.MainBranch, "release"},
		{"missing source", table.MainBranch, "no-such-source"},
		{"missing non-main target", "no-such-target", branchPlanningRef},
		{"empty target", "", branchPlanningRef},
		{"empty source", table.MainBranch, ""},
		{"identical ref", table.MainBranch, table.MainBranch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx := tbl.NewTransaction()
			_, err := tx.MergeBranch(t.Context(), tc.target, tc.source, nil)
			require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
		})
	}
}

func TestMergeBranchV3RowLineageGuard(t *testing.T) {
	t.Run("v3 fast-forward succeeds preserving lineage", func(t *testing.T) {
		tbl := newBranchPlanningTable(t, iceberg.Properties{table.PropertyFormatVersion: "3"})
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 1)
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 2)
		sourceID := tbl.SnapshotByName(branchPlanningRef).SnapshotID

		tx := tbl.NewTransaction()
		res, err := tx.MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.NoError(t, err)
		assert.True(t, res.FastForwarded)
		merged, err := tx.Commit(t.Context())
		require.NoError(t, err)
		assert.Equal(t, sourceID, merged.CurrentSnapshot().SnapshotID)
		assert.ElementsMatch(t, []int64{1, 2}, idsOnRef(t, merged, table.MainBranch))
	})

	t.Run("v3 diverged merge fails closed to protect row lineage", func(t *testing.T) {
		tbl := newBranchPlanningTable(t, iceberg.Properties{table.PropertyFormatVersion: "3"})
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 1)
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 2)
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 3)
		mainBefore := tbl.CurrentSnapshot().SnapshotID

		tx := tbl.NewTransaction()
		_, err := tx.MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.ErrorIs(t, err, table.ErrBranchMergeConflict)
		require.ErrorIs(t, err, iceberg.ErrNotImplemented)
		assert.Contains(t, err.Error(), "row ID")
		assert.Equal(t, mainBefore, tbl.CurrentSnapshot().SnapshotID)
		assert.ElementsMatch(t, []int64{1, 3}, idsOnRef(t, tbl, table.MainBranch))
	})
}

func TestMergeBranchRejectsPreservedHistoricalSequenceNumber(t *testing.T) {
	t.Run("rewritten equality delete preserving pre-LCA sequence fails closed", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
		origEqDel := buildEqDeleteFile(t, tbl.Location()+"/data/eq-del-orig.parquet", []int{1})
		tbl = commitRowDeltaDeletes(t, tbl, table.MainBranch, origEqDel)
		eqSeq := tbl.CurrentSnapshot().SequenceNumber

		// Ancestor adds another data file B at seq > eqSeq; LCA is at B's snapshot.
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 2)
		lcaID := tbl.CurrentSnapshot().SnapshotID

		// Fork source from LCA; target advances with an independent delete.
		tbl = updateTableMetadata(t, tbl, func(b *table.MetadataBuilder) error {
			return b.SetSnapshotRef(branchPlanningRef, lcaID, table.BranchRef)
		})
		mtx := tbl.NewTransaction()
		require.NoError(t, mtx.Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil))
		var err error
		tbl, err = mtx.Commit(t.Context())
		require.NoError(t, err)

		// Source rewrites the ancestor equality delete while preserving its old seq <= lca.SequenceNumber.
		rewrittenEqDel := buildEqDeleteFile(t, tbl.Location()+"/data/eq-del-rewritten.parquet", []int{1})
		stx, err := tbl.NewTransactionOnBranch(branchPlanningRef)
		require.NoError(t, err)
		require.NoError(t, stx.NewRewrite(nil).
			DeleteFile(origEqDel).
			AddDeleteFileWithDataSequenceNumber(rewrittenEqDel, eqSeq).
			Commit(t.Context()))
		tbl, err = stx.Commit(t.Context())
		require.NoError(t, err)

		mainBefore := tbl.CurrentSnapshot().SnapshotID
		_, err = tbl.NewTransaction().MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.ErrorIs(t, err, table.ErrBranchMergeConflict)
		assert.Contains(t, err.Error(), "preserved sequence number")
		assert.Equal(t, mainBefore, tbl.CurrentSnapshot().SnapshotID)
	})

	t.Run("rewritten data file preserving pre-LCA sequence fails closed", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
		origSnap := tbl.CurrentSnapshot()
		origSeq := origSnap.SequenceNumber
		tasks, err := tbl.Scan(table.WithSnapshotID(origSnap.SnapshotID)).PlanFiles(t.Context())
		require.NoError(t, err)
		require.Len(t, tasks, 1)
		origData := tasks[0].File

		// Advance LCA past origSeq.
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 2)
		lcaID := tbl.CurrentSnapshot().SnapshotID

		// Fork source from LCA and advance target independently.
		tbl = updateTableMetadata(t, tbl, func(b *table.MetadataBuilder) error {
			return b.SetSnapshotRef(branchPlanningRef, lcaID, table.BranchRef)
		})
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 3)

		// Source rewrites origData while preserving origSeq <= lca.SequenceNumber.
		rewrittenBuilder, err := iceberg.NewDataFileBuilder(
			*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
			tbl.Location()+"/data/rewritten-old-seq.parquet", iceberg.ParquetFile, nil, nil, nil, 1, 256)
		require.NoError(t, err)
		rewrittenData := rewrittenBuilder.Build()
		stx, err := tbl.NewTransactionOnBranch(branchPlanningRef)
		require.NoError(t, err)
		require.NoError(t, stx.NewRewrite(nil).
			DataSequenceNumber(origSeq).
			DeleteFile(origData).
			AddDataFile(rewrittenData).
			Commit(t.Context()))
		tbl, err = stx.Commit(t.Context())
		require.NoError(t, err)

		mainBefore := tbl.CurrentSnapshot().SnapshotID
		_, err = tbl.NewTransaction().MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.ErrorIs(t, err, table.ErrBranchMergeConflict)
		assert.Contains(t, err.Error(), "preserved sequence number")
		assert.Equal(t, mainBefore, tbl.CurrentSnapshot().SnapshotID)
	})
}

func TestMergeBranchDefaultTransactionReplaysOntoTargetBranch(t *testing.T) {
	// Default (main) transaction merges feature -> qa while main advances concurrently,
	// forcing a refresh-and-replay through staged_replay.go and verifying the merged
	// snapshot still parents on qa's head rather than main's head.
	tbl := appendRowsOnRef(t, newBranchPlanningTable(t, cherryPickRetryProps()), table.MainBranch, 1)
	lcaID := tbl.CurrentSnapshot().SnapshotID
	tbl = updateTableMetadata(t, tbl, func(b *table.MetadataBuilder) error {
		if err := b.SetSnapshotRef("qa", lcaID, table.BranchRef); err != nil {
			return err
		}

		return b.SetSnapshotRef("feature", lcaID, table.BranchRef)
	})
	tbl = appendRowsOnRef(t, tbl, "qa", 2)
	tbl = appendRowsOnRef(t, tbl, "feature", 3)
	qaBefore := tbl.SnapshotByName("qa").SnapshotID

	// Stage MergeBranch("qa", "feature") on a default (main) transaction.
	tx := tbl.NewTransaction()
	res, err := tx.MergeBranch(t.Context(), "qa", "feature", nil)
	require.NoError(t, err)
	assert.False(t, res.FastForwarded)

	// Advance main concurrently so tx.Commit hits ErrCommitFailed and replays addSnapshotUpdate.
	tbl = appendRowsOnRef(t, tbl, table.MainBranch, 99)
	mainAfterConcurrent := tbl.CurrentSnapshot().SnapshotID

	merged, err := tx.Commit(t.Context())
	require.NoError(t, err)
	qaSnap := merged.SnapshotByName("qa")
	require.NotNil(t, qaSnap)
	require.NotNil(t, qaSnap.ParentSnapshotID)
	assert.Equal(t, qaBefore, *qaSnap.ParentSnapshotID)
	assert.Equal(t, mainAfterConcurrent, merged.CurrentSnapshot().SnapshotID)
	assert.ElementsMatch(t, []int64{1, 2, 3}, idsOnRef(t, merged, "qa"))
	assert.ElementsMatch(t, []int64{1, 99}, idsOnRef(t, merged, table.MainBranch))
}

func TestMergeBranchEmptyNetDeltaIsNoOp(t *testing.T) {
	tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
	lcaID := tbl.CurrentSnapshot().SnapshotID
	tbl = updateTableMetadata(t, tbl, func(b *table.MetadataBuilder) error {
		return b.SetSnapshotRef(branchPlanningRef, lcaID, table.BranchRef)
	})
	tbl = appendRowsOnRef(t, tbl, table.MainBranch, 2)

	// Commit a metadata-only manifest rewrite on source so branches diverge with empty net file delta.
	stx, err := tbl.NewTransactionOnBranch(branchPlanningRef)
	require.NoError(t, err)
	_, err = stx.RewriteManifests(t.Context())
	require.NoError(t, err)
	tbl, err = stx.Commit(t.Context())
	require.NoError(t, err)

	mainBefore := tbl.CurrentSnapshot().SnapshotID
	tx := tbl.NewTransaction()
	res, err := tx.MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
	require.NoError(t, err)
	assert.False(t, res.FastForwarded)
	assert.Equal(t, lcaID, res.BaseSnapshotID)
	assert.Equal(t, mainBefore, res.TargetSnapshotID)
	assert.Zero(t, res.AddedDataFiles)
	assert.Zero(t, res.RemovedDataFiles)
	assert.Zero(t, res.AddedDeleteFiles)
	assert.Zero(t, res.RemovedDeleteFiles)

	committed, err := tx.Commit(t.Context())
	require.NoError(t, err)
	assert.Equal(t, mainBefore, committed.CurrentSnapshot().SnapshotID)
}

func TestMergeBranchRejectsRepeatMergeAfterCompactionOrDelete(t *testing.T) {
	t.Run("merge then compact on target then re-merge fails closed without duplicating rows", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 2)
		sourceHead := tbl.SnapshotByName(branchPlanningRef).SnapshotID
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 3)

		// First merge succeeds and records merge provenance even if caller attempts to spoof it.
		tx := tbl.NewTransaction()
		_, err := tx.MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, iceberg.Properties{
			"merge-applied-snapshot-ids": "999999",
			"source-snapshot-id":         "777777",
			"wap.id":                     "caller-wap",
		})
		require.NoError(t, err)
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)
		assert.ElementsMatch(t, []int64{1, 2, 3}, idsOnRef(t, tbl, table.MainBranch))
		require.NotNil(t, tbl.CurrentSnapshot().Summary)
		assert.Equal(t, strconv.FormatInt(sourceHead, 10), tbl.CurrentSnapshot().Summary.Properties["merge-applied-snapshot-ids"])
		assert.NotContains(t, tbl.CurrentSnapshot().Summary.Properties, "source-snapshot-id")
		assert.NotContains(t, tbl.CurrentSnapshot().Summary.Properties, "wap.id")

		// Compact main so the merged source file F is replaced by a fresh compacted file H.
		tasks, err := tbl.Scan().PlanFiles(t.Context())
		require.NoError(t, err)
		require.Len(t, tasks, 3)
		ct := tbl.NewTransaction()
		rdr := idRecordReader(t, tbl, 1, 2, 3)
		require.NoError(t, ct.Overwrite(t.Context(), rdr, nil))
		rdr.Release()
		tbl, err = ct.Commit(t.Context())
		require.NoError(t, err)
		assert.ElementsMatch(t, []int64{1, 2, 3}, idsOnRef(t, tbl, table.MainBranch))

		// Re-merging source (unchanged or after source advances) must fail closed, never duplicating row 2.
		mainBefore := tbl.CurrentSnapshot().SnapshotID
		_, err = tbl.NewTransaction().MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.ErrorIs(t, err, table.ErrBranchMergeConflict)
		assert.Contains(t, err.Error(), "already been applied")
		assert.Equal(t, mainBefore, tbl.CurrentSnapshot().SnapshotID)

		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 4)
		_, err = tbl.NewTransaction().MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.ErrorIs(t, err, table.ErrBranchMergeConflict)
		assert.Contains(t, err.Error(), "already been applied")
		assert.ElementsMatch(t, []int64{1, 2, 3}, idsOnRef(t, tbl, table.MainBranch))
	})

	t.Run("merge then delete merged file on target then re-merge fails closed without resurrecting rows", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 2)
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 3)

		tx := tbl.NewTransaction()
		_, err := tx.MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.NoError(t, err)
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)
		assert.ElementsMatch(t, []int64{1, 2, 3}, idsOnRef(t, tbl, table.MainBranch))

		// Delete row 2 on main so F is no longer live on target.
		dt := tbl.NewTransaction()
		require.NoError(t, dt.Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil))
		tbl, err = dt.Commit(t.Context())
		require.NoError(t, err)
		assert.ElementsMatch(t, []int64{1, 3}, idsOnRef(t, tbl, table.MainBranch))

		// Re-merging must fail closed instead of resurrecting deleted row 2.
		_, err = tbl.NewTransaction().MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.ErrorIs(t, err, table.ErrBranchMergeConflict)
		assert.Contains(t, err.Error(), "already been applied")
		assert.ElementsMatch(t, []int64{1, 3}, idsOnRef(t, tbl, table.MainBranch))
	})

	t.Run("cherry-pick then delete on target then merge branch fails closed", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 2)
		pickedID := tbl.SnapshotByName(branchPlanningRef).SnapshotID
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 3)

		// Cherry-pick the source snapshot onto main, then delete its row on main.
		cp := tbl.NewTransaction()
		require.NoError(t, cp.CherryPickSnapshot(t.Context(), pickedID, nil))
		tbl, err := cp.Commit(t.Context())
		require.NoError(t, err)
		assert.ElementsMatch(t, []int64{1, 2, 3}, idsOnRef(t, tbl, table.MainBranch))

		dt := tbl.NewTransaction()
		require.NoError(t, dt.Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil))
		tbl, err = dt.Commit(t.Context())
		require.NoError(t, err)

		// Advance source and attempt MergeBranch: must fail closed via cherry-pick source-snapshot-id marker.
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 4)
		_, err = tbl.NewTransaction().MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.ErrorIs(t, err, table.ErrBranchMergeConflict)
		assert.Contains(t, err.Error(), "already been applied")
		assert.ElementsMatch(t, []int64{1, 3}, idsOnRef(t, tbl, table.MainBranch))
	})

	t.Run("reverse merge after compaction on source fails closed", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 2)
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 3)

		// Merge feature -> main.
		tx := tbl.NewTransaction()
		_, err := tx.MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.NoError(t, err)
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)

		// Delete row 2 on feature, then try merging main -> feature.
		dt, err := tbl.NewTransactionOnBranch(branchPlanningRef)
		require.NoError(t, err)
		require.NoError(t, dt.Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil))
		tbl, err = dt.Commit(t.Context())
		require.NoError(t, err)

		rtx, err := tbl.NewTransactionOnBranch(branchPlanningRef)
		require.NoError(t, err)
		_, err = rtx.MergeBranch(t.Context(), branchPlanningRef, table.MainBranch, nil)
		require.ErrorIs(t, err, table.ErrBranchMergeConflict)
		assert.Contains(t, err.Error(), "already been applied")
	})

	t.Run("sibling branch forked at S1 fails closed after merging feature at S2 and compacting main", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 2) // S1
		s1ID := tbl.SnapshotByName(branchPlanningRef).SnapshotID
		tbl = updateTableMetadata(t, tbl, func(b *table.MetadataBuilder) error {
			return b.SetSnapshotRef("feature-2", s1ID, table.BranchRef)
		})
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 3) // S2
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 4)

		tx := tbl.NewTransaction()
		_, err := tx.MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.NoError(t, err)
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)

		// Compact main so S1's file is no longer live.
		ct := tbl.NewTransaction()
		rdr := idRecordReader(t, tbl, 1, 2, 3, 4)
		require.NoError(t, ct.Overwrite(t.Context(), rdr, nil))
		rdr.Release()
		tbl, err = ct.Commit(t.Context())
		require.NoError(t, err)

		// Merging sibling feature-2 (at S1) must fail closed instead of duplicating row 2.
		_, err = tbl.NewTransaction().MergeBranch(t.Context(), table.MainBranch, "feature-2", nil)
		require.ErrorIs(t, err, table.ErrBranchMergeConflict)
		assert.Contains(t, err.Error(), "already been applied")
		assert.ElementsMatch(t, []int64{1, 2, 3, 4}, idsOnRef(t, tbl, table.MainBranch))
	})

	t.Run("commit after intermediate merge (feature -> qa -> main) then compact then merge feature fails closed", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
		lcaID := tbl.CurrentSnapshot().SnapshotID
		tbl = updateTableMetadata(t, tbl, func(b *table.MetadataBuilder) error {
			return b.SetSnapshotRef("qa", lcaID, table.BranchRef)
		})
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 2) // S1
		tbl = appendRowsOnRef(t, tbl, "qa", 3)              // Q1
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 4)  // M0

		// Merge feature -> qa, then append Q2 on qa, then merge qa -> main.
		qtx, err := tbl.NewTransactionOnBranch("qa")
		require.NoError(t, err)
		_, err = qtx.MergeBranch(t.Context(), "qa", branchPlanningRef, nil)
		require.NoError(t, err)
		tbl, err = qtx.Commit(t.Context())
		require.NoError(t, err)

		tbl = appendRowsOnRef(t, tbl, "qa", 5) // Q2 after intermediate merge
		mtx := tbl.NewTransaction()
		_, err = mtx.MergeBranch(t.Context(), table.MainBranch, "qa", nil)
		require.NoError(t, err)
		tbl, err = mtx.Commit(t.Context())
		require.NoError(t, err)

		// Delete row 2 on main, then attempt merging feature directly into main.
		dt := tbl.NewTransaction()
		require.NoError(t, dt.Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil))
		tbl, err = dt.Commit(t.Context())
		require.NoError(t, err)

		_, err = tbl.NewTransaction().MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.ErrorIs(t, err, table.ErrBranchMergeConflict)
		assert.Contains(t, err.Error(), "already been applied")
		assert.ElementsMatch(t, []int64{1, 3, 4, 5}, idsOnRef(t, tbl, table.MainBranch))
	})

	t.Run("diamond merge (feature merged into both qa and main) fails closed when merging qa into main after compact", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
		lcaID := tbl.CurrentSnapshot().SnapshotID
		tbl = updateTableMetadata(t, tbl, func(b *table.MetadataBuilder) error {
			return b.SetSnapshotRef("qa", lcaID, table.BranchRef)
		})
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 2)
		tbl = appendRowsOnRef(t, tbl, "qa", 3)
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 4)

		qtx, err := tbl.NewTransactionOnBranch("qa")
		require.NoError(t, err)
		_, err = qtx.MergeBranch(t.Context(), "qa", branchPlanningRef, nil)
		require.NoError(t, err)
		tbl, err = qtx.Commit(t.Context())
		require.NoError(t, err)

		mtx := tbl.NewTransaction()
		_, err = mtx.MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.NoError(t, err)
		tbl, err = mtx.Commit(t.Context())
		require.NoError(t, err)

		// Compact main so row 2's original file is gone.
		ct := tbl.NewTransaction()
		rdr := idRecordReader(t, tbl, 1, 2, 4)
		require.NoError(t, ct.Overwrite(t.Context(), rdr, nil))
		rdr.Release()
		tbl, err = ct.Commit(t.Context())
		require.NoError(t, err)

		// Merging qa into main must fail closed because both applied feature's snapshot.
		_, err = tbl.NewTransaction().MergeBranch(t.Context(), table.MainBranch, "qa", nil)
		require.ErrorIs(t, err, table.ErrBranchMergeConflict)
		assert.Contains(t, err.Error(), "already been applied")
	})

	t.Run("expired merged source snapshots do not block unrelated cherry-picks or merges while still blocking repeats", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
		lcaID := tbl.CurrentSnapshot().SnapshotID
		tbl = updateTableMetadata(t, tbl, func(b *table.MetadataBuilder) error {
			return b.SetSnapshotRef("qa", lcaID, table.BranchRef)
		})
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 2) // S1
		s1ID := tbl.SnapshotByName(branchPlanningRef).SnapshotID
		tbl = updateTableMetadata(t, tbl, func(b *table.MetadataBuilder) error {
			return b.SetSnapshotRef("feature-2", s1ID, table.BranchRef)
		})
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 3) // S2
		s2ID := tbl.SnapshotByName(branchPlanningRef).SnapshotID
		tbl = appendRowsOnRef(t, tbl, "qa", 4)
		qaID := tbl.SnapshotByName("qa").SnapshotID
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 5)

		mtx := tbl.NewTransaction()
		_, err := mtx.MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.NoError(t, err)
		tbl, err = mtx.Commit(t.Context())
		require.NoError(t, err)

		// Drop feature branch and expire S2; S1 remains referenced only by feature-2.
		tbl = updateTableMetadata(t, tbl, func(b *table.MetadataBuilder) error {
			return b.RemoveSnapshotRef(branchPlanningRef)
		})
		etx := tbl.NewTransaction()
		require.NoError(t, etx.ExpireSnapshots(t.Context(), table.WithExpireSnapshotIDs(s2ID), table.WithPostCommit(false)))
		tbl, err = etx.Commit(t.Context())
		require.NoError(t, err)
		require.Nil(t, tbl.SnapshotByID(s2ID))

		// Unrelated cherry-pick onto main must succeed even though S2 expired, and caller merge markers are stripped.
		cp := tbl.NewTransaction()
		require.NoError(t, cp.CherryPickSnapshot(t.Context(), qaID, iceberg.Properties{"merge-applied-snapshot-ids": "123456"}))
		tbl, err = cp.Commit(t.Context())
		require.NoError(t, err)
		assert.ElementsMatch(t, []int64{1, 2, 3, 4, 5}, idsOnRef(t, tbl, table.MainBranch))
		assert.NotContains(t, tbl.CurrentSnapshot().Summary.Properties, "merge-applied-snapshot-ids")

		// Compact main so S1's file is no longer live; sibling feature-2 at S1 must STILL fail closed!
		ct := tbl.NewTransaction()
		rdr := idRecordReader(t, tbl, 1, 2, 3, 4, 5)
		require.NoError(t, ct.Overwrite(t.Context(), rdr, nil))
		rdr.Release()
		tbl, err = ct.Commit(t.Context())
		require.NoError(t, err)

		_, err = tbl.NewTransaction().MergeBranch(t.Context(), table.MainBranch, "feature-2", nil)
		require.ErrorIs(t, err, table.ErrBranchMergeConflict)
		assert.Contains(t, err.Error(), "already been applied")
	})

	t.Run("cherry-pick of cherry-pick fails closed on later merge even after intermediate expires", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
		lcaID := tbl.CurrentSnapshot().SnapshotID
		tbl = updateTableMetadata(t, tbl, func(b *table.MetadataBuilder) error {
			return b.SetSnapshotRef("qa", lcaID, table.BranchRef)
		})
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 2) // S1
		s1ID := tbl.SnapshotByName(branchPlanningRef).SnapshotID
		tbl = appendRowsOnRef(t, tbl, "qa", 3)
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 4)

		// Cherry-pick S1 -> qa (Q1), then cherry-pick Q1 -> main (M1).
		cp1, err := tbl.NewTransactionOnBranch("qa")
		require.NoError(t, err)
		require.NoError(t, cp1.CherryPickSnapshot(t.Context(), s1ID, nil))
		tbl, err = cp1.Commit(t.Context())
		require.NoError(t, err)
		q1ID := tbl.SnapshotByName("qa").SnapshotID

		cp2 := tbl.NewTransaction()
		require.NoError(t, cp2.CherryPickSnapshot(t.Context(), q1ID, nil))
		tbl, err = cp2.Commit(t.Context())
		require.NoError(t, err)

		// Drop qa, expire Q1, and compact main so S1's file is no longer live.
		tbl = updateTableMetadata(t, tbl, func(b *table.MetadataBuilder) error {
			return b.RemoveSnapshotRef("qa")
		})
		etx := tbl.NewTransaction()
		require.NoError(t, etx.ExpireSnapshots(t.Context(), table.WithExpireSnapshotIDs(q1ID), table.WithPostCommit(false)))
		tbl, err = etx.Commit(t.Context())
		require.NoError(t, err)

		ct := tbl.NewTransaction()
		rdr := idRecordReader(t, tbl, 1, 2, 4)
		require.NoError(t, ct.Overwrite(t.Context(), rdr, nil))
		rdr.Release()
		tbl, err = ct.Commit(t.Context())
		require.NoError(t, err)

		// Merging feature into main must fail closed (never duplicating row 2).
		_, err = tbl.NewTransaction().MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.ErrorIs(t, err, table.ErrBranchMergeConflict)
		assert.Contains(t, err.Error(), "already been applied")
	})

	t.Run("diamond merge rejects CherryPickSnapshot of peer merge snapshot after compaction", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
		lcaID := tbl.CurrentSnapshot().SnapshotID
		tbl = updateTableMetadata(t, tbl, func(b *table.MetadataBuilder) error {
			return b.SetSnapshotRef("qa", lcaID, table.BranchRef)
		})
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 2)
		tbl = appendRowsOnRef(t, tbl, "qa", 3)
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 4)

		qtx, err := tbl.NewTransactionOnBranch("qa")
		require.NoError(t, err)
		_, err = qtx.MergeBranch(t.Context(), "qa", branchPlanningRef, nil)
		require.NoError(t, err)
		tbl, err = qtx.Commit(t.Context())
		require.NoError(t, err)
		mqaID := tbl.SnapshotByName("qa").SnapshotID

		mtx := tbl.NewTransaction()
		_, err = mtx.MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.NoError(t, err)
		tbl, err = mtx.Commit(t.Context())
		require.NoError(t, err)

		ct := tbl.NewTransaction()
		rdr := idRecordReader(t, tbl, 1, 2, 4)
		require.NoError(t, ct.Overwrite(t.Context(), rdr, nil))
		rdr.Release()
		tbl, err = ct.Commit(t.Context())
		require.NoError(t, err)

		// CherryPickSnapshot(Mqa) onto compacted main must fail closed instead of duplicating row 2.
		err = tbl.NewTransaction().CherryPickSnapshot(t.Context(), mqaID, nil)
		require.ErrorIs(t, err, table.ErrInvalidOperation)
		assert.Contains(t, err.Error(), "already been applied")
	})

	t.Run("cherry-picking a snapshot already applied by MergeBranch fails closed after delete", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 2) // S1
		s1ID := tbl.SnapshotByName(branchPlanningRef).SnapshotID
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 3) // S2
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 4)

		tx := tbl.NewTransaction()
		_, err := tx.MergeBranch(t.Context(), table.MainBranch, branchPlanningRef, nil)
		require.NoError(t, err)
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)

		// Delete row 2 on main so S1's file is no longer live.
		dt := tbl.NewTransaction()
		require.NoError(t, dt.Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil))
		tbl, err = dt.Commit(t.Context())
		require.NoError(t, err)

		// Cherry-picking S1 (not the merge head S2) onto main must fail closed.
		err = tbl.NewTransaction().CherryPickSnapshot(t.Context(), s1ID, nil)
		require.ErrorIs(t, err, table.ErrInvalidOperation)
		assert.Contains(t, err.Error(), "already been applied")
	})

	t.Run("cherry-picking S2 does not falsely block merging sibling branch at S1", func(t *testing.T) {
		tbl := appendRowsOnRef(t, newBranchPlanningTable(t, nil), table.MainBranch, 1)
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 2) // S1
		s1ID := tbl.SnapshotByName(branchPlanningRef).SnapshotID
		tbl = updateTableMetadata(t, tbl, func(b *table.MetadataBuilder) error {
			return b.SetSnapshotRef("feature-2", s1ID, table.BranchRef)
		})
		tbl = appendRowsOnRef(t, tbl, branchPlanningRef, 3) // S2
		s2ID := tbl.SnapshotByName(branchPlanningRef).SnapshotID
		tbl = appendRowsOnRef(t, tbl, table.MainBranch, 4)

		// Cherry-pick only S2 (row 3) onto main.
		cp := tbl.NewTransaction()
		require.NoError(t, cp.CherryPickSnapshot(t.Context(), s2ID, nil))
		tbl, err := cp.Commit(t.Context())
		require.NoError(t, err)
		assert.ElementsMatch(t, []int64{1, 3, 4}, idsOnRef(t, tbl, table.MainBranch))

		// Merging feature-2 (at S1, row 2) must still succeed because S1 was never cherry-picked.
		mtx := tbl.NewTransaction()
		res, err := mtx.MergeBranch(t.Context(), table.MainBranch, "feature-2", nil)
		require.NoError(t, err)
		assert.Equal(t, 1, res.AddedDataFiles)
		tbl, err = mtx.Commit(t.Context())
		require.NoError(t, err)
		assert.ElementsMatch(t, []int64{1, 2, 3, 4}, idsOnRef(t, tbl, table.MainBranch))
	})
}
