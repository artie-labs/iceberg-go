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
	"os"
	"testing"

	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

type agedDeleteTable struct {
	tbl           *table.Table
	cat           *concurrentTestCatalog
	dataA         string
	posDel, eqDel iceberg.DataFile
	seqA          int64
}

// newAgedDeleteTable commits data A (ids 1,2), then a position and an
// equality delete, then data B (ids 3,4): one snapshot each.
func newAgedDeleteTable(t *testing.T) *agedDeleteTable {
	t.Helper()
	tbl, cat := newConcurrentRewriteTestTable(t)
	a := &agedDeleteTable{tbl: tbl, cat: cat}
	a.dataA = a.appendData(t, "a", `[{"id": 1, "data": "a"}, {"id": 2, "data": "b"}]`)
	a.seqA = currentManifestEntry(t, a.tbl, a.dataA).DataSequenceNumber()

	a.posDel = newPosDeleteFile(t, tbl.Location()+"/data/pos-del.parquet")
	a.eqDel = newEqDeleteFile(t, tbl.Location()+"/data/eq-del.parquet")
	a.commit(t, func(tx *table.Transaction) error {
		return tx.NewRowDelta(nil).AddDeletes(a.posDel, a.eqDel).Commit(t.Context())
	})

	a.appendData(t, "b", `[{"id": 3, "data": "c"}, {"id": 4, "data": "d"}]`)

	return a
}

func (a *agedDeleteTable) appendData(t *testing.T, name, rows string) string {
	t.Helper()
	sc, err := table.SchemaToArrowSchema(a.tbl.Schema(), nil, false, false)
	require.NoError(t, err)
	path := a.tbl.Location() + "/data/" + name + ".parquet"
	writeParquetFile(t, path, sc, rows)
	a.commit(t, func(tx *table.Transaction) error {
		return tx.AddDataFilesByPath(t.Context(), []string{path}, nil, false)
	})

	return path
}

func (a *agedDeleteTable) commit(t *testing.T, stage func(*table.Transaction) error) {
	t.Helper()
	tx := a.tbl.NewTransaction()
	require.NoError(t, stage(tx))
	tbl, err := tx.Commit(t.Context())
	require.NoError(t, err)
	a.tbl = tbl
}

func (a *agedDeleteTable) deleteWhere(t *testing.T, filter iceberg.BooleanExpression) {
	t.Helper()
	a.commit(t, func(tx *table.Transaction) error {
		return tx.Delete(t.Context(), filter, nil)
	})
}

func liveDeleteFiles(t *testing.T, tbl *table.Table) []string {
	t.Helper()
	manifests, err := tbl.CurrentSnapshot().Manifests(t.Context(), iceio.LocalFS{})
	require.NoError(t, err)
	var paths []string
	for _, m := range manifests {
		if m.ManifestContent() != iceberg.ManifestContentDeletes {
			continue
		}
		for entry, err := range m.Entries(t.Context(), iceio.LocalFS{}, true) {
			require.NoError(t, err)
			paths = append(paths, entry.DataFile().FilePath())
		}
	}

	return paths
}

func TestOverwriteDropsAgedDeleteFiles(t *testing.T) {
	idBelow3 := iceberg.LessThan(iceberg.Reference("id"), int64(3))

	t.Run("drops deletes older than all live data", func(t *testing.T) {
		a := newAgedDeleteTable(t)
		a.deleteWhere(t, idBelow3)

		require.Empty(t, liveDeleteFiles(t, a.tbl))
		props := a.tbl.CurrentSnapshot().Summary.Properties
		require.Equal(t, "0", props["total-delete-files"])
		require.Equal(t, "0", props["total-position-deletes"])
		require.Equal(t, "0", props["total-equality-deletes"])
		require.Equal(t, "2", props["removed-delete-files"])
		require.Equal(t, "1", props["total-data-files"])
		require.ElementsMatch(t, []int64{3, 4}, scanIDs(t, a.tbl))
	})

	t.Run("keeps deletes at the minimum live data sequence", func(t *testing.T) {
		tbl, cat := newConcurrentRewriteTestTable(t)
		a := &agedDeleteTable{tbl: tbl, cat: cat}
		a.dataA = a.appendData(t, "a", `[{"id": 1, "data": "a"}, {"id": 2, "data": "b"}]`)
		dataB := newDataFile(t, tbl.Location()+"/data/b.parquet")
		posDel := newPosDeleteFile(t, tbl.Location()+"/data/pos-del.parquet")
		a.commit(t, func(tx *table.Transaction) error {
			return tx.NewRowDelta(nil).AddRows(dataB).AddDeletes(posDel).Commit(t.Context())
		})
		a.commit(t, func(tx *table.Transaction) error {
			return tx.NewRewrite(nil).
				DeleteFile(currentManifestEntry(t, a.tbl, a.dataA).DataFile()).
				AddDataFile(newDataFile(t, tbl.Location()+"/data/a-rewritten.parquet")).
				Commit(t.Context())
		})

		require.Equal(t, []string{posDel.FilePath()}, liveDeleteFiles(t, a.tbl))
		require.Equal(t, "1", a.tbl.CurrentSnapshot().Summary.Properties["total-delete-files"])
	})

	t.Run("keeps deletes that apply to a rewrite with an old data sequence", func(t *testing.T) {
		a := newAgedDeleteTable(t)
		replacement := newDataFile(t, a.tbl.Location()+"/data/a-rewritten.parquet")
		a.commit(t, func(tx *table.Transaction) error {
			return tx.NewRewrite(nil).
				DeleteFile(currentManifestEntry(t, a.tbl, a.dataA).DataFile()).
				AddDataFile(replacement).
				DataSequenceNumber(a.seqA).
				Commit(t.Context())
		})

		require.ElementsMatch(t, []string{a.posDel.FilePath(), a.eqDel.FilePath()}, liveDeleteFiles(t, a.tbl))
		require.Equal(t, "2", a.tbl.CurrentSnapshot().Summary.Properties["total-delete-files"])
	})

	t.Run("keeps deletes while older data stays live", func(t *testing.T) {
		a := newAgedDeleteTable(t)
		a.deleteWhere(t, iceberg.GreaterThanEqual(iceberg.Reference("id"), int64(3)))

		require.ElementsMatch(t, []string{a.posDel.FilePath(), a.eqDel.FilePath()}, liveDeleteFiles(t, a.tbl))
		require.Equal(t, "2", a.tbl.CurrentSnapshot().Summary.Properties["total-delete-files"])
	})

	t.Run("keeps deletes that apply to live data with an old data sequence", func(t *testing.T) {
		tbl, cat := newConcurrentRewriteTestTable(t)
		a := &agedDeleteTable{tbl: tbl, cat: cat}
		rowsA := `[{"id": 1, "data": "a"}, {"id": 2, "data": "b"}]`
		a.dataA = a.appendData(t, "a", rowsA)
		a.seqA = currentManifestEntry(t, a.tbl, a.dataA).DataSequenceNumber()

		idSchema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true})
		eqSchema, err := table.SchemaToArrowSchemaWithOptions(idSchema, table.ArrowSchemaOptions{IncludeFieldIDs: true})
		require.NoError(t, err)
		eqPath := tbl.Location() + "/data/eq-del.parquet"
		writeParquetFile(t, eqPath, eqSchema, `[{"id": 1}]`)
		stat, err := os.Stat(eqPath)
		require.NoError(t, err)
		eqBuilder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentEqDeletes,
			eqPath, iceberg.ParquetFile, nil, nil, nil, 1, stat.Size())
		require.NoError(t, err)
		eqDel := eqBuilder.EqualityFieldIDs([]int{1}).Build()
		a.commit(t, func(tx *table.Transaction) error {
			return tx.NewRowDelta(nil).AddDeletes(eqDel).Commit(t.Context())
		})
		a.appendData(t, "b", `[{"id": 3, "data": "c"}, {"id": 4, "data": "d"}]`)

		// A compaction that keeps the old data sequence, so the delete still applies.
		sc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
		require.NoError(t, err)
		rewrittenPath := tbl.Location() + "/data/a-rewritten.parquet"
		writeParquetFile(t, rewrittenPath, sc, rowsA)
		rewritten, err := table.FileToDataFile(t.Context(), iceio.LocalFS{}, rewrittenPath,
			tbl.Schema(), *iceberg.UnpartitionedSpec, 0, tbl.Properties())
		require.NoError(t, err)
		a.commit(t, func(tx *table.Transaction) error {
			return tx.NewRewrite(nil).
				DeleteFile(currentManifestEntry(t, a.tbl, a.dataA).DataFile()).
				AddDataFile(rewritten).
				DataSequenceNumber(a.seqA).
				Commit(t.Context())
		})
		require.ElementsMatch(t, []int64{2, 3, 4}, scanIDs(t, a.tbl))

		a.deleteWhere(t, iceberg.GreaterThanEqual(iceberg.Reference("id"), int64(3)))

		require.Equal(t, []int64{2}, scanIDs(t, a.tbl))
		require.Equal(t, a.seqA, currentManifestEntry(t, a.tbl, rewrittenPath).DataSequenceNumber())
		require.Equal(t, []string{eqDel.FilePath()}, liveDeleteFiles(t, a.tbl))
		props := a.tbl.CurrentSnapshot().Summary.Properties
		require.Equal(t, "1", props["total-delete-files"])
		require.Empty(t, props["removed-delete-files"])
	})

	t.Run("retry recomputes the dropped deletes against the new parent", func(t *testing.T) {
		a := newAgedDeleteTable(t)
		a.cat.beforeCommit = func() {
			peer, err := a.cat.LoadTable(t.Context(), a.tbl.Identifier())
			require.NoError(t, err)
			peerTx := peer.NewTransaction()
			require.NoError(t, peerTx.NewRewrite(nil).DeleteFile(a.posDel).DeleteFile(a.eqDel).Commit(t.Context()))
			_, err = peerTx.Commit(t.Context())
			require.NoError(t, err)
		}
		a.deleteWhere(t, idBelow3)

		require.Empty(t, liveDeleteFiles(t, a.tbl))
		props := a.tbl.CurrentSnapshot().Summary.Properties
		require.Equal(t, "0", props["total-delete-files"])
		require.Empty(t, props["removed-delete-files"])
		require.Equal(t, "1", props["total-data-files"])
	})
}
