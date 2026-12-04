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
	"cmp"
	"context"
	"fmt"
	"iter"
	"maps"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var upsertRouteSchema = iceberg.NewSchema(0,
	iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String},
)

func newUpsertRouteTable(t *testing.T, schema *iceberg.Schema, version int, props iceberg.Properties) *table.Table {
	t.Helper()
	location := filepath.ToSlash(t.TempDir())
	all := iceberg.Properties{
		table.PropertyFormatVersion:              strconv.Itoa(version),
		table.WriteDeleteModeKey:                 table.WriteModeMergeOnRead,
		table.WriteEqualityDeleteAutoPositionKey: "true",
		table.CommitMinRetryWaitMsKey:            "1",
	}
	maps.Copy(all, props)
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, location, all)
	require.NoError(t, err)
	metaLoc := location + "/metadata/v1.metadata.json"
	fsF := func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }

	return table.New(table.Identifier{"db", "upsert_route"}, meta, metaLoc, fsF,
		&concurrentTestCatalog{metadata: meta, location: metaLoc, fsF: fsF})
}

// upsertBatch deletes keys with CommitEqualityDeletes, unless keys is nil, and appends rows with data.
func upsertBatch(t *testing.T, tbl *table.Table, keys, rows []int64, data string) *table.Transaction {
	t.Helper()
	tx := tbl.NewTransaction()
	if keys != nil {
		js := make([]string, len(keys))
		for i, id := range keys {
			js[i] = fmt.Sprintf(`{"id": %d}`, id)
		}
		recs, release := makeEqDeleteRecords(t, idKeyArrowSchema(t), "["+strings.Join(js, ",")+"]")
		defer release()
		require.NoError(t, tx.CommitEqualityDeletes(t.Context(), []int{1}, recs, nil))
	}
	if len(rows) > 0 {
		js := make([]string, len(rows))
		for i, id := range rows {
			js[i] = fmt.Sprintf(`{"id": %d, "data": %q}`, id, data)
		}
		arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
		require.NoError(t, err)
		tblData, err := array.TableFromJSON(memory.DefaultAllocator, arrowSc, []string{"[" + strings.Join(js, ",") + "]"})
		require.NoError(t, err)
		defer tblData.Release()
		require.NoError(t, tx.Append(t.Context(), array.NewTableReader(tblData, -1), nil))
	}

	return tx
}

func commitUpsertBatch(t *testing.T, tbl *table.Table, keys, rows []int64, data string) *table.Table {
	t.Helper()
	tbl, err := upsertBatch(t, tbl, keys, rows, data).Commit(t.Context())
	require.NoError(t, err)

	return tbl
}

func commitKeyDeletes(t *testing.T, tbl *table.Table, fieldIDs []int, keys iter.Seq2[arrow.RecordBatch, error]) *table.Table {
	t.Helper()
	tx := tbl.NewTransaction()
	require.NoError(t, tx.CommitEqualityDeletes(t.Context(), fieldIDs, keys, nil))
	tbl, err := tx.Commit(t.Context())
	require.NoError(t, err)

	return tbl
}

func seedUpsertFiles(t *testing.T, tbl *table.Table, files, perFile int) *table.Table {
	t.Helper()
	for f := range files {
		ids := make([]int64, perFile)
		for i := range ids {
			ids[i] = int64(f*perFile + i + 1)
		}
		tbl = commitUpsertBatch(t, tbl, nil, ids, "seed")
	}

	return tbl
}

// upsertDeleteKind returns the summary key of the delete files added after snapshot index before, or "".
func upsertDeleteKind(tbl *table.Table, before int) string {
	for _, s := range tbl.Metadata().Snapshots()[before:] {
		for _, k := range []string{"added-dvs", "added-position-delete-files", "added-equality-delete-files"} {
			if s.Summary.Properties[k] != "" {
				return k
			}
		}
	}

	return ""
}

func upsertRowsByID(t *testing.T, tbl *table.Table) map[int64]string {
	t.Helper()
	_, itr, err := tbl.Scan(table.WithSelectedFields("id", "data")).ToArrowRecords(t.Context())
	require.NoError(t, err)
	out := map[int64]string{}
	for rec, err := range itr {
		require.NoError(t, err)
		for i := range int(rec.NumRows()) {
			id := rec.Column(0).(*array.Int64).Value(i)
			require.NotContains(t, out, id)
			out[id] = rec.Column(1).ValueStr(i)
		}
		rec.Release()
	}

	return out
}

func TestUpsertDeleteRoute(t *testing.T) {
	t.Run("same rows with the property off and on", func(t *testing.T) {
		batches := [][]int64{{2, 3, 11}, {3, 12}, {100}, {5, 11, 12}}
		for _, version := range []int{2, 3} {
			t.Run("v"+strconv.Itoa(version), func(t *testing.T) {
				want := map[int64]string{}
				for id := int64(1); id <= 10; id++ {
					want[id] = "seed"
				}
				for i, ids := range batches {
					for _, id := range ids {
						want[id] = "b" + strconv.Itoa(i)
					}
				}
				for _, auto := range []string{"false", "true"} {
					tbl := newUpsertRouteTable(t, upsertRouteSchema, version, iceberg.Properties{table.WriteEqualityDeleteAutoPositionKey: auto})
					tbl = seedUpsertFiles(t, tbl, 1, 10)
					for i, ids := range batches {
						tbl = commitUpsertBatch(t, tbl, ids, ids, "b"+strconv.Itoa(i))
					}
					assert.Equal(t, want, upsertRowsByID(t, tbl), "auto=%s", auto)
				}
			})
		}
	})

	t.Run("chooses the delete kind", func(t *testing.T) {
		intKey := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
			iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String},
		)
		many := make([]int64, 33)
		for i := range many {
			many[i] = int64(i + 1)
		}
		for _, tc := range []struct {
			name           string
			schema         *iceberg.Schema
			version        int
			props          iceberg.Properties
			files, perFile int
			evolve         func(tx *table.Transaction) error
			keys           []int64
			want           string
		}{
			{name: "equality when no file holds a key", version: 2, files: 1, perFile: 10, keys: []int64{100}, want: "added-equality-delete-files"},
			{name: "position deletes on v2", version: 2, files: 1, perFile: 10, keys: []int64{2}, want: "added-position-delete-files"},
			{name: "deletion vectors on v3", version: 3, files: 1, perFile: 10, keys: []int64{2}, want: "added-dvs"},
			{name: "equality past 32 files", version: 3, files: 33, perFile: 1, keys: many, want: "added-equality-delete-files"},
			{
				name: "equality on copy-on-write", version: 2, files: 1, perFile: 10, keys: []int64{2}, want: "added-equality-delete-files",
				props: iceberg.Properties{table.WriteDeleteModeKey: table.WriteModeCopyOnWrite},
			},
			{
				name: "equality on snapshot isolation", version: 2, files: 1, perFile: 10, keys: []int64{2}, want: "added-equality-delete-files",
				props: iceberg.Properties{table.WriteDeleteIsolationLevelKey: string(table.IsolationSnapshot)},
			},
			{
				name: "equality on a partitioned spec", version: 2, files: 1, perFile: 10, keys: []int64{2}, want: "added-equality-delete-files",
				evolve: func(tx *table.Transaction) error { return tx.UpdateSpec(true).AddIdentity("id").Commit() },
			},
			{name: "equality on an empty table", version: 2, keys: []int64{2}, want: "added-equality-delete-files"},
			{
				name: "promoted key matches files written before", schema: intKey, version: 2, files: 1, perFile: 10, keys: []int64{2, 7},
				want: "added-position-delete-files", evolve: func(tx *table.Transaction) error {
					return tx.UpdateSchema(true, false).UpdateColumn([]string{"id"}, table.ColumnUpdate{
						FieldType: iceberg.Optional[iceberg.Type]{Valid: true, Val: iceberg.PrimitiveTypes.Int64},
					}).Commit()
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				tbl := newUpsertRouteTable(t, cmp.Or(tc.schema, upsertRouteSchema), tc.version, tc.props)
				tbl = seedUpsertFiles(t, tbl, tc.files, tc.perFile)
				if tc.evolve != nil {
					tx := tbl.NewTransaction()
					require.NoError(t, tc.evolve(tx))
					var err error
					tbl, err = tx.Commit(t.Context())
					require.NoError(t, err)
				}
				before := len(tbl.Metadata().Snapshots())
				tbl = commitUpsertBatch(t, tbl, tc.keys, tc.keys, "new")
				assert.Equal(t, tc.want, upsertDeleteKind(tbl, before))
				if tc.want == "added-equality-delete-files" {
					return // today's path; a partitioned equality delete misses the unpartitioned seed file
				}
				rows := upsertRowsByID(t, tbl)
				for _, id := range tc.keys {
					assert.Equal(t, "new", rows[id])
				}
			})
		}
	})

	t.Run("null key writes equality deletes", func(t *testing.T) {
		tbl := seedUpsertFiles(t, newUpsertRouteTable(t, upsertRouteSchema, 2, nil), 1, 10)
		keySc, err := table.SchemaToArrowSchema(iceberg.NewSchema(0,
			iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String}), nil, true, false)
		require.NoError(t, err)
		keys, release := makeEqDeleteRecords(t, keySc, `[{"data": "seed"}, {"data": null}]`)
		defer release()
		tbl = commitKeyDeletes(t, tbl, []int{2}, keys)
		assert.Equal(t, "added-equality-delete-files", upsertDeleteKind(tbl, 1))
		assert.Empty(t, upsertRowsByID(t, tbl))
	})

	t.Run("non-allowlisted key type writes equality deletes", func(t *testing.T) {
		schema := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.MustDecimalTypeOf(10, 0), Required: true},
			iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String},
		)
		tbl := seedUpsertFiles(t, newUpsertRouteTable(t, schema, 2, nil), 1, 10)
		keySc, err := table.SchemaToArrowSchema(iceberg.NewSchema(0, schema.Field(0)), nil, true, false)
		require.NoError(t, err)
		keys, release := makeEqDeleteRecords(t, keySc, `[{"id": 2}]`)
		defer release()
		tbl = commitKeyDeletes(t, tbl, []int{1}, keys)
		assert.Equal(t, "added-equality-delete-files", upsertDeleteKind(tbl, 1))
	})

	t.Run("no file holds a key", func(t *testing.T) {
		deleteKeys := func(t *testing.T, tx *table.Transaction, keys []int64) {
			js := make([]string, len(keys))
			for i, id := range keys {
				js[i] = fmt.Sprintf(`{"id": %d}`, id)
			}
			recs, release := makeEqDeleteRecords(t, idKeyArrowSchema(t), "["+strings.Join(js, ",")+"]")
			defer release()
			require.NoError(t, tx.CommitEqualityDeletes(t.Context(), []int{1}, recs, nil))
		}
		tenIDs := []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
		for _, tc := range []struct {
			name       string
			seed       []int64
			keys       []int64
			staged     []int64
			peer       []int64
			wantKind   string
			wantKindV3 string
			wantIDs    []int64
		}{
			{name: "delete-only tx fails on a concurrent append of the key", seed: tenIDs, keys: []int64{100}, peer: []int64{100}},
			{name: "staged append keeps the delete empty", seed: tenIDs, keys: []int64{100}, staged: []int64{50}, wantIDs: append(slices.Clone(tenIDs), 50)},
			{name: "staged append fails on a concurrent append of the key", seed: tenIDs, keys: []int64{100}, staged: []int64{50}, peer: []int64{100}},
			{name: "bounds cover the key, delete-only tx fails on a concurrent append", seed: []int64{1, 3}, keys: []int64{2}, peer: []int64{2}},
			{name: "bounds cover the key, delete-only tx writes equality deletes", seed: []int64{1, 3}, keys: []int64{2}, wantKind: "added-equality-delete-files", wantIDs: []int64{1, 3}},
			{name: "bounds cover the key, staged append keeps the delete empty", seed: []int64{1, 3}, keys: []int64{2}, staged: []int64{50}, wantIDs: []int64{1, 3, 50}},
			{name: "bounds cover the key, staged append fails on a concurrent append of the key", seed: []int64{1, 3}, keys: []int64{2}, staged: []int64{50}, peer: []int64{2}},
			{name: "bounds cover the key, staged append commits past an unrelated append", seed: []int64{1, 3}, keys: []int64{2}, staged: []int64{50}, peer: []int64{60}, wantIDs: []int64{1, 3, 50, 60}},
			{name: "present and absent keys fail on a concurrent append of the absent key", seed: []int64{1, 3}, keys: []int64{1, 2}, peer: []int64{2}},
			{
				name: "present and absent keys delete only the present row", seed: []int64{1, 3}, keys: []int64{1, 2},
				wantKind: "added-position-delete-files", wantKindV3: "added-dvs", wantIDs: []int64{3},
			},
		} {
			for _, version := range []int{2, 3} {
				t.Run(tc.name+"/v"+strconv.Itoa(version), func(t *testing.T) {
					tbl := commitUpsertBatch(t, newUpsertRouteTable(t, upsertRouteSchema, version, nil), nil, tc.seed, "seed")
					leader := upsertBatch(t, tbl, nil, tc.staged, "new")
					deleteKeys(t, leader, tc.keys)
					if tc.peer != nil {
						commitUpsertBatch(t, tbl, nil, tc.peer, "peer")
					}

					tbl, err := leader.Commit(t.Context())
					if tc.peer != nil && tc.wantIDs == nil {
						require.ErrorIs(t, err, table.ErrConflictingDataFiles)

						return
					}
					require.NoError(t, err)
					wantKind := tc.wantKind
					if version == 3 {
						wantKind = cmp.Or(tc.wantKindV3, wantKind)
					}
					assert.Equal(t, wantKind, upsertDeleteKind(tbl, 1))
					assert.Equal(t, tc.wantIDs, slices.Sorted(maps.Keys(upsertRowsByID(t, tbl))))
				})
			}
		}

		// Truncated string bounds cover a key that no row holds.
		schema := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.String, Required: true},
			iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String},
		)
		prefix := strings.Repeat("k", 40)
		appendIDs := func(t *testing.T, tbl *table.Table, ids ...string) *table.Table {
			js := make([]string, len(ids))
			for i, id := range ids {
				js[i] = fmt.Sprintf(`{"id": %q, "data": "x"}`, prefix+id)
			}
			arrowSc, err := table.SchemaToArrowSchema(schema, nil, false, false)
			require.NoError(t, err)
			tblData, err := array.TableFromJSON(memory.DefaultAllocator, arrowSc, []string{"[" + strings.Join(js, ",") + "]"})
			require.NoError(t, err)
			defer tblData.Release()
			tx := tbl.NewTransaction()
			require.NoError(t, tx.Append(t.Context(), array.NewTableReader(tblData, -1), nil))
			tbl, err = tx.Commit(t.Context())
			require.NoError(t, err)

			return tbl
		}
		for _, version := range []int{2, 3} {
			for _, large := range []bool{false, true} {
				t.Run(fmt.Sprintf("long string key inside truncated bounds/v%d/large=%v", version, large), func(t *testing.T) {
					tbl := appendIDs(t, newUpsertRouteTable(t, schema, version, nil), "a", "c")
					keySc, err := table.SchemaToArrowSchema(iceberg.NewSchema(0, schema.Field(0)), nil, true, large)
					require.NoError(t, err)
					keys, release := makeEqDeleteRecords(t, keySc, fmt.Sprintf(`[{"id": %q}]`, prefix+"z"))
					defer release()
					leader := tbl.NewTransaction()
					require.NoError(t, leader.CommitEqualityDeletes(t.Context(), []int{1}, keys, nil))
					appendIDs(t, tbl, "z")

					_, err = leader.Commit(t.Context())
					require.ErrorIs(t, err, table.ErrConflictingDataFiles)
				})
			}
		}
	})

	t.Run("renamed key column", func(t *testing.T) {
		tbl := seedUpsertFiles(t, newUpsertRouteTable(t, upsertRouteSchema, 2, nil), 1, 10)
		tx := tbl.NewTransaction()
		require.NoError(t, tx.UpdateSchema(true, false).RenameColumn([]string{"id"}, "pk").Commit())
		tbl, err := tx.Commit(t.Context())
		require.NoError(t, err)
		keySc, err := table.SchemaToArrowSchema(iceberg.NewSchema(0, tbl.Schema().Field(0)), nil, true, false)
		require.NoError(t, err)
		keys, release := makeEqDeleteRecords(t, keySc, `[{"pk": 2}]`)
		defer release()
		tbl = commitKeyDeletes(t, tbl, []int{1}, keys)
		assert.Equal(t, "added-position-delete-files", upsertDeleteKind(tbl, 1))
		_, itr, err := tbl.Scan(table.WithSelectedFields("pk")).ToArrowRecords(t.Context())
		require.NoError(t, err)
		var n int64
		for rec, err := range itr {
			require.NoError(t, err)
			n += rec.NumRows()
			rec.Release()
		}
		assert.Equal(t, int64(9), n)
	})

	t.Run("composite key deletes only exact key rows", func(t *testing.T) {
		tbl := seedUpsertFiles(t, newUpsertRouteTable(t, upsertRouteSchema, 2, nil), 1, 10)
		keySc, err := table.SchemaToArrowSchema(upsertRouteSchema, nil, true, false)
		require.NoError(t, err)
		// The IN filters also match {3, seed}; the matcher must keep it.
		keys, release := makeEqDeleteRecords(t, keySc, `[{"id": 2, "data": "seed"}, {"id": 3, "data": "other"}]`)
		defer release()
		tbl = commitKeyDeletes(t, tbl, []int{1, 2}, keys)
		assert.Equal(t, "added-position-delete-files", upsertDeleteKind(tbl, 1))
		rows := upsertRowsByID(t, tbl)
		assert.Len(t, rows, 9)
		assert.NotContains(t, rows, int64(2))
	})

	// Equality deletes on an unpartitioned table conflict with any concurrent append.
	t.Run("serializable conflict only on a file that may hold a key", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			key      int64
			peerID   int64
			conflict bool
		}{
			{name: "peer file holds a key", key: 2, peerID: 2, conflict: true},
			{name: "peer file holds a key no file held", key: 100, peerID: 100, conflict: true},
			{name: "peer file holds no key", key: 2, peerID: 50},
		} {
			t.Run(tc.name, func(t *testing.T) {
				tbl := seedUpsertFiles(t, newUpsertRouteTable(t, upsertRouteSchema, 2, nil), 1, 10)
				leader := upsertBatch(t, tbl, []int64{tc.key}, []int64{tc.key}, "new")
				commitUpsertBatch(t, tbl, nil, []int64{tc.peerID}, "peer")

				tbl, err := leader.Commit(t.Context())
				if tc.conflict {
					require.ErrorIs(t, err, table.ErrConflictingDataFiles)

					return
				}
				require.NoError(t, err)
				assert.Equal(t, "added-position-delete-files", upsertDeleteKind(tbl, 1))
				assert.Len(t, upsertRowsByID(t, tbl), 11)
			})
		}
	})
}
