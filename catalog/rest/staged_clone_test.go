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

package rest_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/catalog"
	"github.com/artie-labs/iceberg-go/catalog/rest"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type localMemCat struct {
	fs   iceio.WriteFileIO
	meta table.Metadata
	loc  string
}

func (c *localMemCat) LoadTable(_ context.Context, ident table.Identifier) (*table.Table, error) {
	return table.New(ident, c.meta, c.loc, func(context.Context) (iceio.IO, error) { return c.fs, nil }, c), nil
}

func (c *localMemCat) CommitTable(_ context.Context, _ table.Identifier, reqs []table.Requirement, updates []table.Update) (table.Metadata, string, error) {
	for _, r := range reqs {
		if err := r.Validate(c.meta); err != nil {
			return nil, "", err
		}
	}
	next, err := table.UpdateTableMetadata(c.meta, updates, c.loc)
	if err != nil {
		return nil, "", err
	}
	c.meta = next
	c.loc = next.Location() + "/metadata/" + uuid.NewString() + ".metadata.json"

	return c.meta, c.loc, nil
}

// TestStageCreateAndCloneSnapshot_EndToEndREST verifies the full stacked flow
// of Plan PR 8 + Plan PR 9: StageCreateTable with WithSourceMetadata (resisting
// phase-1 server renumbering), followed by Transaction.CloneSnapshot, followed
// by an atomic CommitTable with AssertCreate carrying both the preserved table
// definition and the zero-copy cloned snapshot.
func TestStageCreateAndCloneSnapshot_EndToEndREST(t *testing.T) {
	baseDir := t.TempDir()
	srcLoc := "file://" + baseDir + "/src"
	dstLoc := "file://" + baseDir + "/dst"

	localFS, err := iceio.LoadFS(t.Context(), nil, srcLoc)
	require.NoError(t, err)
	wfs := localFS.(iceio.WriteFileIO)

	sc := iceberg.NewSchemaWithIdentifiers(0, []int{1},
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "drop_col", Type: iceberg.PrimitiveTypes.String, Required: false},
		iceberg.NestedField{ID: 3, Name: "val", Type: iceberg.PrimitiveTypes.String, Required: false},
	)
	srcMeta, err := table.NewMetadata(sc, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, srcLoc, iceberg.Properties{
		table.PropertyFormatVersion: "2",
		table.WriteDeleteModeKey:    table.WriteModeMergeOnRead,
	})
	require.NoError(t, err)
	memCat := &localMemCat{fs: wfs, meta: srcMeta, loc: srcLoc + "/metadata/00000.metadata.json"}
	src, err := memCat.LoadTable(t.Context(), table.Identifier{"db", "src"})
	require.NoError(t, err)

	// Evolve schema (drop field 2 -> gap in field IDs!) and write data + delete.
	evolveTxn := src.NewTransaction()
	require.NoError(t, evolveTxn.UpdateSchema(true, false).DeleteColumn([]string{"drop_col"}).Commit())
	src, err = evolveTxn.Commit(t.Context())
	require.NoError(t, err)

	arrowSchema, err := table.SchemaToArrowSchema(src.Schema(), nil, true, false)
	require.NoError(t, err)
	rec, _, err := array.RecordFromJSON(memory.DefaultAllocator, arrowSchema, strings.NewReader(`[
		{"id": 1, "val": "one"},
		{"id": 2, "val": "two"},
		{"id": 3, "val": "three"}
	]`))
	require.NoError(t, err)
	defer rec.Release()
	at := array.NewTableFromRecords(arrowSchema, []arrow.RecordBatch{rec})
	defer at.Release()
	src, err = src.AppendTable(t.Context(), at, 1024, nil)
	require.NoError(t, err)
	src, err = src.Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil)
	require.NoError(t, err)

	serverUUID := uuid.New()
	var committedMeta table.Metadata
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/config":
			_, _ = w.Write([]byte(`{"overrides":{}}`))
		case "/v1/namespaces/db/tables":
			// Phase 1 server intentionally renumbers schema field IDs.
			renumbered, err := table.NewMetadataWithUUID(src.Schema(), iceberg.UnpartitionedSpec, table.UnsortedSortOrder, dstLoc, iceberg.Properties{
				table.PropertyFormatVersion: "2",
			}, serverUUID)
			require.NoError(t, err)
			raw, err := json.Marshal(renumbered)
			require.NoError(t, err)
			_, _ = w.Write([]byte(`{"metadata":` + string(raw) + `}`))
		case "/v1/namespaces/db/tables/dst":
			var req struct {
				Requirements []map[string]any `json:"requirements"`
				Updates      table.Updates    `json:"updates"`
			}
			require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
			assert.Equal(t, []map[string]any{{"type": "assert-create"}}, req.Requirements)

			bldr, err := table.NewMetadataBuilder(1)
			require.NoError(t, err)
			for _, u := range req.Updates {
				require.NoError(t, u.Apply(bldr))
			}
			committedMeta, err = bldr.Build()
			require.NoError(t, err)
			raw, err := json.Marshal(committedMeta)
			require.NoError(t, err)
			_, _ = w.Write([]byte(`{"metadata-location":"` + dstLoc + `/metadata/00000.metadata.json","metadata":` + string(raw) + `}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client, err := rest.NewCatalog(t.Context(), "test", server.URL)
	require.NoError(t, err)

	staged, stageCommit, err := client.StageCreateTable(
		t.Context(),
		table.Identifier{"db", "dst"},
		nil,
		catalog.WithSourceMetadata(src.Metadata()),
		catalog.WithLocation(dstLoc),
	)
	require.NoError(t, err)

	txn := staged.NewTransaction()
	res, err := txn.CloneSnapshot(t.Context(), src)
	require.NoError(t, err)
	assert.Equal(t, int64(1), res.DataFileCount)
	assert.Equal(t, int64(1), res.PositionDeleteCount)

	txnCommit, err := txn.TableCommit()
	require.NoError(t, err)
	fullCommit := stageCommit.AppendUpdates(txnCommit.Updates...)

	finalMeta, finalLoc, err := client.CommitTable(t.Context(), fullCommit.Identifier, fullCommit.Requirements, fullCommit.Updates)
	require.NoError(t, err)
	assert.Equal(t, serverUUID, finalMeta.TableUUID())
	assert.True(t, src.Schema().Equals(finalMeta.CurrentSchema()), "field ID 3 must survive REST commit without renumbering")
	assert.Equal(t, res.ClonedSequenceNumber, finalMeta.LastSequenceNumber())

	clonedTbl := table.New(table.Identifier{"db", "dst"}, finalMeta, finalLoc, func(context.Context) (iceio.IO, error) {
		return wfs, nil
	}, client)

	arrowRes, err := clonedTbl.Scan().ToArrowTable(t.Context())
	require.NoError(t, err)
	defer arrowRes.Release()
	rdr := array.NewTableReader(arrowRes, 1024)
	defer rdr.Release()
	var got []string
	for rdr.Next() {
		batch := rdr.RecordBatch()
		for row := range int(batch.NumRows()) {
			got = append(got, batch.Column(0).ValueStr(row)+"|"+batch.Column(1).ValueStr(row))
		}
	}
	require.NoError(t, rdr.Err())
	slices.Sort(got)
	assert.Equal(t, []string{"1|one", "3|three"}, got)
}
