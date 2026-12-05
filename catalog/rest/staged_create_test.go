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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/catalog"
	"github.com/artie-labs/iceberg-go/catalog/rest"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStageCreateTableDefersPublication(t *testing.T) {
	location := "file://" + t.TempDir()
	metadata := strings.ReplaceAll(tableMetadataV1JSON(""), "s3://warehouse/db/tbl", location)
	var creates, commits int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/config":
			_, _ = w.Write([]byte(`{"overrides":{}}`))
		case "/v1/namespaces/db/tables":
			creates++
			var request map[string]any
			require.NoError(t, json.NewDecoder(r.Body).Decode(&request))
			assert.Equal(t, true, request["stage-create"])
			assert.Equal(t, "tbl", request["name"])
			// Staged tables need not have a metadata file yet.
			_, _ = w.Write([]byte(`{"metadata":` + metadata + `}`))
		case "/v1/namespaces/db/tables/tbl":
			commits++
			var request struct {
				Requirements []map[string]any `json:"requirements"`
				Updates      []map[string]any `json:"updates"`
			}
			require.NoError(t, json.NewDecoder(r.Body).Decode(&request))
			assert.Equal(t, []map[string]any{{"type": "assert-create"}}, request.Requirements)
			actions := make(map[string]int)
			for _, update := range request.Updates {
				action, ok := update["action"].(string)
				require.True(t, ok)
				actions[action]++
			}
			for _, action := range []string{"assign-uuid", "upgrade-format-version", "add-schema", "set-current-schema", "add-spec", "set-default-spec", "add-sort-order", "set-default-sort-order", "set-location"} {
				assert.Equal(t, 1, actions[action], action)
			}
			_, _ = w.Write([]byte(`{"metadata-location":"` + location + `/metadata.json","metadata":` + metadata + `}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	client, err := rest.NewCatalog(t.Context(), "test", server.URL)
	require.NoError(t, err)
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64})
	{
		staged, commit, err := client.StageCreateTable(t.Context(), table.Identifier{"db", "tbl"}, schema)
		require.NoError(t, err)
		assert.Equal(t, 1, creates)
		assert.Zero(t, commits)
		assert.Equal(t, location, staged.Location())
		assert.Empty(t, staged.MetadataLocation())
		_, err = staged.FS(t.Context())
		require.NoError(t, err)
		assert.Equal(t, []table.Requirement{table.AssertCreate()}, commit.Requirements)
		_, _, err = client.CommitTable(t.Context(), commit.Identifier, commit.Requirements, commit.Updates)
		require.NoError(t, err)
		assert.Equal(t, 1, commits)
	}
	{
		// Additional updates are visible locally but are not committed by staging.
		staged, commit, err := client.StageCreateTable(t.Context(), table.Identifier{"db", "tbl"}, schema,
			catalog.WithStagedUpdates(
				table.NewSetCurrentSchemaUpdate(-1),
				table.NewSetDefaultSpecUpdate(-1),
				table.NewSetDefaultSortOrderUpdate(-1),
				table.NewSetPropertiesUpdate(iceberg.Properties{"source": "router"})))
		require.NoError(t, err)
		assert.Equal(t, "router", staged.Properties()["source"])
		assert.Equal(t, 2, creates)
		assert.Equal(t, 1, commits)
		assert.Equal(t, table.NewSetPropertiesUpdate(iceberg.Properties{"source": "router"}), commit.Updates[len(commit.Updates)-1])
	}
	{
		// Applying an add-sort-order locally must not rewrite its commit payload ID.
		order, err := table.NewSortOrder(99, []table.SortField{{SourceIDs: []int{1}, Transform: iceberg.IdentityTransform{}, Direction: table.SortDESC, NullOrder: table.NullsLast}})
		require.NoError(t, err)
		update := table.NewAddSortOrderUpdate(&order)
		before, err := json.Marshal(update)
		require.NoError(t, err)
		staged, commit, err := client.StageCreateTable(t.Context(), table.Identifier{"db", "tbl"}, schema,
			catalog.WithStagedUpdates(update, table.NewSetDefaultSortOrderUpdate(-1)))
		require.NoError(t, err)
		after, err := json.Marshal(commit.Updates[len(commit.Updates)-2])
		require.NoError(t, err)
		assert.JSONEq(t, string(before), string(after))
		assert.NotEqual(t, 99, staged.SortOrder().OrderID())
	}
}

func TestStagedTableDirectoryCredentials(t *testing.T) {
	const location = "stagecreds://warehouse/db/tbl"
	recorder := &ioPropsRecorder{}
	recorder.register(t, "stagecreds")
	response := func(w http.ResponseWriter, _ *http.Request) {
		body := storageCredentialsBody(location+"/", map[string]string{"s3.session-token": "staged-token"})
		body["metadata"] = json.RawMessage(strings.ReplaceAll(tableMetadataV1JSON(""), "s3://warehouse/db/tbl", location))
		assert.NoError(t, json.NewEncoder(w).Encode(body))
	}
	client := newCredsTestCatalog(t, credsCatalogOpts{
		creds: func(w http.ResponseWriter, _ *http.Request) {
			assert.NoError(t, json.NewEncoder(w).Encode(storageCredentialsBody(location+"/", map[string]string{"s3.session-token": "refreshed-token"})))
		},
		routes: map[string]http.HandlerFunc{
			"/v1/namespaces/db/tables":     response,
			"/v1/namespaces/db/tables/tbl": response,
			"/v1/namespaces/db/register":   response,
		},
	})
	identifier := table.Identifier{"db", "tbl"}
	staged, _, err := client.StageCreateTable(t.Context(), identifier,
		iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64}))
	require.NoError(t, err)
	for _, load := range []func() (*table.Table, error){
		func() (*table.Table, error) { return staged, nil },
		func() (*table.Table, error) { return client.LoadTable(t.Context(), identifier) },
		func() (*table.Table, error) { return client.RegisterTable(t.Context(), identifier, "metadata.json") },
	} {
		tbl, err := load()
		require.NoError(t, err)
		_, err = tbl.FS(t.Context())
		require.NoError(t, err)
		assert.Equal(t, "staged-token", recorder.lastLoad(t)["s3.session-token"])
	}
	refreshed, err := client.RefreshTableCredentials(t.Context(), staged)
	require.NoError(t, err)
	_, err = refreshed.FS(t.Context())
	require.NoError(t, err)
	assert.Equal(t, "refreshed-token", recorder.lastLoad(t)["s3.session-token"])
}
