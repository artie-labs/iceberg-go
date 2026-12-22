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
	"testing"

	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/catalog"
	"github.com/artie-labs/iceberg-go/catalog/rest"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func buildSourceTableForRESTTest(t *testing.T, formatVersion int, srcLoc string) table.Metadata {
	t.Helper()

	histSchema := iceberg.NewSchemaWithIdentifiers(0, []int{1},
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 3, Name: "old_region", Type: iceberg.PrimitiveTypes.String, Required: false},
		iceberg.NestedField{ID: 5, Name: "event_ts", Type: iceberg.PrimitiveTypes.TimestampTz, Required: false},
	)
	var statusInit, statusWrite any
	if formatVersion >= 3 {
		statusInit = "new"
		statusWrite = "open"
	}
	curSchema := iceberg.NewSchemaWithIdentifiers(2, []int{1, 12},
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 5, Name: "event_ts", Type: iceberg.PrimitiveTypes.TimestampTz, Required: false},
		iceberg.NestedField{
			ID:             8,
			Name:           "status",
			Type:           iceberg.PrimitiveTypes.String,
			Required:       false,
			InitialDefault: statusInit,
			WriteDefault:   statusWrite,
		},
		iceberg.NestedField{
			ID:       10,
			Name:     "profile",
			Required: true,
			Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 12, Name: "org_id", Type: iceberg.PrimitiveTypes.String, Required: true},
				iceberg.NestedField{ID: 14, Name: "tags", Type: iceberg.NewListType(15, iceberg.PrimitiveTypes.String, false)},
				iceberg.NestedField{ID: 18, Name: "kv", Type: iceberg.NewMapType(19, iceberg.PrimitiveTypes.String, 20, iceberg.PrimitiveTypes.Int64, false)},
			),
		},
	)

	bldr, err := table.NewMetadataBuilder(formatVersion)
	require.NoError(t, err)
	require.NoError(t, bldr.SetUUID(uuid.New()))
	require.NoError(t, bldr.SetLoc(srcLoc))

	require.NoError(t, bldr.AddSchema(histSchema))
	require.NoError(t, bldr.SetCurrentSchemaID(histSchema.ID))

	f1000 := 1000
	spec0, err := iceberg.NewPartitionSpecOpts(
		iceberg.WithSpecID(0),
		iceberg.AddPartitionFieldBySourceID(3, "old_region", iceberg.IdentityTransform{}, histSchema, &f1000),
	)
	require.NoError(t, err)
	require.NoError(t, bldr.AddPartitionSpecPreservingID(&spec0))

	require.NoError(t, bldr.AddSchemaWithLastColumnID(curSchema, 29))
	require.NoError(t, bldr.SetCurrentSchemaID(curSchema.ID))

	f1002 := 1002
	spec1, err := iceberg.NewPartitionSpecOpts(
		iceberg.WithSpecID(1),
		iceberg.AddPartitionFieldBySourceID(5, "event_day", iceberg.DayTransform{}, curSchema, &f1002),
	)
	require.NoError(t, err)
	require.NoError(t, bldr.AddPartitionSpecPreservingID(&spec1))
	require.NoError(t, bldr.SetDefaultSpecID(spec1.ID()))
	require.NoError(t, bldr.SetLastPartitionID(1006))

	order0 := table.UnsortedSortOrder
	order1, err := table.NewSortOrder(1, []table.SortField{
		{SourceIDs: []int{1}, Transform: iceberg.IdentityTransform{}, Direction: table.SortASC, NullOrder: table.NullsFirst},
	})
	require.NoError(t, err)
	order2, err := table.NewSortOrder(2, []table.SortField{
		{SourceIDs: []int{1}, Transform: iceberg.IdentityTransform{}, Direction: table.SortDESC, NullOrder: table.NullsLast},
	})
	require.NoError(t, err)
	require.NoError(t, bldr.AddSortOrderPreservingID(&order0))
	require.NoError(t, bldr.AddSortOrderPreservingID(&order1))
	require.NoError(t, bldr.AddSortOrderPreservingID(&order2))
	require.NoError(t, bldr.SetDefaultSortOrderID(2))

	if formatVersion >= 2 {
		require.NoError(t, bldr.SetLastSequenceNumber(25))
	}
	if formatVersion >= 3 {
		require.NoError(t, bldr.SetNextRowID(1200))
	}

	require.NoError(t, bldr.SetProperties(iceberg.Properties{
		table.DefaultNameMappingKey: `[{"field-id":1,"names":["id"]}]`,
		table.ParquetCompressionKey: "zstd",
		"custom.prop":               "preserved",
		table.WriteDataPathKey:      srcLoc + "/custom-data",
		table.WriteMetadataPathKey:  srcLoc + "/custom-meta",
		"s3.secret-access-key":      "do-not-copy",
		"owner":                     "source-owner",
		"maintenance.lock":          "source-lock",
	}))

	meta, err := bldr.Build()
	require.NoError(t, err)

	return meta
}

// TestStageCreateTable_WithSourceMetadata_PreservesIDsAcrossServerRenumbering
// verifies that even when a REST catalog server renumbers schema field IDs,
// partition spec IDs/field IDs, and sort order IDs in its phase-1 stage-create
// response, StageCreateTable with WithSourceMetadata preserves every nested
// field ID, identifier field ID, column default, evolved partition spec,
// sort order, high-water mark, format version, and compatible table property.
func TestStageCreateTable_WithSourceMetadata_PreservesIDsAcrossServerRenumbering(t *testing.T) {
	srcLoc := "file://" + t.TempDir() + "/src"
	dstLoc := "file://" + t.TempDir() + "/dst"
	sourceMeta := buildSourceTableForRESTTest(t, 2, srcLoc)
	serverUUID := uuid.New()

	var (
		phase1Req map[string]any
		commitReq struct {
			Requirements []map[string]any `json:"requirements"`
			Updates      []map[string]any `json:"updates"`
		}
		commitCount int
	)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/config":
			_, _ = w.Write([]byte(`{"overrides":{}}`))
		case "/v1/namespaces/db/tables":
			require.NoError(t, json.NewDecoder(r.Body).Decode(&phase1Req))
			assert.Equal(t, true, phase1Req["stage-create"])

			// Simulate a standard Java/Polaris REST server that renumbers
			// field IDs via table.NewMetadata in the phase-1 response.
			renumberedMeta, err := table.NewMetadataWithUUID(
				sourceMeta.CurrentSchema(),
				new(sourceMeta.PartitionSpec()),
				sourceMeta.SortOrder(),
				dstLoc,
				iceberg.Properties{
					table.PropertyFormatVersion: "2",
					"read.split.target-size":    "67108864",
				},
				serverUUID,
			)
			require.NoError(t, err)
			rawMeta, err := json.Marshal(renumberedMeta)
			require.NoError(t, err)
			_, _ = w.Write([]byte(`{"metadata":` + string(rawMeta) + `}`))

		case "/v1/namespaces/db/tables/dst":
			commitCount++
			require.NoError(t, json.NewDecoder(r.Body).Decode(&commitReq))

			// Replay the received commit updates from empty metadata to confirm
			// the wire payload builds a valid, unrenumbered table.
			rawUpdates, err := json.Marshal(commitReq.Updates)
			require.NoError(t, err)
			var decodedUpdates table.Updates
			require.NoError(t, json.Unmarshal(rawUpdates, &decodedUpdates))

			bldr, err := table.NewMetadataBuilder(1)
			require.NoError(t, err)
			for _, u := range decodedUpdates {
				require.NoError(t, u.Apply(bldr))
			}
			committedMeta, err := bldr.Build()
			require.NoError(t, err)

			rawCommitted, err := json.Marshal(committedMeta)
			require.NoError(t, err)
			_, _ = w.Write([]byte(`{"metadata-location":"` + dstLoc + `/metadata/00000.metadata.json","metadata":` + string(rawCommitted) + `}`))

		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client, err := rest.NewCatalog(t.Context(), "test", server.URL)
	require.NoError(t, err)

	staged, commit, err := client.StageCreateTable(
		t.Context(),
		table.Identifier{"db", "dst"},
		nil, // defaults to sourceMeta.CurrentSchema()
		catalog.WithSourceMetadata(sourceMeta),
		catalog.WithLocation(dstLoc),
		catalog.WithProperties(iceberg.Properties{"extra.dst": "yes"}),
	)
	require.NoError(t, err)
	assert.Zero(t, commitCount, "StageCreateTable must not commit yet")

	// Phase-1 request must never leak excluded source properties.
	phase1Props, ok := phase1Req["properties"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "2", phase1Props[table.PropertyFormatVersion])
	assert.Equal(t, `[{"field-id":1,"names":["id"]}]`, phase1Props[table.DefaultNameMappingKey])
	assert.Equal(t, "zstd", phase1Props[table.ParquetCompressionKey])
	assert.Equal(t, "preserved", phase1Props["custom.prop"])
	assert.Equal(t, "yes", phase1Props["extra.dst"])
	assert.NotContains(t, phase1Props, table.WriteDataPathKey)
	assert.NotContains(t, phase1Props, table.WriteMetadataPathKey)
	assert.NotContains(t, phase1Props, "s3.secret-access-key")
	assert.NotContains(t, phase1Props, "owner")
	assert.NotContains(t, phase1Props, "maintenance.lock")

	// Verify locally returned staged Table preserved everything with ZERO renumbering.
	stagedMeta := staged.Metadata()
	assert.Equal(t, serverUUID, stagedMeta.TableUUID())
	assert.NotEqual(t, sourceMeta.TableUUID(), stagedMeta.TableUUID())
	assert.Equal(t, dstLoc, stagedMeta.Location())
	assert.Equal(t, 2, stagedMeta.FormatVersion())

	assert.Equal(t, sourceMeta.CurrentSchema().ID, stagedMeta.CurrentSchema().ID)
	assert.True(t, sourceMeta.CurrentSchema().Equals(stagedMeta.CurrentSchema()), "nested field IDs and defaults must not be renumbered")
	assert.Equal(t, []int{1, 12}, stagedMeta.CurrentSchema().IdentifierFieldIDs())
	assert.Equal(t, 29, stagedMeta.LastColumnID())

	// Verify multi-spec partition evolution preserved.
	require.Len(t, stagedMeta.PartitionSpecs(), 2)
	assert.Equal(t, 1, stagedMeta.DefaultPartitionSpec())
	assert.True(t, sourceMeta.PartitionSpecByID(0).Equals(*stagedMeta.PartitionSpecByID(0)))
	assert.True(t, sourceMeta.PartitionSpecByID(1).Equals(*stagedMeta.PartitionSpecByID(1)))
	require.NotNil(t, stagedMeta.LastPartitionSpecID())
	assert.Equal(t, 1006, *stagedMeta.LastPartitionSpecID())

	// Verify sort orders preserved.
	require.Len(t, stagedMeta.SortOrders(), 3)
	assert.Equal(t, 2, stagedMeta.DefaultSortOrder())
	assert.True(t, sourceMeta.SortOrder().Equals(stagedMeta.SortOrder()))

	// Verify sequence high-water mark preserved.
	assert.Equal(t, int64(25), stagedMeta.LastSequenceNumber())

	// Verify compatible props preserved (including server default + source props + caller override).
	assert.Equal(t, `[{"field-id":1,"names":["id"]}]`, stagedMeta.Properties()[table.DefaultNameMappingKey])
	assert.Equal(t, "67108864", stagedMeta.Properties()["read.split.target-size"])
	assert.Equal(t, "yes", stagedMeta.Properties()["extra.dst"])
	assert.NotContains(t, stagedMeta.Properties(), "s3.secret-access-key")
	assert.NotContains(t, stagedMeta.Properties(), table.WriteDataPathKey)

	// Commit phase 2 and verify server reconstructed exact nested IDs, specs, sort orders, and last-column-id!
	assert.Equal(t, []table.Requirement{table.AssertCreate()}, commit.Requirements)
	committedMeta, metaLoc, err := client.CommitTable(t.Context(), commit.Identifier, commit.Requirements, commit.Updates)
	require.NoError(t, err)
	assert.Equal(t, 1, commitCount)
	assert.NotEmpty(t, metaLoc)

	assert.Equal(t, serverUUID, committedMeta.TableUUID())
	assert.Equal(t, dstLoc, committedMeta.Location())
	assert.True(t, sourceMeta.CurrentSchema().Equals(committedMeta.CurrentSchema()), "committed schema must have zero renumbering")
	assert.Equal(t, 29, committedMeta.LastColumnID())
	require.Len(t, committedMeta.PartitionSpecs(), 2)
	assert.True(t, sourceMeta.PartitionSpecByID(0).Equals(*committedMeta.PartitionSpecByID(0)))
	assert.True(t, sourceMeta.PartitionSpecByID(1).Equals(*committedMeta.PartitionSpecByID(1)))
	assert.Equal(t, 2, committedMeta.DefaultSortOrder())
	assert.True(t, sourceMeta.SortOrder().Equals(committedMeta.SortOrder()))
}

func TestStageCreateTable_WithPreserveIDs_IgnoresServerRenumbering(t *testing.T) {
	dstLoc := "file://" + t.TempDir() + "/dst"
	serverUUID := uuid.New()

	schema := iceberg.NewSchemaWithIdentifiers(3, []int{2},
		iceberg.NestedField{ID: 2, Name: "pk", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{
			ID:             7,
			Name:           "note",
			Type:           iceberg.PrimitiveTypes.String,
			Required:       false,
			InitialDefault: "init",
			WriteDefault:   "wr",
		},
		iceberg.NestedField{
			ID:       11,
			Name:     "nested",
			Required: false,
			Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 15, Name: "arr", Type: iceberg.NewListType(16, iceberg.PrimitiveTypes.Int32, false)},
				iceberg.NestedField{ID: 20, Name: "mp", Type: iceberg.NewMapType(21, iceberg.PrimitiveTypes.String, 22, iceberg.PrimitiveTypes.Bool, false)},
			),
		},
	)

	f1004 := 1004
	spec, err := iceberg.NewPartitionSpecOpts(
		iceberg.WithSpecID(2),
		iceberg.AddPartitionFieldBySourceID(2, "pk_bucket", iceberg.BucketTransform{NumBuckets: 8}, schema, &f1004),
	)
	require.NoError(t, err)

	order, err := table.NewSortOrder(5, []table.SortField{
		{SourceIDs: []int{2}, Transform: iceberg.IdentityTransform{}, Direction: table.SortDESC, NullOrder: table.NullsLast},
	})
	require.NoError(t, err)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/config":
			_, _ = w.Write([]byte(`{"overrides":{}}`))
		case "/v1/namespaces/db/tables":
			// Server renumbers everything in phase-1 response.
			renumbered, err := table.NewMetadataWithUUID(schema, &spec, order, dstLoc, iceberg.Properties{table.PropertyFormatVersion: "3"}, serverUUID)
			require.NoError(t, err)
			raw, err := json.Marshal(renumbered)
			require.NoError(t, err)
			_, _ = w.Write([]byte(`{"metadata":` + string(raw) + `}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client, err := rest.NewCatalog(t.Context(), "test", server.URL)
	require.NoError(t, err)

	staged, commit, err := client.StageCreateTable(
		t.Context(),
		table.Identifier{"db", "dst"},
		schema,
		catalog.WithPreserveIDs(),
		catalog.WithPartitionSpec(&spec),
		catalog.WithSortOrder(order),
		catalog.WithProperties(iceberg.Properties{
			table.PropertyFormatVersion: "3",
			table.DefaultNameMappingKey: `[{"field-id":2,"names":["pk"]}]`,
		}),
	)
	require.NoError(t, err)

	assert.Equal(t, 3, staged.Metadata().FormatVersion())
	assert.Equal(t, 3, staged.Schema().ID)
	assert.True(t, schema.Equals(staged.Schema()))
	assert.Equal(t, []int{2}, staged.Schema().IdentifierFieldIDs())
	assert.Equal(t, 22, staged.Metadata().LastColumnID())
	assert.Equal(t, 2, staged.Metadata().DefaultPartitionSpec())
	assert.True(t, spec.Equals(staged.Spec()))
	assert.Equal(t, 5, staged.Metadata().DefaultSortOrder())
	assert.True(t, order.Equals(staged.SortOrder()))
	assert.Equal(t, []table.Requirement{table.AssertCreate()}, commit.Requirements)

	// Confirm the commit payload carries exact unrenumbered field IDs.
	rawUpdates, err := json.Marshal(commit.Updates)
	require.NoError(t, err)
	assert.Contains(t, string(rawUpdates), `"element-id":16`)
	assert.Contains(t, string(rawUpdates), `"key-id":21`)
	assert.Contains(t, string(rawUpdates), `"value-id":22`)
	assert.Contains(t, string(rawUpdates), `"field-id":1004`)
	assert.Contains(t, string(rawUpdates), `"last-column-id":22`)
}

func TestStageCreateTable_WithSourceMetadata_RejectsOverlappingLocation(t *testing.T) {
	srcLoc := "s3://warehouse/db/src"
	sourceMeta := buildSourceTableForRESTTest(t, 2, srcLoc)

	var serverCalls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/config":
			_, _ = w.Write([]byte(`{"overrides":{}}`))
		case "/v1/namespaces/db/tables":
			serverCalls++
			// Server echoes back overlapping location.
			badMeta, err := table.NewMetadata(sourceMeta.CurrentSchema(), iceberg.UnpartitionedSpec, table.UnsortedSortOrder, srcLoc+"/nested", nil)
			require.NoError(t, err)
			raw, err := json.Marshal(badMeta)
			require.NoError(t, err)
			_, _ = w.Write([]byte(`{"metadata":` + string(raw) + `}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client, err := rest.NewCatalog(t.Context(), "test", server.URL)
	require.NoError(t, err)

	// Explicit overlapping location fails client-side before contacting server.
	_, _, err = client.StageCreateTable(
		t.Context(),
		table.Identifier{"db", "dst"},
		nil,
		catalog.WithSourceMetadata(sourceMeta),
		catalog.WithLocation(srcLoc),
	)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	assert.Zero(t, serverCalls)

	// Server-returned overlapping location is also rejected.
	_, _, err = client.StageCreateTable(
		t.Context(),
		table.Identifier{"db", "dst"},
		nil,
		catalog.WithSourceMetadata(sourceMeta),
	)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	assert.Equal(t, 1, serverCalls)
}

func TestCreateTable_WithSourceMetadata_TwoPhaseCommitsPreservedMetadata(t *testing.T) {
	srcLoc := "file://" + t.TempDir() + "/src"
	dstLoc := "file://" + t.TempDir() + "/dst"
	sourceMeta := buildSourceTableForRESTTest(t, 3, srcLoc)
	serverUUID := uuid.New()

	var stageCalled, commitCalled bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/config":
			_, _ = w.Write([]byte(`{"overrides":{}}`))
		case "/v1/namespaces/db/tables":
			stageCalled = true
			renumbered, err := table.NewMetadataWithUUID(sourceMeta.CurrentSchema(), iceberg.UnpartitionedSpec, table.UnsortedSortOrder, dstLoc, iceberg.Properties{table.PropertyFormatVersion: "3"}, serverUUID)
			require.NoError(t, err)
			raw, err := json.Marshal(renumbered)
			require.NoError(t, err)
			_, _ = w.Write([]byte(`{"metadata":` + string(raw) + `}`))
		case "/v1/namespaces/db/tables/dst":
			commitCalled = true
			var req struct {
				Updates table.Updates `json:"updates"`
			}
			require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
			bldr, err := table.NewMetadataBuilder(1)
			require.NoError(t, err)
			for _, u := range req.Updates {
				require.NoError(t, u.Apply(bldr))
			}
			committed, err := bldr.Build()
			require.NoError(t, err)
			raw, err := json.Marshal(committed)
			require.NoError(t, err)
			_, _ = w.Write([]byte(`{"metadata-location":"` + dstLoc + `/metadata/00000.metadata.json","metadata":` + string(raw) + `}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client, err := rest.NewCatalog(t.Context(), "test", server.URL)
	require.NoError(t, err)

	created, err := client.CreateTable(
		t.Context(),
		table.Identifier{"db", "dst"},
		nil,
		catalog.WithSourceMetadata(sourceMeta),
		catalog.WithLocation(dstLoc),
	)
	require.NoError(t, err)
	assert.True(t, stageCalled)
	assert.True(t, commitCalled)
	assert.Equal(t, 3, created.Metadata().FormatVersion())
	assert.True(t, sourceMeta.CurrentSchema().Equals(created.Schema()))
	assert.Equal(t, 29, created.Metadata().LastColumnID())
}
