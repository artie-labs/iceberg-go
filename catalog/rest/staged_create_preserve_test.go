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
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/catalog"
	"github.com/artie-labs/iceberg-go/catalog/rest"
	"github.com/artie-labs/iceberg-go/internal/uuid"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// buildRESTPreservableSourceTable builds a rich multi-schema, multi-spec,
// multi-sort-order table whose IDs and high-water marks are faithfully
// preservable over standard Iceberg REST staged-create/commit updates:
//   - Schema 0 has contiguous initial field IDs 1..3 (so even a standard
//     renumbering REST server produces identical field IDs in phase 1).
//   - Schema 1 drops field 2 ("old_region") and adds nested struct/list/map
//     fields (with deliberate gaps 5..14, v3 defaults, and identifier IDs).
//   - Specs 0 and 1 are sequential (0, 1) with exact field IDs 1000 and 1002.
//   - Sort orders 0, 1, 2 are sequential with default 2.
//   - High-water marks equal the highest present IDs (last-column-id == 14,
//     last-partition-id == 1002, last-sequence-number == 0, next-row-id == 0).
func buildRESTPreservableSourceTable(t *testing.T, formatVersion int, srcLoc string) table.Metadata {
	t.Helper()

	histSchema := iceberg.NewSchemaWithIdentifiers(0, []int{1},
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "old_region", Type: iceberg.PrimitiveTypes.String, Required: false},
		iceberg.NestedField{ID: 3, Name: "event_ts", Type: iceberg.PrimitiveTypes.TimestampTz, Required: false},
	)
	var statusInit, statusWrite any
	if formatVersion >= 3 {
		statusInit = "new"
		statusWrite = "open"
	}
	curSchema := iceberg.NewSchemaWithIdentifiers(1, []int{1, 8},
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 3, Name: "event_ts", Type: iceberg.PrimitiveTypes.TimestampTz, Required: false},
		iceberg.NestedField{
			ID:             5,
			Name:           "status",
			Type:           iceberg.PrimitiveTypes.String,
			Required:       false,
			InitialDefault: statusInit,
			WriteDefault:   statusWrite,
		},
		iceberg.NestedField{
			ID:       7,
			Name:     "profile",
			Required: true,
			Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 8, Name: "org_id", Type: iceberg.PrimitiveTypes.String, Required: true},
				iceberg.NestedField{ID: 10, Name: "tags", Type: iceberg.NewListType(11, iceberg.PrimitiveTypes.String, false)},
				iceberg.NestedField{ID: 12, Name: "kv", Type: iceberg.NewMapType(13, iceberg.PrimitiveTypes.String, 14, iceberg.PrimitiveTypes.Int64, false)},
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
		iceberg.AddPartitionFieldBySourceID(2, "old_region", iceberg.IdentityTransform{}, histSchema, &f1000),
	)
	require.NoError(t, err)
	require.NoError(t, bldr.AddPartitionSpecPreservingID(&spec0))

	require.NoError(t, bldr.AddSchema(curSchema))
	require.NoError(t, bldr.SetCurrentSchemaID(curSchema.ID))

	f1002 := 1002
	spec1, err := iceberg.NewPartitionSpecOpts(
		iceberg.WithSpecID(1),
		iceberg.AddPartitionFieldBySourceID(3, "event_day", iceberg.DayTransform{}, curSchema, &f1002),
	)
	require.NoError(t, err)
	require.NoError(t, bldr.AddPartitionSpecPreservingID(&spec1))
	require.NoError(t, bldr.SetDefaultSpecID(spec1.ID()))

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

	if formatVersion >= 3 {
		require.NoError(t, bldr.AddEncryptionKey(table.EncryptionKey{
			KeyID:                "key-1",
			EncryptedKeyMetadata: "c2VjcmV0",
		}))
	}

	require.NoError(t, bldr.SetProperties(iceberg.Properties{
		table.DefaultNameMappingKey: `[{"field-id":1,"names":["id"]}]`,
		table.ParquetCompressionKey: "zstd",
		"custom.prop":               "preserved",
		table.WriteDataPathKey:      srcLoc + "/custom-data",
		table.WriteMetadataPathKey:  srcLoc + "/custom-meta",
		"s3.secret-access-key":      "do-not-copy",
		"fs.s3a.secret.key":         "do-not-copy-hadoop",
		"fs.azure.account.key":      "do-not-copy-azure",
		"owner":                     "source-owner",
		"maintenance.lock":          "source-lock",
	}))

	meta, err := bldr.Build()
	require.NoError(t, err)

	return meta
}

// TestStageCreateTable_WithSourceMetadata_CommittedSideParity verifies that
// when a fake REST server stages phase 1 via standard table.NewMetadataWithUUID
// and replays phase-2 updates on top of the phase-1 staged metadata using
// standard (non-preserving) table.MetadataBuilderFromBase, local staged
// metadata and committed server metadata match on every schema ID, nested
// field ID, identifier ID, partition spec ID/field ID/transform, sort order ID,
// high-water mark, and compatible table property.
func TestStageCreateTable_WithSourceMetadata_CommittedSideParity(t *testing.T) {
	srcLoc := "file://" + t.TempDir() + "/src"
	dstLoc := "file://" + t.TempDir() + "/dst"
	sourceMeta := buildRESTPreservableSourceTable(t, 2, srcLoc)
	serverUUID := uuid.New()

	var (
		phase1Req  map[string]any
		phase1Meta table.Metadata
		commitReq  struct {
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
			var createReq struct {
				Name          string                        `json:"name"`
				Schema        *iceberg.Schema               `json:"schema"`
				PartitionSpec *iceberg.UnboundPartitionSpec `json:"partition-spec"`
				WriteOrder    *table.SortOrder              `json:"write-order"`
				StageCreate   bool                          `json:"stage-create"`
				Properties    iceberg.Properties            `json:"properties"`
			}
			var rawBody json.RawMessage
			require.NoError(t, json.NewDecoder(r.Body).Decode(&rawBody))
			require.NoError(t, json.Unmarshal(rawBody, &phase1Req))
			require.NoError(t, json.Unmarshal(rawBody, &createReq))
			assert.True(t, createReq.StageCreate)

			var spec *iceberg.PartitionSpec
			if createReq.PartitionSpec != nil {
				s := createReq.PartitionSpec.PartitionSpec
				spec = &s
			}
			order := table.UnsortedSortOrder
			if createReq.WriteOrder != nil {
				order = *createReq.WriteOrder
			}

			// Standard REST server phase-1 creation via table.NewMetadataWithUUID.
			var err error
			phase1Meta, err = table.NewMetadataWithUUID(
				createReq.Schema,
				spec,
				order,
				dstLoc,
				iceberg.Properties{
					table.PropertyFormatVersion: "2",
					"read.split.target-size":    "67108864",
				},
				serverUUID,
			)
			require.NoError(t, err)
			rawMeta, err := json.Marshal(phase1Meta)
			require.NoError(t, err)
			_, _ = w.Write([]byte(`{"metadata":` + string(rawMeta) + `}`))

		case "/v1/namespaces/db/tables/dst":
			commitCount++
			require.NoError(t, json.NewDecoder(r.Body).Decode(&commitReq))

			// Replay phase-2 updates on top of phase1Meta using standard
			// (non-preserving) MetadataBuilderFromBase!
			rawUpdates, err := json.Marshal(commitReq.Updates)
			require.NoError(t, err)
			var decodedUpdates table.Updates
			require.NoError(t, json.Unmarshal(rawUpdates, &decodedUpdates))

			bldr, err := table.MetadataBuilderFromBase(phase1Meta, "")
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
		nil,
		catalog.WithSourceMetadata(sourceMeta),
		catalog.WithLocation(dstLoc),
		catalog.WithProperties(iceberg.Properties{"extra.dst": "yes"}),
	)
	require.NoError(t, err)
	assert.Zero(t, commitCount, "StageCreateTable must not commit yet")

	// Phase-1 request must never leak excluded source properties (including Hadoop fs.* keys).
	phase1Props, ok := phase1Req["properties"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "2", phase1Props[table.PropertyFormatVersion])
	assert.Equal(t, `[{"field-id":1,"names":["id"]}]`, phase1Props[table.DefaultNameMappingKey])
	assert.Equal(t, "zstd", phase1Props[table.ParquetCompressionKey])
	assert.Equal(t, "preserved", phase1Props["custom.prop"])
	assert.Equal(t, "yes", phase1Props["extra.dst"])
	for _, excluded := range []string{
		table.WriteDataPathKey, table.WriteMetadataPathKey,
		"s3.secret-access-key", "fs.s3a.secret.key", "fs.azure.account.key",
		"owner", "maintenance.lock",
	} {
		assert.NotContains(t, phase1Props, excluded)
	}

	// Commit phase 2 and verify BOTH local staged metadata AND committed server metadata match sourceMeta!
	assert.Equal(t, []table.Requirement{table.AssertCreate()}, commit.Requirements)
	committedMeta, metaLoc, err := client.CommitTable(t.Context(), commit.Identifier, commit.Requirements, commit.Updates)
	require.NoError(t, err)
	assert.Equal(t, 1, commitCount)
	assert.NotEmpty(t, metaLoc)

	for name, got := range map[string]table.Metadata{
		"local_staged": staged.Metadata(),
		"committed":    committedMeta,
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, serverUUID, got.TableUUID())
			assert.NotEqual(t, sourceMeta.TableUUID(), got.TableUUID())
			assert.Equal(t, dstLoc, got.Location())
			assert.Equal(t, 2, got.FormatVersion())

			require.Len(t, got.Schemas(), len(sourceMeta.Schemas()))
			assert.Equal(t, sourceMeta.CurrentSchema().ID, got.CurrentSchema().ID)
			assert.True(t, sourceMeta.CurrentSchema().Equals(got.CurrentSchema()), "nested field IDs must not be renumbered")
			assert.Equal(t, []int{1, 8}, got.CurrentSchema().IdentifierFieldIDs())
			assert.Equal(t, sourceMeta.LastColumnID(), got.LastColumnID())

			require.Len(t, got.PartitionSpecs(), len(sourceMeta.PartitionSpecs()))
			assert.Equal(t, sourceMeta.DefaultPartitionSpec(), got.DefaultPartitionSpec())
			for _, wantSpec := range sourceMeta.PartitionSpecs() {
				gotSpec := got.PartitionSpecByID(wantSpec.ID())
				require.NotNil(t, gotSpec)
				assert.True(t, wantSpec.Equals(*gotSpec))
			}
			require.NotNil(t, got.LastPartitionSpecID())
			assert.Equal(t, *sourceMeta.LastPartitionSpecID(), *got.LastPartitionSpecID())

			require.Len(t, got.SortOrders(), len(sourceMeta.SortOrders()))
			assert.Equal(t, sourceMeta.DefaultSortOrder(), got.DefaultSortOrder())
			assert.True(t, sourceMeta.SortOrder().Equals(got.SortOrder()))

			assert.Equal(t, int64(0), got.LastSequenceNumber())
			assert.Equal(t, `[{"field-id":1,"names":["id"]}]`, got.Properties()[table.DefaultNameMappingKey])
			assert.Equal(t, "67108864", got.Properties()["read.split.target-size"])
			assert.Equal(t, "yes", got.Properties()["extra.dst"])
			assert.NotContains(t, got.Properties(), "s3.secret-access-key")
			assert.NotContains(t, got.Properties(), "fs.s3a.secret.key")
			assert.NotContains(t, got.Properties(), table.WriteDataPathKey)
		})
	}
}

// TestStageCreateTable_WithPreserveIDs_CommittedSideParity verifies that when
// the REST server preserves IDs in phase 1 (no renumbering) and replays phase-2
// updates onto phase-1 metadata via standard MetadataBuilderFromBase, exact
// nested field IDs, partition field IDs, and sort order IDs round-trip with
// committed-side parity.
func TestStageCreateTable_WithPreserveIDs_CommittedSideParity(t *testing.T) {
	dstLoc := "file://" + t.TempDir() + "/dst"
	serverUUID := uuid.New()

	schema := iceberg.NewSchemaWithIdentifiers(0, []int{2},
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
		iceberg.WithSpecID(0),
		iceberg.AddPartitionFieldBySourceID(2, "pk_bucket", iceberg.BucketTransform{NumBuckets: 8}, schema, &f1004),
	)
	require.NoError(t, err)

	order, err := table.NewSortOrder(1, []table.SortField{
		{SourceIDs: []int{2}, Transform: iceberg.IdentityTransform{}, Direction: table.SortDESC, NullOrder: table.NullsLast},
	})
	require.NoError(t, err)

	var phase1Meta table.Metadata
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/config":
			_, _ = w.Write([]byte(`{"overrides":{}}`))
		case "/v1/namespaces/db/tables":
			// Server stages preserving exact IDs in phase 1.
			var err error
			phase1Meta, err = table.NewMetadataPreservingIDs(
				schema, &spec, order, dstLoc,
				iceberg.Properties{table.PropertyFormatVersion: "3"},
				table.WithPreservedTableUUID(serverUUID),
			)
			require.NoError(t, err)
			raw, err := json.Marshal(phase1Meta)
			require.NoError(t, err)
			_, _ = w.Write([]byte(`{"metadata":` + string(raw) + `}`))
		case "/v1/namespaces/db/tables/dst":
			var req struct {
				Updates table.Updates `json:"updates"`
			}
			require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
			bldr, err := table.MetadataBuilderFromBase(phase1Meta, "")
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

	committedMeta, _, err := client.CommitTable(t.Context(), commit.Identifier, commit.Requirements, commit.Updates)
	require.NoError(t, err)

	for _, got := range []table.Metadata{staged.Metadata(), committedMeta} {
		assert.Equal(t, 3, got.FormatVersion())
		assert.Equal(t, 0, got.CurrentSchema().ID)
		assert.True(t, schema.Equals(got.CurrentSchema()))
		assert.Equal(t, []int{2}, got.CurrentSchema().IdentifierFieldIDs())
		assert.Equal(t, 22, got.LastColumnID())
		assert.Equal(t, 0, got.DefaultPartitionSpec())
		assert.True(t, spec.Equals(got.PartitionSpec()))
		require.NotNil(t, got.LastPartitionSpecID())
		assert.Equal(t, 1004, *got.LastPartitionSpecID())
		assert.Equal(t, 1, got.DefaultSortOrder())
		assert.True(t, order.Equals(got.SortOrder()))
	}
}

// TestStageCreateTable_WithPreserveIDs_FailsClosedOnPhase1RenumberingCollision
// verifies that when a REST server renumbers schema field IDs in phase 1
// (causing phase-2 add-schema to collide with phase-1 schema ID 0 and shift the
// unrenumbered schema to ID 1), StageCreateTable fails closed with
// table.ErrStagedCreatePreservationUnsupported instead of returning local
// metadata that disagrees with what the REST server would commit.
func TestStageCreateTable_WithPreserveIDs_FailsClosedOnPhase1RenumberingCollision(t *testing.T) {
	dstLoc := "file://" + t.TempDir() + "/dst"
	serverUUID := uuid.New()

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 2, Name: "pk", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 7, Name: "note", Type: iceberg.PrimitiveTypes.String, Required: false},
	)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/config":
			_, _ = w.Write([]byte(`{"overrides":{}}`))
		case "/v1/namespaces/db/tables":
			// Server renumbers field IDs (2,7 -> 1,2) in phase-1 response.
			renumbered, err := table.NewMetadataWithUUID(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, dstLoc, nil, serverUUID)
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

	_, _, err = client.StageCreateTable(
		t.Context(),
		table.Identifier{"db", "dst"},
		schema,
		catalog.WithPreserveIDs(),
	)
	require.ErrorIs(t, err, table.ErrStagedCreatePreservationUnsupported)
}

// TestStageCreateTable_WithSourceMetadata_FailsClosedOnUnsupportedPreservation
// verifies that high-water marks above present fields (last-column-id,
// last-partition-id, last-sequence-number, v3 next-row-id) and non-sequential
// schema/spec/sort-order IDs fail closed with ErrStagedCreatePreservationUnsupported
// BEFORE issuing any Phase-1 HTTP create request.
func TestStageCreateTable_WithSourceMetadata_FailsClosedOnUnsupportedPreservation(t *testing.T) {
	srcLoc := "s3://warehouse/db/src"
	dstLoc := "s3://warehouse/db/dst"

	sc0 := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "val", Type: iceberg.PrimitiveTypes.String, Required: false},
	)
	f1000 := 1000
	spec0, err := iceberg.NewPartitionSpecOpts(
		iceberg.WithSpecID(0),
		iceberg.AddPartitionFieldBySourceID(1, "id", iceberg.IdentityTransform{}, sc0, &f1000),
	)
	require.NoError(t, err)
	order0 := table.UnsortedSortOrder

	var createCalls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/config":
			_, _ = w.Write([]byte(`{"overrides":{}}`))
		case "/v1/namespaces/db/tables":
			createCalls++
			http.Error(w, "should not be called", http.StatusInternalServerError)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client, err := rest.NewCatalog(t.Context(), "test", server.URL)
	require.NoError(t, err)

	cases := []struct {
		name  string
		build func(t *testing.T) table.Metadata
	}{
		{
			name: "elevated last-column-id",
			build: func(t *testing.T) table.Metadata {
				m, err := table.NewMetadataPreservingIDs(sc0, &spec0, order0, srcLoc, nil, table.WithPreservedLastColumnID(10))
				require.NoError(t, err)

				return m
			},
		},
		{
			name: "elevated last-partition-id",
			build: func(t *testing.T) table.Metadata {
				m, err := table.NewMetadataPreservingIDs(sc0, &spec0, order0, srcLoc, nil, table.WithPreservedLastPartitionID(1006))
				require.NoError(t, err)

				return m
			},
		},
		{
			name: "non-zero last-sequence-number",
			build: func(t *testing.T) table.Metadata {
				m, err := table.NewMetadataPreservingIDs(sc0, &spec0, order0, srcLoc, nil, table.WithPreservedLastSequenceNumber(25))
				require.NoError(t, err)

				return m
			},
		},
		{
			name: "non-zero v3 next-row-id",
			build: func(t *testing.T) table.Metadata {
				m, err := table.NewMetadataPreservingIDs(sc0, &spec0, order0, srcLoc, nil,
					table.WithPreservedFormatVersion(3), table.WithPreservedNextRowID(1200))
				require.NoError(t, err)

				return m
			},
		},
		{
			name: "sparse schema IDs",
			build: func(t *testing.T) table.Metadata {
				sc2 := iceberg.NewSchema(2, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true})
				m, err := table.NewMetadataPreservingIDs(sc2, &spec0, order0, srcLoc, nil, table.WithPreservedAdditionalSchemas(sc0))
				require.NoError(t, err)

				return m
			},
		},
		{
			name: "sparse partition spec IDs",
			build: func(t *testing.T) table.Metadata {
				f1001 := 1001
				spec3, err := iceberg.NewPartitionSpecOpts(
					iceberg.WithSpecID(3),
					iceberg.AddPartitionFieldBySourceID(2, "val", iceberg.IdentityTransform{}, sc0, &f1001),
				)
				require.NoError(t, err)
				m, err := table.NewMetadataPreservingIDs(sc0, &spec3, order0, srcLoc, nil, table.WithPreservedAdditionalPartitionSpecs(spec0))
				require.NoError(t, err)

				return m
			},
		},
		{
			name: "sparse sort order IDs",
			build: func(t *testing.T) table.Metadata {
				order5, err := table.NewSortOrder(5, []table.SortField{
					{SourceIDs: []int{1}, Transform: iceberg.IdentityTransform{}, Direction: table.SortASC, NullOrder: table.NullsFirst},
				})
				require.NoError(t, err)
				m, err := table.NewMetadataPreservingIDs(sc0, &spec0, order5, srcLoc, nil, table.WithPreservedAdditionalSortOrders(order0))
				require.NoError(t, err)

				return m
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			src := tc.build(t)
			_, _, err := client.StageCreateTable(
				t.Context(),
				table.Identifier{"db", "dst"},
				nil,
				catalog.WithSourceMetadata(src),
				catalog.WithLocation(dstLoc),
			)
			require.ErrorIs(t, err, table.ErrStagedCreatePreservationUnsupported)
		})
	}
	assert.Zero(t, createCalls, "unsupported preservation must fail closed before Phase-1 POST")
}

// TestStageCreateTable_PrePhase1Validation verifies that invalid format-version
// with WithPreserveIDs, combining WithSourceMetadata with WithPartitionSpec or
// WithSortOrder, and overlapping locations (including scheme aliases and
// write.data.path / write.metadata.path) fail BEFORE Phase-1 HTTP POST.
func TestStageCreateTable_PrePhase1Validation(t *testing.T) {
	srcLoc := "s3://warehouse/db/src"
	sourceMeta := buildRESTPreservableSourceTable(t, 2, srcLoc)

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

	sc0 := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true})

	// 1. Invalid format-version with WithPreserveIDs must fail BEFORE Phase 1.
	_, _, err = client.StageCreateTable(
		t.Context(), table.Identifier{"db", "dst"}, sc0,
		catalog.WithPreserveIDs(),
		catalog.WithProperties(iceberg.Properties{table.PropertyFormatVersion: "not-a-number"}),
	)
	require.ErrorIs(t, err, iceberg.ErrInvalidFormatVersion)
	assert.Zero(t, serverCalls)

	_, _, err = client.StageCreateTable(
		t.Context(), table.Identifier{"db", "dst"}, sc0,
		catalog.WithPreserveIDs(),
		catalog.WithProperties(iceberg.Properties{table.PropertyFormatVersion: "99"}),
	)
	require.ErrorIs(t, err, iceberg.ErrInvalidFormatVersion)
	assert.Zero(t, serverCalls)

	// 2. Combining WithSourceMetadata with WithPartitionSpec or WithSortOrder must fail BEFORE Phase 1.
	_, _, err = client.StageCreateTable(
		t.Context(), table.Identifier{"db", "dst"}, nil,
		catalog.WithSourceMetadata(sourceMeta),
		catalog.WithPartitionSpec(iceberg.UnpartitionedSpec),
		catalog.WithLocation("s3://warehouse/db/dst"),
	)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	assert.Zero(t, serverCalls)

	_, _, err = client.StageCreateTable(
		t.Context(), table.Identifier{"db", "dst"}, nil,
		catalog.WithSourceMetadata(sourceMeta),
		catalog.WithSortOrder(table.UnsortedSortOrder),
		catalog.WithLocation("s3://warehouse/db/dst"),
	)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	assert.Zero(t, serverCalls)

	// 3. Explicit overlapping location (exact, s3a alias, uppercase bucket, write.data.path, write.metadata.path) fails BEFORE Phase 1.
	for _, opts := range [][]catalog.CreateTableOpt{
		{catalog.WithSourceMetadata(sourceMeta), catalog.WithLocation(srcLoc)},
		{catalog.WithSourceMetadata(sourceMeta), catalog.WithLocation("S3A://Warehouse/db/src")},
		{catalog.WithSourceMetadata(sourceMeta), catalog.WithLocation("s3a://warehouse/db/src/custom-data")},
		{catalog.WithSourceMetadata(sourceMeta), catalog.WithLocation("s3://warehouse/db/dst"), catalog.WithProperties(iceberg.Properties{table.WriteDataPathKey: "s3a://warehouse/db/src/data"})},
		{catalog.WithSourceMetadata(sourceMeta), catalog.WithLocation("s3://warehouse/db/dst"), catalog.WithProperties(iceberg.Properties{table.WriteMetadataPathKey: "s3://warehouse/db/src/custom-meta"})},
	} {
		_, _, err = client.StageCreateTable(t.Context(), table.Identifier{"db", "dst"}, nil, opts...)
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	}
	assert.Zero(t, serverCalls)

	// 4. Server-returned overlapping location is rejected after Phase 1.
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
	sourceMeta := buildRESTPreservableSourceTable(t, 3, srcLoc)
	serverUUID := uuid.New()

	var (
		stageCalled, commitCalled bool
		phase1Meta                table.Metadata
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/config":
			_, _ = w.Write([]byte(`{"overrides":{}}`))
		case "/v1/namespaces/db/tables":
			stageCalled = true
			var createReq struct {
				Schema        *iceberg.Schema               `json:"schema"`
				PartitionSpec *iceberg.UnboundPartitionSpec `json:"partition-spec"`
				WriteOrder    *table.SortOrder              `json:"write-order"`
			}
			require.NoError(t, json.NewDecoder(r.Body).Decode(&createReq))
			var spec *iceberg.PartitionSpec
			if createReq.PartitionSpec != nil {
				s := createReq.PartitionSpec.PartitionSpec
				spec = &s
			}
			order := table.UnsortedSortOrder
			if createReq.WriteOrder != nil {
				order = *createReq.WriteOrder
			}
			var err error
			phase1Meta, err = table.NewMetadataWithUUID(createReq.Schema, spec, order, dstLoc, iceberg.Properties{table.PropertyFormatVersion: "3"}, serverUUID)
			require.NoError(t, err)
			raw, err := json.Marshal(phase1Meta)
			require.NoError(t, err)
			_, _ = w.Write([]byte(`{"metadata":` + string(raw) + `}`))
		case "/v1/namespaces/db/tables/dst":
			commitCalled = true
			var req struct {
				Updates table.Updates `json:"updates"`
			}
			require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
			bldr, err := table.MetadataBuilderFromBase(phase1Meta, "")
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
	assert.Equal(t, sourceMeta.LastColumnID(), created.Metadata().LastColumnID())
	assert.Equal(t, slices.Collect(sourceMeta.EncryptionKeys()), slices.Collect(created.Metadata().EncryptionKeys()))
}

func TestCreateTable_WithSourceMetadata_FailsClosedWhenServerRenumbersOnCommit(t *testing.T) {
	srcLoc := "file://" + t.TempDir() + "/src"
	dstLoc := "file://" + t.TempDir() + "/dst"
	sourceMeta := buildRESTPreservableSourceTable(t, 2, srcLoc)
	serverUUID := uuid.New()

	var phase1Meta table.Metadata
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/config":
			_, _ = w.Write([]byte(`{"overrides":{}}`))
		case "/v1/namespaces/db/tables":
			var createReq struct {
				Schema        *iceberg.Schema               `json:"schema"`
				PartitionSpec *iceberg.UnboundPartitionSpec `json:"partition-spec"`
				WriteOrder    *table.SortOrder              `json:"write-order"`
			}
			require.NoError(t, json.NewDecoder(r.Body).Decode(&createReq))
			var spec *iceberg.PartitionSpec
			if createReq.PartitionSpec != nil {
				s := createReq.PartitionSpec.PartitionSpec
				spec = &s
			}
			order := table.UnsortedSortOrder
			if createReq.WriteOrder != nil {
				order = *createReq.WriteOrder
			}
			var err error
			phase1Meta, err = table.NewMetadataWithUUID(createReq.Schema, spec, order, dstLoc, iceberg.Properties{table.PropertyFormatVersion: "2"}, serverUUID)
			require.NoError(t, err)
			raw, err := json.Marshal(phase1Meta)
			require.NoError(t, err)
			_, _ = w.Write([]byte(`{"metadata":` + string(raw) + `}`))
		case "/v1/namespaces/db/tables/dst":
			// Simulate a buggy or non-conforming server that silently ignores phase-2
			// schema/spec/order updates and returns only the phase-1 metadata.
			raw, err := json.Marshal(phase1Meta)
			require.NoError(t, err)
			_, _ = w.Write([]byte(`{"metadata-location":"` + dstLoc + `/metadata/00000.metadata.json","metadata":` + string(raw) + `}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client, err := rest.NewCatalog(t.Context(), "test", server.URL)
	require.NoError(t, err)

	_, err = client.CreateTable(
		t.Context(),
		table.Identifier{"db", "dst"},
		nil,
		catalog.WithSourceMetadata(sourceMeta),
		catalog.WithLocation(dstLoc),
	)
	require.ErrorIs(t, err, table.ErrStagedCreatePreservationUnsupported)
	assert.Contains(t, err.Error(), "committed metadata parity mismatch")
	// The table exists by now, so the error must say so and where.
	assert.ErrorContains(t, err, "table db.dst was created at "+dstLoc+"/metadata/00000.metadata.json")
}

func TestStageCreateTable_WithSourceMetadata_RejectsHadoopFileOverlapAndUnfilteredServerPaths(t *testing.T) {
	baseDir := t.TempDir()
	srcLoc := "file:" + baseDir + "/src"
	sourceMeta := buildRESTPreservableSourceTable(t, 2, srcLoc)

	// Hadoop single-slash file:/... overlaps with file:///..., file://localhost/..., and /...
	require.ErrorIs(t, table.ValidateNonOverlappingLocation(srcLoc, "file://"+baseDir+"/src/nested"), iceberg.ErrInvalidArgument)
	require.ErrorIs(t, table.ValidateNonOverlappingLocation(srcLoc, "file://localhost"+baseDir+"/src/nested"), iceberg.ErrInvalidArgument)
	require.ErrorIs(t, table.ValidateNonOverlappingLocation(srcLoc, baseDir+"/src/nested"), iceberg.ErrInvalidArgument)

	// Unfiltered phase-1 server write.data.path overlapping source fails even if filtered out of mergedProps.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/config":
			_, _ = w.Write([]byte(`{"overrides":{}}`))
		case "/v1/namespaces/db/tables":
			phase1, err := table.NewMetadata(sourceMeta.CurrentSchema(), iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "file://"+baseDir+"/dst", iceberg.Properties{
				table.PropertyFormatVersion: "2",
				table.WriteDataPathKey:      "file://" + baseDir + "/src/data",
			})
			require.NoError(t, err)
			raw, err := json.Marshal(phase1)
			require.NoError(t, err)
			_, _ = w.Write([]byte(`{"metadata":` + string(raw) + `}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client, err := rest.NewCatalog(t.Context(), "test", server.URL)
	require.NoError(t, err)

	_, _, err = client.StageCreateTable(
		t.Context(),
		table.Identifier{"db", "dst"},
		nil,
		catalog.WithSourceMetadata(sourceMeta),
		catalog.WithLocation("file://"+baseDir+"/dst"),
	)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
}

// newFromUpdatesServer stages a table with the given server properties and
// commits it from the phase-2 updates alone, without its phase-1 metadata.
func newFromUpdatesServer(t *testing.T, location, defaultVersion string, serverProps iceberg.Properties) (client *rest.Catalog, stageCalls *int) {
	t.Helper()

	stageCalls = new(int)
	writeMeta := func(w http.ResponseWriter, meta table.Metadata, extraProps iceberg.Properties) {
		raw, err := json.Marshal(meta)
		require.NoError(t, err)
		var fields map[string]any
		require.NoError(t, json.Unmarshal(raw, &fields))
		props, _ := fields["properties"].(map[string]any)
		if props == nil {
			props = map[string]any{}
		}
		for k, v := range extraProps {
			props[k] = v
		}
		fields["properties"] = props
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"metadata-location": location + "/metadata/00000.metadata.json", "metadata": fields,
		}))
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/config":
			_, _ = w.Write([]byte(`{"overrides":{}}`))
		case "/v1/namespaces/db/tables":
			*stageCalls++
			var req struct {
				Schema        *iceberg.Schema               `json:"schema"`
				PartitionSpec *iceberg.UnboundPartitionSpec `json:"partition-spec"`
				WriteOrder    table.SortOrder               `json:"write-order"`
				Properties    iceberg.Properties            `json:"properties"`
			}
			require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
			spec := iceberg.UnpartitionedSpec
			if req.PartitionSpec != nil {
				spec = &req.PartitionSpec.PartitionSpec
			}
			version := defaultVersion
			if requested, ok := req.Properties[table.PropertyFormatVersion]; ok {
				version = requested
			}
			meta, err := table.NewMetadata(req.Schema, spec, req.WriteOrder, location, iceberg.Properties{table.PropertyFormatVersion: version})
			require.NoError(t, err)
			writeMeta(w, meta, serverProps)
		case "/v1/namespaces/db/tables/dst":
			var req struct {
				Updates table.Updates `json:"updates"`
			}
			require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
			bldr, err := table.NewMetadataBuilder(1)
			require.NoError(t, err)
			for _, u := range req.Updates {
				require.NoError(t, u.Apply(bldr))
			}
			meta, err := bldr.Build()
			require.NoError(t, err)
			writeMeta(w, meta, nil)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)

	client, err := rest.NewCatalog(t.Context(), "test", server.URL)
	require.NoError(t, err)

	return client, stageCalls
}

func TestCreateTable_PreservingIDsKeepsServerProperties(t *testing.T) {
	srcLoc := "file://" + t.TempDir() + "/src"
	dstLoc := "file://" + t.TempDir() + "/dst"
	source := buildRESTPreservableSourceTable(t, 2, srcLoc)
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true})
	assigned := iceberg.Properties{
		"owner":                  "server",
		"polaris.id":             "42",
		table.WriteDataPathKey:   dstLoc + "/server-data",
		"write.parquet.row-hint": "1",
	}
	// Reserved keys cannot be set by an update, so a server may drop them.
	returned := iceberg.Properties{table.PropertyFormatVersion: "2", table.PropertyUUID: "ignored"}
	maps.Copy(returned, assigned)

	for name, tt := range map[string]struct {
		schema *iceberg.Schema
		opt    catalog.CreateTableOpt
	}{
		"source metadata": {nil, catalog.WithSourceMetadata(source)},
		"preserve IDs":    {schema, catalog.WithPreserveIDs()},
	} {
		t.Run(name, func(t *testing.T) {
			client, _ := newFromUpdatesServer(t, dstLoc, "2", returned)
			created, err := client.CreateTable(t.Context(), table.Identifier{"db", "dst"}, tt.schema, tt.opt)
			require.NoError(t, err)
			for k, v := range assigned {
				assert.Equal(t, v, created.Metadata().Properties()[k], k)
			}
			assert.NotContains(t, created.Metadata().Properties(), "s3.secret-access-key")
		})
	}
}

func TestStageCreateTable_WithPreserveIDs_UsesServerFormatVersion(t *testing.T) {
	loc := "file://" + t.TempDir() + "/dst"
	// Initial defaults need format version 3.
	schema := iceberg.NewSchema(0, iceberg.NestedField{
		ID: 1, Name: "status", Type: iceberg.PrimitiveTypes.String, Required: true, InitialDefault: "new", WriteDefault: "new",
	})
	stage := func(client *rest.Catalog, opts ...catalog.CreateTableOpt) (*table.Table, error) {
		staged, _, err := client.StageCreateTable(t.Context(), table.Identifier{"db", "dst"}, schema, append(opts, catalog.WithPreserveIDs())...)

		return staged, err
	}

	client, _ := newFromUpdatesServer(t, loc, "3", nil)
	staged, err := stage(client)
	require.NoError(t, err)
	assert.Equal(t, 3, staged.Metadata().FormatVersion())

	client, stageCalls := newFromUpdatesServer(t, loc, "3", nil)
	_, err = stage(client, catalog.WithProperties(iceberg.Properties{table.PropertyFormatVersion: "2"}))
	require.Error(t, err)
	assert.Zero(t, *stageCalls, "a requested version is checked before phase 1")
}

func TestStageCreateTable_WithSourceMetadata_RejectsSpecNotFittingFirstSchema(t *testing.T) {
	id := iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true}
	day := iceberg.NestedField{ID: 2, Name: "day", Type: iceberg.PrimitiveTypes.Date}
	spec := iceberg.NewPartitionSpecID(0, iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1000, Name: "day", Transform: iceberg.IdentityTransform{}})
	source, err := table.NewMetadataPreservingIDs(iceberg.NewSchema(1, id, day), &spec, table.UnsortedSortOrder,
		"file://"+t.TempDir()+"/src", nil, table.WithPreservedAdditionalSchemas(iceberg.NewSchema(0, id)))
	require.NoError(t, err)

	client, stageCalls := newFromUpdatesServer(t, "file://"+t.TempDir()+"/dst", "2", nil)
	_, _, err = client.StageCreateTable(t.Context(), table.Identifier{"db", "dst"}, nil, catalog.WithSourceMetadata(source))
	require.ErrorIs(t, err, table.ErrStagedCreatePreservationUnsupported)
	assert.ErrorContains(t, err, "source partition spec 0 does not fit schema 0")
	assert.Zero(t, *stageCalls)
}

func TestCreateTable_WithSourceMetadata_ChecksStagedUpdates(t *testing.T) {
	srcLoc := "file://" + t.TempDir() + "/src"
	dstLoc := "file://" + t.TempDir() + "/dst"
	source := buildRESTPreservableSourceTable(t, 2, srcLoc)
	ident := table.Identifier{"db", "dst"}

	for name, update := range map[string]table.Update{
		"location":      table.NewSetLocationUpdate(srcLoc + "/nested"),
		"data path":     table.NewSetPropertiesUpdate(iceberg.Properties{table.WriteDataPathKey: srcLoc + "/data"}),
		"metadata path": table.NewSetPropertiesUpdate(iceberg.Properties{table.WriteMetadataPathKey: srcLoc + "/metadata"}),
		"table UUID":    table.NewAssignUUIDUpdate(source.TableUUID()),
	} {
		t.Run(name, func(t *testing.T) {
			client, _ := newFromUpdatesServer(t, dstLoc, "2", nil)
			opts := []catalog.CreateTableOpt{catalog.WithSourceMetadata(source), catalog.WithStagedUpdates(update)}
			_, _, err := client.StageCreateTable(t.Context(), ident, nil, opts...)
			require.Error(t, err)
			_, err = client.CreateTable(t.Context(), ident, nil, opts...)
			require.Error(t, err)
			assert.NotContains(t, err.Error(), "was created", "must fail before the commit")
		})
	}

	client, _ := newFromUpdatesServer(t, dstLoc, "2", nil)
	created, err := client.CreateTable(t.Context(), ident, nil, catalog.WithSourceMetadata(source),
		catalog.WithStagedUpdates(table.NewSetPropertiesUpdate(iceberg.Properties{"extra": "yes"})))
	require.NoError(t, err)
	assert.Equal(t, "yes", created.Metadata().Properties()["extra"])
}

func TestCreateTable_WithSourceMetadata_KeepsServerLocation(t *testing.T) {
	source := buildRESTPreservableSourceTable(t, 2, "file://"+t.TempDir()+"/src")
	dstLoc := "file://" + t.TempDir() + "/dst/"
	client, _ := newFromUpdatesServer(t, dstLoc, "2", nil)

	_, commit, err := client.StageCreateTable(t.Context(), table.Identifier{"db", "dst"}, nil, catalog.WithSourceMetadata(source))
	require.NoError(t, err)
	assert.Contains(t, commit.Updates, table.NewSetLocationUpdate(dstLoc))

	created, err := client.CreateTable(t.Context(), table.Identifier{"db", "dst"}, nil, catalog.WithSourceMetadata(source))
	require.NoError(t, err)
	assert.Equal(t, dstLoc, created.Metadata().Location())
}
