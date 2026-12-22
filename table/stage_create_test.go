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
	"encoding/json"
	"testing"

	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func buildRichNestedSourceSchemas(withDefaults bool) (histSchema, curSchema *iceberg.Schema) {
	// Schema 0 had column 3 ("legacy_region") which was later dropped before Schema 2.
	histSchema = iceberg.NewSchemaWithIdentifiers(0, []int{1},
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 3, Name: "legacy_region", Type: iceberg.PrimitiveTypes.String, Required: false},
		iceberg.NestedField{ID: 5, Name: "event_ts", Type: iceberg.PrimitiveTypes.TimestampTz, Required: false},
	)

	var statusInit, statusWrite, retriesInit, retriesWrite, qtyInit, qtyWrite any
	if withDefaults {
		statusInit = "pending"
		statusWrite = "active"
		retriesInit = int64(0)
		retriesWrite = int64(3)
		qtyInit = int64(1)
		qtyWrite = int64(1)
	}

	// Schema 2 has deliberate gaps in field IDs across top-level fields, nested structs,
	// lists of structs, and maps of structs, plus initial/write defaults (v3) and identifier IDs.
	curSchema = iceberg.NewSchemaWithIdentifiers(2, []int{1, 12},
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
			Name:     "meta",
			Required: true,
			Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 12, Name: "tenant_id", Type: iceberg.PrimitiveTypes.String, Required: true},
				iceberg.NestedField{
					ID:             14,
					Name:           "retries",
					Type:           iceberg.PrimitiveTypes.Int32,
					Required:       false,
					InitialDefault: retriesInit,
					WriteDefault:   retriesWrite,
				},
			),
		},
		iceberg.NestedField{
			ID:       16,
			Name:     "items",
			Required: false,
			Type: iceberg.NewListType(17, iceberg.NewStructType(
				iceberg.NestedField{ID: 19, Name: "sku", Type: iceberg.PrimitiveTypes.String, Required: true},
				iceberg.NestedField{ID: 21, Name: "qty", Type: iceberg.PrimitiveTypes.Int32, Required: false, InitialDefault: qtyInit, WriteDefault: qtyWrite},
			), true),
		},
		iceberg.NestedField{
			ID:       22,
			Name:     "attrs",
			Required: false,
			Type: iceberg.NewMapType(23, iceberg.PrimitiveTypes.String, 24, iceberg.NewStructType(
				iceberg.NestedField{ID: 26, Name: "val", Type: iceberg.PrimitiveTypes.String, Required: false},
			), false),
		},
	)

	return histSchema, curSchema
}

func TestNewMetadataPreservingIDs_ZeroRenumberingAndRoundTrip(t *testing.T) {
	_, curSchema := buildRichNestedSourceSchemas(true)

	fieldID1002 := 1002
	fieldID1005 := 1005
	spec, err := iceberg.NewPartitionSpecOpts(
		iceberg.WithSpecID(2),
		iceberg.AddPartitionFieldBySourceID(1, "id_bucket", iceberg.BucketTransform{NumBuckets: 16}, curSchema, &fieldID1002),
		iceberg.AddPartitionFieldBySourceID(5, "event_day", iceberg.DayTransform{}, curSchema, &fieldID1005),
	)
	require.NoError(t, err)

	order, err := table.NewSortOrder(4, []table.SortField{
		{SourceIDs: []int{1}, Transform: iceberg.IdentityTransform{}, Direction: table.SortDESC, NullOrder: table.NullsLast},
		{SourceIDs: []int{5}, Transform: iceberg.IdentityTransform{}, Direction: table.SortASC, NullOrder: table.NullsFirst},
	})
	require.NoError(t, err)

	nameMapping := `[{"field-id":1,"names":["id"]},{"field-id":10,"names":["meta"],"fields":[{"field-id":12,"names":["tenant_id"]}]}]`
	props := iceberg.Properties{
		table.DefaultNameMappingKey: nameMapping,
		table.ParquetCompressionKey: "zstd",
	}

	// Contrast: standard NewMetadata renumbers field IDs starting at 1.
	renumbered, err := table.NewMetadata(curSchema, &spec, order, "s3://warehouse/db/renumbered", iceberg.Properties{
		table.PropertyFormatVersion: "3",
		table.DefaultNameMappingKey: nameMapping,
	})
	require.NoError(t, err)
	assert.NotEqual(t, curSchema.HighestFieldID(), renumbered.CurrentSchema().HighestFieldID(),
		"standard NewMetadata renumbers gap field IDs")

	// NewMetadataPreservingIDs keeps every nested field ID, spec ID/field ID,
	// sort order ID, defaults, identifier IDs, and high-water marks intact.
	preserved, err := table.NewMetadataPreservingIDs(
		curSchema, &spec, order, "s3://warehouse/db/preserved", props,
		table.WithPreservedFormatVersion(3),
		table.WithPreservedLastColumnID(35),
		table.WithPreservedLastPartitionID(1010),
		table.WithPreservedLastSequenceNumber(42),
		table.WithPreservedNextRowID(500),
	)
	require.NoError(t, err)

	assert.True(t, curSchema.Equals(preserved.CurrentSchema()), "exact schema including nested field IDs and defaults must match")

	// Full JSON round-trip via ParseMetadataBytes.
	raw, err := json.Marshal(preserved)
	require.NoError(t, err)
	parsed, err := table.ParseMetadataBytes(raw)
	require.NoError(t, err)

	assert.Equal(t, 3, parsed.FormatVersion())
	assert.Equal(t, preserved.TableUUID(), parsed.TableUUID())
	assert.NotEqual(t, uuid.Nil, parsed.TableUUID())
	assert.Equal(t, "s3://warehouse/db/preserved", parsed.Location())
	assert.Equal(t, 2, parsed.CurrentSchema().ID)
	wantSchemaJSON, err := json.Marshal(curSchema)
	require.NoError(t, err)
	gotSchemaJSON, err := json.Marshal(parsed.CurrentSchema())
	require.NoError(t, err)
	assert.JSONEq(t, string(wantSchemaJSON), string(gotSchemaJSON), "round-tripped schema JSON including nested field IDs and defaults must match exactly")
	assert.Equal(t, []int{1, 12}, parsed.CurrentSchema().IdentifierFieldIDs())

	// Verify nested struct/list/map field IDs and defaults explicitly.
	statusField, ok := parsed.CurrentSchema().FindFieldByID(8)
	require.True(t, ok)
	assert.Equal(t, "pending", statusField.InitialDefault)
	assert.Equal(t, "active", statusField.WriteDefault)

	retriesField, ok := parsed.CurrentSchema().FindFieldByID(14)
	require.True(t, ok)
	assert.EqualValues(t, 0, retriesField.InitialDefault)
	assert.EqualValues(t, 3, retriesField.WriteDefault)

	itemsField, ok := parsed.CurrentSchema().FindFieldByID(16)
	require.True(t, ok)
	listType, ok := itemsField.Type.(*iceberg.ListType)
	require.True(t, ok)
	assert.Equal(t, 17, listType.ElementID())
	skuField, ok := parsed.CurrentSchema().FindFieldByID(19)
	require.True(t, ok)
	assert.Equal(t, "sku", skuField.Name)

	attrsField, ok := parsed.CurrentSchema().FindFieldByID(22)
	require.True(t, ok)
	mapType, ok := attrsField.Type.(*iceberg.MapType)
	require.True(t, ok)
	assert.Equal(t, 23, mapType.KeyID())
	assert.Equal(t, 24, mapType.ValueID())
	valField, ok := parsed.CurrentSchema().FindFieldByID(26)
	require.True(t, ok)
	assert.Equal(t, "val", valField.Name)

	// Verify partition spec ID, field IDs, and transforms.
	assert.Equal(t, 2, parsed.DefaultPartitionSpec())
	assert.True(t, spec.Equals(parsed.PartitionSpec()))
	require.NotNil(t, parsed.LastPartitionSpecID())
	assert.Equal(t, 1010, *parsed.LastPartitionSpecID())

	// Verify sort order ID and fields.
	assert.Equal(t, 4, parsed.DefaultSortOrder())
	assert.True(t, order.Equals(parsed.SortOrder()))

	// Verify high-water marks.
	assert.Equal(t, 35, parsed.LastColumnID())
	assert.Equal(t, int64(42), parsed.LastSequenceNumber())
	assert.Equal(t, int64(500), parsed.NextRowID())

	// Verify name mapping property preserved.
	assert.Equal(t, nameMapping, parsed.Properties()[table.DefaultNameMappingKey])
	assert.NotNil(t, parsed.NameMapping())
}

func TestIsCompatibleTableProperty_HadoopCredentials(t *testing.T) {
	for _, excluded := range []string{
		"fs.s3a.secret.key",
		"fs.s3a.access.key",
		"fs.s3a.session.token",
		"fs.azure.account.key.acct.dfs.core.windows.net",
		"fs.gs.auth.service.account.private.key",
		"FS.S3A.SECRET.KEY",
		"hadoop.security.credential.provider.path",
	} {
		assert.False(t, table.IsCompatibleTableProperty(excluded), "key %q must be excluded", excluded)
	}
	for _, kept := range []string{
		table.DefaultNameMappingKey,
		table.ParquetCompressionKey,
		table.WriteDeleteModeKey,
		"custom.fs.tag",
	} {
		assert.True(t, table.IsCompatibleTableProperty(kept), "key %q should be kept", kept)
	}
}

func TestValidateNonOverlappingLocation(t *testing.T) {
	assert.NoError(t, table.ValidateNonOverlappingLocation("s3://warehouse/db/tbl", "s3://warehouse/db/tbl_clone"))
	assert.NoError(t, table.ValidateNonOverlappingLocation("s3://warehouse/db/tbl/", "s3://warehouse/db/other"))
	assert.NoError(t, table.ValidateNonOverlappingLocation("s3a://warehouse/db/tbl", "s3://warehouse/db/tbl2"))
	assert.NoError(t, table.ValidateNonOverlappingLocation("gs://bucket/db/tbl", "gcs://bucket/db/tbl_clone"))

	// Exact, parent, and child overlaps.
	assert.ErrorIs(t, table.ValidateNonOverlappingLocation("s3://warehouse/db/tbl", ""), iceberg.ErrInvalidArgument)
	assert.ErrorIs(t, table.ValidateNonOverlappingLocation("s3://warehouse/db/tbl", "s3://warehouse/db/tbl"), iceberg.ErrInvalidArgument)
	assert.ErrorIs(t, table.ValidateNonOverlappingLocation("s3://warehouse/db/tbl/", "s3://warehouse/db/tbl"), iceberg.ErrInvalidArgument)
	assert.ErrorIs(t, table.ValidateNonOverlappingLocation("s3://warehouse/db/tbl", "s3://warehouse/db/tbl/sub"), iceberg.ErrInvalidArgument)
	assert.ErrorIs(t, table.ValidateNonOverlappingLocation("s3://warehouse/db/tbl/sub", "s3://warehouse/db/tbl"), iceberg.ErrInvalidArgument)

	// Scheme aliases and scheme/bucket case normalization.
	assert.ErrorIs(t, table.ValidateNonOverlappingLocation("s3://warehouse/db/tbl", "s3a://warehouse/db/tbl"), iceberg.ErrInvalidArgument)
	assert.ErrorIs(t, table.ValidateNonOverlappingLocation("s3a://warehouse/db/tbl", "s3n://warehouse/db/tbl/sub"), iceberg.ErrInvalidArgument)
	assert.ErrorIs(t, table.ValidateNonOverlappingLocation("S3://Warehouse/db/tbl", "s3a://warehouse/db/tbl"), iceberg.ErrInvalidArgument)
	assert.ErrorIs(t, table.ValidateNonOverlappingLocation("gs://MyBucket/db/tbl", "GCS://mybucket/db/tbl/data"), iceberg.ErrInvalidArgument)
	assert.ErrorIs(t, table.ValidateNonOverlappingLocation("abfs://Container@acct.dfs.core.windows.net/db/tbl", "abfss://container@acct.dfs.core.windows.net/db/tbl"), iceberg.ErrInvalidArgument)
	assert.ErrorIs(t, table.ValidateNonOverlappingLocation("file:///tmp/warehouse/tbl", "/tmp/warehouse/tbl/sub"), iceberg.ErrInvalidArgument)
}

func TestValidateNonOverlappingLocations_DataAndMetadataPaths(t *testing.T) {
	srcLoc := "s3://warehouse/db/src"
	srcProps := iceberg.Properties{
		table.WriteDataPathKey:     "s3://warehouse/shared/src_data",
		table.WriteMetadataPathKey: "s3a://warehouse/shared/src_meta",
	}

	// Disjoint destination location and custom data/metadata paths succeed.
	require.NoError(t, table.ValidateNonOverlappingLocations(
		srcLoc, srcProps,
		"s3://warehouse/db/dst",
		iceberg.Properties{
			table.WriteDataPathKey:     "s3://warehouse/shared/dst_data",
			table.WriteMetadataPathKey: "s3://warehouse/shared/dst_meta",
		},
		true,
	))

	// Dest location overlaps source write.data.path (with s3a alias + uppercase bucket).
	assert.ErrorIs(t, table.ValidateNonOverlappingLocations(
		srcLoc, srcProps,
		"S3A://Warehouse/shared/src_data/sub",
		nil,
		true,
	), iceberg.ErrInvalidArgument)

	// Dest write.data.path overlaps source location.
	assert.ErrorIs(t, table.ValidateNonOverlappingLocations(
		srcLoc, srcProps,
		"s3://warehouse/db/dst",
		iceberg.Properties{table.WriteDataPathKey: "s3a://warehouse/db/src/data"},
		true,
	), iceberg.ErrInvalidArgument)

	// Dest write.metadata.path overlaps source write.metadata.path (s3 vs s3a).
	assert.ErrorIs(t, table.ValidateNonOverlappingLocations(
		srcLoc, srcProps,
		"s3://warehouse/db/dst",
		iceberg.Properties{table.WriteMetadataPathKey: "s3://warehouse/shared/src_meta"},
		true,
	), iceberg.ErrInvalidArgument)

}

func TestAddSchemaUpdateWithLastColumnIDRoundTrip(t *testing.T) {
	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 4, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false},
	)

	upd := table.NewAddSchemaUpdateWithLastColumnID(sc, 12)
	data, err := json.Marshal([]table.Update{upd})
	require.NoError(t, err)
	assert.Contains(t, string(data), `"last-column-id":12`)

	var decoded table.Updates
	require.NoError(t, json.Unmarshal(data, &decoded))
	require.Len(t, decoded, 1)

	// Standard addSchemaUpdate.Apply ignores deprecated last-column-id (matching
	// standard Java REST servers) and must not reject values below highestFieldID.
	staleUpd := table.NewAddSchemaUpdateWithLastColumnID(sc, 1)
	staleRaw, err := json.Marshal([]table.Update{staleUpd})
	require.NoError(t, err)
	var staleDecoded table.Updates
	require.NoError(t, json.Unmarshal(staleRaw, &staleDecoded))

	bldr, err := table.NewMetadataBuilder(2)
	require.NoError(t, err)
	require.NoError(t, bldr.SetUUID(uuid.New()))
	require.NoError(t, staleDecoded[0].Apply(bldr))
	require.NoError(t, bldr.SetCurrentSchemaID(-1))
	require.NoError(t, bldr.AddPartitionSpec(iceberg.UnpartitionedSpec, true))
	require.NoError(t, bldr.SetDefaultSpecID(-1))
	require.NoError(t, bldr.AddSortOrder(&table.UnsortedSortOrder))
	require.NoError(t, bldr.SetDefaultSortOrderID(-1))
	require.NoError(t, bldr.SetLoc("s3://warehouse/db/tbl"))

	meta, err := bldr.Build()
	require.NoError(t, err)
	assert.Equal(t, 4, meta.LastColumnID(), "standard add-schema derives last-column-id from schema highest field ID")
	assert.True(t, sc.Equals(meta.CurrentSchema()))

	// Opt-in MetadataBuilder.AddSchemaWithLastColumnID preserves explicit last-column-id.
	optBldr, err := table.NewMetadataBuilder(2)
	require.NoError(t, err)
	require.NoError(t, optBldr.SetUUID(uuid.New()))
	require.NoError(t, optBldr.AddSchemaWithLastColumnID(sc, 12))
	require.NoError(t, optBldr.SetCurrentSchemaID(-1))
	require.NoError(t, optBldr.AddPartitionSpec(iceberg.UnpartitionedSpec, true))
	require.NoError(t, optBldr.SetDefaultSpecID(-1))
	require.NoError(t, optBldr.AddSortOrder(&table.UnsortedSortOrder))
	require.NoError(t, optBldr.SetDefaultSortOrderID(-1))
	require.NoError(t, optBldr.SetLoc("s3://warehouse/db/tbl"))

	optMeta, err := optBldr.Build()
	require.NoError(t, err)
	assert.Equal(t, 12, optMeta.LastColumnID())
}
