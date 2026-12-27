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
	"github.com/artie-labs/iceberg-go/internal/uuid"
	"github.com/artie-labs/iceberg-go/table"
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
	assert.NotEqual(t, uuid.UUID{}, parsed.TableUUID())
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

func TestNewStagedMetadataFromSource_FormatVersionsEvolvedSpecsAndProps(t *testing.T) {
	nameMapping := `[{"field-id":1,"names":["id"]}]`

	for _, formatVersion := range []int{1, 2, 3} {
		t.Run("v"+string(rune('0'+formatVersion)), func(t *testing.T) {
			histSchema, curSchema := buildRichNestedSourceSchemas(formatVersion >= 3)
			srcUUID := uuid.New()
			bldr, err := table.NewMetadataBuilder(formatVersion)
			require.NoError(t, err)
			require.NoError(t, bldr.SetUUID(srcUUID))
			require.NoError(t, bldr.SetLoc("s3://warehouse/db/source"))

			if formatVersion >= 2 {
				require.NoError(t, bldr.AddSchema(histSchema))
				require.NoError(t, bldr.SetCurrentSchemaID(histSchema.ID))
			}

			// Spec 0: for v1 sequential IDs starting at 1000; for v2/v3 evolved spec on dropped col 3.
			var spec0, spec1 iceberg.PartitionSpec
			if formatVersion == 1 {
				// Column defaults need v3, and v1 needs sequential partition field IDs.
				v1Schema := iceberg.NewSchemaWithIdentifiers(0, []int{1},
					iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
					iceberg.NestedField{ID: 5, Name: "event_ts", Type: iceberg.PrimitiveTypes.TimestampTz, Required: false},
					iceberg.NestedField{
						ID:       10,
						Name:     "meta",
						Required: true,
						Type: iceberg.NewStructType(
							iceberg.NestedField{ID: 12, Name: "tenant_id", Type: iceberg.PrimitiveTypes.String, Required: true},
						),
					},
				)
				require.NoError(t, bldr.AddSchema(v1Schema))
				require.NoError(t, bldr.SetCurrentSchemaID(v1Schema.ID))
				require.NoError(t, bldr.SetLastColumnID(20))

				f1000 := 1000
				f1001 := 1001
				spec0, err = iceberg.NewPartitionSpecOpts(
					iceberg.WithSpecID(0),
					iceberg.AddPartitionFieldBySourceID(1, "id_bucket", iceberg.BucketTransform{NumBuckets: 8}, v1Schema, &f1000),
				)
				require.NoError(t, err)
				spec1, err = iceberg.NewPartitionSpecOpts(
					iceberg.WithSpecID(1),
					iceberg.AddPartitionFieldBySourceID(1, "id_bucket", iceberg.VoidTransform{}, v1Schema, &f1000),
					iceberg.AddPartitionFieldBySourceID(5, "event_day", iceberg.DayTransform{}, v1Schema, &f1001),
				)
				require.NoError(t, err)
				require.NoError(t, bldr.AddPartitionSpecPreservingID(&spec0))
				require.NoError(t, bldr.AddPartitionSpecPreservingID(&spec1))
				require.NoError(t, bldr.SetDefaultSpecID(spec1.ID()))
				require.NoError(t, bldr.SetLastPartitionID(1001))
			} else {
				f1000 := 1000
				spec0, err = iceberg.NewPartitionSpecOpts(
					iceberg.WithSpecID(0),
					iceberg.AddPartitionFieldBySourceID(3, "legacy_region", iceberg.IdentityTransform{}, histSchema, &f1000),
				)
				require.NoError(t, err)
				require.NoError(t, bldr.AddPartitionSpecPreservingID(&spec0))

				require.NoError(t, bldr.AddSchemaWithLastColumnID(curSchema, 31))
				require.NoError(t, bldr.SetCurrentSchemaID(curSchema.ID))

				f1004 := 1004
				spec1, err = iceberg.NewPartitionSpecOpts(
					iceberg.WithSpecID(2),
					iceberg.AddPartitionFieldBySourceID(5, "event_day", iceberg.DayTransform{}, curSchema, &f1004),
				)
				require.NoError(t, err)
				require.NoError(t, bldr.AddPartitionSpecPreservingID(&spec1))
				require.NoError(t, bldr.SetDefaultSpecID(spec1.ID()))
				require.NoError(t, bldr.SetLastPartitionID(1008))
			}

			order0 := table.UnsortedSortOrder
			order2, err := table.NewSortOrder(2, []table.SortField{
				{SourceIDs: []int{1}, Transform: iceberg.IdentityTransform{}, Direction: table.SortDESC, NullOrder: table.NullsLast},
			})
			require.NoError(t, err)
			require.NoError(t, bldr.AddSortOrderPreservingID(&order0))
			require.NoError(t, bldr.AddSortOrderPreservingID(&order2))
			require.NoError(t, bldr.SetDefaultSortOrderID(2))

			if formatVersion >= 2 {
				require.NoError(t, bldr.SetLastSequenceNumber(17))
			}
			if formatVersion >= 3 {
				require.NoError(t, bldr.SetNextRowID(250))
				require.NoError(t, bldr.AddEncryptionKey(table.EncryptionKey{
					KeyID:                "k1",
					EncryptedKeyMetadata: "a2V5LW1ldGE=",
				}))
			}

			require.NoError(t, bldr.SetProperties(iceberg.Properties{
				// Compatible properties that MUST be preserved:
				table.DefaultNameMappingKey: nameMapping,
				table.ParquetCompressionKey: "zstd",
				table.WriteDeleteModeKey:    table.WriteModeMergeOnRead,
				"app.custom.tag":            "keep-me",

				// Incompatible properties that MUST be excluded:
				table.WriteDataPathKey:         "s3://warehouse/db/source/custom-data",
				table.WriteMetadataPathKey:     "s3://warehouse/db/source/custom-meta",
				table.WriteMetadataLocationKey: "s3://warehouse/db/source/meta-loc",
				"location":                     "s3://warehouse/db/source",
				"s3.access-key-id":             "AKIASECRET",
				"s3.secret-access-key":         "super-secret",
				"fs.s3a.secret.key":            "hadoop-secret",
				"fs.s3a.access.key":            "hadoop-access",
				"fs.azure.account.key":         "azure-secret",
				"fs.gs.auth.service.account":   "gs-secret",
				"hadoop.security.auth":         "kerberos",
				"gcs.jsonkey":                  "{}",
				"adls.token":                   "tok",
				"token":                        "bearer",
				"credential":                   "user:pass",
				"owner":                        "alice",
				"created-by":                   "etl-bot",
				"table_type":                   "ICEBERG",
				"maintenance.last-compaction":  "12345",
				"artie.maintenance.cursor":     "abc",
				"compaction.lock":              "locked",
				"clone.source-uuid":            srcUUID.String(),
				"internal.state":               "x",
				"_private.flag":                "1",
			}))

			sourceMeta, err := bldr.Build()
			require.NoError(t, err)

			destMeta, err := table.NewStagedMetadataFromSource(sourceMeta, "s3://warehouse/db/source_clone")
			require.NoError(t, err)

			// Verify fresh UUID & non-overlapping destination location.
			assert.NotEqual(t, uuid.UUID{}, destMeta.TableUUID())
			assert.NotEqual(t, sourceMeta.TableUUID(), destMeta.TableUUID())
			assert.Equal(t, "s3://warehouse/db/source_clone", destMeta.Location())
			assert.Equal(t, formatVersion, destMeta.FormatVersion())

			// Verify exact schemas & nested field IDs.
			require.Len(t, destMeta.Schemas(), len(sourceMeta.Schemas()))
			assert.Equal(t, sourceMeta.CurrentSchema().ID, destMeta.CurrentSchema().ID)
			assert.True(t, sourceMeta.CurrentSchema().Equals(destMeta.CurrentSchema()))
			assert.Equal(t, sourceMeta.LastColumnID(), destMeta.LastColumnID())

			// Verify multi-spec partition history, exact spec IDs, field IDs, transforms, and high-water mark.
			require.Len(t, destMeta.PartitionSpecs(), len(sourceMeta.PartitionSpecs()))
			assert.Equal(t, sourceMeta.DefaultPartitionSpec(), destMeta.DefaultPartitionSpec())
			for _, srcSpec := range sourceMeta.PartitionSpecs() {
				gotSpec := destMeta.PartitionSpecByID(srcSpec.ID())
				require.NotNil(t, gotSpec, "missing spec ID %d", srcSpec.ID())
				assert.True(t, srcSpec.Equals(*gotSpec), "spec ID %d mismatch", srcSpec.ID())
			}
			require.NotNil(t, destMeta.LastPartitionSpecID())
			assert.Equal(t, *sourceMeta.LastPartitionSpecID(), *destMeta.LastPartitionSpecID())

			// Verify sort orders & sort order IDs.
			require.Len(t, destMeta.SortOrders(), len(sourceMeta.SortOrders()))
			assert.Equal(t, sourceMeta.DefaultSortOrder(), destMeta.DefaultSortOrder())
			assert.True(t, sourceMeta.SortOrder().Equals(destMeta.SortOrder()))

			// Verify high-water marks.
			assert.Equal(t, sourceMeta.LastSequenceNumber(), destMeta.LastSequenceNumber())
			assert.Equal(t, sourceMeta.NextRowID(), destMeta.NextRowID())

			// Verify properties filtering.
			gotProps := destMeta.Properties()
			assert.Equal(t, nameMapping, gotProps[table.DefaultNameMappingKey])
			assert.Equal(t, "zstd", gotProps[table.ParquetCompressionKey])
			assert.Equal(t, table.WriteModeMergeOnRead, gotProps[table.WriteDeleteModeKey])
			assert.Equal(t, "keep-me", gotProps["app.custom.tag"])
			for _, excluded := range []string{
				table.WriteDataPathKey, table.WriteMetadataPathKey, table.WriteMetadataLocationKey,
				"location", "s3.access-key-id", "s3.secret-access-key",
				"fs.s3a.secret.key", "fs.s3a.access.key", "fs.azure.account.key",
				"fs.gs.auth.service.account", "hadoop.security.auth",
				"gcs.jsonkey", "adls.token",
				"token", "credential", "owner", "created-by", "table_type",
				"maintenance.last-compaction", "artie.maintenance.cursor", "compaction.lock",
				"clone.source-uuid", "internal.state", "_private.flag",
			} {
				assert.NotContains(t, gotProps, excluded, "excluded property %q leaked into cloned metadata", excluded)
			}

			// Verify no snapshots, refs, or logs were copied.
			assert.Empty(t, destMeta.Snapshots())
			assert.Nil(t, destMeta.CurrentSnapshot())

			// Verify future schema & spec evolutions allocate strictly past preserved high-water marks!
			dstTable := table.New(table.Identifier{"db", "source_clone"}, destMeta, "", nil, nil)
			txn := dstTable.NewTransaction()
			require.NoError(t, txn.UpdateSchema(true, false).AddColumn([]string{"new_col"}, iceberg.PrimitiveTypes.Int32, "", false, nil).Commit())
			require.NoError(t, txn.UpdateSpec(true).AddField("id", iceberg.TruncateTransform{Width: 4}, "id_trunc").Commit())
			staged, err := txn.StagedTable()
			require.NoError(t, err)

			newCol, ok := staged.Schema().FindFieldByName("new_col")
			require.True(t, ok)
			assert.Equal(t, sourceMeta.LastColumnID()+1, newCol.ID, "new column must allocate after preserved last-column-id")

			var newPartField *iceberg.PartitionField
			stagedSpec := staged.Spec()
			for _, f := range stagedSpec.Fields() {
				if f.Name == "id_trunc" {
					fc := f
					newPartField = &fc
				}
			}
			require.NotNil(t, newPartField)
			if formatVersion >= 2 {
				assert.Equal(t, *sourceMeta.LastPartitionSpecID()+1, newPartField.FieldID,
					"new partition field must allocate after preserved last-partition-id")
			}

			// Verify StagedCreateUpdatesFromMetadata produces valid JSON updates.
			updates := table.StagedCreateUpdatesFromMetadata(destMeta)
			require.NotEmpty(t, updates)
			rawUpdates, err := json.Marshal(updates)
			require.NoError(t, err)
			var decoded table.Updates
			require.NoError(t, json.Unmarshal(rawUpdates, &decoded))
			assert.Len(t, decoded, len(updates))
		})
	}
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

	// NewStagedMetadataFromSource also enforces path-property non-overlap.
	sc := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true})
	srcMeta, err := table.NewMetadata(sc, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, srcLoc, srcProps)
	require.NoError(t, err)
	_, err = table.NewStagedMetadataFromSource(srcMeta, "s3a://warehouse/shared/src_data")
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	_, err = table.NewStagedMetadataFromSource(
		srcMeta, "s3://warehouse/db/dst",
		table.WithPreservedProperties(iceberg.Properties{table.WriteMetadataPathKey: "s3://warehouse/shared/src_meta/v2"}),
	)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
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

func TestApplyStagedUpdates_MinusOneMatchesWireOrder(t *testing.T) {
	sc0 := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false},
	)
	sc1 := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false},
		iceberg.NestedField{ID: 3, Name: "ts", Type: iceberg.PrimitiveTypes.TimestampTz, Required: false},
	)
	f1000 := 1000
	spec0 := iceberg.UnpartitionedSpec.Clone()
	spec1, err := iceberg.NewPartitionSpecOpts(
		iceberg.WithSpecID(1),
		iceberg.AddPartitionFieldBySourceID(1, "id_id", iceberg.IdentityTransform{}, sc1, &f1000),
	)
	require.NoError(t, err)
	order0 := table.UnsortedSortOrder
	order1, err := table.NewSortOrder(1, []table.SortField{
		{SourceIDs: []int{1}, Transform: iceberg.IdentityTransform{}, Direction: table.SortASC, NullOrder: table.NullsFirst},
	})
	require.NoError(t, err)

	// Build base where current/default IDs are 0 while highest IDs are 1!
	base, err := table.NewMetadataPreservingIDs(
		sc0, &spec0, order0, "s3://warehouse/db/tbl", nil,
		table.WithPreservedFormatVersion(2),
		table.WithPreservedAdditionalSchemas(sc1),
		table.WithPreservedAdditionalPartitionSpecs(spec1),
		table.WithPreservedAdditionalSortOrders(order1),
	)
	require.NoError(t, err)
	require.Equal(t, 0, base.CurrentSchema().ID)
	require.Equal(t, 0, base.DefaultPartitionSpec())
	require.Equal(t, 0, base.DefaultSortOrder())

	extraUpdates := []table.Update{
		table.NewSetCurrentSchemaUpdate(-1),
		table.NewSetDefaultSpecUpdate(-1),
		table.NewSetDefaultSortOrderUpdate(-1),
	}

	localApplied, err := table.ApplyStagedUpdates(base, extraUpdates)
	require.NoError(t, err)

	// Replay the full wire sequence (base updates + extraUpdates) from empty.
	allWire := append(table.StagedCreateUpdatesFromMetadata(base), extraUpdates...)
	raw, err := json.Marshal(allWire)
	require.NoError(t, err)
	var decoded table.Updates
	require.NoError(t, json.Unmarshal(raw, &decoded))
	bldr, err := table.NewMetadataBuilder(1)
	require.NoError(t, err)
	for _, u := range decoded {
		require.NoError(t, u.Apply(bldr))
	}
	wireApplied, err := bldr.Build()
	require.NoError(t, err)

	assert.Equal(t, wireApplied.CurrentSchema().ID, localApplied.CurrentSchema().ID)
	assert.Equal(t, 1, localApplied.CurrentSchema().ID)
	assert.Equal(t, wireApplied.DefaultPartitionSpec(), localApplied.DefaultPartitionSpec())
	assert.Equal(t, 1, localApplied.DefaultPartitionSpec())
	assert.Equal(t, wireApplied.DefaultSortOrder(), localApplied.DefaultSortOrder())
	assert.Equal(t, 1, localApplied.DefaultSortOrder())
}

func TestValidateAndVerifyStagedCreateRESTParity(t *testing.T) {
	sc0 := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "drop_me", Type: iceberg.PrimitiveTypes.String, Required: false},
		iceberg.NestedField{ID: 3, Name: "val", Type: iceberg.PrimitiveTypes.String, Required: false},
	)
	sc1 := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 3, Name: "val", Type: iceberg.PrimitiveTypes.String, Required: false},
		iceberg.NestedField{ID: 4, Name: "extra", Type: iceberg.PrimitiveTypes.Int32, Required: false},
	)
	f1000 := 1000
	spec0, err := iceberg.NewPartitionSpecOpts(
		iceberg.WithSpecID(0),
		iceberg.AddPartitionFieldBySourceID(2, "drop_me", iceberg.IdentityTransform{}, sc0, &f1000),
	)
	require.NoError(t, err)
	f1001 := 1001
	spec1, err := iceberg.NewPartitionSpecOpts(
		iceberg.WithSpecID(1),
		iceberg.AddPartitionFieldBySourceID(1, "id", iceberg.IdentityTransform{}, sc1, &f1001),
	)
	require.NoError(t, err)
	order0 := table.UnsortedSortOrder
	order1, err := table.NewSortOrder(1, []table.SortField{
		{SourceIDs: []int{1}, Transform: iceberg.IdentityTransform{}, Direction: table.SortASC, NullOrder: table.NullsFirst},
	})
	require.NoError(t, err)

	// Passing case: sequential IDs, no elevated high-water marks, compatible phase-1 base.
	validTarget, err := table.NewMetadataPreservingIDs(
		sc1, &spec1, order1, "s3://warehouse/db/dst", nil,
		table.WithPreservedFormatVersion(2),
		table.WithPreservedAdditionalSchemas(sc0),
		table.WithPreservedAdditionalPartitionSpecs(spec0),
		table.WithPreservedAdditionalSortOrders(order0),
	)
	require.NoError(t, err)
	require.NoError(t, table.ValidateStagedCreateRESTPreservation(validTarget))

	phase1Base, err := table.NewMetadataWithUUID(sc0, &spec0, order0, "s3://warehouse/db/dst", nil, validTarget.TableUUID())
	require.NoError(t, err)
	verified, err := table.VerifyStagedCreateRESTParity(phase1Base, validTarget, table.StagedCreateUpdatesFromMetadata(validTarget))
	require.NoError(t, err)
	assert.Equal(t, validTarget.CurrentSchema().ID, verified.CurrentSchema().ID)
	assert.True(t, validTarget.CurrentSchema().Equals(verified.CurrentSchema()))
	assert.Equal(t, validTarget.DefaultPartitionSpec(), verified.DefaultPartitionSpec())
	assert.Equal(t, validTarget.DefaultSortOrder(), verified.DefaultSortOrder())

	// Fail closed: phase-1 server renumbered schema 0 field IDs -> collision!
	gapSc0 := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 2, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 7, Name: "val", Type: iceberg.PrimitiveTypes.String, Required: false},
	)
	gapTarget, err := table.NewMetadataPreservingIDs(gapSc0, iceberg.UnpartitionedSpec, order0, "s3://warehouse/db/dst", nil)
	require.NoError(t, err)
	renumberedPhase1, err := table.NewMetadataWithUUID(gapSc0, iceberg.UnpartitionedSpec, order0, "s3://warehouse/db/dst", nil, gapTarget.TableUUID())
	require.NoError(t, err)
	_, err = table.VerifyStagedCreateRESTParity(renumberedPhase1, gapTarget, table.StagedCreateUpdatesFromMetadata(gapTarget))
	require.ErrorIs(t, err, table.ErrStagedCreatePreservationUnsupported)
	require.ErrorContains(t, err, "phase-1 staged metadata")

	// Fail closed cases in ValidateStagedCreateRESTPreservation.
	t.Run("elevated last-column-id", func(t *testing.T) {
		m, err := table.NewMetadataPreservingIDs(sc0, iceberg.UnpartitionedSpec, order0, "s3://warehouse/db/dst", nil, table.WithPreservedLastColumnID(10))
		require.NoError(t, err)
		assert.ErrorIs(t, table.ValidateStagedCreateRESTPreservation(m), table.ErrStagedCreatePreservationUnsupported)
		assert.ErrorContains(t, table.ValidateStagedCreateRESTPreservation(m), "last-column-id 10 exceeds")
	})
	t.Run("elevated last-partition-id", func(t *testing.T) {
		m, err := table.NewMetadataPreservingIDs(sc0, &spec0, order0, "s3://warehouse/db/dst", nil, table.WithPreservedLastPartitionID(1005))
		require.NoError(t, err)
		assert.ErrorIs(t, table.ValidateStagedCreateRESTPreservation(m), table.ErrStagedCreatePreservationUnsupported)
		assert.ErrorContains(t, table.ValidateStagedCreateRESTPreservation(m), "last-partition-id 1005 exceeds")
	})
	t.Run("non-zero last-sequence-number", func(t *testing.T) {
		m, err := table.NewMetadataPreservingIDs(sc0, iceberg.UnpartitionedSpec, order0, "s3://warehouse/db/dst", nil, table.WithPreservedLastSequenceNumber(5))
		require.NoError(t, err)
		assert.ErrorIs(t, table.ValidateStagedCreateRESTPreservation(m), table.ErrStagedCreatePreservationUnsupported)
		assert.ErrorContains(t, table.ValidateStagedCreateRESTPreservation(m), "last-sequence-number 5")
	})
	t.Run("non-zero v3 next-row-id", func(t *testing.T) {
		m, err := table.NewMetadataPreservingIDs(sc0, iceberg.UnpartitionedSpec, order0, "s3://warehouse/db/dst", nil,
			table.WithPreservedFormatVersion(3), table.WithPreservedNextRowID(100))
		require.NoError(t, err)
		assert.ErrorIs(t, table.ValidateStagedCreateRESTPreservation(m), table.ErrStagedCreatePreservationUnsupported)
		assert.ErrorContains(t, table.ValidateStagedCreateRESTPreservation(m), "next-row-id 100")
	})
	t.Run("sparse schema IDs", func(t *testing.T) {
		sc2 := iceberg.NewSchema(2, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true})
		m, err := table.NewMetadataPreservingIDs(sc2, iceberg.UnpartitionedSpec, order0, "s3://warehouse/db/dst", nil, table.WithPreservedAdditionalSchemas(sc0))
		require.NoError(t, err)
		assert.ErrorIs(t, table.ValidateStagedCreateRESTPreservation(m), table.ErrStagedCreatePreservationUnsupported)
		assert.ErrorContains(t, table.ValidateStagedCreateRESTPreservation(m), "non-sequential schema ID")
	})
	t.Run("sparse partition spec IDs", func(t *testing.T) {
		spec3, err := iceberg.NewPartitionSpecOpts(
			iceberg.WithSpecID(3),
			iceberg.AddPartitionFieldBySourceID(1, "id", iceberg.IdentityTransform{}, sc0, &f1001),
		)
		require.NoError(t, err)
		m, err := table.NewMetadataPreservingIDs(sc0, &spec3, order0, "s3://warehouse/db/dst", nil, table.WithPreservedAdditionalPartitionSpecs(spec0))
		require.NoError(t, err)
		assert.ErrorIs(t, table.ValidateStagedCreateRESTPreservation(m), table.ErrStagedCreatePreservationUnsupported)
		assert.ErrorContains(t, table.ValidateStagedCreateRESTPreservation(m), "non-sequential partition spec ID")
	})
	t.Run("sparse sort order IDs", func(t *testing.T) {
		order5, err := table.NewSortOrder(5, []table.SortField{
			{SourceIDs: []int{1}, Transform: iceberg.IdentityTransform{}, Direction: table.SortASC, NullOrder: table.NullsFirst},
		})
		require.NoError(t, err)
		m, err := table.NewMetadataPreservingIDs(sc0, iceberg.UnpartitionedSpec, order5, "s3://warehouse/db/dst", nil, table.WithPreservedAdditionalSortOrders(order0))
		require.NoError(t, err)
		assert.ErrorIs(t, table.ValidateStagedCreateRESTPreservation(m), table.ErrStagedCreatePreservationUnsupported)
		assert.ErrorContains(t, table.ValidateStagedCreateRESTPreservation(m), "non-sequential sort order ID")
	})
}

func TestNewStagedMetadataFromSource_RejectsInvalidInputs(t *testing.T) {
	sc := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true})
	src, err := table.NewMetadata(sc, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "s3://warehouse/db/src", nil)
	require.NoError(t, err)

	// Overlapping location rejected.
	_, err = table.NewStagedMetadataFromSource(src, "s3://warehouse/db/src")
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)

	// Reusing source UUID rejected.
	_, err = table.NewStagedMetadataFromSource(src, "s3://warehouse/db/dst", table.WithPreservedTableUUID(src.TableUUID()))
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)

	// Format version downgrade rejected.
	_, err = table.NewStagedMetadataFromSource(src, "s3://warehouse/db/dst", table.WithPreservedFormatVersion(1))
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
}
