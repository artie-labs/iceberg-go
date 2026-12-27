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
	"encoding/json"
	"slices"
	"strconv"
	"testing"

	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/internal/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const stagedDest = "s3://staged-dest/db/clone"

func parseStagedSource(t *testing.T, raw string) Metadata {
	t.Helper()
	source, err := ParseMetadataBytes([]byte(raw))
	require.NoError(t, err)

	return source
}

// The example tables have snapshots, so this also covers dropping table state.
func TestNewStagedMetadataFromSource_ParsedTablesAndUpgrades(t *testing.T) {
	for _, raw := range []string{ExampleTableMetadataV1, ExampleTableMetadataV2, ExampleTableMetadataV3} {
		source := parseStagedSource(t, raw)
		for version := source.FormatVersion(); version <= 3; version++ {
			t.Run("v"+strconv.Itoa(source.FormatVersion())+" to v"+strconv.Itoa(version), func(t *testing.T) {
				for name, opt := range map[string]PreserveMetadataOption{
					"option":   WithPreservedFormatVersion(version),
					"property": WithPreservedProperties(iceberg.Properties{PropertyFormatVersion: strconv.Itoa(version)}),
				} {
					meta, err := NewStagedMetadataFromSource(source, stagedDest, opt)
					require.NoError(t, err, name)
					raw, err := json.Marshal(meta)
					require.NoError(t, err)
					staged := parseStagedSource(t, string(raw))

					assert.Equal(t, version, staged.FormatVersion(), name)
					assert.NotContains(t, staged.Properties(), PropertyFormatVersion)
					assert.True(t, slices.EqualFunc(source.Schemas(), staged.Schemas(), func(a, b *iceberg.Schema) bool {
						return a.ID == b.ID && a.Equals(b)
					}))
					assert.Equal(t, source.CurrentSchema().ID, staged.CurrentSchema().ID)
					assert.True(t, slices.EqualFunc(source.PartitionSpecs(), staged.PartitionSpecs(), iceberg.PartitionSpec.Equals))
					assert.Equal(t, source.DefaultPartitionSpec(), staged.DefaultPartitionSpec())
					assert.Equal(t, source.DefaultSortOrder(), staged.DefaultSortOrder())
					assert.Equal(t, source.LastColumnID(), staged.LastColumnID())
					assert.Equal(t, source.LastSequenceNumber(), staged.LastSequenceNumber())
					assert.Equal(t, source.NextRowID(), staged.NextRowID())

					assert.Empty(t, staged.Snapshots())
					assert.Nil(t, staged.CurrentSnapshot())
					assert.Empty(t, slices.Collect(staged.SnapshotLogs()))
					assert.Empty(t, slices.Collect(staged.PreviousFiles()))
					assert.Empty(t, slices.Collect(staged.Statistics()))
					assert.Empty(t, slices.Collect(staged.PartitionStatistics()))
					for ref := range staged.Refs() {
						assert.Fail(t, "unexpected ref", ref)
					}
				}
			})
		}
	}
	assert.NotEmpty(t, parseStagedSource(t, ExampleTableMetadataV2).Snapshots())
}

func TestNewStagedMetadataFromSource_EncryptionKeys(t *testing.T) {
	builder, err := MetadataBuilderFromBase(parseStagedSource(t, ExampleTableMetadataV3), "")
	require.NoError(t, err)
	for _, id := range []string{"k1", "k2"} {
		require.NoError(t, builder.AddEncryptionKey(EncryptionKey{KeyID: id, EncryptedKeyMetadata: "a2V5"}))
	}
	source, err := builder.Build()
	require.NoError(t, err)

	staged, err := NewStagedMetadataFromSource(source, stagedDest)
	require.NoError(t, err)
	keys := slices.Collect(staged.EncryptionKeys())
	assert.Equal(t, slices.Collect(source.EncryptionKeys()), keys)
	assert.GreaterOrEqual(t, len(keys), 2)
	assert.Empty(t, slices.Collect(staged.PreviousFiles()))
}

func TestNewStagedMetadataFromSource_EqualSchemas(t *testing.T) {
	// Column 2 was added and then dropped, so schemas 0 and 2 are equal.
	id := iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true}
	extra := iceberg.NestedField{ID: 2, Name: "extra", Type: iceberg.PrimitiveTypes.String}
	source, err := NewMetadataPreservingIDs(iceberg.NewSchema(2, id), nil, UnsortedSortOrder, "s3://b/src", nil,
		WithPreservedAdditionalSchemas(iceberg.NewSchema(0, id), iceberg.NewSchema(1, id, extra)))
	require.NoError(t, err)

	staged, err := NewStagedMetadataFromSource(source, stagedDest)
	require.NoError(t, err)
	require.Len(t, staged.Schemas(), 3)
	for i, schema := range staged.Schemas() {
		assert.Equal(t, i, schema.ID)
	}
	assert.Equal(t, 2, staged.CurrentSchema().ID)
}

func TestNewStagedMetadataFromSource_StoredLocation(t *testing.T) {
	source := parseStagedSource(t, ExampleTableMetadataV2)
	for dest, want := range map[string]string{
		" s3://dst/t/ ": "s3://dst/t",
		"s3://dst//":    "s3://dst",
		"/":             "/",
		"file:///":      "file:///",
	} {
		staged, err := NewStagedMetadataFromSource(source, dest)
		require.NoError(t, err, dest)
		assert.Equal(t, want, staged.Location(), dest)
	}
	for _, dest := range []string{"", "  "} {
		_, err := NewStagedMetadataFromSource(source, dest)
		require.ErrorContains(t, err, "destination location")
	}
}

func TestNewStagedMetadataFromSource_FormatVersionAndMarks(t *testing.T) {
	source := parseStagedSource(t, ExampleTableMetadataV2)
	property := func(version string) PreserveMetadataOption {
		return WithPreservedProperties(iceberg.Properties{PropertyFormatVersion: version})
	}

	// The option wins over the property, as in NewMetadataPreservingIDs.
	staged, err := NewStagedMetadataFromSource(source, stagedDest, WithPreservedFormatVersion(3), property("2"),
		WithPreservedLastColumnID(100), WithPreservedLastPartitionID(2000),
		WithPreservedLastSequenceNumber(source.LastSequenceNumber()-1), WithPreservedNextRowID(7))
	require.NoError(t, err)
	assert.Equal(t, 3, staged.FormatVersion())
	assert.Equal(t, 100, staged.LastColumnID())
	assert.Equal(t, 2000, *staged.LastPartitionSpecID())
	assert.Equal(t, source.LastSequenceNumber(), staged.LastSequenceNumber(), "a lower mark has no effect")
	assert.EqualValues(t, 7, staged.NextRowID())

	for name, tc := range map[string]struct {
		opt  PreserveMetadataOption
		want error
	}{
		"property downgrade": {property("1"), iceberg.ErrInvalidArgument},
		"option downgrade":   {WithPreservedFormatVersion(1), iceberg.ErrInvalidArgument},
		"invalid property":   {property("two"), iceberg.ErrInvalidFormatVersion},
		"next-row-id on v2":  {WithPreservedNextRowID(1), iceberg.ErrInvalidArgument},
		"source UUID":        {WithPreservedTableUUID(source.TableUUID()), iceberg.ErrInvalidArgument},
	} {
		_, err := NewStagedMetadataFromSource(source, stagedDest, tc.opt)
		require.ErrorIs(t, err, tc.want, name)
	}
	_, err = NewStagedMetadataFromSource(nil, stagedDest)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)

	want := uuid.New()
	staged, err = NewStagedMetadataFromSource(source, stagedDest, WithPreservedTableUUID(want))
	require.NoError(t, err)
	assert.Equal(t, want, staged.TableUUID())
}
