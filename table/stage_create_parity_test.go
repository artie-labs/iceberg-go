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
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidateStagedCreateRESTPreservation_RejectsUnreproducible(t *testing.T) {
	partition := func(sourceID, fieldID int, name string) iceberg.PartitionField {
		return iceberg.PartitionField{SourceIDs: []int{sourceID}, FieldID: fieldID, Name: name}
	}
	unsorted := table.UnsortedSortOrder
	for name, tc := range map[string]struct {
		schema *iceberg.Schema
		spec   iceberg.PartitionSpec
		order  table.SortOrder
		opts   []table.PreserveMetadataOption
		want   string
	}{
		"equal schemas": {
			preservedSchema(2, 1), preservedSpec(0), unsorted,
			[]table.PreserveMetadataOption{table.WithPreservedAdditionalSchemas(preservedSchema(0, 1), preservedSchema(1, 1, 2))},
			"schemas 0 and 2 are equal",
		},
		"equal partition specs": {
			preservedSchema(0, 1), preservedSpec(2), unsorted,
			[]table.PreserveMetadataOption{table.WithPreservedAdditionalPartitionSpecs(preservedSpec(0), preservedSpec(1, partition(1, 1000, "id")))},
			"partition specs 0 and 2",
		},
		"partition specs differing only in field ID": {
			preservedSchema(0, 1), preservedSpec(1, partition(1, 1001, "id")), unsorted,
			[]table.PreserveMetadataOption{table.WithPreservedAdditionalPartitionSpecs(preservedSpec(0, partition(1, 1000, "id")))},
			"partition specs 0 and 1",
		},
		"equal sort orders": {
			preservedSchema(0, 1, 2), preservedSpec(0), preservedOrder(t, 3, 1),
			[]table.PreserveMetadataOption{table.WithPreservedAdditionalSortOrders(preservedOrder(t, 1, 1), preservedOrder(t, 2, 2))},
			"sort order count mismatch",
		},
		"spec on a column in no schema": {
			preservedSchema(0, 1, 4), preservedSpec(0), unsorted,
			[]table.PreserveMetadataOption{table.WithPreservedAdditionalPartitionSpecs(preservedSpec(1, partition(3, 1000, "region")))},
			"cannot find source column",
		},
		"sort order on a column in no schema": {
			preservedSchema(0, 1, 4), preservedSpec(0), unsorted,
			[]table.PreserveMetadataOption{table.WithPreservedAdditionalSortOrders(preservedOrder(t, 1, 3))},
			"not compatible",
		},
	} {
		t.Run(name, func(t *testing.T) {
			meta, err := table.NewMetadataPreservingIDs(tc.schema, &tc.spec, tc.order, preservedLoc, nil, tc.opts...)
			require.NoError(t, err)
			err = table.ValidateStagedCreateRESTPreservation(meta)
			require.ErrorIs(t, err, table.ErrStagedCreatePreservationUnsupported)
			require.ErrorContains(t, err, tc.want)
		})
	}

	t.Run("snapshots", func(t *testing.T) {
		// A v1 table keeps last-sequence-number 0, so only the snapshot gives it away.
		spec := preservedSpec(0)
		meta, err := table.NewMetadataPreservingIDs(preservedSchema(0, 1), &spec, unsorted, preservedLoc, nil,
			table.WithPreservedFormatVersion(1))
		require.NoError(t, err)
		require.NoError(t, table.ValidateStagedCreateRESTPreservation(meta))
		snapshot := table.Snapshot{SnapshotID: 1, TimestampMs: time.Now().UnixMilli(), ManifestList: preservedLoc + "/metadata/snap-1.avro"}
		_, err = table.VerifyStagedCreateRESTParity(nil, meta,
			append(table.StagedCreateUpdatesFromMetadata(meta), table.NewAddSnapshotUpdate(&snapshot)))
		require.ErrorContains(t, err, "1 snapshots")
		builder, err := table.MetadataBuilderFromBase(meta, "")
		require.NoError(t, err)
		require.NoError(t, builder.AddSnapshot(&snapshot))
		meta, err = builder.Build()
		require.NoError(t, err)
		require.ErrorContains(t, table.ValidateStagedCreateRESTPreservation(meta), "1 snapshots")
	})
}

func TestVerifyStagedCreateRESTParity_EmptyBaseAndCommitted(t *testing.T) {
	build := func(keyMetadata string, props iceberg.Properties, columns ...int) table.Metadata {
		spec := preservedSpec(0)
		meta, err := table.NewMetadataPreservingIDs(preservedSchema(0, columns...), &spec, table.UnsortedSortOrder,
			preservedLoc, props, table.WithPreservedFormatVersion(3), table.WithPreservedTableUUID([16]byte{1}))
		require.NoError(t, err)
		builder, err := table.MetadataBuilderFromBase(meta, "")
		require.NoError(t, err)
		require.NoError(t, builder.AddEncryptionKey(table.EncryptionKey{KeyID: "k1", EncryptedKeyMetadata: keyMetadata}))
		meta, err = builder.Build()
		require.NoError(t, err)

		return meta
	}
	target := build("a2V5", iceberg.Properties{"tag": "keep"}, 1, 3)
	updates := table.StagedCreateUpdatesFromMetadata(target)

	verified, err := table.VerifyStagedCreateRESTParity(nil, target, updates)
	require.NoError(t, err)
	assert.Equal(t, metadataFields(t, target), metadataFields(t, verified))

	// The updates must set exactly the target's properties, but a committed table
	// may also have properties that the server added.
	extra := table.NewSetPropertiesUpdate(iceberg.Properties{"extra": "x"})
	_, err = table.VerifyStagedCreateRESTParity(nil, target, append(updates, extra))
	require.ErrorContains(t, err, "table properties mismatch")
	require.NoError(t, table.VerifyCommittedPreservedMetadata(target, build("a2V5", iceberg.Properties{"tag": "keep", "extra": "x"}, 1, 3)))

	for want, committed := range map[string]table.Metadata{
		"required":          nil,
		"table property":    build("a2V5", nil, 1, 3),
		"encryption key":    build("b3RoZXI=", iceberg.Properties{"tag": "keep"}, 1, 3),
		"schema at index 0": build("a2V5", iceberg.Properties{"tag": "keep"}, 1, 2),
	} {
		err := table.VerifyCommittedPreservedMetadata(target, committed)
		require.ErrorIs(t, err, table.ErrStagedCreatePreservationUnsupported)
		require.ErrorContains(t, err, want)
	}
}

func TestValidateStagedCreateRESTPreservation_V1WithoutLastPartitionID(t *testing.T) {
	spec := preservedSpec(0, iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "id"})
	meta, err := table.NewMetadataPreservingIDs(preservedSchema(0, 1), &spec, table.UnsortedSortOrder, preservedLoc, nil,
		table.WithPreservedFormatVersion(1))
	require.NoError(t, err)
	fields := metadataFields(t, meta)
	delete(fields, "last-partition-id")
	fields["last-updated-ms"] = 1
	raw, err := json.Marshal(fields)
	require.NoError(t, err)
	parsed, err := table.ParseMetadataBytes(raw)
	require.NoError(t, err)
	require.NoError(t, table.ValidateStagedCreateRESTPreservation(parsed))
}

func TestVerifyCommittedPreservedMetadata_SchemasAndIDs(t *testing.T) {
	decimal := func(unscaled int64) iceberg.Decimal {
		return iceberg.Decimal{Val: decimal128.FromI64(unscaled), Scale: 2}
	}
	schema := func(id int, identifiers []int, prices ...any) *iceberg.Schema {
		return iceberg.NewSchemaWithIdentifiers(id, identifiers,
			iceberg.NestedField{ID: 1, Name: "a", Type: iceberg.PrimitiveTypes.Int32, Required: true, InitialDefault: int32(5)},
			iceberg.NestedField{ID: 2, Name: "b", Type: iceberg.PrimitiveTypes.Int32, Required: true},
			iceberg.NestedField{
				ID: 3, Name: "prices", InitialDefault: prices,
				Type: iceberg.NewListType(4, iceberg.MustDecimalTypeOf(9, 2), false),
			})
	}
	build := func(schema *iceberg.Schema, specID, orderID int) table.Metadata {
		spec := preservedSpec(specID, iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "a"})
		meta, err := table.NewMetadataPreservingIDs(schema, &spec, preservedOrder(t, orderID, 1), preservedLoc, nil,
			table.WithPreservedFormatVersion(3), table.WithPreservedTableUUID([16]byte{1}))
		require.NoError(t, err)

		return meta
	}
	target := build(schema(0, []int{1, 2}, decimal(1420)), 0, 1)
	require.NoError(t, table.ValidateStagedCreateRESTPreservation(target))
	// Identifier field IDs are a set, and defaults change Go type when parsed.
	require.NoError(t, table.VerifyCommittedPreservedMetadata(target, reparse(t, build(schema(0, []int{2, 1}, decimal(1420)), 0, 1))))

	for want, committed := range map[string]table.Metadata{
		"want ID 0, got ID 3":                                 build(schema(3, []int{1, 2}, decimal(1420)), 0, 1),
		"schema at index 0":                                   build(schema(0, []int{1, 2}, decimal(99)), 0, 1),
		"partition spec at index 0":                           build(schema(0, []int{1, 2}, decimal(1420)), 4, 1),
		"sort order at index 0 mismatch: want ID 1, got ID 7": build(schema(0, []int{1, 2}, decimal(1420)), 0, 7),
	} {
		require.ErrorContains(t, table.VerifyCommittedPreservedMetadata(target, committed), want)
	}

	merged, err := table.NewMetadataPreservingIDs(schema(1, []int{2, 1}, decimal(1420)), iceberg.UnpartitionedSpec, table.UnsortedSortOrder,
		preservedLoc, nil, table.WithPreservedFormatVersion(3),
		table.WithPreservedAdditionalSchemas(schema(0, []int{1, 2}, decimal(1420))))
	require.NoError(t, err)
	require.ErrorContains(t, table.ValidateStagedCreateRESTPreservation(merged), "schemas 0 and 1 are equal")
}

func TestVerifyStagedCreateRESTParity_Phase1Base(t *testing.T) {
	build := func(uuid byte, identifiers ...int) table.Metadata {
		spec := preservedSpec(0)
		meta, err := table.NewMetadataPreservingIDs(iceberg.NewSchemaWithIdentifiers(0, identifiers,
			iceberg.NestedField{ID: 1, Name: "a", Type: iceberg.PrimitiveTypes.Int32, Required: true, InitialDefault: int32(5)},
			iceberg.NestedField{ID: 2, Name: "b", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		), &spec, table.UnsortedSortOrder, preservedLoc, nil,
			table.WithPreservedFormatVersion(3), table.WithPreservedTableUUID([16]byte{uuid}))
		require.NoError(t, err)

		return meta
	}
	target := build(1, 1, 2)
	updates := table.StagedCreateUpdatesFromMetadata(target)

	// A server may return the identifier field IDs in another order.
	base := reparse(t, build(1, 2, 1))
	verified, err := table.VerifyStagedCreateRESTParity(base, target, updates)
	require.NoError(t, err)
	assert.Len(t, verified.Schemas(), 1)
	assert.Equal(t, []int{2, 1}, base.CurrentSchema().IdentifierFieldIDs(), "the base must not change")

	builder, err := table.MetadataBuilderFromBase(base, "")
	require.NoError(t, err)
	require.NoError(t, builder.SetStatistics(table.StatisticsFile{SnapshotID: 1, StatisticsPath: "s3://b/stats"}))
	withState, err := builder.Build()
	require.NoError(t, err)
	_, err = table.VerifyStagedCreateRESTParity(withState, target, updates)
	require.ErrorIs(t, err, table.ErrStagedCreatePreservationUnsupported)
	require.ErrorContains(t, err, "phase-1 staged metadata: ")
	require.ErrorContains(t, err, "1 statistics files")
}

func TestVerifyCommittedPreservedMetadata_EquivalentForms(t *testing.T) {
	build := func(props iceberg.Properties) string {
		spec := preservedSpec(0)
		meta, err := table.NewMetadataPreservingIDs(iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "shape", Type: iceberg.GeometryType{}},
			iceberg.NestedField{
				ID: 2, Name: "counts", Type: iceberg.NewListType(3, iceberg.PrimitiveTypes.Float64, false),
				WriteDefault: []any{json.Number("5"), json.Number("9007199254740993")},
			},
		), &spec, table.UnsortedSortOrder, preservedLoc, props,
			table.WithPreservedFormatVersion(3), table.WithPreservedTableUUID([16]byte{1}))
		require.NoError(t, err)
		raw, err := json.Marshal(meta)
		require.NoError(t, err)

		return string(raw)
	}
	parse := func(raw string, replacements ...string) table.Metadata {
		for i := 0; i < len(replacements); i += 2 {
			require.Contains(t, raw, replacements[i])
			raw = strings.ReplaceAll(raw, replacements[i], replacements[i+1])
		}
		meta, err := table.ParseMetadataBytes([]byte(raw))
		require.NoError(t, err)

		return meta
	}
	raw := build(nil)
	target := parse(raw)

	require.NoError(t, table.VerifyCommittedPreservedMetadata(target, parse(raw, "[5,", "[5.0,")))
	require.NoError(t, table.VerifyCommittedPreservedMetadata(target, parse(raw, `"geometry"`, `"geometry(OGC:CRS84)"`)))
	require.ErrorContains(t, table.VerifyCommittedPreservedMetadata(target, parse(raw, "9007199254740993", "9007199254740992")),
		"schema at index 0")

	err := table.VerifyCommittedPreservedMetadata(parse(build(iceberg.Properties{"app.key": "hidden-value"})), target)
	require.ErrorContains(t, err, `"app.key"`)
	assert.NotContains(t, err.Error(), "hidden-value")
}

func TestStagedCreateParity_EquivalentSchemasTogether(t *testing.T) {
	parseSchema := func(raw string) *iceberg.Schema {
		var schema iceberg.Schema
		require.NoError(t, json.Unmarshal([]byte(raw), &schema))

		return &schema
	}
	schema := func(id, identifiers, geometry, geography, number string) *iceberg.Schema {
		return parseSchema(`{"type":"struct","schema-id":` + id + `,"identifier-field-ids":` + identifiers + `,"fields":[
			{"id":1,"name":"a","type":"int","required":true},
			{"id":2,"name":"b","type":"int","required":true},
			{"id":3,"name":"shape","type":"` + geometry + `","required":false},
			{"id":4,"name":"areas","type":{"type":"list","element-id":5,"element":"` + geography + `","element-required":false},"required":false},
			{"id":6,"name":"counts","type":{"type":"list","element-id":7,"element":"double","element-required":false},"required":false,
			 "write-default":[` + number + `]}]}`)
	}
	build := func(current *iceberg.Schema, others ...*iceberg.Schema) table.Metadata {
		spec := preservedSpec(0)
		meta, err := table.NewMetadataPreservingIDs(current, &spec, table.UnsortedSortOrder, preservedLoc, nil,
			table.WithPreservedFormatVersion(3), table.WithPreservedTableUUID([16]byte{1}),
			table.WithPreservedAdditionalSchemas(others...))
		require.NoError(t, err)

		return meta
	}
	short := schema("0", "[1,2]", "geometry", "geography", "5")
	target := build(short)

	// All the differences at once, in committed metadata and in two schemas.
	require.NoError(t, table.VerifyCommittedPreservedMetadata(target,
		build(schema("0", "[2,1]", "geometry(OGC:CRS84)", "geography(OGC:CRS84, spherical)", "5.0"))))
	require.ErrorContains(t, table.ValidateStagedCreateRESTPreservation(
		build(schema("1", "[2,1]", "geometry(OGC:CRS84)", "geography(OGC:CRS84, spherical)", "5.0"), short)),
		"schemas 0 and 1 are equal")

	for _, different := range []*iceberg.Schema{
		schema("0", "[1,2]", "geometry(EPSG:4326)", "geography", "5"),
		schema("0", "[1,2]", "geometry", "geography(OGC:CRS84, karney)", "5"),
		schema("0", "[1,2]", "geometry", "geography", "6"),
	} {
		require.ErrorContains(t, table.VerifyCommittedPreservedMetadata(target, build(different)), "schema at index 0")
	}

	// Text in a default is data, even when it looks like a type name.
	textDefault := func(text string) table.Metadata {
		return build(schema("0", "[1,2]", "geometry", "geography", `{"type":"`+text+`"}`))
	}
	require.ErrorContains(t, table.VerifyCommittedPreservedMetadata(textDefault("geometry"), textDefault("geometry(OGC:CRS84)")),
		"schema at index 0")

	// Formatting these exponents in full would take minutes.
	start := time.Now()
	huge := build(schema("0", "[1,2]", "geometry", "geography", "1e50000000,1e-50000000"))
	require.NoError(t, table.ValidateStagedCreateRESTPreservation(huge))
	assert.Less(t, time.Since(start), 5*time.Second)
}
