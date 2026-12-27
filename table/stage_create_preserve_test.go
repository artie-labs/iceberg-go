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

const preservedLoc = "s3://warehouse/db/preserved"

func preservedSchema(id int, fieldIDs ...int) *iceberg.Schema {
	names := map[int]string{1: "id", 2: "name", 3: "region", 4: "city"}
	fields := make([]iceberg.NestedField, len(fieldIDs))
	for i, fieldID := range fieldIDs {
		fields[i] = iceberg.NestedField{ID: fieldID, Name: names[fieldID], Type: iceberg.PrimitiveTypes.String}
	}

	return iceberg.NewSchema(id, fields...)
}

func preservedSpec(id int, fields ...iceberg.PartitionField) iceberg.PartitionSpec {
	for i := range fields {
		fields[i].Transform = iceberg.IdentityTransform{}
	}

	return iceberg.NewPartitionSpecID(id, fields...)
}

func preservedOrder(t *testing.T, id int, sourceIDs ...int) table.SortOrder {
	t.Helper()
	fields := make([]table.SortField, len(sourceIDs))
	for i, sourceID := range sourceIDs {
		fields[i] = table.SortField{
			SourceIDs: []int{sourceID}, Transform: iceberg.IdentityTransform{},
			Direction: table.SortASC, NullOrder: table.NullsFirst,
		}
	}
	order, err := table.NewSortOrder(id, fields)
	require.NoError(t, err)

	return order
}

func reparse(t *testing.T, meta table.Metadata) table.Metadata {
	t.Helper()
	raw, err := json.Marshal(meta)
	require.NoError(t, err)
	parsed, err := table.ParseMetadataBytes(raw)
	require.NoError(t, err)

	return parsed
}

func TestNewMetadataPreservingIDs_History(t *testing.T) {
	// Schemas 0 and 2 are equal: column 2 was added and then dropped. Columns 3
	// and 4 belong to a schema that was already removed.
	schemas := []*iceberg.Schema{preservedSchema(0, 1), preservedSchema(1, 1, 2), preservedSchema(2, 1)}
	specs := []iceberg.PartitionSpec{
		preservedSpec(5, iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1003, Name: "id_part"}),
		preservedSpec(3, iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1001, Name: "name_part"}),
		preservedSpec(1,
			iceberg.PartitionField{SourceIDs: []int{3}, FieldID: 1000, Name: "region_part"},
			iceberg.PartitionField{SourceIDs: []int{4}, FieldID: 1002, Name: "city_part"}),
	}
	orders := []table.SortOrder{
		preservedOrder(t, 7, 1), preservedOrder(t, 4, 2, 1), preservedOrder(t, 2, 3, 4), table.UnsortedSortOrder,
	}
	tableUUID := uuid.New()

	meta, err := table.NewMetadataPreservingIDs(schemas[2], &specs[0], orders[0], preservedLoc, nil,
		table.WithPreservedTableUUID(tableUUID),
		table.WithPreservedAdditionalSchemas(schemas...), // includes the current schema again
		table.WithPreservedAdditionalPartitionSpecs(specs[1:]...),
		table.WithPreservedAdditionalSortOrders(orders[1:]...),
		table.WithPreservedLastColumnID(4),
		table.WithPreservedLastPartitionID(1009),
	)
	require.NoError(t, err)

	parsed := reparse(t, meta)
	assert.Equal(t, tableUUID, parsed.TableUUID())
	assert.Equal(t, 4, parsed.LastColumnID())
	assert.Equal(t, 1009, *parsed.LastPartitionSpecID())

	require.Len(t, parsed.Schemas(), len(schemas))
	for i, got := range parsed.Schemas() {
		assert.Equal(t, schemas[i].ID, got.ID)
		assert.True(t, schemas[i].Equals(got), "schema %d", got.ID)
	}
	assert.Equal(t, 2, parsed.CurrentSchema().ID)

	require.Len(t, parsed.PartitionSpecs(), len(specs))
	for i, got := range parsed.PartitionSpecs() {
		assert.True(t, specs[len(specs)-1-i].Equals(got), "spec %d", got.ID())
	}
	assert.Equal(t, 5, parsed.DefaultPartitionSpec())

	require.Len(t, parsed.SortOrders(), len(orders))
	for i, got := range parsed.SortOrders() {
		assert.True(t, orders[(len(orders)-1-i)].Equals(got), "order %d", got.OrderID())
	}
	assert.Equal(t, 7, parsed.DefaultSortOrder())
}

func TestNewMetadataPreservingIDs_Defaults(t *testing.T) {
	sc := preservedSchema(0, 1, 2)
	meta, err := table.NewMetadataPreservingIDs(sc, nil, table.SortOrder{}, preservedLoc,
		iceberg.Properties{table.PropertyFormatVersion: "3"},
		table.WithPreservedFormatVersion(2), // the option wins over the property
		// Marks below the IDs in use have no effect.
		table.WithPreservedLastColumnID(1),
		table.WithPreservedLastPartitionID(1),
	)
	require.NoError(t, err)

	parsed := reparse(t, meta)
	assert.Equal(t, 2, parsed.FormatVersion())
	assert.NotContains(t, parsed.Properties(), table.PropertyFormatVersion)
	assert.NotEqual(t, uuid.UUID{}, parsed.TableUUID())
	assert.Equal(t, 2, parsed.LastColumnID())
	assert.Equal(t, 999, *parsed.LastPartitionSpecID())
	spec := parsed.PartitionSpec()
	assert.True(t, spec.IsUnpartitioned())
	assert.True(t, parsed.SortOrder().Equals(table.UnsortedSortOrder))

	meta, err = table.NewMetadataPreservingIDs(sc, nil, table.UnsortedSortOrder, preservedLoc,
		iceberg.Properties{table.PropertyFormatVersion: "1"},
		table.WithPreservedProperties(iceberg.Properties{table.PropertyFormatVersion: "3"}))
	require.NoError(t, err)
	assert.Equal(t, 3, meta.FormatVersion())
}

func TestNewMetadataPreservingIDs_DefaultSpecOnEvolvedSchema(t *testing.T) {
	// Column 1 was renamed to "id" and column 3 took its old name "region".
	// Column 4 and the source of the first void field were dropped.
	spec := iceberg.NewPartitionSpecID(2,
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "region", Transform: iceberg.IdentityTransform{}},
		iceberg.PartitionField{SourceIDs: []int{0}, FieldID: 1001, Name: "void", Transform: iceberg.VoidTransform{}},
		iceberg.PartitionField{SourceIDs: []int{4}, FieldID: 1002, Name: "city_part", Transform: iceberg.VoidTransform{}},
	)
	meta, err := table.NewMetadataPreservingIDs(preservedSchema(1, 1, 3), &spec, table.UnsortedSortOrder,
		preservedLoc, nil, table.WithPreservedLastColumnID(4))
	require.NoError(t, err)

	got := reparse(t, meta).PartitionSpec()
	assert.True(t, spec.Equals(got))
}

func TestNewMetadataPreservingIDs_Rejects(t *testing.T) {
	sc := preservedSchema(0, 1, 2)
	spec := preservedSpec(1, iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "id_part"})
	order := preservedOrder(t, 1, 1)

	_, err := table.NewMetadataPreservingIDs(nil, nil, table.UnsortedSortOrder, preservedLoc, nil)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	_, err = table.NewMetadataPreservingIDs(sc, nil, table.UnsortedSortOrder, preservedLoc,
		iceberg.Properties{table.PropertyFormatVersion: "two"})
	require.ErrorIs(t, err, iceberg.ErrInvalidFormatVersion)

	for name, tc := range map[string]struct {
		opt     table.PreserveMetadataOption
		message string
	}{
		"nil schema":             {table.WithPreservedAdditionalSchemas(nil), "schema is nil"},
		"duplicate schema ID":    {table.WithPreservedAdditionalSchemas(preservedSchema(0, 1)), "duplicate schema ID 0"},
		"negative schema ID":     {table.WithPreservedAdditionalSchemas(preservedSchema(-1, 1)), "schema ID must be non-negative"},
		"duplicate spec ID":      {table.WithPreservedAdditionalPartitionSpecs(preservedSpec(1, iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1001, Name: "p"})), "duplicate partition spec ID 1"},
		"unassigned field ID":    {table.WithPreservedAdditionalPartitionSpecs(preservedSpec(2, iceberg.PartitionField{SourceIDs: []int{2}, Name: "p"})), "has no field ID"},
		"duplicate order ID":     {table.WithPreservedAdditionalSortOrders(preservedOrder(t, 1, 2)), "duplicate sort order ID 1"},
		"order on unknown ID":    {table.WithPreservedAdditionalSortOrders(preservedOrder(t, 2, 9)), "not compatible with any table schema"},
		"negative column mark":   {table.WithPreservedLastColumnID(-1), "last-column-id must be non-negative"},
		"negative field ID mark": {table.WithPreservedLastPartitionID(-1), "last-partition-id must be non-negative"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := table.NewMetadataPreservingIDs(sc, &spec, order, preservedLoc, nil, tc.opt)
			require.ErrorContains(t, err, tc.message)
		})
	}

	// The defaults must fit the current schema, not just a historical one.
	current := preservedSchema(1, 2)
	_, err = table.NewMetadataPreservingIDs(current, &spec, table.UnsortedSortOrder, preservedLoc, nil,
		table.WithPreservedAdditionalSchemas(sc))
	require.ErrorContains(t, err, "default partition spec is not compatible with current schema")
	_, err = table.NewMetadataPreservingIDs(current, nil, order, preservedLoc, nil,
		table.WithPreservedAdditionalSchemas(sc))
	require.ErrorContains(t, err, "not compatible with current schema")
}
