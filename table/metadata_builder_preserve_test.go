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
	"testing"
	"time"

	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/internal/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newPreserveBuilder returns a builder whose schema has columns 1 (long) and
// 2 (string), with column IDs up to 5 already assigned.
func newPreserveBuilder(t *testing.T, version int) *MetadataBuilder {
	t.Helper()

	b, err := NewMetadataBuilder(version)
	require.NoError(t, err)
	require.NoError(t, b.SetUUID(uuid.New()))
	require.NoError(t, b.SetLoc("s3://bucket/table"))
	require.NoError(t, b.AddSchemaWithLastColumnID(iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String},
	), 5))
	require.NoError(t, b.SetCurrentSchemaID(-1))

	return b
}

func preserveSpec(specID, sourceID, fieldID int, name string, transform iceberg.Transform) *iceberg.PartitionSpec {
	spec := iceberg.NewPartitionSpecID(specID, iceberg.PartitionField{
		SourceIDs: []int{sourceID}, FieldID: fieldID, Name: name, Transform: transform,
	})

	return &spec
}

func TestAddSnapshotSequenceNumberHighWaterMark(t *testing.T) {
	newBuilder := func(t *testing.T) *MetadataBuilder {
		b := newPreserveBuilder(t, 2)
		require.NoError(t, b.AddPartitionSpec(iceberg.UnpartitionedSpec, true))

		return b
	}
	snapshot := func(id, seq int64) *Snapshot {
		return &Snapshot{SnapshotID: id, SequenceNumber: seq, TimestampMs: time.Now().UnixMilli(), ManifestList: "s3://bucket/list.avro", Summary: &Summary{Operation: OpAppend}}
	}

	t.Run("parentless snapshot does not lower the mark", func(t *testing.T) {
		b := newBuilder(t)
		require.NoError(t, b.SetLastSequenceNumber(10))
		require.NoError(t, b.AddSnapshot(snapshot(1, 3)))
		assert.EqualValues(t, 10, b.currentLastSequenceNumber())
		assert.EqualValues(t, 11, b.nextSequenceNumber())
	})

	t.Run("sequence number zero is not handed out twice", func(t *testing.T) {
		b := newBuilder(t)
		require.NoError(t, b.AddSnapshot(snapshot(1, 0)))
		assert.EqualValues(t, 1, b.nextSequenceNumber())
	})

	t.Run("higher sequence number advances the mark", func(t *testing.T) {
		b := newBuilder(t)
		require.NoError(t, b.AddSnapshot(snapshot(1, 7)))
		assert.EqualValues(t, 8, b.nextSequenceNumber())
	})
}

func TestAddPartitionSpecPreservingID(t *testing.T) {
	t.Run("keeps spec and field IDs", func(t *testing.T) {
		b := newPreserveBuilder(t, 2)
		require.NoError(t, b.AddPartitionSpecPreservingID(preserveSpec(7, 1, 1004, "id_part", iceberg.IdentityTransform{})))
		got, err := b.GetSpecByID(7)
		require.NoError(t, err)
		assert.Equal(t, 1004, got.Field(0).FieldID)
		assert.Equal(t, 1004, *b.lastPartitionID)
	})

	t.Run("adding the same spec again is a no-op", func(t *testing.T) {
		b := newPreserveBuilder(t, 2)
		spec := preserveSpec(3, 1, 0, "id_part", iceberg.IdentityTransform{})
		require.NoError(t, b.AddPartitionSpecPreservingID(spec))
		updates := len(b.updates)
		require.NoError(t, b.AddPartitionSpecPreservingID(spec))
		assert.Len(t, b.specs, 1)
		assert.Len(t, b.updates, updates)
	})

	t.Run("rejects a different spec with the same ID", func(t *testing.T) {
		b := newPreserveBuilder(t, 2)
		require.NoError(t, b.AddPartitionSpecPreservingID(preserveSpec(3, 1, 1000, "id_part", iceberg.IdentityTransform{})))
		for _, spec := range []*iceberg.PartitionSpec{
			preserveSpec(3, 1, 1001, "id_part", iceberg.IdentityTransform{}),
			preserveSpec(3, 2, 0, "id_part", iceberg.IdentityTransform{}),
			preserveSpec(3, 1, 0, "other", iceberg.IdentityTransform{}),
		} {
			require.ErrorIs(t, b.AddPartitionSpecPreservingID(spec), iceberg.ErrInvalidArgument)
		}
	})

	t.Run("replay picks the reused spec as the last added default", func(t *testing.T) {
		b := newPreserveBuilder(t, 2)
		first := preserveSpec(0, 1, 1000, "id_part", iceberg.IdentityTransform{})
		require.NoError(t, b.AddPartitionSpecPreservingID(first))
		require.NoError(t, b.AddPartitionSpecPreservingID(preserveSpec(1, 2, 1001, "name_part", iceberg.IdentityTransform{})))
		require.NoError(t, b.AddPartitionSpecPreservingID(first))
		require.NoError(t, b.SetDefaultSpecID(-1))
		assert.Equal(t, 0, b.defaultSpecID)

		replayed, err := NewMetadataBuilder(2)
		require.NoError(t, err)
		for _, u := range b.updates {
			require.NoError(t, u.Apply(replayed))
		}
		assert.Equal(t, 0, replayed.defaultSpecID)
	})

	t.Run("binds against an older schema", func(t *testing.T) {
		b := newPreserveBuilder(t, 2)
		require.NoError(t, b.AddSchema(iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		)))
		require.NoError(t, b.SetCurrentSchemaID(-1))
		require.NoError(t, b.AddPartitionSpecPreservingID(preserveSpec(4, 2, 1002, "name_part", iceberg.IdentityTransform{})))
	})

	t.Run("keeps a spec whose source column was dropped", func(t *testing.T) {
		b := newPreserveBuilder(t, 2)
		require.NoError(t, b.AddPartitionSpecPreservingID(preserveSpec(4, 5, 1002, "gone", iceberg.IdentityTransform{})))
		got, err := b.GetSpecByID(4)
		require.NoError(t, err)
		assert.Equal(t, 1002, got.Field(0).FieldID)
	})

	t.Run("rejects specs that a dropped column cannot explain", func(t *testing.T) {
		b := newPreserveBuilder(t, 2)
		// The source column still exists but does not support the transform.
		require.Error(t, b.AddPartitionSpecPreservingID(preserveSpec(4, 2, 1002, "name_day", iceberg.DayTransform{})))
		// Column 99 is above last-column-id, so it was never assigned.
		require.Error(t, b.AddPartitionSpecPreservingID(preserveSpec(4, 99, 1002, "never", iceberg.IdentityTransform{})))
		// A dropped source cannot be resolved without an assigned field ID.
		require.Error(t, b.AddPartitionSpecPreservingID(preserveSpec(4, 5, 0, "gone", iceberg.IdentityTransform{})))
		assert.Empty(t, b.specs)
	})

	t.Run("keeps a spec whose source was renamed and its name reused", func(t *testing.T) {
		b, err := NewMetadataBuilder(2)
		require.NoError(t, err)
		require.NoError(t, b.AddSchema(iceberg.NewSchema(3,
			iceberg.NestedField{ID: 1, Name: "old_region", Type: iceberg.PrimitiveTypes.String},
			iceberg.NestedField{ID: 2, Name: "region", Type: iceberg.PrimitiveTypes.String},
		)))
		require.NoError(t, b.SetCurrentSchemaID(-1))
		require.NoError(t, b.AddPartitionSpecPreservingID(preserveSpec(0, 1, 1000, "region", iceberg.IdentityTransform{})))
	})

	t.Run("keeps a void field without a source next to a dropped column", func(t *testing.T) {
		b := newPreserveBuilder(t, 2)
		spec := iceberg.NewPartitionSpecID(4,
			iceberg.PartitionField{SourceIDs: []int{0}, FieldID: 1000, Name: "void", Transform: iceberg.VoidTransform{}},
			iceberg.PartitionField{SourceIDs: []int{5}, FieldID: 1001, Name: "gone", Transform: iceberg.IdentityTransform{}},
		)
		require.NoError(t, b.AddPartitionSpecPreservingID(&spec))
		got, err := b.GetSpecByID(4)
		require.NoError(t, err)
		assert.True(t, spec.Equals(*got))
	})

	t.Run("rejects a source ID that metadata cannot hold", func(t *testing.T) {
		b, err := NewMetadataBuilder(2)
		require.NoError(t, err)
		require.NoError(t, b.AddSchema(iceberg.NewSchema(0,
			iceberg.NestedField{ID: 0, Name: "zero", Type: iceberg.PrimitiveTypes.Int64},
		)))
		require.NoError(t, b.SetCurrentSchemaID(-1))
		require.ErrorContains(t, b.AddPartitionSpecPreservingID(
			preserveSpec(0, 0, 1000, "zero_part", iceberg.IdentityTransform{})), "could not be read back")
	})

	t.Run("rejects specs that could not be read back", func(t *testing.T) {
		b := newPreserveBuilder(t, 2)
		redundant := iceberg.NewPartitionSpecID(4,
			iceberg.PartitionField{SourceIDs: []int{5}, FieldID: 1000, Name: "a", Transform: iceberg.IdentityTransform{}},
			iceberg.PartitionField{SourceIDs: []int{5}, FieldID: 1001, Name: "b", Transform: iceberg.IdentityTransform{}},
		)
		require.Error(t, b.AddPartitionSpecPreservingID(&redundant))
		require.ErrorIs(t, b.AddPartitionSpecPreservingID(preserveSpec(4, 1, -1, "id_part", iceberg.IdentityTransform{})),
			iceberg.ErrInvalidArgument)
		assert.Empty(t, b.specs)
	})

	t.Run("rejects nil spec and missing schema", func(t *testing.T) {
		b, err := NewMetadataBuilder(2)
		require.NoError(t, err)
		require.ErrorIs(t, b.AddPartitionSpecPreservingID(nil), iceberg.ErrInvalidArgument)
		require.Error(t, b.AddPartitionSpecPreservingID(iceberg.UnpartitionedSpec))
	})
}

func TestAddSortOrderPreservingID(t *testing.T) {
	order := func(orderID, sourceID int) *SortOrder {
		so, err := NewSortOrder(orderID, []SortField{{
			SourceIDs: []int{sourceID}, Transform: iceberg.IdentityTransform{}, Direction: SortASC, NullOrder: NullsFirst,
		}})
		require.NoError(t, err)

		return &so
	}

	b := newPreserveBuilder(t, 2)
	require.NoError(t, b.AddSortOrderPreservingID(order(6, 1)))
	got, err := b.GetSortOrderByID(6)
	require.NoError(t, err)
	assert.Equal(t, 6, got.OrderID())

	updates := len(b.updates)
	require.NoError(t, b.AddSortOrderPreservingID(order(6, 1)))
	assert.Len(t, b.updates, updates)

	require.ErrorIs(t, b.AddSortOrderPreservingID(order(6, 2)), iceberg.ErrInvalidArgument)
	require.Error(t, b.AddSortOrderPreservingID(order(7, 99)))
	// Column 5 was assigned and later dropped.
	require.NoError(t, b.AddSortOrderPreservingID(order(8, 5)))
	// Column 1 still exists but does not support the transform.
	yearOfLong, err := NewSortOrder(9, []SortField{{
		SourceIDs: []int{1}, Transform: iceberg.YearTransform{}, Direction: SortASC, NullOrder: NullsFirst,
	}})
	require.NoError(t, err)
	require.Error(t, b.AddSortOrderPreservingID(&yearOfLong))
	require.ErrorIs(t, b.AddSortOrderPreservingID(nil), iceberg.ErrInvalidArgument)
}

func TestMetadataBuilderHighWaterMarkSettersReject(t *testing.T) {
	b := newPreserveBuilder(t, 3)
	require.NoError(t, b.AddPartitionSpecPreservingID(preserveSpec(0, 1, 1004, "id_part", iceberg.IdentityTransform{})))
	require.NoError(t, b.SetLastSequenceNumber(5))
	require.NoError(t, b.SetNextRowID(50))

	for _, err := range []error{
		b.SetLastColumnID(-1), b.SetLastColumnID(4),
		b.SetLastPartitionID(-1), b.SetLastPartitionID(1003),
		b.SetLastSequenceNumber(-1), b.SetLastSequenceNumber(4),
		b.SetNextRowID(-1), b.SetNextRowID(49),
		b.AddSchemaWithLastColumnID(nil, 1),
		b.AddSchema(nil),
		NewAddSchemaUpdate(nil).Apply(b),
	} {
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	}

	v1 := newPreserveBuilder(t, 1)
	require.ErrorIs(t, v1.SetLastSequenceNumber(1), iceberg.ErrInvalidArgument)
	require.ErrorIs(t, v1.SetNextRowID(1), iceberg.ErrInvalidArgument)
}
