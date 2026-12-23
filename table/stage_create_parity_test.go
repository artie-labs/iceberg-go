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
	"testing"
	"time"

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
	}{
		"equal schemas": {
			preservedSchema(2, 1), preservedSpec(0), unsorted,
			[]table.PreserveMetadataOption{table.WithPreservedAdditionalSchemas(preservedSchema(0, 1), preservedSchema(1, 1, 2))},
		},
		"equal partition specs": {
			preservedSchema(0, 1), preservedSpec(2), unsorted,
			[]table.PreserveMetadataOption{table.WithPreservedAdditionalPartitionSpecs(preservedSpec(0), preservedSpec(1, partition(1, 1000, "id")))},
		},
		"partition specs differing only in field ID": {
			preservedSchema(0, 1), preservedSpec(1, partition(1, 1001, "id")), unsorted,
			[]table.PreserveMetadataOption{table.WithPreservedAdditionalPartitionSpecs(preservedSpec(0, partition(1, 1000, "id")))},
		},
		"equal sort orders": {
			preservedSchema(0, 1, 2), preservedSpec(0), preservedOrder(t, 3, 1),
			[]table.PreserveMetadataOption{table.WithPreservedAdditionalSortOrders(preservedOrder(t, 1, 1), preservedOrder(t, 2, 2))},
		},
		"spec on a column in no schema": {
			preservedSchema(0, 1, 4), preservedSpec(0), unsorted,
			[]table.PreserveMetadataOption{table.WithPreservedAdditionalPartitionSpecs(preservedSpec(1, partition(3, 1000, "region")))},
		},
		"sort order on a column in no schema": {
			preservedSchema(0, 1, 4), preservedSpec(0), unsorted,
			[]table.PreserveMetadataOption{table.WithPreservedAdditionalSortOrders(preservedOrder(t, 1, 3))},
		},
	} {
		t.Run(name, func(t *testing.T) {
			meta, err := table.NewMetadataPreservingIDs(tc.schema, &tc.spec, tc.order, preservedLoc, nil, tc.opts...)
			require.NoError(t, err)
			require.ErrorIs(t, table.ValidateStagedCreateRESTPreservation(meta), table.ErrStagedCreatePreservationUnsupported)
		})
	}

	t.Run("snapshots", func(t *testing.T) {
		// A v1 table keeps last-sequence-number 0, so only the snapshot gives it away.
		spec := preservedSpec(0)
		meta, err := table.NewMetadataPreservingIDs(preservedSchema(0, 1), &spec, unsorted, preservedLoc, nil,
			table.WithPreservedFormatVersion(1))
		require.NoError(t, err)
		require.NoError(t, table.ValidateStagedCreateRESTPreservation(meta))
		builder, err := table.MetadataBuilderFromBase(meta, "")
		require.NoError(t, err)
		require.NoError(t, builder.AddSnapshot(&table.Snapshot{SnapshotID: 1, TimestampMs: time.Now().UnixMilli()}))
		meta, err = builder.Build()
		require.NoError(t, err)
		require.ErrorContains(t, table.ValidateStagedCreateRESTPreservation(meta), "snapshots")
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
