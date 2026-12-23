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
	"strconv"
	"testing"

	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// replayStagedCreate applies the updates to empty metadata as a server would.
func replayStagedCreate(t *testing.T, updates []table.Update) table.Metadata {
	t.Helper()
	raw, err := json.Marshal(updates)
	require.NoError(t, err)
	var decoded table.Updates
	require.NoError(t, json.Unmarshal(raw, &decoded))
	builder, err := table.NewMetadataBuilder(1)
	require.NoError(t, err)
	for _, update := range decoded {
		require.NoError(t, update.Apply(builder), update.Action())
	}
	meta, err := builder.Build()
	require.NoError(t, err)

	return meta
}

func metadataFields(t *testing.T, meta table.Metadata) map[string]any {
	t.Helper()
	raw, err := json.Marshal(meta)
	require.NoError(t, err)
	var fields map[string]any
	require.NoError(t, json.Unmarshal(raw, &fields))
	delete(fields, "last-updated-ms")

	return fields
}

func TestStagedCreateUpdatesFromMetadata_ReplayMatches(t *testing.T) {
	props := iceberg.Properties{"app.tag": "keep"}
	unpartitioned := preservedSpec(0)

	t.Run("v1", func(t *testing.T) {
		meta, err := table.NewMetadataPreservingIDs(preservedSchema(0, 1, 2), &unpartitioned, preservedOrder(t, 1, 2),
			preservedLoc, props, table.WithPreservedFormatVersion(1),
			table.WithPreservedAdditionalSortOrders(table.UnsortedSortOrder))
		require.NoError(t, err)
		assert.Equal(t, metadataFields(t, meta), metadataFields(t, replayStagedCreate(t, table.StagedCreateUpdatesFromMetadata(meta))))
	})

	// Column 3 is only in schema 0 and column 4 only in schema 1, so one spec and
	// one sort order always need a temporary schema switch.
	schemas := []*iceberg.Schema{preservedSchema(0, 1, 2, 3), preservedSchema(1, 1, 2, 4)}
	specs := []iceberg.PartitionSpec{
		preservedSpec(0, iceberg.PartitionField{SourceIDs: []int{3}, FieldID: 1000, Name: "region"}),
		preservedSpec(1, iceberg.PartitionField{SourceIDs: []int{4}, FieldID: 1001, Name: "city"}),
		preservedSpec(2, iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1002, Name: "id"}),
	}
	orders := []table.SortOrder{
		table.UnsortedSortOrder, preservedOrder(t, 1, 3), preservedOrder(t, 2, 4), preservedOrder(t, 3, 1),
	}
	for _, version := range []int{2, 3} {
		for current := range schemas {
			t.Run("v"+strconv.Itoa(version)+" schema "+strconv.Itoa(current), func(t *testing.T) {
				// The defaults use the current schema's own column: not the highest IDs.
				meta, err := table.NewMetadataPreservingIDs(schemas[current], &specs[current], orders[current+1],
					preservedLoc, props, table.WithPreservedFormatVersion(version),
					table.WithPreservedAdditionalSchemas(schemas...),
					table.WithPreservedAdditionalPartitionSpecs(specs...),
					table.WithPreservedAdditionalSortOrders(orders...))
				require.NoError(t, err)
				if version == 3 {
					builder, err := table.MetadataBuilderFromBase(meta, "")
					require.NoError(t, err)
					require.NoError(t, builder.AddEncryptionKey(table.EncryptionKey{KeyID: "k1", EncryptedKeyMetadata: "a2V5"}))
					meta, err = builder.Build()
					require.NoError(t, err)
				}

				replayed := replayStagedCreate(t, table.StagedCreateUpdatesFromMetadata(meta))
				assert.Equal(t, metadataFields(t, meta), metadataFields(t, replayed))
			})
		}
	}
}

func TestStagedCreateHelpers_NilMetadata(t *testing.T) {
	assert.Empty(t, table.StagedCreateUpdatesFromMetadata(nil))
	for _, updates := range [][]table.Update{nil, {table.NewSetLocationUpdate(preservedLoc)}} {
		_, err := table.ApplyStagedUpdates(nil, updates)
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	}
}

func TestTableCommitAppendUpdates(t *testing.T) {
	// Spare capacity would let a plain append write into the receiver's array.
	backing := make([]table.Update, 1, 4)
	backing[0] = table.NewSetLocationUpdate("s3://b/one")
	commit := table.TableCommit{Identifier: table.Identifier{"db", "tbl"}, Updates: backing}

	first := commit.AppendUpdates(table.NewSetLocationUpdate("s3://b/two"))
	second := commit.AppendUpdates(table.NewSetPropertiesUpdate(iceberg.Properties{"k": "v"}))
	first.Identifier[0] = "changed"

	assert.Len(t, commit.Updates, 1)
	assert.Nil(t, backing[:2][1])
	assert.Equal(t, table.UpdateSetLocation, first.Updates[1].Action())
	assert.Equal(t, table.UpdateSetProperties, second.Updates[1].Action())
	assert.Equal(t, table.Identifier{"db", "tbl"}, commit.Identifier)
}
