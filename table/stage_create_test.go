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
