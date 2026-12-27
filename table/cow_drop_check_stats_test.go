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

	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/stretchr/testify/require"
)

func TestRewriteDropCheckUsesFooterStatistics(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "x", Type: iceberg.PrimitiveTypes.Int64},
	)
	arrowSchema, err := SchemaToArrowSchema(schema, nil, true, false)
	require.NoError(t, err)
	// The first group has a null in x, the second has none.
	data := writeAllMatchParquet(t, arrowSchema, `[
		{"id": 0, "x": 10}, {"id": 1, "x": null}, {"id": 2, "x": 11}, {"id": 3, "x": 12},
		{"id": 4, "x": 20}, {"id": 5, "x": 21}, {"id": 6, "x": 22}, {"id": 7, "x": 23}
	]`)
	metadata, err := NewMetadata(schema, iceberg.UnpartitionedSpec, UnsortedSortOrder, t.TempDir(), nil)
	require.NoError(t, err)
	builder, err := MetadataBuilderFromBase(metadata, "")
	require.NoError(t, err)

	id, x := iceberg.Reference("id"), iceberg.Reference("x")
	for _, tc := range []struct {
		name          string
		filter        iceberg.BooleanExpression
		deleted       []int64
		proven, drops bool
	}{
		{name: "whole group matches", filter: iceberg.LessThan(id, int64(4)), proven: true, drops: true},
		{name: "part of a group matches", filter: iceberg.LessThan(id, int64(3)), drops: true},
		{name: "null in the matching group", filter: iceberg.LessThan(x, int64(15)), drops: true},
		{name: "value inside a group's range is absent", filter: iceberg.EqualTo(x, int64(13)), drops: false},
		{name: "matching rows are deleted already", filter: iceberg.LessThan(id, int64(4)), deleted: []int64{0, 1, 2, 3}, drops: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			keep, err := isNotTrueExpr(tc.filter)
			require.NoError(t, err)
			check, err := newRewriteDropCheck(iceio.LocalFS{}, metadata, builder, keep, true, 1)
			require.NoError(t, err)
			task := FileScanTask{File: data}
			if tc.deleted != nil {
				task.DeleteFiles = []iceberg.DataFile{writePositionDeletes(t, data.FilePath(), tc.deleted)}
			}

			proven, err := check.statsProveDrop(t.Context(), task)
			require.NoError(t, err)
			require.Equal(t, tc.proven, proven, "proven by statistics")
			drops, err := check.dropsRows(t.Context(), task)
			require.NoError(t, err)
			require.Equal(t, tc.drops, drops, "drops rows")
		})
	}
}
