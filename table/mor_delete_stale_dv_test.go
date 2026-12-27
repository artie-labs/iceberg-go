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
	"context"
	"path/filepath"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/internal/uuid"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/stretchr/testify/require"
)

func TestMergeOnReadDeleteRejectsStaleDeletionVector(t *testing.T) {
	t.Run("data file re-added above its live deletion vector", func(t *testing.T) {
		ctx := context.Background()
		location := filepath.ToSlash(t.TempDir())
		schema := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		)
		meta, err := NewMetadata(schema, iceberg.UnpartitionedSpec, UnsortedSortOrder, location, iceberg.Properties{
			PropertyFormatVersion: "3",
			WriteDeleteModeKey:    WriteModeMergeOnRead,
		})
		require.NoError(t, err)
		cat := &sequentialCatalog{metadata: meta}
		fsF := func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }
		tbl := New(Identifier{"db", "stale_dv"}, meta, location+"/metadata/v1.metadata.json", fsF, cat)

		arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil)
		data, err := array.TableFromJSON(memory.DefaultAllocator, arrowSchema, []string{`[{"id":1},{"id":2},{"id":3},{"id":4},{"id":5}]`})
		require.NoError(t, err)
		defer data.Release()

		tbl, err = tbl.Append(ctx, array.NewTableReader(data, -1), nil)
		require.NoError(t, err)
		tbl, err = tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil)
		require.NoError(t, err)

		tasks, err := tbl.Scan().PlanFiles(ctx)
		require.NoError(t, err)
		require.Len(t, tasks, 1)
		require.Len(t, tasks[0].DeletionVectorFiles, 1)
		dataFile := tasks[0].File

		// Drop the data file but keep its deletion vector, then add the file again at a higher sequence number.
		tx := tbl.NewTransaction()
		commitUUID := uuid.New()
		updater := tx.updateSnapshot(iceio.LocalFS{}, nil, OpDelete).mergeOverwrite(&commitUUID, nil)
		updater.deleteDataFile(dataFile)
		updates, reqs, err := updater.commit(ctx)
		require.NoError(t, err)
		require.NoError(t, tx.apply(updates, reqs))
		tbl, err = tx.Commit(ctx)
		require.NoError(t, err)

		tx = tbl.NewTransaction()
		require.NoError(t, tx.AddDataFiles(ctx, []iceberg.DataFile{dataFile}, nil))
		tbl, err = tx.Commit(ctx)
		require.NoError(t, err)

		_, err = tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(4)), nil)
		require.ErrorIs(t, err, ErrInvalidMetadata)

		current, err := cat.LoadTable(ctx, tbl.Identifier())
		require.NoError(t, err)
		_, itr, err := current.Scan().ToArrowRecords(ctx)
		require.NoError(t, err)
		var ids []int64
		for rec, err := range itr {
			require.NoError(t, err)
			ids = append(ids, rec.Column(0).(*array.Int64).Int64Values()...)
			rec.Release()
		}
		require.Equal(t, []int64{1, 2, 3, 4, 5}, ids)
	})
}
