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
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/artie-labs/iceberg-go/table/dv"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDVWritePathRuns(t *testing.T) {
	const fileA, fileB = "s3://bucket/data/a.parquet", "s3://bucket/data/b.parquet"

	write := func(t *testing.T, seeds map[string]*dv.RoaringPositionBitmap, batches ...arrow.RecordBatch) (map[string][]uint64, []string, error) {
		fs := iceio.NewMemFS()
		itr := func(yield func(arrow.RecordBatch, error) bool) {
			for _, b := range batches {
				if !yield(b, nil) {
					return
				}
			}
		}
		got := map[string][]uint64{}
		var order []string
		for df, err := range positionDeleteRecordsToDataFiles(t.Context(), "mem://test", newPositionDeleteUnpartitionedMetadata(t, 3),
			unpartitionedContexts(fileA, fileB), recordWritingArgs{sc: PositionalDeleteArrowSchema, itr: itr, fs: fs, existingDVs: seeds}) {
			if err != nil {
				return nil, nil, err
			}
			bm, err := dv.ReadDV(t.Context(), fs, df)
			require.NoError(t, err)
			order = append(order, *df.ReferencedDataFile())
			got[*df.ReferencedDataFile()] = slices.Collect(bm.Positions())
		}

		return got, order, nil
	}
	seed := func(positions ...uint64) *dv.RoaringPositionBitmap {
		bm := dv.NewRoaringPositionBitmap()
		for _, p := range positions {
			bm.Set(p)
		}

		return bm
	}

	t.Run("non-adjacent runs merge in first-seen order", func(t *testing.T) {
		got, order, err := write(t, nil, mustLoadRecordBatchFromJSON(PositionalDeleteArrowSchema, `[
			{"file_path": "s3://bucket/data/b.parquet", "pos": 4},
			{"file_path": "s3://bucket/data/a.parquet", "pos": 1},
			{"file_path": "s3://bucket/data/a.parquet", "pos": 2},
			{"file_path": "s3://bucket/data/b.parquet", "pos": 0}
		]`))
		require.NoError(t, err)
		assert.Equal(t, []string{fileB, fileA}, order)
		assert.Equal(t, map[string][]uint64{fileA: {1, 2}, fileB: {0, 4}}, got)
	})

	t.Run("dictionary-encoded file_path", func(t *testing.T) {
		dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}
		sc := arrow.NewSchema([]arrow.Field{
			{Name: "file_path", Type: dictType},
			PositionalDeleteArrowSchema.Field(1),
		}, nil)
		pathBldr := array.NewDictionaryBuilder(memory.DefaultAllocator, dictType).(*array.BinaryDictionaryBuilder)
		defer pathBldr.Release()
		posBldr := array.NewInt64Builder(memory.DefaultAllocator)
		defer posBldr.Release()
		for _, row := range []struct {
			path string
			pos  int64
		}{{fileA, 3}, {fileA, 7}, {fileB, 5}} {
			require.NoError(t, pathBldr.AppendString(row.path))
			posBldr.Append(row.pos)
		}
		paths, positions := pathBldr.NewArray(), posBldr.NewArray()
		defer paths.Release()
		defer positions.Release()
		batch := array.NewRecordBatch(sc, []arrow.Array{paths, positions}, 3)
		defer batch.Release()

		got, _, err := write(t, nil, batch)
		require.NoError(t, err)
		assert.Equal(t, map[string][]uint64{fileA: {3, 7}, fileB: {5}}, got)
	})

	t.Run("seeded positions are filtered and merged", func(t *testing.T) {
		got, _, err := write(t, map[string]*dv.RoaringPositionBitmap{fileA: seed(1, 2), fileB: seed(0, 9)},
			mustLoadRecordBatchFromJSON(PositionalDeleteArrowSchema, `[
				{"file_path": "s3://bucket/data/a.parquet", "pos": 1},
				{"file_path": "s3://bucket/data/a.parquet", "pos": 2},
				{"file_path": "s3://bucket/data/b.parquet", "pos": 0},
				{"file_path": "s3://bucket/data/b.parquet", "pos": 5}
			]`))
		require.NoError(t, err)
		assert.Equal(t, map[string][]uint64{fileB: {0, 5, 9}}, got)
	})

	t.Run("negative position is rejected", func(t *testing.T) {
		_, _, err := write(t, map[string]*dv.RoaringPositionBitmap{fileA: seed(1)},
			mustLoadRecordBatchFromJSON(PositionalDeleteArrowSchema, `[
				{"file_path": "s3://bucket/data/a.parquet", "pos": 1},
				{"file_path": "s3://bucket/data/a.parquet", "pos": -1}
			]`))
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	})
}
