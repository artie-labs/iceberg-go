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
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/stretchr/testify/require"
)

var rowFilterTestSchema = iceberg.NewSchema(0,
	iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	iceberg.NestedField{ID: 2, Name: "key", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	iceberg.NestedField{ID: 3, Name: "payload", Type: iceberg.PrimitiveTypes.String, Required: true},
)

// writeRowFilterParquet writes rows whose id is their file position. The key
// of the first and last row of each group is 0 and 1<<40, so statistics never
// prune a group; every other key equals the id. Dictionaries are off so they
// do not prune either.
func writeRowFilterParquet(tb testing.TB, path string, groups, rowsPerGroup int) iceberg.DataFile {
	tb.Helper()

	arrSchema, err := SchemaToArrowSchema(rowFilterTestSchema, nil, true, false)
	require.NoError(tb, err)
	bldr := array.NewRecordBuilder(memory.DefaultAllocator, arrSchema)
	defer bldr.Release()
	padding := strings.Repeat("x", 120)
	n := groups * rowsPerGroup
	for i := range n {
		key := int64(i)
		switch i % rowsPerGroup {
		case 0:
			key = 0
		case rowsPerGroup - 1:
			key = 1 << 40
		}
		bldr.Field(0).(*array.Int64Builder).Append(int64(i))
		bldr.Field(1).(*array.Int64Builder).Append(key)
		bldr.Field(2).(*array.StringBuilder).Append(fmt.Sprintf("%d-%s", i, padding))
	}
	rec := bldr.NewRecordBatch()
	defer rec.Release()
	tbl := array.NewTableFromRecords(arrSchema, []arrow.RecordBatch{rec})
	defer tbl.Release()

	fo, err := iceio.LocalFS{}.Create(context.Background(), path)
	require.NoError(tb, err)
	props := parquet.NewWriterProperties(
		parquet.WithMaxRowGroupLength(int64(rowsPerGroup)),
		parquet.WithDictionaryDefault(false),
		parquet.WithStats(true),
	)
	require.NoError(tb, pqarrow.WriteTable(tbl, fo, int64(rowsPerGroup), props, pqarrow.DefaultWriterProps()))

	return &mockDataFile{path: path, contentType: iceberg.EntryContentData, format: iceberg.ParquetFile, count: int64(n)}
}

func newRowFilterScan(tb testing.TB, filter iceberg.BooleanExpression) *arrowScan {
	tb.Helper()

	meta, err := NewMetadata(rowFilterTestSchema, iceberg.UnpartitionedSpec, UnsortedSortOrder, tb.TempDir(),
		iceberg.Properties{PropertyFormatVersion: "3"})
	require.NoError(tb, err)
	bound, err := iceberg.BindExpr(rowFilterTestSchema, filter, true)
	require.NoError(tb, err)

	return &arrowScan{
		fs:              iceio.LocalFS{},
		metadata:        meta,
		scanSchema:      rowFilterTestSchema,
		projectedSchema: rowFilterTestSchema,
		boundRowFilter:  bound,
		rowLimit:        -1,
		concurrency:     1,
	}
}

// rowFilterTestGroupRows makes each group large enough for the scan to check
// the row filter before reading the payload.
const rowFilterTestGroupRows = 10000

func TestScanRowFilterSkipsRowGroups(t *testing.T) {
	t.Run("skips groups without a match and keeps deletes aligned", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "data.parquet")
		data := writeRowFilterParquet(t, path, 4, rowFilterTestGroupRows)
		dvFile := writeDeletionVector(t, path, []int64{30005})
		scan := newRowFilterScan(t, iceberg.IsIn(iceberg.Reference("key"), int64(10005), int64(30005), int64(30006)))

		got := scanIDs(t, scan, []FileScanTask{{File: data, DeletionVectorFiles: []iceberg.DataFile{dvFile}}})

		require.Equal(t, []int64{10005, 30006}, got)
	})

	t.Run("stops checking after a skip and keeps deletes aligned", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "data.parquet")
		data := writeRowFilterParquet(t, path, 6, rowFilterTestGroupRows)
		dvFile := writeDeletionVector(t, path, []int64{50005})
		scan := newRowFilterScan(t, iceberg.IsIn(iceberg.Reference("key"),
			int64(10005), int64(20005), int64(30005), int64(40005), int64(50005)))

		got := scanIDs(t, scan, []FileScanTask{{File: data, DeletionVectorFiles: []iceberg.DataFile{dvFile}}})

		require.Equal(t, []int64{10005, 20005, 30005, 40005}, got)
	})

	t.Run("stops checking after a dense match and keeps deletes aligned", func(t *testing.T) {
		n := int64(rowFilterTestGroupRows)
		path := filepath.Join(t.TempDir(), "data.parquet")
		data := writeRowFilterParquet(t, path, 4, rowFilterTestGroupRows)
		dvFile := writeDeletionVector(t, path, []int64{3*n + 5})
		scan := newRowFilterScan(t, iceberg.NewAnd(
			iceberg.GreaterThanEqual(iceberg.Reference("key"), n),
			iceberg.LessThan(iceberg.Reference("key"), int64(1<<40))))

		got := scanIDs(t, scan, []FileScanTask{{File: data, DeletionVectorFiles: []iceberg.DataFile{dvFile}}})

		var want []int64
		for id := n + 1; id < 4*n-1; id++ {
			if id%n != 0 && id%n != n-1 && id != 3*n+5 {
				want = append(want, id)
			}
		}
		require.Equal(t, want, got)
	})

	t.Run("no group matches", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "data.parquet")
		data := writeRowFilterParquet(t, path, 4, rowFilterTestGroupRows)
		scan := newRowFilterScan(t, iceberg.EqualTo(iceberg.Reference("key"), int64(2*rowFilterTestGroupRows)))

		got := scanIDs(t, scan, []FileScanTask{{File: data}, {File: data}})

		require.Empty(t, got)
	})

	t.Run("every group matches", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "data.parquet")
		data := writeRowFilterParquet(t, path, 4, rowFilterTestGroupRows)
		scan := newRowFilterScan(t, iceberg.EqualTo(iceberg.Reference("key"), int64(0)))

		got := scanIDs(t, scan, []FileScanTask{{File: data}})

		n := int64(rowFilterTestGroupRows)
		require.Equal(t, []int64{0, n, 2 * n, 3 * n}, got)
	})

	for _, coalesce := range []bool{false, true} {
		t.Run(fmt.Sprintf("reads only the filter column of skipped groups, coalesce=%t", coalesce), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "data.parquet")
			data := writeRowFilterParquet(t, path, 4, rowFilterTestGroupRows)
			content, err := os.ReadFile(path)
			require.NoError(t, err)
			rio := &remoteIO{MemFS: iceio.NewMemFS()}
			require.NoError(t, rio.WriteFile(t.Context(), path, content))
			bytesRead := func(filter iceberg.BooleanExpression) ([]int64, int64) {
				scan := newRowFilterScan(t, filter)
				scan.fs = rio
				scan.options = iceberg.Properties{ParquetCoalesceReadsKey: strconv.FormatBool(coalesce)}
				before := rio.bytes.Load()
				ids := scanIDs(t, scan, []FileScanTask{{File: data}})

				return ids, rio.bytes.Load() - before
			}

			all, allBytes := bytesRead(iceberg.AlwaysTrue{})
			require.Len(t, all, 4*rowFilterTestGroupRows)
			got, filteredBytes := bytesRead(iceberg.EqualTo(iceberg.Reference("key"), int64(2*rowFilterTestGroupRows+5)))
			require.Equal(t, []int64{2*rowFilterTestGroupRows + 5}, got)
			require.Less(t, 2*filteredBytes, allBytes)
		})
	}
}

func BenchmarkArrowScanSelectiveRowFilter(b *testing.B) {
	const (
		groups       = 16
		rowsPerGroup = 16384
	)
	path := filepath.Join(b.TempDir(), "data.parquet")
	data := writeRowFilterParquet(b, path, groups, rowsPerGroup)
	// Keys of the second to last row of every group but the first.
	var lateKeys []int64
	for g := 1; g < groups; g++ {
		lateKeys = append(lateKeys, int64((g+1)*rowsPerGroup-2))
	}
	for _, tc := range []struct {
		name     string
		filter   iceberg.BooleanExpression
		wantRows int64
	}{
		{name: "one_group_matches", filter: iceberg.EqualTo(iceberg.Reference("key"), int64(5*rowsPerGroup+7)), wantRows: 1},
		{name: "every_group_matches", filter: iceberg.EqualTo(iceberg.Reference("key"), int64(0)), wantRows: groups},
		{name: "first_group_misses", filter: iceberg.IsIn(iceberg.Reference("key"), lateKeys...), wantRows: groups - 1},
	} {
		b.Run(tc.name, func(b *testing.B) {
			scan := newRowFilterScan(b, tc.filter)
			b.ReportAllocs()
			for b.Loop() {
				_, records, err := scan.GetRecords(context.Background(), []FileScanTask{{File: data}})
				if err != nil {
					b.Fatal(err)
				}
				var rows int64
				for rec, err := range records {
					if err != nil {
						b.Fatal(err)
					}
					rows += rec.NumRows()
					rec.Release()
				}
				if rows != tc.wantRows {
					b.Fatalf("got %d rows, want %d", rows, tc.wantRows)
				}
			}
		})
	}
}
