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
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSortedCompactionRecords_NestedAndNulls sorts rows spread over several
// batches, with nulls in the sort key and a struct column (which Arrow's
// chunked Take cannot gather without concatenating) carried along.
func TestSortedCompactionRecords_NestedAndNulls(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "s", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 3, Name: "x", Type: iceberg.PrimitiveTypes.String},
		)},
	)
	sc := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "s", Type: arrow.StructOf(arrow.Field{Name: "x", Type: arrow.BinaryTypes.String, Nullable: true}), Nullable: true},
	}, nil)

	inputs := []string{
		`[{"id": 4, "s": {"x": "d"}}, {"id": null, "s": {"x": "n"}}, {"id": 1, "s": {"x": "a"}}]`,
		`[{"id": 3, "s": {"x": "c"}}]`,
		`[{"id": 5, "s": null}, {"id": 2, "s": {"x": "b"}}]`,
	}
	records := func(yield func(arrow.RecordBatch, error) bool) {
		for _, in := range inputs {
			rec, _, err := array.RecordFromJSON(mem, sc, strings.NewReader(in))
			if err != nil {
				yield(nil, err)

				return
			}
			if !yield(rec, nil) {
				return
			}
		}
	}

	order, err := NewSortOrder(1, []SortField{{
		SourceIDs: []int{1}, Transform: iceberg.IdentityTransform{},
		Direction: SortASC, NullOrder: NullsFirst,
	}})
	require.NoError(t, err)

	// mem tracks only the input batches: arrow-go's sort_indices kernel does
	// not release its scratch buffers, so compute allocations stay untracked.
	ctx := t.Context()
	var got []map[string]any
	var sizes []int64
	for rec, err := range sortedCompactionRecords(ctx, *iceberg.UnpartitionedSpec, schema, order, 4, records) {
		require.NoError(t, err)
		sizes = append(sizes, rec.NumRows())
		b, err := rec.MarshalJSON()
		rec.Release()
		require.NoError(t, err)
		var rows []map[string]any
		require.NoError(t, json.Unmarshal(b, &rows))
		got = append(got, rows...)
	}

	assert.Equal(t, []int64{4, 2}, sizes)
	want := []map[string]any{
		{"id": nil, "s": map[string]any{"x": "n"}},
		{"id": float64(1), "s": map[string]any{"x": "a"}},
		{"id": float64(2), "s": map[string]any{"x": "b"}},
		{"id": float64(3), "s": map[string]any{"x": "c"}},
		{"id": float64(4), "s": map[string]any{"x": "d"}},
		{"id": float64(5), "s": nil},
	}
	assert.Equal(t, want, got)
}

func TestCompareFloat_IcebergOrder(t *testing.T) {
	// Ascending order required by the Iceberg spec.
	want := []float64{
		math.Copysign(math.NaN(), -1), math.Inf(-1), -1, math.Copysign(0, -1), 0, 1, math.Inf(1), math.NaN(),
	}
	for i, x := range want {
		for j, y := range want {
			assert.Equal(t, cmpInts(i, j), compareFloat(x, y), "compare(%v, %v)", x, y)
		}
	}
}

func cmpInts(a, b int) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

// TestSortedCompactionRecords_FloatOrder sorts a float column holding NaN,
// infinities and a null, which Arrow's sort kernel would order with NaN
// next to the nulls rather than where the Iceberg spec puts it.
func TestSortedCompactionRecords_FloatOrder(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "v", Type: iceberg.PrimitiveTypes.Float64})
	sc := arrow.NewSchema([]arrow.Field{{Name: "v", Type: arrow.PrimitiveTypes.Float64, Nullable: true}}, nil)

	tests := []struct {
		name      string
		direction SortDirection
		nullOrder NullOrder
		want      []string
	}{
		{"asc nulls first", SortASC, NullsFirst, []string{"null", "-Inf", "-1", "1", "+Inf", "NaN"}},
		{"desc nulls last", SortDESC, NullsLast, []string{"NaN", "+Inf", "1", "-1", "-Inf", "null"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			records := func(yield func(arrow.RecordBatch, error) bool) {
				bldr := array.NewFloat64Builder(mem)
				defer bldr.Release()
				bldr.AppendValues([]float64{math.NaN(), 1, 0, math.Inf(-1), math.Inf(1), -1}, []bool{true, true, false, true, true, true})
				col := bldr.NewArray()
				defer col.Release()
				yield(array.NewRecordBatch(sc, []arrow.Array{col}, int64(col.Len())), nil)
			}
			order, err := NewSortOrder(1, []SortField{{
				SourceIDs: []int{1}, Transform: iceberg.IdentityTransform{},
				Direction: tt.direction, NullOrder: tt.nullOrder,
			}})
			require.NoError(t, err)

			var got []string
			for rec, err := range sortedCompactionRecords(t.Context(), *iceberg.UnpartitionedSpec, schema, order, 100, records) {
				require.NoError(t, err)
				col := rec.Column(0).(*array.Float64)
				for i := range col.Len() {
					if col.IsNull(i) {
						got = append(got, "null")
					} else {
						got = append(got, col.ValueStr(i))
					}
				}
				rec.Release()
			}
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestClaimableSortOrderID(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp, Required: true},
		iceberg.NestedField{ID: 3, Name: "a", Type: iceberg.PrimitiveTypes.Float64},
	)
	field := func(id int, transform iceberg.Transform) SortField {
		return SortField{SourceIDs: []int{id}, Transform: transform, Direction: SortASC, NullOrder: NullsFirst}
	}

	tests := []struct {
		name    string
		fields  []SortField
		claimed bool
	}{
		{"identity fields", []SortField{field(1, iceberg.IdentityTransform{}), field(3, iceberg.IdentityTransform{})}, true},
		{"order-preserving last field", []SortField{field(1, iceberg.IdentityTransform{}), field(2, iceberg.DayTransform{})}, true},
		// Sorting by ts orders rows that share a day, so id is not sorted within a day.
		{"order-preserving field before another", []SortField{field(2, iceberg.DayTransform{}), field(1, iceberg.IdentityTransform{})}, false},
		{"transform does not preserve order", []SortField{field(1, iceberg.BucketTransform{NumBuckets: 4})}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			order, err := NewSortOrder(1, tt.fields)
			require.NoError(t, err)
			meta, err := NewMetadata(schema, iceberg.UnpartitionedSpec, order, "s3://bucket/t", nil)
			require.NoError(t, err)

			want := UnsortedSortOrderID
			if tt.claimed {
				want = meta.SortOrder().OrderID()
			}
			assert.Equal(t, want, claimableSortOrderID(meta, meta.SortOrder()))
		})
	}
}

func TestPresortedPartitions(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "p", Type: iceberg.PrimitiveTypes.String, Required: true},
	)
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{2}, FieldID: 1000, Transform: iceberg.IdentityTransform{}, Name: "p",
	})
	order, err := NewSortOrder(1, []SortField{{
		SourceIDs: []int{1}, Transform: iceberg.IdentityTransform{}, Direction: SortASC, NullOrder: NullsFirst,
	}})
	require.NoError(t, err)
	meta, err := NewMetadata(schema, &spec, order, "s3://bucket/t", nil)
	require.NoError(t, err)
	order, spec = meta.SortOrder(), meta.PartitionSpec()

	task := func(path, partition string, sortOrderID *int) FileScanTask {
		bldr, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData, path, iceberg.ParquetFile,
			map[int]any{1000: partition}, nil, nil, 1, 1)
		require.NoError(t, err)
		if sortOrderID != nil {
			bldr.SortOrderID(*sortOrderID)
		}

		return FileScanTask{File: bldr.Build()}
	}
	id, other := order.OrderID(), order.OrderID()+1

	a1, b1, a2 := task("a1", "a", &id), task("b1", "b", &id), task("a2", "a", &id)
	parts, ok := presortedPartitions(meta, spec, order, []FileScanTask{a1, b1, a2}, 2)
	require.True(t, ok)
	require.Len(t, parts, 2)
	assert.Equal(t, []string{"a1", "a2"}, []string{parts[0][0].File.FilePath(), parts[0][1].File.FilePath()})
	assert.Equal(t, "b1", parts[1][0].File.FilePath())

	_, ok = presortedPartitions(meta, spec, order, []FileScanTask{a1, b1, a2}, 1)
	assert.False(t, ok, "a partition with more files than streams may be open must be sorted, not merged")
	_, ok = presortedPartitions(meta, spec, order, []FileScanTask{a1, task("a3", "a", nil)}, 2)
	assert.False(t, ok, "a file without sort_order_id must be sorted, not merged")
	_, ok = presortedPartitions(meta, spec, order, []FileScanTask{a1, task("a3", "a", &other)}, 2)
	assert.False(t, ok, "a file sorted by another order must be sorted, not merged")

	truncated, err := NewSortOrder(1, []SortField{
		{SourceIDs: []int{1}, Transform: iceberg.IdentityTransform{}, Direction: SortASC, NullOrder: NullsFirst},
		{SourceIDs: []int{2}, Transform: iceberg.TruncateTransform{Width: 1}, Direction: SortASC, NullOrder: NullsFirst},
	})
	require.NoError(t, err)
	truncMeta, err := NewMetadata(schema, &spec, truncated, "s3://bucket/t", nil)
	require.NoError(t, err)
	truncated = truncMeta.SortOrder()
	truncID := truncated.OrderID()
	require.Equal(t, truncID, claimableSortOrderID(truncMeta, truncated))
	_, ok = presortedPartitions(truncMeta, spec, truncated,
		[]FileScanTask{task("t1", "a", &truncID), task("t2", "a", &truncID)}, 2)
	assert.False(t, ok, "files sorted by a transform may be unsorted by its source column, so they must be sorted, not merged")
}

var mergeTestSchema = arrow.NewSchema([]arrow.Field{
	{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	{Name: "src", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
}, nil)

func mergeTestComparator(t *testing.T, direction SortDirection, nullOrder NullOrder) rowComparator {
	t.Helper()

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "src", Type: iceberg.PrimitiveTypes.Int64},
	)
	order, err := NewSortOrder(1, []SortField{{
		SourceIDs: []int{1}, Transform: iceberg.IdentityTransform{}, Direction: direction, NullOrder: nullOrder,
	}})
	require.NoError(t, err)
	rows, err := newRowComparator(order, schema, mergeTestSchema)
	require.NoError(t, err)

	return rows
}

// idStream yields one batch per entry of batches, each row tagged with src.
func idStream(mem memory.Allocator, src int, batches ...[]any) iter.Seq2[arrow.RecordBatch, error] {
	return func(yield func(arrow.RecordBatch, error) bool) {
		for _, ids := range batches {
			rows := make([]map[string]any, len(ids))
			for i, id := range ids {
				rows[i] = map[string]any{"id": id, "src": src}
			}
			b, err := json.Marshal(rows)
			if err != nil {
				yield(nil, err)

				return
			}
			rec, _, err := array.RecordFromJSON(mem, mergeTestSchema, strings.NewReader(string(b)))
			if err != nil {
				yield(nil, err)

				return
			}
			if !yield(rec, nil) {
				return
			}
		}
	}
}

type mergedRows struct {
	ids, srcs []any
	sizes     []int64
}

func runMerge(t *testing.T, rows rowComparator, batchRows int64, streams ...iter.Seq2[arrow.RecordBatch, error]) (mergedRows, error) {
	t.Helper()

	paths := make([]string, len(streams))
	for i := range paths {
		paths[i] = "f" + string(rune('0'+i)) + ".parquet"
	}
	var (
		got     mergedRows
		lastErr error
	)
	mergeSortedStreams(t.Context(), rows, paths, streams, batchRows, func(rec arrow.RecordBatch, err error) bool {
		if err != nil {
			lastErr = err

			return false
		}
		defer rec.Release()
		got.sizes = append(got.sizes, rec.NumRows())
		ids, srcs := rec.Column(0).(*array.Int64), rec.Column(1).(*array.Int64)
		for i := range ids.Len() {
			if ids.IsNull(i) {
				got.ids = append(got.ids, nil)
			} else {
				got.ids = append(got.ids, ids.Value(i))
			}
			got.srcs = append(got.srcs, srcs.Value(i))
		}

		return true
	})

	return got, lastErr
}

func TestMergeSortedStreams_Interleaved(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	got, err := runMerge(t, mergeTestComparator(t, SortASC, NullsFirst), 4,
		idStream(mem, 0, []any{1, 4}, []any{7}),
		idStream(mem, 1, []any{}, []any{2, 3}, []any{9}),
		idStream(mem, 2, []any{5, 6, 8}),
		idStream(mem, 3),
	)
	require.NoError(t, err)
	assert.Equal(t, []any{int64(1), int64(2), int64(3), int64(4), int64(5), int64(6), int64(7), int64(8), int64(9)}, got.ids)
	assert.Equal(t, []int64{4, 4, 1}, got.sizes)
}

func TestMergeSortedStreams_TiesKeepStreamOrder(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	got, err := runMerge(t, mergeTestComparator(t, SortASC, NullsFirst), 100,
		idStream(mem, 0, []any{1, 2}),
		idStream(mem, 1, []any{1, 2}),
	)
	require.NoError(t, err)
	assert.Equal(t, []any{int64(1), int64(1), int64(2), int64(2)}, got.ids)
	assert.Equal(t, []any{int64(0), int64(1), int64(0), int64(1)}, got.srcs)
}

func TestMergeSortedStreams_DisjointStreamsFillOneBatch(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	got, err := runMerge(t, mergeTestComparator(t, SortASC, NullsFirst), 100,
		idStream(mem, 1, []any{4, 5, 6}),
		idStream(mem, 0, []any{1, 2, 3}),
	)
	require.NoError(t, err)
	assert.Equal(t, []any{int64(1), int64(2), int64(3), int64(4), int64(5), int64(6)}, got.ids)
	assert.Equal(t, []int64{6}, got.sizes)
}

func TestMergeSortedStreams_DescendingNullsLast(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	got, err := runMerge(t, mergeTestComparator(t, SortDESC, NullsLast), 2,
		idStream(mem, 0, []any{5, nil}),
		idStream(mem, 1, []any{6, 2}, []any{nil}),
	)
	require.NoError(t, err)
	assert.Equal(t, []any{int64(6), int64(5), int64(2), nil, nil}, got.ids)
}

func TestMergeSortedStreams_RejectsUnsortedInput(t *testing.T) {
	tests := []struct {
		name    string
		batches [][]any
	}{
		{"within a batch", [][]any{{1, 3, 2}}},
		{"across batches", [][]any{{1, 5}, {3}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			_, err := runMerge(t, mergeTestComparator(t, SortASC, NullsFirst), 100,
				idStream(mem, 0, []any{0, 4}),
				idStream(mem, 1, tt.batches...),
			)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "f1.parquet")
		})
	}
}

func TestMergeSortedStreams_EarlyStopReleases(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	streams := []iter.Seq2[arrow.RecordBatch, error]{
		idStream(mem, 0, []any{1, 3}, []any{5, 7}),
		idStream(mem, 1, []any{2, 4}, []any{6, 8}),
	}
	batches := 0
	ok := mergeSortedStreams(t.Context(), mergeTestComparator(t, SortASC, NullsFirst), []string{"a", "b"}, streams, 3,
		func(rec arrow.RecordBatch, err error) bool {
			require.NoError(t, err)
			rec.Release()
			batches++

			return false
		})
	assert.False(t, ok)
	assert.Equal(t, 1, batches)
}

// sortRunsTestInput returns a schema partitioned by "p" and sorted by "id",
// and batches whose rows repeat ids and interleave two partitions. "src"
// numbers the rows in input order.
func sortRunsTestInput(t *testing.T, mem memory.Allocator) (iceberg.PartitionSpec, *iceberg.Schema, SortOrder, iter.Seq2[arrow.RecordBatch, error]) {
	t.Helper()

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "p", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 3, Name: "src", Type: iceberg.PrimitiveTypes.Int64},
	)
	sc, err := SchemaToArrowSchema(schema, nil, true, false)
	require.NoError(t, err)
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{2}, FieldID: 1000, Name: "p", Transform: iceberg.IdentityTransform{},
	})
	order, err := NewSortOrder(1, []SortField{{
		SourceIDs: []int{1}, Transform: iceberg.IdentityTransform{}, Direction: SortASC, NullOrder: NullsFirst,
	}})
	require.NoError(t, err)

	records := func(yield func(arrow.RecordBatch, error) bool) {
		src := 0
		for range 7 {
			bldr := array.NewRecordBuilder(mem, sc)
			for range 50 {
				if src%11 == 0 {
					bldr.Field(0).AppendNull()
				} else {
					bldr.Field(0).(*array.Int64Builder).Append(int64(src * 37 % 23))
				}
				bldr.Field(1).(*array.StringBuilder).Append([]string{"a", "b", "b"}[src%3])
				bldr.Field(2).(*array.Int64Builder).Append(int64(src))
				src++
			}
			rec := bldr.NewRecordBatch()
			bldr.Release()
			if !yield(rec, nil) {
				return
			}
		}
	}

	return spec, schema, order, records
}

// TestSortedRunCompactionRecords checks that sorting in runs yields the
// rows a whole sort does, ties in input order, for runs of one batch, of
// several batches and with a last run left over.
func TestSortedRunCompactionRecords(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	spec, schema, order, records := sortRunsTestInput(t, mem)
	var batchBytes int64
	for rec := range records {
		batchBytes = recordNBytes(rec)
		rec.Release()

		break
	}
	read := func(sorted iter.Seq2[arrow.RecordBatch, error]) (rows []string) {
		for rec, err := range sorted {
			require.NoError(t, err)
			assert.LessOrEqual(t, rec.NumRows(), int64(64))
			for r := range int(rec.NumRows()) {
				rows = append(rows, rec.Column(1).ValueStr(r)+"/"+rec.Column(0).ValueStr(r)+"/"+rec.Column(2).ValueStr(r))
			}
			rec.Release()
		}

		return rows
	}

	inRuns := func(runBytes int64) []string {
		return read(sortedRunCompactionRecords(t.Context(), spec, schema, order, 64, runBytes, records))
	}

	want := read(sortedCompactionRecords(t.Context(), spec, schema, order, 64, records))
	require.Len(t, want, 350)
	assert.Equal(t, want, inRuns(1))
	assert.Equal(t, want, inRuns(batchBytes+1))
	assert.Equal(t, want, inRuns(6*batchBytes))
	// The input ends exactly at the end of a run.
	assert.Equal(t, want, inRuns(7*batchBytes))
	// One run holds everything.
	assert.Equal(t, want, inRuns(math.MaxInt64))
}

func TestSortedRunCompactionRecords_StopEarly(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	spec, schema, order, records := sortRunsTestInput(t, mem)
	{
		// The consumer stops during the merge.
		for rec, err := range sortedRunCompactionRecords(t.Context(), spec, schema, order, 8, 1, records) {
			require.NoError(t, err)
			rec.Release()

			break
		}
	}
	{
		// The input fails after some runs are already compressed.
		errRead := errors.New("read failed")
		failing := func(yield func(arrow.RecordBatch, error) bool) {
			n := 0
			for rec := range records {
				if n++; n == 4 {
					rec.Release()
					yield(nil, errRead)

					return
				}
				if !yield(rec, nil) {
					return
				}
			}
		}
		var got error
		for _, err := range sortedRunCompactionRecords(t.Context(), spec, schema, order, 8, 1, failing) {
			got = err
		}
		assert.ErrorIs(t, got, errRead)
	}
}

// TestSortedRun_KeepsEveryType checks that rows of every Iceberg type,
// spread unsorted over several batches, read back from a compressed run
// sorted, with the scan's own schema and the values of their row.
func TestSortedRun_KeepsEveryType(t *testing.T) {
	// value is the JSON value of a row, distinct for each n from 0 to 9.
	columns := []struct {
		typ   iceberg.Type
		value func(n int) string
	}{
		{iceberg.PrimitiveTypes.Bool, func(n int) string { return strconv.FormatBool(n%2 == 0) }},
		{iceberg.PrimitiveTypes.Int32, strconv.Itoa},
		{iceberg.PrimitiveTypes.Int64, strconv.Itoa},
		{iceberg.PrimitiveTypes.Float32, func(n int) string { return fmt.Sprintf("%d.5", n) }},
		{iceberg.PrimitiveTypes.Float64, func(n int) string { return fmt.Sprintf("%d.25", n) }},
		{iceberg.PrimitiveTypes.Date, func(n int) string { return fmt.Sprintf(`"2026-01-1%d"`, n) }},
		{iceberg.PrimitiveTypes.Time, func(n int) string { return fmt.Sprintf(`"01:02:0%d.000001"`, n) }},
		{iceberg.PrimitiveTypes.Timestamp, func(n int) string { return fmt.Sprintf(`"2026-01-01T00:00:0%d.000001"`, n) }},
		{iceberg.PrimitiveTypes.TimestampTz, func(n int) string { return fmt.Sprintf(`"2026-01-01T00:00:0%d.000001Z"`, n) }},
		{iceberg.PrimitiveTypes.TimestampNs, func(n int) string { return fmt.Sprintf(`"2026-01-01T00:00:0%d.000000001"`, n) }},
		{iceberg.PrimitiveTypes.TimestampTzNs, func(n int) string { return fmt.Sprintf(`"2026-01-01T00:00:0%d.000000001Z"`, n) }},
		{iceberg.PrimitiveTypes.String, func(n int) string { return strconv.Quote(strings.Repeat("s", n)) }},
		{iceberg.PrimitiveTypes.Binary, func(n int) string { return fmt.Sprintf(`"AAA%d"`, n) }},
		{iceberg.PrimitiveTypes.UUID, func(n int) string { return fmt.Sprintf(`"00000000-0000-0000-0000-00000000000%d"`, n) }},
		{iceberg.UnknownType{}, func(int) string { return "null" }},
		{iceberg.VariantType{}, func(n int) string { return fmt.Sprintf(`{"k": [%d, "v"]}`, n) }},
		{iceberg.GeometryType{}, func(n int) string { return fmt.Sprintf(`"AAA%d"`, n) }},
		{iceberg.GeographyType{}, func(n int) string { return fmt.Sprintf(`"AAA%d"`, n) }},
		{iceberg.MustFixedTypeOf(3), func(n int) string { return fmt.Sprintf(`"AAA%d"`, n) }},
		{iceberg.MustDecimalTypeOf(38, 6), func(n int) string { return fmt.Sprintf(`"%d.000001"`, n) }},
		{iceberg.NewListType(100, iceberg.PrimitiveTypes.String, false), func(n int) string {
			return "[" + strings.TrimSuffix(strings.Repeat(`"e",`, n), ",") + "]"
		}},
		{iceberg.NewMapType(101, iceberg.PrimitiveTypes.String, 102, iceberg.PrimitiveTypes.Int64, false), func(n int) string {
			return fmt.Sprintf(`[{"key": "k%d", "value": %d}]`, n, n)
		}},
		{iceberg.NewStructType(iceberg.NestedField{ID: 103, Name: "x", Type: iceberg.PrimitiveTypes.String}), func(n int) string {
			return fmt.Sprintf(`{"x": "x%d"}`, n)
		}},
	}
	fields := []iceberg.NestedField{{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true}}
	for i, c := range columns {
		fields = append(fields, iceberg.NestedField{ID: i + 2, Name: "c" + strconv.Itoa(i), Type: c.typ})
	}
	schema := iceberg.NewSchema(0, fields...)
	order, err := NewSortOrder(1, []SortField{{
		SourceIDs: []int{1}, Transform: iceberg.IdentityTransform{}, Direction: SortASC, NullOrder: NullsFirst,
	}})
	require.NoError(t, err)

	for _, largeTypes := range []bool{false, true} {
		sc, err := SchemaToArrowSchema(schema, nil, true, largeTypes)
		require.NoError(t, err)
		// Row 4 is null in every column but id.
		batch := func(ids ...int) arrow.RecordBatch {
			rows := make([]string, len(ids))
			for i, id := range ids {
				row := []string{fmt.Sprintf(`"id": %d`, id)}
				for c, column := range columns {
					if id != 4 {
						row = append(row, fmt.Sprintf(`"c%d": %s`, c, column.value(id)))
					}
				}
				rows[i] = "{" + strings.Join(row, ", ") + "}"
			}
			rec, _, err := array.RecordFromJSON(memory.DefaultAllocator, sc, strings.NewReader("["+strings.Join(rows, ",")+"]"))
			require.NoError(t, err)

			return rec
		}
		want := batch(0, 1, 2, 3, 4, 5, 6, 7, 8, 9)
		defer want.Release()
		input := []arrow.RecordBatch{batch(7, 2, 9), batch(4, 0), batch(5, 8, 1, 6, 3)}
		defer func() {
			for _, rec := range input {
				rec.Release()
			}
		}()

		rows, err := newRowComparator(order, schema, sc)
		require.NoError(t, err)
		run, err := encodeSortedRun(t.Context(), input, rows, 4)
		require.NoError(t, err)
		var read int64
		for got, err := range sortedRunRecords(t.Context(), run) {
			require.NoError(t, err)
			assert.True(t, sc.Equal(got.Schema()), "want %s, got %s", sc, got.Schema())
			wantRows := want.NewSlice(read, read+got.NumRows())
			for c := range int(got.NumCols()) {
				assert.True(t, array.Equal(wantRows.Column(c), got.Column(c)), "%s: want %s, got %s",
					sc.Field(c), wantRows.Column(c), got.Column(c))
			}
			read += got.NumRows()
			wantRows.Release()
			got.Release()
		}
		assert.Equal(t, want.NumRows(), read)
	}
}

// TestSortedRun_LargeRow reads back a row that stays over 256 MiB when
// compressed, which is more than an Arrow IPC reader accepts by default.
func TestSortedRun_LargeRow(t *testing.T) {
	if testing.Short() {
		t.Skip("holds a few copies of a 257 MiB value")
	}

	value := make([]byte, 257<<20)
	_, _ = rand.NewChaCha8([32]byte{}).Read(value)
	sc := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "value", Type: arrow.BinaryTypes.Binary},
	}, nil)
	bldr := array.NewRecordBuilder(memory.DefaultAllocator, sc)
	defer bldr.Release()
	bldr.Field(0).(*array.Int64Builder).Append(1)
	bldr.Field(1).(*array.BinaryBuilder).Append(value)
	rec := bldr.NewRecordBatch()
	defer rec.Release()

	run, err := encodeSortedRun(t.Context(), []arrow.RecordBatch{rec}, mergeTestComparator(t, SortASC, NullsFirst), 1)
	require.NoError(t, err)
	read := 0
	for got, err := range sortedRunRecords(t.Context(), run) {
		require.NoError(t, err)
		assert.True(t, bytes.Equal(value, got.Column(1).(*array.Binary).Value(0)))
		got.Release()
		read++
	}
	assert.Equal(t, 1, read)
}

func TestWithCompactionSortRunBytes(t *testing.T) {
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64})
	order, err := NewSortOrder(1, []SortField{{
		SourceIDs: []int{1}, Transform: iceberg.IdentityTransform{}, Direction: SortASC, NullOrder: NullsFirst,
	}})
	require.NoError(t, err)
	meta, err := NewMetadata(schema, iceberg.UnpartitionedSpec, order, "file:///tmp/t", nil)
	require.NoError(t, err)
	tbl := New(Identifier{"db", "t"}, meta, "", nil, nil)

	runBytes := func(opts ...CompactionGroupOption) int64 {
		cfg := compactionGroupConfig{}
		WithCompactionSortOrder(order)(&cfg)
		for _, opt := range opts {
			opt(&cfg)
		}
		strategy, err := cfg.rewriteStrategy(tbl)
		require.NoError(t, err)

		return strategy.(sortStrategy).runBytes
	}

	assert.Equal(t, int64(256<<20), runBytes(WithCompactionSortRunBytes(256<<20)))
	// Off by default, and a value that is not positive is ignored.
	assert.Zero(t, runBytes())
	assert.Zero(t, runBytes(WithCompactionSortRunBytes(0)))
	assert.Zero(t, runBytes(WithCompactionSortRunBytes(-1)))
}

// nestedSortTestSchema has a sort source x nested in struct s. The Arrow
// schema lists s's children in a different order than the Iceberg schema,
// so resolution must match children by name, not position.
func nestedSortTestSchema() (*iceberg.Schema, *arrow.Schema) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "s", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 3, Name: "x", Type: iceberg.PrimitiveTypes.Int64},
			iceberg.NestedField{ID: 4, Name: "y", Type: iceberg.PrimitiveTypes.String},
		)},
	)
	sc := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "s", Type: arrow.StructOf(
			arrow.Field{Name: "y", Type: arrow.BinaryTypes.String, Nullable: true},
			arrow.Field{Name: "x", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		), Nullable: true},
	}, nil)

	return schema, sc
}

// nestedRow is one row of nestedSortTestSchema. A nil x is a null x; sOK
// false makes s null while x keeps its value in the child array.
type nestedRow struct {
	id  int64
	x   *int64
	sOK bool
}

func nestedBatch(mem memory.Allocator, sc *arrow.Schema, rows ...nestedRow) arrow.RecordBatch {
	bldr := array.NewRecordBuilder(mem, sc)
	defer bldr.Release()
	st := bldr.Field(1).(*array.StructBuilder)
	for _, r := range rows {
		bldr.Field(0).(*array.Int64Builder).Append(r.id)
		// AppendValues, unlike Append(false), appends nothing to the children.
		st.AppendValues([]bool{r.sOK})
		st.FieldBuilder(0).(*array.StringBuilder).Append("y")
		if r.x == nil {
			st.FieldBuilder(1).(*array.Int64Builder).AppendNull()
		} else {
			st.FieldBuilder(1).(*array.Int64Builder).Append(*r.x)
		}
	}

	return bldr.NewRecordBatch()
}

func nestedStream(mem memory.Allocator, sc *arrow.Schema, batches ...[]nestedRow) iter.Seq2[arrow.RecordBatch, error] {
	return func(yield func(arrow.RecordBatch, error) bool) {
		for _, rows := range batches {
			if !yield(nestedBatch(mem, sc, rows...), nil) {
				return
			}
		}
	}
}

func collectInt64IDs(t *testing.T, rec arrow.RecordBatch) []int64 {
	t.Helper()

	return append([]int64(nil), rec.Column(0).(*array.Int64).Int64Values()...)
}

// TestSortedCompactionRecords_NestedKey sorts by a struct child across
// batches. A null parent struct sorts as a null key even though its child
// holds a value, the same as a null child.
func TestSortedCompactionRecords_NestedKey(t *testing.T) {
	schema, sc := nestedSortTestSchema()
	input := [][]nestedRow{
		{{id: 1, x: new(int64(30)), sOK: true}, {id: 2, x: new(int64(15)), sOK: false}, {id: 3, x: new(int64(10)), sOK: true}},
		{{id: 4, sOK: true}, {id: 5, x: new(int64(20)), sOK: true}},
	}

	for _, tc := range []struct {
		name      string
		direction SortDirection
		nullOrder NullOrder
		want      []int64
	}{
		{"asc nulls first", SortASC, NullsFirst, []int64{2, 4, 3, 5, 1}},
		{"desc nulls last", SortDESC, NullsLast, []int64{1, 5, 3, 2, 4}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			order, err := NewSortOrder(1, []SortField{identSort(3, tc.direction, tc.nullOrder)})
			require.NoError(t, err)

			var got []int64
			for rec, err := range sortedCompactionRecords(t.Context(), *iceberg.UnpartitionedSpec, schema, order, 10,
				nestedStream(mem, sc, input...)) {
				require.NoError(t, err)
				got = append(got, collectInt64IDs(t, rec)...)
				rec.Release()
			}
			assert.Equal(t, tc.want, got)
		})
	}
}

// TestMergeSortedStreams_NestedKey merges streams sorted by a struct child
// through the unbound comparator the merge heap uses.
func TestMergeSortedStreams_NestedKey(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	schema, sc := nestedSortTestSchema()
	order, err := NewSortOrder(1, []SortField{identSort(3, SortASC, NullsFirst)})
	require.NoError(t, err)
	rows, err := newRowComparator(order, schema, sc)
	require.NoError(t, err)

	streams := []iter.Seq2[arrow.RecordBatch, error]{
		nestedStream(mem, sc,
			[]nestedRow{{id: 1, x: new(int64(25)), sOK: false}, {id: 2, x: new(int64(10)), sOK: true}},
			[]nestedRow{{id: 3, x: new(int64(40)), sOK: true}}),
		nestedStream(mem, sc,
			[]nestedRow{{id: 4, sOK: true}, {id: 5, x: new(int64(20)), sOK: true}, {id: 6, x: new(int64(30)), sOK: true}}),
	}

	var got []int64
	ok := mergeSortedStreams(t.Context(), rows, []string{"f0", "f1"}, streams, 10,
		func(rec arrow.RecordBatch, err error) bool {
			require.NoError(t, err)
			got = append(got, collectInt64IDs(t, rec)...)
			rec.Release()

			return true
		})
	require.True(t, ok)
	assert.Equal(t, []int64{1, 4, 2, 5, 6, 3}, got)
}

// TestMergeSortedStreams_NestedKeyRejectsUnsorted checks a stream against
// the nested key: a null parent after a non-null key is out of order for
// nulls first, whatever its child holds.
func TestMergeSortedStreams_NestedKeyRejectsUnsorted(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	schema, sc := nestedSortTestSchema()
	order, err := NewSortOrder(1, []SortField{identSort(3, SortASC, NullsFirst)})
	require.NoError(t, err)
	rows, err := newRowComparator(order, schema, sc)
	require.NoError(t, err)

	streams := []iter.Seq2[arrow.RecordBatch, error]{
		nestedStream(mem, sc, []nestedRow{{id: 1, x: new(int64(10)), sOK: true}, {id: 2, x: new(int64(20)), sOK: false}}),
	}
	var mergeErr error
	mergeSortedStreams(t.Context(), rows, []string{"f0"}, streams, 10,
		func(rec arrow.RecordBatch, err error) bool {
			if err != nil {
				mergeErr = err

				return false
			}
			rec.Release()

			return true
		})
	require.ErrorContains(t, mergeErr, "is not sorted by the sort order")
}
