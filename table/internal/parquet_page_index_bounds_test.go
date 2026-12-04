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

package internal_test

import (
	"cmp"
	"context"
	"encoding/binary"
	"fmt"
	"maps"
	"math"
	"math/big"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/artie-labs/iceberg-go/table/internal"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

const boundsRows = 6000

var boundsSchema = iceberg.NewSchema(0,
	iceberg.NestedField{ID: 1, Name: "asc", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	iceberg.NestedField{ID: 2, Name: "desc", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	iceberg.NestedField{ID: 3, Name: "b", Type: iceberg.PrimitiveTypes.Bool},
	iceberg.NestedField{ID: 4, Name: "i", Type: iceberg.PrimitiveTypes.Int32},
	iceberg.NestedField{ID: 5, Name: "l", Type: iceberg.PrimitiveTypes.Int64},
	iceberg.NestedField{ID: 6, Name: "f", Type: iceberg.PrimitiveTypes.Float32},
	iceberg.NestedField{ID: 7, Name: "d", Type: iceberg.PrimitiveTypes.Float64},
	iceberg.NestedField{ID: 8, Name: "dec9", Type: iceberg.MustDecimalTypeOf(9, 2)},
	iceberg.NestedField{ID: 9, Name: "dec18", Type: iceberg.MustDecimalTypeOf(18, 4)},
	iceberg.NestedField{ID: 10, Name: "dec38", Type: iceberg.MustDecimalTypeOf(38, 10)},
	iceberg.NestedField{ID: 11, Name: "date", Type: iceberg.PrimitiveTypes.Date},
	iceberg.NestedField{ID: 12, Name: "time", Type: iceberg.PrimitiveTypes.Time},
	iceberg.NestedField{ID: 13, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp},
	iceberg.NestedField{ID: 14, Name: "tstz", Type: iceberg.PrimitiveTypes.TimestampTz},
	iceberg.NestedField{ID: 15, Name: "s", Type: iceberg.PrimitiveTypes.String},
	iceberg.NestedField{ID: 16, Name: "bin", Type: iceberg.PrimitiveTypes.Binary},
	iceberg.NestedField{ID: 17, Name: "u", Type: iceberg.PrimitiveTypes.UUID},
	iceberg.NestedField{ID: 18, Name: "fx", Type: iceberg.MustFixedTypeOf(5)},
)

// boundsBatch fills every column of sc with seeded values that expose sort
// order bugs: negative numbers, NaN and signed zeros, bytes above 0x7f, and
// random nulls plus an all-null stretch (rows 1500-1999) in optional columns.
func boundsBatch(t *testing.T, mem memory.Allocator, sc *iceberg.Schema) arrow.RecordBatch {
	t.Helper()
	arrowSchema, err := table.SchemaToArrowSchema(sc, nil, true, false)
	require.NoError(t, err)
	b := array.NewRecordBuilder(mem, arrowSchema)
	defer b.Release()
	r := rand.New(rand.NewPCG(1, 2))
	floats := []float64{math.NaN(), math.Copysign(0, -1), 0, math.Inf(1), math.Inf(-1)}
	text := func(n int) []byte {
		out := make([]byte, n)
		for i := range out {
			out[i] = "a~\x00\x7f\x80\xc3\xa9\xff"[r.IntN(8)]
		}

		return out
	}
	for i := range boundsRows {
		for c, field := range sc.Fields() {
			if !field.Required && ((i >= 1500 && i < 2000) || r.IntN(10) == 0) {
				b.Field(c).AppendNull()

				continue
			}
			signed := r.Int64N(2_000_000_000) - 1_000_000_000
			switch fb := b.Field(c).(type) {
			case *array.Int64Builder:
				if field.Name == "asc" {
					signed = int64(i)
				}
				fb.Append(signed * 1_000_000_007)
			case *array.Int32Builder:
				if field.Name == "desc" {
					signed = int64(boundsRows - i)
				}
				fb.Append(int32(signed))
			case *array.BooleanBuilder:
				fb.Append(r.IntN(2) == 0)
			case *array.Float32Builder:
				if r.IntN(8) == 0 {
					fb.Append(float32(floats[r.IntN(len(floats))]))
				} else {
					fb.Append(float32(signed) / 7)
				}
			case *array.Float64Builder:
				if r.IntN(8) == 0 {
					fb.Append(floats[r.IntN(len(floats))])
				} else {
					fb.Append(float64(signed) / 7)
				}
			case *array.Decimal128Builder:
				n := decimal128.FromI64(signed / 10)
				if field.Name == "dec38" {
					n = n.Mul(decimal128.FromI64(r.Int64N(1 << 62)))
				}
				fb.Append(n)
			case *array.Date32Builder:
				fb.Append(arrow.Date32(signed / 20_000))
			case *array.Time64Builder:
				fb.Append(arrow.Time64(r.Int64N(86_400_000_000)))
			case *array.TimestampBuilder:
				fb.Append(arrow.Timestamp(signed * 2_000_000))
			case *array.StringBuilder:
				fb.Append(string(text(r.IntN(12))))
			case *array.BinaryBuilder:
				fb.Append(text(r.IntN(12)))
			case *extensions.UUIDBuilder:
				fb.Append(uuid.UUID(text(16)))
			case *array.FixedSizeBinaryBuilder:
				fb.Append(text(5))
			default:
				t.Fatalf("no generator for %s", field.Name)
			}
		}
	}

	return b.NewRecordBatch()
}

// boundsKey returns value i of arr as a *big.Int, float64 or string, ordered
// as an Iceberg reader orders it. ok is false for nulls and NaN, which never
// count toward min and max.
func boundsKey(arr arrow.Array, i int) (key any, ok bool) {
	if arr.IsNull(i) {
		return nil, false
	}
	switch a := arr.(type) {
	case *array.Boolean:
		if a.Value(i) {
			return big.NewInt(1), true
		}

		return big.NewInt(0), true
	case *array.Int32:
		return big.NewInt(int64(a.Value(i))), true
	case *array.Int64:
		return big.NewInt(a.Value(i)), true
	case *array.Date32:
		return big.NewInt(int64(a.Value(i))), true
	case *array.Time64:
		return big.NewInt(int64(a.Value(i))), true
	case *array.Timestamp:
		return big.NewInt(int64(a.Value(i))), true
	case *array.Decimal128:
		return a.Value(i).BigInt(), true
	case *array.Float32:
		f := float64(a.Value(i))

		return f, !math.IsNaN(f)
	case *array.Float64:
		return a.Value(i), !math.IsNaN(a.Value(i))
	case *array.String:
		return a.Value(i), true
	case *array.Binary:
		return string(a.Value(i)), true
	case *array.FixedSizeBinary:
		return string(a.Value(i)), true
	case array.ExtensionArray:
		return boundsKey(a.Storage(), i)
	}
	panic("no key for " + arr.DataType().String())
}

// indexKey decodes a plain-encoded column index bound into a boundsKey value.
func indexKey(col *schema.Column, raw []byte) any {
	switch col.PhysicalType() {
	case parquet.Types.Boolean:
		return big.NewInt(int64(raw[0]))
	case parquet.Types.Int32:
		return big.NewInt(int64(int32(binary.LittleEndian.Uint32(raw))))
	case parquet.Types.Int64:
		return big.NewInt(int64(binary.LittleEndian.Uint64(raw)))
	case parquet.Types.Float:
		return float64(math.Float32frombits(binary.LittleEndian.Uint32(raw)))
	case parquet.Types.Double:
		return math.Float64frombits(binary.LittleEndian.Uint64(raw))
	case parquet.Types.FixedLenByteArray:
		if _, ok := col.LogicalType().(schema.DecimalLogicalType); ok {
			n := new(big.Int).SetBytes(raw)
			if raw[0]&0x80 != 0 {
				n.Sub(n, new(big.Int).Lsh(big.NewInt(1), uint(8*len(raw))))
			}

			return n
		}
	}

	return string(raw)
}

func compareKeys(a, b any) int {
	switch a := a.(type) {
	case *big.Int:
		return a.Cmp(b.(*big.Int))
	case float64:
		return cmp.Compare(a, b.(float64))
	}

	return strings.Compare(a.(string), b.(string))
}

// requirePageIndexBounds checks every page of every column against the values
// written to it: null counts and null pages match, the page min and max bound
// every value in the page, and a claimed boundary order holds. A wrong bound
// lets a page-skipping reader drop rows that match a filter.
func requirePageIndexBounds(t *testing.T, rdr *file.Reader, batch arrow.RecordBatch) {
	t.Helper()
	require.EqualValues(t, batch.NumCols(), rdr.MetaData().Schema.NumColumns(), "flat columns only")
	var start int64
	for rg := range rdr.NumRowGroups() {
		rows := rdr.MetaData().RowGroup(rg).NumRows()
		rgIdx, err := rdr.GetPageIndexReader().RowGroup(rg)
		require.NoError(t, err)
		for c := range int(batch.NumCols()) {
			col := rdr.MetaData().Schema.Column(c)
			arr := batch.Column(c)
			cidx, err := rgIdx.GetColumnIndex(c)
			require.NoError(t, err)
			require.NotNil(t, cidx, "%s row group %d has no column index", col.Name(), rg)
			oidx, err := rgIdx.GetOffsetIndex(c)
			require.NoError(t, err)
			locs := oidx.GetPageLocations()
			require.Greater(t, len(locs), 1, "%s row group %d", col.Name(), rg)
			require.Len(t, cidx.GetNullPages(), len(locs))
			require.True(t, cidx.IsSetNullCounts(), col.Name())

			var mins, maxs []any
			for p, loc := range locs {
				msg := fmt.Sprintf("%s row group %d page %d", col.Name(), rg, p)
				lo, hi := start+loc.FirstRowIndex, start+rows
				if p+1 < len(locs) {
					hi = start + locs[p+1].FirstRowIndex
				}
				var nulls int64
				var lowest, highest any
				for i := int(lo); i < int(hi); i++ {
					if arr.IsNull(i) {
						nulls++

						continue
					}
					k, ok := boundsKey(arr, i)
					if !ok {
						continue
					}
					if lowest == nil || compareKeys(k, lowest) < 0 {
						lowest = k
					}
					if highest == nil || compareKeys(k, highest) > 0 {
						highest = k
					}
				}
				require.Equal(t, nulls, cidx.GetNullCounts()[p], msg)
				require.Equal(t, nulls == hi-lo, cidx.GetNullPages()[p], msg)
				if cidx.GetNullPages()[p] {
					continue
				}
				require.NotNil(t, lowest, "%s has no non-NaN value", msg)
				pageMin, pageMax := indexKey(col, cidx.GetMinValues()[p]), indexKey(col, cidx.GetMaxValues()[p])
				require.LessOrEqual(t, compareKeys(pageMin, lowest), 0, "%s min %v above value %v", msg, pageMin, lowest)
				require.GreaterOrEqual(t, compareKeys(pageMax, highest), 0, "%s max %v below value %v", msg, pageMax, highest)
				mins, maxs = append(mins, pageMin), append(maxs, pageMax)
			}

			for p := 1; p < len(mins); p++ {
				switch cidx.GetBoundaryOrder() {
				case metadata.Ascending:
					require.True(t, compareKeys(mins[p-1], mins[p]) <= 0 && compareKeys(maxs[p-1], maxs[p]) <= 0,
						"%s row group %d: ascending order broken at page %d", col.Name(), rg, p)
				case metadata.Descending:
					require.True(t, compareKeys(mins[p-1], mins[p]) >= 0 && compareKeys(maxs[p-1], maxs[p]) >= 0,
						"%s row group %d: descending order broken at page %d", col.Name(), rg, p)
				}
			}
		}
		start += rows
	}
	require.EqualValues(t, batch.NumRows(), start)
}

func TestParquetPageIndexBoundsHoldPerPage(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	data := boundsBatch(t, mem, boundsSchema)
	defer data.Release()

	cases := []struct {
		name  string
		props iceberg.Properties
	}{
		{name: "defaults", props: iceberg.Properties{}},
		{name: "dictionary off v1 pages", props: iceberg.Properties{internal.ParquetDictEnabledKey: "false", internal.ParquetPageVersionKey: "1"}},
		{name: "dictionary on v1 pages", props: iceberg.Properties{internal.ParquetPageVersionKey: "1"}},
		{name: "dictionary off v2 pages", props: iceberg.Properties{internal.ParquetDictEnabledKey: "false"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			props := iceberg.Properties{internal.ParquetPageSizeBytesKey: "64", internal.ParquetRowGroupLimitKey: "2500"}
			maps.Copy(props, tc.props)
			rdr := writeBoundsFile(t, boundsSchema, iceberg.EntryContentData, props, data)
			requirePageIndexBounds(t, rdr, data)

			rgIdx, err := rdr.GetPageIndexReader().RowGroup(0)
			require.NoError(t, err)
			for c, want := range map[int]metadata.BoundaryOrder{0: metadata.Ascending, 1: metadata.Descending} {
				cidx, err := rgIdx.GetColumnIndex(c)
				require.NoError(t, err)
				require.Equal(t, want, cidx.GetBoundaryOrder(), boundsSchema.Field(c).Name)
			}
		})
	}

	t.Run("position deletes", func(t *testing.T) {
		arrowSchema, err := table.SchemaToArrowSchema(iceberg.PositionalDeleteSchema, nil, true, false)
		require.NoError(t, err)
		b := array.NewRecordBuilder(mem, arrowSchema)
		defer b.Release()
		for i := range boundsRows {
			b.Field(0).(*array.StringBuilder).Append(fmt.Sprintf("s3://bucket/data/%03d.parquet", i/500))
			b.Field(1).(*array.Int64Builder).Append(int64(i%500) * 3)
		}
		deletes := b.NewRecordBatch()
		defer deletes.Release()
		rdr := writeBoundsFile(t, iceberg.PositionalDeleteSchema, iceberg.EntryContentPosDeletes,
			iceberg.Properties{internal.ParquetPageSizeBytesKey: "64", internal.ParquetDictEnabledKey: "false"}, deletes)
		requirePageIndexBounds(t, rdr, deletes)
	})

	// A page of only NaN has no min or max, so the chunk must carry no column
	// index at all: a reader would otherwise skip the page under any filter.
	t.Run("all NaN page drops the column index", func(t *testing.T) {
		sc := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "d", Type: iceberg.PrimitiveTypes.Float64, Required: true})
		arrowSchema, err := table.SchemaToArrowSchema(sc, nil, true, false)
		require.NoError(t, err)
		b := array.NewRecordBuilder(mem, arrowSchema)
		defer b.Release()
		for i := range 3000 {
			v := float64(i)
			if i >= 1000 && i < 1500 {
				v = math.NaN()
			}
			b.Field(0).(*array.Float64Builder).Append(v)
		}
		nans := b.NewRecordBatch()
		defer nans.Release()
		rdr := writeBoundsFile(t, sc, iceberg.EntryContentData,
			iceberg.Properties{
				internal.ParquetPageSizeBytesKey: "64", internal.ParquetPageRowLimitKey: "100",
				internal.ParquetDictEnabledKey: "false",
			}, nans)
		rgIdx, err := rdr.GetPageIndexReader().RowGroup(0)
		require.NoError(t, err)
		cidx, err := rgIdx.GetColumnIndex(0)
		require.NoError(t, err)
		require.Nil(t, cidx)
		oidx, err := rgIdx.GetOffsetIndex(0)
		require.NoError(t, err)
		require.Greater(t, len(oidx.GetPageLocations()), 1)
	})
}

func writeBoundsFile(t *testing.T, sc *iceberg.Schema, content iceberg.ManifestEntryContent, props iceberg.Properties, batch arrow.RecordBatch) *file.Reader {
	t.Helper()
	statsCols := make(map[int]internal.StatisticsCollector)
	for _, f := range sc.Fields() {
		statsCols[f.ID] = internal.StatisticsCollector{
			FieldID: f.ID, ColName: f.Name, IcebergTyp: f.Type.(iceberg.PrimitiveType),
			Mode: internal.MetricsMode{Typ: internal.MetricModeNone},
		}
	}
	fs := iceio.NewMemFS()
	format := internal.GetFileFormat(iceberg.ParquetFile)
	w, err := format.NewFileWriter(context.Background(), fs, nil, internal.WriteFileInfo{
		FileSchema: sc,
		Spec:       *iceberg.UnpartitionedSpec,
		FileName:   "mem://page-index/bounds.parquet",
		WriteProps: format.GetWriteProperties(props),
		Content:    content,
		StatsCols:  statsCols,
	}, batch.Schema())
	require.NoError(t, err)
	require.NoError(t, w.Write(batch))
	df, err := w.Close()
	require.NoError(t, err)
	input, err := fs.Open(context.Background(), df.FilePath())
	require.NoError(t, err)
	t.Cleanup(func() { input.Close() })
	rdr, err := file.NewParquetReader(input)
	require.NoError(t, err)
	t.Cleanup(func() { rdr.Close() })

	return rdr
}
