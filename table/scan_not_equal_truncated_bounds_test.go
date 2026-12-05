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

//go:build integration

package table_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

func TestScanNotEqualTruncatedStringBounds(t *testing.T) {
	prefix := strings.Repeat("a", 16)
	maxRunes := strings.Repeat("\U0010FFFF", 17)
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "s", Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: 3, Name: "b", Type: iceberg.PrimitiveTypes.Binary, Required: true},
	)
	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "s", Type: arrow.BinaryTypes.String},
		{Name: "b", Type: arrow.BinaryTypes.Binary},
	}, nil)

	files := [][]string{
		{prefix + "X", prefix + "Y"},
		{prefix + "X"},
		{prefix},
		{maxRunes, maxRunes + "z"},
		{"", maxRunes},
		{""},
		{"", prefix + "X"},
	}
	all := map[int64]string{}
	tbl := newTestScanTable(t, "not_equal_truncated", schema)
	id := int64(0)
	for _, vals := range files {
		bldr := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
		for _, v := range vals {
			id++
			all[id] = v
			bldr.Field(0).(*array.Int64Builder).Append(id)
			bldr.Field(1).(*array.StringBuilder).Append(v)
			bldr.Field(2).(*array.BinaryBuilder).Append(binVal(v))
		}
		rec := bldr.NewRecordBatch()
		bldr.Release()
		rdr, err := array.NewRecordReader(arrowSchema, []arrow.RecordBatch{rec})
		require.NoError(t, err)
		tbl, err = tbl.Append(t.Context(), rdr, nil)
		rdr.Release()
		rec.Release()
		require.NoError(t, err)
	}

	for _, col := range []string{"s", "b"} {
		for _, v := range []string{prefix, prefix + "X", maxRunes, ""} {
			lit := func() iceberg.BooleanExpression {
				if col == "s" {
					return iceberg.NotEqualTo(iceberg.Reference(col), v)
				}
				return iceberg.NotEqualTo(iceberg.Reference(col), binVal(v))
			}
			litIn := func() iceberg.BooleanExpression {
				if col == "s" {
					return iceberg.NotIn(iceberg.Reference(col), v)
				}
				return iceberg.NotIn(iceberg.Reference(col), binVal(v))
			}
			var want []int64
			for id, s := range all {
				if s != v {
					want = append(want, id)
				}
			}
			slices.Sort(want)
			for name, filter := range map[string]iceberg.BooleanExpression{"not equal": lit(), "not in": litIn()} {
				t.Run(col+" "+name+" "+v[:min(4, len(v))], func(t *testing.T) {
					got := scanIDsWithCheckedAlloc(t, tbl, filter)
					require.ElementsMatch(t, want, got)
				})
			}
		}
	}

	t.Run("bounds", func(t *testing.T) {
		tasks, err := tbl.Scan().PlanFiles(t.Context())
		require.NoError(t, err)
		for _, task := range tasks {
			for _, f := range []int{2, 3} {
				lo, okLo := task.File.LowerBoundValues()[f]
				up, okUp := task.File.UpperBoundValues()[f]
				t.Logf("field=%d rows=%d lower=%q(%v) upper=%q(%v)", f, task.File.Count(), lo, okLo, up, okUp)
			}
		}
	})
	_ = table.WithRowFilter
}

// binVal maps U+10FFFF runes to 0xFF bytes so binary upper bounds can't be incremented either.
func binVal(v string) []byte {
	return []byte(strings.ReplaceAll(v, "\U0010FFFF", "\xff"))
}
