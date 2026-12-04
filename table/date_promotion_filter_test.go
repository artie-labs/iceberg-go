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
	"context"
	"path/filepath"
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newDatePromotedTable appends each files entry as one data file while "d" is
// a date, then promotes "d" to target, so every data file still stores d as a
// date with 4-byte bounds.
func newDatePromotedTable(t *testing.T, spec *iceberg.PartitionSpec, target iceberg.Type, files ...string) *table.Table {
	t.Helper()

	location := filepath.ToSlash(t.TempDir())
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "d", Type: iceberg.PrimitiveTypes.Date},
	)
	meta, err := table.NewMetadata(schema, spec, table.UnsortedSortOrder, location,
		iceberg.Properties{table.PropertyFormatVersion: "3"})
	require.NoError(t, err)

	metaLoc := location + "/metadata/v1.metadata.json"
	fsF := func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }
	cat := &concurrentTestCatalog{metadata: meta, location: metaLoc, fsF: fsF}
	tbl := table.New(table.Identifier{"db", "date_promotion"}, meta, metaLoc, fsF, cat)

	for _, rows := range files {
		tbl = appendRows(t, tbl, rows)
	}

	tx := tbl.NewTransaction()
	require.NoError(t, tx.UpdateSchema(true, true).
		UpdateColumn([]string{"d"}, table.ColumnUpdate{
			FieldType: iceberg.Optional[iceberg.Type]{Valid: true, Val: target},
		}).Commit())
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)

	return tbl
}

// filteredIDs reads only "id": the scan does not yet project a date file
// column to its promoted timestamp type.
func filteredIDs(t *testing.T, tbl *table.Table, filter iceberg.BooleanExpression) []int64 {
	t.Helper()

	_, itr, err := tbl.Scan(table.WithRowFilter(filter), table.WithSelectedFields("id")).ToArrowRecords(t.Context())
	require.NoError(t, err)

	ids := []int64{}
	for rec, err := range itr {
		require.NoError(t, err)
		col := rec.Column(rec.Schema().FieldIndices("id")[0]).(*array.Int64)
		ids = append(ids, col.Int64Values()...)
		rec.Release()
	}
	slices.Sort(ids)

	return ids
}

// TestTimestampFilterOnDatePromotedTable scans and deletes through the table
// API with timestamp filters on a column whose files store dates. A filter
// that is rewritten with the wrong day boundary, or bounds decoded in the
// wrong unit, returns or deletes the wrong rows without any error.
func TestTimestampFilterOnDatePromotedTable(t *testing.T) {
	const day = 19723
	targets := []struct {
		name   string
		typ    iceberg.Type
		perDay int64
		lit    func(units int64) iceberg.Literal
	}{
		{
			name:   "timestamp",
			typ:    iceberg.PrimitiveTypes.Timestamp,
			perDay: 86_400_000_000,
			lit:    func(u int64) iceberg.Literal { return iceberg.NewLiteral(iceberg.Timestamp(u)) },
		},
		{
			name:   "timestamp_ns",
			typ:    iceberg.PrimitiveTypes.TimestampNs,
			perDay: 86_400_000_000_000,
			lit:    func(u int64) iceberg.Literal { return iceberg.NewLiteral(iceberg.TimestampNano(u)) },
		},
	}

	for _, target := range targets {
		t.Run(target.name, func(t *testing.T) {
			lit := target.lit
			d := iceberg.Reference("d")
			noon := lit(day*target.perDay + target.perDay/2)
			nextMidnight := lit((day + 1) * target.perDay)
			farMidnight := lit((day + 30) * target.perDay)

			// One file per row, so a delete drops whole files from bounds alone,
			// plus a file holding both days for the row filter.
			dayFile, nextDayFile, nullFile := `[{"id": 1, "d": 19723}]`, `[{"id": 2, "d": 19724}]`, `[{"id": 3, "d": null}]`
			tbl := newDatePromotedTable(t, iceberg.UnpartitionedSpec, target.typ, dayFile, nextDayFile, nullFile,
				`[{"id": 4, "d": 19723}, {"id": 5, "d": 19724}]`)

			scans := []struct {
				name   string
				filter iceberg.BooleanExpression
				want   []int64
			}{
				{"less than noon", iceberg.LiteralPredicate(iceberg.OpLT, d, noon), []int64{1, 4}},
				{"less than or equal noon", iceberg.LiteralPredicate(iceberg.OpLTEQ, d, noon), []int64{1, 4}},
				{"greater than noon", iceberg.LiteralPredicate(iceberg.OpGT, d, noon), []int64{2, 5}},
				{"greater than or equal noon", iceberg.LiteralPredicate(iceberg.OpGTEQ, d, noon), []int64{2, 5}},
				{"equal noon", iceberg.LiteralPredicate(iceberg.OpEQ, d, noon), []int64{}},
				{"not equal noon", iceberg.LiteralPredicate(iceberg.OpNEQ, d, noon), []int64{1, 2, 4, 5}},
				{"not of equal noon", iceberg.NewNot(iceberg.LiteralPredicate(iceberg.OpEQ, d, noon)), []int64{1, 2, 4, 5}},
				{"equal next midnight", iceberg.LiteralPredicate(iceberg.OpEQ, d, nextMidnight), []int64{2, 5}},
				{"less than next midnight", iceberg.LiteralPredicate(iceberg.OpLT, d, nextMidnight), []int64{1, 4}},
				{"in noon or next midnight", iceberg.SetPredicate(iceberg.OpIn, d, []iceberg.Literal{noon, nextMidnight}), []int64{2, 5}},
				{"not in noon", iceberg.SetPredicate(iceberg.OpNotIn, d, []iceberg.Literal{noon}), []int64{1, 2, 4, 5}},
				{"equal far midnight is pruned", iceberg.LiteralPredicate(iceberg.OpEQ, d, farMidnight), []int64{}},
				{"is null", iceberg.IsNull(d), []int64{3}},
			}
			for _, tt := range scans {
				t.Run("scan "+tt.name, func(t *testing.T) {
					assert.Equal(t, tt.want, filteredIDs(t, tbl, tt.filter))
				})
			}

			deletes := []struct {
				name   string
				filter iceberg.BooleanExpression
				want   []int64
			}{
				{"delete less than noon", iceberg.LiteralPredicate(iceberg.OpLT, d, noon), []int64{2, 3}},
				{"delete less than or equal noon", iceberg.LiteralPredicate(iceberg.OpLTEQ, d, noon), []int64{2, 3}},
				{"delete greater than noon", iceberg.LiteralPredicate(iceberg.OpGT, d, noon), []int64{1, 3}},
				{"delete greater than or equal noon", iceberg.LiteralPredicate(iceberg.OpGTEQ, d, noon), []int64{1, 3}},
				{"delete equal noon", iceberg.LiteralPredicate(iceberg.OpEQ, d, noon), []int64{1, 2, 3}},
				{"delete equal next midnight", iceberg.LiteralPredicate(iceberg.OpEQ, d, nextMidnight), []int64{1, 3}},
				{"delete in noon or next midnight", iceberg.SetPredicate(iceberg.OpIn, d, []iceberg.Literal{noon, nextMidnight}), []int64{1, 3}},
			}
			for _, tt := range deletes {
				t.Run(tt.name, func(t *testing.T) {
					tbl := newDatePromotedTable(t, iceberg.UnpartitionedSpec, target.typ, dayFile, nextDayFile, nullFile)
					tbl, err := tbl.Delete(t.Context(), tt.filter, nil)
					require.NoError(t, err)
					assert.Equal(t, tt.want, filteredIDs(t, tbl, iceberg.AlwaysTrue{}))
				})
			}
		})
	}
}

// TestTimestampFilterOnPartitionedDatePromotedTable covers identity and bucket
// partitions on a date column promoted to timestamp. Their partition values
// were written as dates and change meaning after the promotion, so they must
// not be used to prune files or simplify the row filter.
func TestTimestampFilterOnPartitionedDatePromotedTable(t *testing.T) {
	const (
		day    = 19723
		perDay = int64(86_400_000_000)
	)
	ts := func(u int64) iceberg.Literal { return iceberg.NewLiteral(iceberg.Timestamp(u)) }
	d := iceberg.Reference("d")
	midnight, noon, nextMidnight := ts(day*perDay), ts(day*perDay+perDay/2), ts((day+1)*perDay)

	transforms := []struct {
		name      string
		transform iceberg.Transform
	}{
		{"identity", iceberg.IdentityTransform{}},
		{"bucket", iceberg.BucketTransform{NumBuckets: 4}},
		{"day", iceberg.DayTransform{}},
	}

	for _, tr := range transforms {
		t.Run(tr.name, func(t *testing.T) {
			spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
				SourceIDs: []int{2}, FieldID: 1000, Name: "d_part", Transform: tr.transform,
			})
			files := []string{`[{"id": 1, "d": 19723}]`, `[{"id": 2, "d": 19724}]`, `[{"id": 3, "d": null}]`}
			tbl := newDatePromotedTable(t, &spec, iceberg.PrimitiveTypes.Timestamp, files...)

			scans := []struct {
				name   string
				filter iceberg.BooleanExpression
				want   []int64
			}{
				{"greater than noon", iceberg.LiteralPredicate(iceberg.OpGT, d, noon), []int64{2}},
				{"greater than or equal noon", iceberg.LiteralPredicate(iceberg.OpGTEQ, d, noon), []int64{2}},
				{"equal midnight", iceberg.LiteralPredicate(iceberg.OpEQ, d, midnight), []int64{1}},
				{"equal next midnight", iceberg.LiteralPredicate(iceberg.OpEQ, d, nextMidnight), []int64{2}},
				{"less than next midnight", iceberg.LiteralPredicate(iceberg.OpLT, d, nextMidnight), []int64{1}},
				{"in noon or next midnight", iceberg.SetPredicate(iceberg.OpIn, d, []iceberg.Literal{noon, nextMidnight}), []int64{2}},
				{"not in midnight", iceberg.SetPredicate(iceberg.OpNotIn, d, []iceberg.Literal{midnight}), []int64{2}},
				{"is null", iceberg.IsNull(d), []int64{3}},
			}
			for _, tt := range scans {
				t.Run("scan "+tt.name, func(t *testing.T) {
					assert.Equal(t, tt.want, filteredIDs(t, tbl, tt.filter))
				})
			}

			t.Run("scan with a file written after the promotion", func(t *testing.T) {
				tbl := appendRows(t, tbl, `[{"id": 4, "d": "2024-01-02T18:00:00"}]`)
				assert.Equal(t, []int64{2, 4}, filteredIDs(t, tbl, iceberg.LiteralPredicate(iceberg.OpGT, d, noon)))
			})

			deletes := []struct {
				name   string
				filter iceberg.BooleanExpression
				want   []int64
			}{
				{"delete equal midnight", iceberg.LiteralPredicate(iceberg.OpEQ, d, midnight), []int64{2, 3}},
				{"delete in noon or next midnight", iceberg.SetPredicate(iceberg.OpIn, d, []iceberg.Literal{noon, nextMidnight}), []int64{1, 3}},
			}
			for _, tt := range deletes {
				t.Run(tt.name, func(t *testing.T) {
					tbl := newDatePromotedTable(t, &spec, iceberg.PrimitiveTypes.Timestamp, files...)
					tbl, err := tbl.Delete(t.Context(), tt.filter, nil)
					require.NoError(t, err)
					assert.Equal(t, tt.want, filteredIDs(t, tbl, iceberg.AlwaysTrue{}))
				})
			}
		})
	}
}
