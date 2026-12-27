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
	"fmt"
	"slices"

	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/table/internal"
)

// rowRange is a half-open span of rows, relative to its row group.
type rowRange struct {
	start, end int64
}

// appendRange appends r to sorted ranges, joining it with the last range when
// they overlap or touch.
func appendRange(out []rowRange, r rowRange) []rowRange {
	if n := len(out); n > 0 && r.start <= out[n-1].end {
		out[n-1].end = max(out[n-1].end, r.end)

		return out
	}

	return append(out, r)
}

func intersectRanges(a, b []rowRange) []rowRange {
	var out []rowRange
	for i, j := 0, 0; i < len(a) && j < len(b); {
		if r := (rowRange{max(a[i].start, b[j].start), min(a[i].end, b[j].end)}); r.start < r.end {
			out = appendRange(out, r)
		}
		if a[i].end < b[j].end {
			i++
		} else {
			j++
		}
	}

	return out
}

func unionRanges(a, b []rowRange) []rowRange {
	var out []rowRange
	for i, j := 0, 0; i < len(a) || j < len(b); {
		if j == len(b) || (i < len(a) && a[i].start <= b[j].start) {
			out = appendRange(out, a[i])
			i++
		} else {
			out = appendRange(out, b[j])
			j++
		}
	}

	return out
}

// pageRowRanges returns the sorted rows of one row group that might match
// expr, using the group's page index. expr must be bound, with NOT rewritten
// away. A nil idx keeps all rows; an empty result means no row matches.
func pageRowRanges(
	expr iceberg.BooleanExpression,
	sortedInSets map[iceberg.BoundPredicate][]iceberg.Literal,
	rg *metadata.RowGroupMetaData,
	idx *metadata.RowGroupPageIndexReader,
	fieldIDToCol map[int]int,
) ([]rowRange, error) {
	if rg.NumRows() == 0 {
		return nil, nil
	}
	all := []rowRange{{0, rg.NumRows()}}
	if idx == nil {
		return all, nil
	}

	return iceberg.VisitExpr(expr, &pageIndexEval{
		sortedInSets: sortedInSets,
		rg:           rg,
		idx:          idx,
		fieldIDToCol: fieldIDToCol,
		all:          all,
	})
}

type pageIndexEval struct {
	sortedInSets map[iceberg.BoundPredicate][]iceberg.Literal
	rg           *metadata.RowGroupMetaData
	idx          *metadata.RowGroupPageIndexReader
	fieldIDToCol map[int]int
	all          []rowRange
}

func (p *pageIndexEval) VisitTrue() []rowRange               { return p.all }
func (p *pageIndexEval) VisitFalse() []rowRange              { return nil }
func (p *pageIndexEval) VisitAnd(l, r []rowRange) []rowRange { return intersectRanges(l, r) }
func (p *pageIndexEval) VisitOr(l, r []rowRange) []rowRange  { return unionRanges(l, r) }
func (p *pageIndexEval) VisitUnbound(iceberg.UnboundPredicate) []rowRange {
	panic("need bound predicate")
}

func (p *pageIndexEval) VisitNot([]rowRange) []rowRange {
	panic(fmt.Errorf("%w: NOT should be rewritten", iceberg.ErrInvalidArgument))
}

func (p *pageIndexEval) VisitBound(pred iceberg.BoundPredicate) []rowRange {
	term := pred.Term()
	if _, ok := term.(iceberg.BoundExtract); ok || isTransformedTerm(term) {
		return p.all
	}
	switch term.Type().(type) {
	case iceberg.GeometryType, iceberg.GeographyType:
		return p.all
	}
	fieldID := term.Ref().Field().ID
	col, ok := p.fieldIDToCol[fieldID]
	if !ok {
		return p.all
	}
	descr := p.rg.Schema.Column(col)
	// Page bounds of a millisecond timestamp are not in the filter's microseconds.
	if descr.MaxRepetitionLevel() > 0 || internal.IsTimestampMillis(descr) {
		return p.all
	}

	colIdx, err := p.idx.GetColumnIndex(col)
	if err != nil {
		panic(err)
	}
	offIdx, err := p.idx.GetOffsetIndex(col)
	if err != nil {
		panic(err)
	}
	if colIdx == nil || offIdx == nil {
		return p.all
	}
	locs, nullPages := offIdx.GetPageLocations(), colIdx.GetNullPages()
	if len(locs) == 0 || len(locs) != len(nullPages) || locs[0].FirstRowIndex != 0 {
		return p.all
	}
	mins, maxs := colIdx.GetMinValues(), colIdx.GetMaxValues()
	reverse := intBackedDecimal(descr)

	m := &inclusiveMetricsEval{
		metricsEvaluator: metricsEvaluator{
			valueCounts: map[int]int64{},
			nullCounts:  map[int]int64{},
			lowerBounds: map[int][]byte{},
			upperBounds: map[int][]byte{},
		},
		expr:         pred,
		sortedInSets: p.sortedInSets,
	}
	var out []rowRange
	for i, loc := range locs {
		end := p.rg.NumRows()
		if i+1 < len(locs) {
			end = locs[i+1].FirstRowIndex
		}
		rows := end - loc.FirstRowIndex
		m.valueCounts[fieldID] = rows
		delete(m.nullCounts, fieldID)
		if colIdx.IsSetNullCounts() {
			m.nullCounts[fieldID] = colIdx.GetNullCounts()[i]
		} else if nullPages[i] {
			m.nullCounts[fieldID] = rows
		}
		delete(m.lowerBounds, fieldID)
		delete(m.upperBounds, fieldID)
		if !nullPages[i] {
			lower, upper := mins[i], maxs[i]
			if reverse {
				// The index bytes are cached by the reader, so reverse a copy.
				lower, upper = slices.Clone(lower), slices.Clone(upper)
				slices.Reverse(lower)
				slices.Reverse(upper)
			}
			m.lowerBounds[fieldID], m.upperBounds[fieldID] = lower, upper
		}

		keep, err := iceberg.VisitExprEvaluator(pred, m)
		if err != nil {
			return p.all
		}
		if keep {
			out = appendRange(out, rowRange{loc.FirstRowIndex, end})
		}
	}

	return out
}
