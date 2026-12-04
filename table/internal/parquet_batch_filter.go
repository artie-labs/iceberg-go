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

package internal

import (
	"context"
	"errors"
	"io"
	"slices"

	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

const (
	// minSkipBatches is the shortest gap, in filter batches, worth a seek:
	// each seek rebuilds the page reader of every column.
	minSkipBatches = 2
	// maxRangesPerGroup caps the seeks in one row group.
	maxRangesPerGroup = 8
)

// matchingRanges returns the ranges of row group rg that hold the batches of
// fr.Props.BatchSize rows where rf matches a row, shaped by shapeRanges, or nil
// when no row matches. It returns the whole group, without reading further,
// once the matching batches cover over 3/4 of it, and with dense set when the
// first matching batch matched in over half its rows.
func matchingRanges(ctx context.Context, fr *pqarrow.FileReader, rf *RowGroupRowFilter, rg int) ([]RowRange, bool, error) {
	numRows := fr.ParquetReader().MetaData().RowGroup(rg).NumRows()
	whole := []RowRange{{0, numRows}}
	rr, err := fr.GetRecordReader(ctx, rf.Cols, []int{rg})
	if err != nil {
		return nil, false, err
	}
	defer rr.Release()

	var ranges []RowRange
	var pos, covered int64
	for rr.Next() {
		rec := rr.RecordBatch()
		rows := rec.NumRows()
		n, err := rf.Match(rec)
		if err != nil {
			return nil, false, err
		}
		if n > 0 {
			if len(ranges) == 0 && 2*n > rows {
				return whole, true, nil
			}
			if k := len(ranges) - 1; k >= 0 && ranges[k].End == pos {
				ranges[k].End = pos + rows
			} else {
				ranges = append(ranges, RowRange{pos, pos + rows})
			}
			if covered += rows; 4*covered > 3*numRows {
				return whole, false, nil
			}
		}
		pos += rows
	}
	if err := rr.Err(); err != nil && !errors.Is(err, io.EOF) {
		return nil, false, err
	}
	if len(ranges) == 0 {
		return nil, false, nil
	}

	return shapeRanges(ranges, numRows, fr.Props.BatchSize), false, nil
}

// shapeRanges fills the gaps between ranges shorter than minSkipBatches
// batches, then the smallest gaps until at most maxRangesPerGroup ranges are
// left. It returns the whole group when the ranges skip under a quarter of it.
func shapeRanges(ranges []RowRange, numRows, batch int64) []RowRange {
	out := ranges[:1]
	for _, r := range ranges[1:] {
		if last := &out[len(out)-1]; r.Start-last.End < minSkipBatches*batch {
			last.End = r.End
		} else {
			out = append(out, r)
		}
	}
	for len(out) > maxRangesPerGroup {
		k := 1
		for i := 2; i < len(out); i++ {
			if out[i].Start-out[i-1].End < out[k].Start-out[k-1].End {
				k = i
			}
		}
		out[k-1].End = out[k].End
		out = slices.Delete(out, k, k+1)
	}

	var kept int64
	for _, r := range out {
		kept += r.End - r.Start
	}
	if 4*(numRows-kept) < numRows {
		return []RowRange{{0, numRows}}
	}

	return out
}

// rangeReadable reports whether the cols of row group rg (nil means all) can
// be read by row range: each is flat and its chunk has an offset index, so a
// seek does not walk the pages from the chunk start.
func rangeReadable(meta *metadata.FileMetaData, cols []int, rg int) bool {
	rgMeta := meta.RowGroup(rg)
	for _, c := range orAll(cols, meta.Schema.NumColumns()) {
		if meta.Schema.Column(c).MaxRepetitionLevel() > 0 {
			return false
		}
		if _, ok := rgMeta.OffsetIndexLocation(c); !ok {
			return false
		}
	}

	return true
}
