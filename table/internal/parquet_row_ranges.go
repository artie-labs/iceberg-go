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
	"fmt"
	"math"
	"sync/atomic"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

// RowRange is a half-open range of rows in a row group.
type RowRange struct{ Start, End int64 }

// rowRangeReader reads row ranges, at most batch rows per record. It seeks the
// columns to a range start unless the previous read ended there.
type rowRangeReader struct {
	refCount atomic.Int64
	sc       *arrow.Schema
	fields   []*pqarrow.ColumnReader
	mem      memory.Allocator
	batch    int64
	// ranges left to read, as row positions in the stream of the listed groups.
	ranges []RowRange
	pos    int64
	cur    arrow.RecordBatch
	err    error
}

// readRowRanges reads ranges[i] of rowGroups[i]. Each list of ranges is
// sorted and its ranges do not overlap. A batch size of 0 reads each range
// whole. Nil cols means all columns. Repeated columns are not supported.
func (w wrapPqArrowReader) readRowRanges(ctx context.Context, cols, rowGroups []int, ranges [][]RowRange) (array.RecordReader, error) {
	meta := w.ParquetReader().MetaData()
	cols, stream, err := rowRangeStream(meta, cols, rowGroups, ranges)
	if err != nil {
		return nil, err
	}
	if w.coalescer != nil {
		w.coalescer.plan(meta, cols, rowGroups)
		w.coalescer.planOffsetIndex(meta, rowGroups)
	}

	fields, sc, err := w.GetFieldReaders(ctx, cols, rowGroups)
	if err != nil {
		return nil, err
	}
	batch := w.Props.BatchSize
	if batch <= 0 {
		batch = math.MaxInt64
	}
	r := &rowRangeReader{
		sc: sc, fields: fields, mem: compute.GetAllocator(ctx), batch: batch, ranges: stream,
	}
	r.refCount.Add(1)

	return r, nil
}

// rowRangeStream checks the input and returns the columns to read and the
// ranges as row positions in the stream of the listed groups.
func rowRangeStream(meta *metadata.FileMetaData, cols, rowGroups []int, ranges [][]RowRange) ([]int, []RowRange, error) {
	if len(ranges) != len(rowGroups) {
		return nil, nil, fmt.Errorf("got %d range lists for %d row groups", len(ranges), len(rowGroups))
	}
	cols = orAll(cols, meta.Schema.NumColumns())
	for _, c := range cols {
		if c < 0 || c >= meta.Schema.NumColumns() || meta.Schema.Column(c).MaxRepetitionLevel() > 0 {
			// Seeking a list column only moves its item reader.
			return nil, nil, fmt.Errorf("column %d cannot be read by row range", c)
		}
	}
	var stream []RowRange
	var base int64
	for i, rg := range rowGroups {
		if rg < 0 || rg >= meta.NumRowGroups() {
			return nil, nil, fmt.Errorf("invalid row group %d, file has %d", rg, meta.NumRowGroups())
		}
		numRows := meta.RowGroup(rg).NumRows()
		var prev int64
		for _, r := range ranges[i] {
			if r.Start < prev || r.End <= r.Start || r.End > numRows {
				return nil, nil, fmt.Errorf("invalid row range [%d, %d) in row group %d with %d rows", r.Start, r.End, rg, numRows)
			}
			prev = r.End
			stream = append(stream, RowRange{base + r.Start, base + r.End})
		}
		base += numRows
	}

	return cols, stream, nil
}

func (r *rowRangeReader) Next() bool {
	if r.cur != nil {
		r.cur.Release()
		r.cur = nil
	}
	if r.err != nil || len(r.ranges) == 0 {
		return false
	}

	rg := r.ranges[0]
	seek := r.pos != rg.Start
	n := min(rg.End-rg.Start, r.batch)
	cols := make([]arrow.Array, 0, len(r.fields))
	defer func() {
		for _, c := range cols {
			c.Release()
		}
	}()
	for i, f := range r.fields {
		col, err := r.readField(f, seek, rg.Start, n)
		if err != nil {
			r.err = fmt.Errorf("column %s: %w", r.sc.Field(i).Name, err)

			return false
		}
		cols = append(cols, col)
	}

	r.cur = array.NewRecordBatch(r.sc, cols, n)
	r.pos = rg.Start + n
	if r.pos == rg.End {
		r.ranges = r.ranges[1:]
	} else {
		r.ranges[0].Start = r.pos
	}

	return true
}

func (r *rowRangeReader) readField(f *pqarrow.ColumnReader, seek bool, start, n int64) (arrow.Array, error) {
	if seek {
		if err := f.SeekToRow(start); err != nil {
			return nil, err
		}
	}
	data, err := f.NextBatch(n)
	if err != nil {
		return nil, err
	}
	defer data.Release()
	if int64(data.Len()) != n {
		return nil, fmt.Errorf("read %d rows, want %d", data.Len(), n)
	}
	if len(data.Chunks()) == 1 {
		c := data.Chunk(0)
		c.Retain()

		return c, nil
	}

	return array.Concatenate(data.Chunks(), r.mem)
}

func (r *rowRangeReader) Retain() { r.refCount.Add(1) }

func (r *rowRangeReader) Release() {
	if r.refCount.Add(-1) != 0 {
		return
	}
	if r.cur != nil {
		r.cur.Release()
		r.cur = nil
	}
	for _, f := range r.fields {
		f.Release()
	}
	r.fields = nil
}

func (r *rowRangeReader) Schema() *arrow.Schema { return r.sc }

func (r *rowRangeReader) RecordBatch() arrow.RecordBatch { return r.cur }

// Deprecated: Use [rowRangeReader.RecordBatch] instead.
func (r *rowRangeReader) Record() arrow.RecordBatch { return r.cur }

func (r *rowRangeReader) Err() error { return r.err }
