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
	"context"
	"errors"
	"iter"
	"slices"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
)

// upsertPositionMaxKeys bounds the key set held in memory and the IN filter
// planned for a batch; larger batches write equality deletes.
const upsertPositionMaxKeys = 10_000

// upsertRouteKeyNames returns the key column names when CommitEqualityDeletes
// may replace its equality deletes with a merge-on-read Delete. That Delete
// covers only the files planned now, so it needs serializable isolation: the
// commit then fails when a concurrent file may hold a key. A partitioned
// equality delete is scoped to its partition and the key filter is not.
func (t *Transaction) upsertRouteKeyNames(fieldIDs []int) ([]string, bool) {
	meta, err := t.txnMeta()
	if err != nil || !meta.props.GetBool(WriteEqualityDeleteAutoPositionKey, WriteEqualityDeleteAutoPositionDefault) {
		return nil, false
	}
	level, err := readIsolationLevel(meta.props, WriteDeleteIsolationLevelKey, WriteDeleteIsolationLevelDefault)
	if err != nil || level != IsolationSerializable || meta.formatVersion < 2 ||
		meta.props.Get(WriteDeleteModeKey, WriteDeleteModeDefault) != WriteModeMergeOnRead ||
		t.planningSnapshot(meta) == nil {
		return nil, false
	}
	spec, err := meta.CurrentSpec()
	if err != nil || spec == nil || !spec.IsUnpartitioned() {
		return nil, false
	}
	schema := meta.CurrentSchema()
	names, err := validateEqualityFieldIDs(schema, fieldIDs)
	if err != nil {
		return nil, false
	}
	// The Delete matcher reads top-level columns by name.
	if slices.ContainsFunc(names, func(n string) bool { return strings.Contains(n, ".") }) {
		return nil, false
	}

	return names, true
}

func (t *Transaction) commitRoutedUpsertDeletes(ctx context.Context, fieldIDs []int, names []string, records iter.Seq2[arrow.RecordBatch, error], snapshotProps iceberg.Properties) error {
	var recs []arrow.RecordBatch
	defer func() {
		for _, rec := range recs {
			rec.Release()
		}
	}()
	for rec, err := range records {
		if err != nil {
			return err
		}
		rec.Retain()
		recs = append(recs, rec)
	}
	replay := func(yield func(arrow.RecordBatch, error) bool) {
		for _, rec := range recs {
			if !yield(rec, nil) {
				return
			}
		}
	}

	meta, err := t.txnMeta()
	if err != nil {
		return err
	}
	keys, filter := upsertKeyFilter(meta.CurrentSchema(), names, recs)
	if keys == nil {
		return t.commitEqualityDeleteFiles(ctx, fieldIDs, replay, snapshotProps)
	}
	if len(keys) == 0 {
		return nil
	}

	// Bind the filter to the current schema, which names the key columns.
	scan, err := t.Scan(WithRowFilter(filter), WithSnapshotID(t.planningSnapshot(meta).SnapshotID), func(scan *Scan) {
		useSnapshotSchema := false
		scan.useSnapshotSchema = &useSnapshotSchema
	})
	if err != nil {
		return err
	}
	tasks, err := scan.PlanFiles(ctx)
	if err != nil {
		return err
	}
	files := set[string]{}
	var rows int64
	for _, task := range tasks {
		if _, ok := files[task.File.FilePath()]; !ok {
			files[task.File.FilePath()] = struct{}{}
			rows += task.File.Count()
		}
	}
	kind := chooseUpsertDeletes(upsertBatchStats{
		formatVersion:   meta.formatVersion,
		keys:            int64(len(keys)),
		candidatesKnown: true,
		candidateFiles:  len(files),
		candidateRows:   rows,
	})
	if kind == upsertDeleteEquality || kind == upsertDeleteNone && len(meta.updates) == 0 {
		return t.commitEqualityDeleteFiles(ctx, fieldIDs, replay, snapshotProps)
	}
	if err := t.Delete(ctx, filter, snapshotProps, WithDeleteRowMatcher(names, upsertKeyMatcher(names, keys))); err != nil {
		return err
	}
	// Commit skips validators when nothing is staged, so a delete that
	// matched no row would not fail on a concurrent append of a key.
	meta, err = t.txnMeta()
	if err != nil {
		return err
	}
	if len(meta.updates) == 0 {
		return t.commitEqualityDeleteFiles(ctx, fieldIDs, replay, snapshotProps)
	}

	return nil
}

// upsertKeyFilter returns the encoded distinct keys of recs and an AND of one
// IN filter per key column. Nil keys mean equality deletes: a key column is
// missing, null, not in the table's type or not a matcher key type, or there
// are too many keys.
func upsertKeyFilter(schema *iceberg.Schema, names []string, recs []arrow.RecordBatch) (set[string], iceberg.BooleanExpression) {
	types := make([]iceberg.Type, len(names))
	small := make([]arrow.DataType, len(names))
	large := make([]arrow.DataType, len(names))
	for i, name := range names {
		f, _ := schema.FindFieldByName(name)
		types[i] = f.Type
		if !upsertMatcherKeyType(f.Type) {
			return nil, nil
		}
		// makeColEncoder encodes string and large_string alike.
		small[i], _ = TypeToArrowType(f.Type, false, false)
		large[i], _ = TypeToArrowType(f.Type, false, true)
	}
	lits := make([][]iceberg.Literal, len(names))
	keys := set[string]{}
	var buf bytes.Buffer
	for _, rec := range recs {
		cols, encs := upsertKeyEncoders(rec, names)
		if cols == nil {
			return nil, nil
		}
		for i, col := range cols {
			if col.NullN() > 0 || !arrow.TypeEqual(col.DataType(), small[i]) && !arrow.TypeEqual(col.DataType(), large[i]) {
				return nil, nil
			}
		}
		for row := range int(rec.NumRows()) {
			encodeUpsertKey(&buf, encs, row)
			if _, ok := keys[string(buf.Bytes())]; ok {
				continue
			}
			keys[buf.String()] = struct{}{}
			if len(keys) > upsertPositionMaxKeys {
				return nil, nil
			}
			for i, col := range cols {
				lit, err := getArrowValueAsIcebergLiteral(col, row, types[i])
				if err != nil || lit == nil {
					return nil, nil
				}
				lits[i] = append(lits[i], lit)
			}
		}
	}

	filter := iceberg.BooleanExpression(iceberg.AlwaysTrue{})
	for i, name := range names {
		filter = iceberg.NewAnd(filter, iceberg.SetPredicate(iceberg.OpIn, iceberg.Reference(name), lits[i]))
	}

	return keys, filter
}

// upsertMatcherKeyType reports whether a scanned value and a batch value of
// type typ always encode to the same matcher key. Floats (-0, NaN), decimals,
// binary and other types take the equality path.
func upsertMatcherKeyType(typ iceberg.Type) bool {
	switch typ.(type) {
	case iceberg.Int32Type, iceberg.Int64Type, iceberg.StringType, iceberg.DateType,
		iceberg.TimestampType, iceberg.TimestampTzType:
		return true
	default:
		return false
	}
}

func upsertKeyEncoders(rec arrow.RecordBatch, names []string) ([]arrow.Array, []colEncoder) {
	cols := make([]arrow.Array, len(names))
	encs := make([]colEncoder, len(names))
	for i, name := range names {
		idx := rec.Schema().FieldIndices(name)
		if len(idx) != 1 {
			return nil, nil
		}
		cols[i] = rec.Column(idx[0])
		encs[i] = makeColEncoder(cols[i])
	}

	return cols, encs
}

func encodeUpsertKey(buf *bytes.Buffer, encs []colEncoder, row int) {
	buf.Reset()
	for _, enc := range encs {
		enc(buf, row)
	}
}

func upsertKeyMatcher(names []string, keys set[string]) DeleteRowMatcher {
	return func(_ context.Context, batch arrow.RecordBatch) (*array.Boolean, error) {
		cols, encs := upsertKeyEncoders(batch, names)
		if cols == nil {
			return nil, errors.New("delete batch is missing a key column")
		}
		bldr := array.NewBooleanBuilder(memory.DefaultAllocator)
		defer bldr.Release()
		bldr.Reserve(int(batch.NumRows()))
		var buf bytes.Buffer
		for row := range int(batch.NumRows()) {
			encodeUpsertKey(&buf, encs, row)
			_, ok := keys[string(buf.Bytes())]
			bldr.UnsafeAppend(ok)
		}

		return bldr.NewBooleanArray(), nil
	}
}
