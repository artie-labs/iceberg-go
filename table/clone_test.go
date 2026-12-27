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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/internal/uuid"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// countingCloneIO wraps a WriteFileIO to record every Open, ReadFile, Create,
// WriteFile, and Remove call and optionally inject a failure on the Nth Create.
type countingCloneIO struct {
	base *iceio.MemFS

	mu              sync.Mutex
	openedPaths     []string
	createdPaths    []string
	removedPaths    []string
	failOnCreateNum int // 1-based; 0 disables fault injection
	createCount     int
	injectedErr     error
}

func newCountingCloneIO() *countingCloneIO {
	return &countingCloneIO{base: iceio.NewMemFS()}
}

func (c *countingCloneIO) resetTracking() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.openedPaths = nil
	c.createdPaths = nil
	c.removedPaths = nil
	c.createCount = 0
	c.failOnCreateNum = 0
	c.injectedErr = nil
}

func (c *countingCloneIO) Open(ctx context.Context, name string) (iceio.File, error) {
	c.mu.Lock()
	c.openedPaths = append(c.openedPaths, name)
	c.mu.Unlock()

	return c.base.Open(ctx, name)
}

func (c *countingCloneIO) Create(ctx context.Context, name string) (iceio.FileWriter, error) {
	c.mu.Lock()
	c.createCount++
	if c.failOnCreateNum > 0 && c.createCount == c.failOnCreateNum {
		err := c.injectedErr
		if err == nil {
			err = errors.New("injected create failure")
		}
		c.mu.Unlock()

		return nil, err
	}
	c.createdPaths = append(c.createdPaths, name)
	c.mu.Unlock()

	return c.base.Create(ctx, name)
}

func (c *countingCloneIO) WriteFile(ctx context.Context, name string, content []byte) error {
	c.mu.Lock()
	c.createdPaths = append(c.createdPaths, name)
	c.mu.Unlock()

	return c.base.WriteFile(ctx, name, content)
}

func (c *countingCloneIO) Remove(ctx context.Context, name string) error {
	c.mu.Lock()
	c.removedPaths = append(c.removedPaths, name)
	c.mu.Unlock()

	return c.base.Remove(ctx, name)
}

func (c *countingCloneIO) assertZeroDataOrDeleteReads(t *testing.T) {
	t.Helper()
	c.mu.Lock()
	opened := slices.Clone(c.openedPaths)
	c.mu.Unlock()

	for _, p := range opened {
		lower := strings.ToLower(p)
		if strings.HasSuffix(lower, ".parquet") || strings.HasSuffix(lower, ".orc") || strings.HasSuffix(lower, ".puffin") {
			t.Fatalf("zero-copy invariant violated: opened data/delete file %q during clone", p)
		}
	}
}

func (c *countingCloneIO) assertZeroRemovesUnder(t *testing.T, prefix string) {
	t.Helper()
	c.mu.Lock()
	removed := slices.Clone(c.removedPaths)
	c.mu.Unlock()

	for _, p := range removed {
		if strings.HasPrefix(p, prefix) {
			t.Fatalf("rollback safety invariant violated: removed shared source file %q", p)
		}
	}
}

func (c *countingCloneIO) exists(path string) bool {
	f, err := c.base.Open(context.Background(), path)
	if err != nil {
		return false
	}
	_ = f.Close()

	return true
}

// cloneTestCatalog is an in-memory table.CatalogIO supporting multiple tables
// sharing a countingCloneIO filesystem.
type cloneTestCatalog struct {
	mu     sync.Mutex
	io     *countingCloneIO
	tables map[string]*table.Table
}

func newCloneTestCatalog(cio *countingCloneIO) *cloneTestCatalog {
	return &cloneTestCatalog{
		io:     cio,
		tables: make(map[string]*table.Table),
	}
}

func (c *cloneTestCatalog) key(ident table.Identifier) string {
	return strings.Join(ident, ".")
}

func (c *cloneTestCatalog) register(tbl *table.Table) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.tables[c.key(tbl.Identifier())] = tbl
}

func (c *cloneTestCatalog) LoadTable(_ context.Context, ident table.Identifier) (*table.Table, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	tbl, ok := c.tables[c.key(ident)]
	if !ok {
		return nil, fmt.Errorf("table %s not found", c.key(ident))
	}

	return tbl, nil
}

func (c *cloneTestCatalog) CommitTable(_ context.Context, ident table.Identifier, reqs []table.Requirement, updates []table.Update) (table.Metadata, string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	tbl, ok := c.tables[c.key(ident)]
	if !ok {
		return nil, "", fmt.Errorf("table %s not found", c.key(ident))
	}
	for _, r := range reqs {
		if err := r.Validate(tbl.Metadata()); err != nil {
			return nil, "", err
		}
	}
	nextMeta, err := table.UpdateTableMetadata(tbl.Metadata(), updates, tbl.MetadataLocation())
	if err != nil {
		return nil, "", err
	}
	nextLoc := fmt.Sprintf("%s/metadata/%05d-%s.metadata.json", nextMeta.Location(), time.Now().UnixNano(), uuid.New().String())
	nextTbl := table.New(ident, nextMeta, nextLoc, func(context.Context) (iceio.IO, error) {
		return c.io, nil
	}, c)
	c.tables[c.key(ident)] = nextTbl

	return nextMeta, nextLoc, nil
}

func (c *cloneTestCatalog) newTable(t *testing.T, ident table.Identifier, meta table.Metadata) *table.Table {
	t.Helper()
	loc := meta.Location() + "/metadata/00000.metadata.json"
	tbl := table.New(ident, meta, loc, func(context.Context) (iceio.IO, error) {
		return c.io, nil
	}, c)
	c.register(tbl)

	return tbl
}

func (c *cloneTestCatalog) stageCloneDestination(t *testing.T, source *table.Table, dstIdent table.Identifier, dstLoc string, opts ...table.PreserveMetadataOption) *table.Table {
	t.Helper()
	dstMeta, err := table.NewStagedMetadataFromSource(source.Metadata(), dstLoc, opts...)
	require.NoError(t, err)
	tbl := table.New(dstIdent, dstMeta, "", func(context.Context) (iceio.IO, error) {
		return c.io, nil
	}, c)
	c.register(tbl)

	return tbl
}

func readAllRowsSorted(t *testing.T, tbl *table.Table, scanOpts ...table.ScanOption) []string {
	t.Helper()
	ctx := context.Background()
	arrowTbl, err := tbl.Scan(scanOpts...).ToArrowTable(ctx)
	require.NoError(t, err)
	defer arrowTbl.Release()

	rdr := array.NewTableReader(arrowTbl, 1024)
	defer rdr.Release()

	var rows []string
	for rdr.Next() {
		rec := rdr.RecordBatch()
		for r := range int(rec.NumRows()) {
			parts := make([]string, rec.NumCols())
			for col := range int(rec.NumCols()) {
				arr := rec.Column(col)
				if arr.IsNull(r) {
					parts[col] = "<null>"
				} else {
					parts[col] = arr.ValueStr(r)
				}
			}
			rows = append(rows, strings.Join(parts, "|"))
		}
	}
	require.NoError(t, rdr.Err())
	slices.Sort(rows)

	return rows
}

func arrowTableFromJSON(t *testing.T, arrowSchema *arrow.Schema, rowsJSON string) arrow.Table {
	t.Helper()
	rec, _, err := array.RecordFromJSON(memory.DefaultAllocator, arrowSchema, strings.NewReader(rowsJSON))
	require.NoError(t, err)
	defer rec.Release()

	return array.NewTableFromRecords(arrowSchema, []arrow.RecordBatch{rec})
}

func appendJSONRows(t *testing.T, tbl *table.Table, rowsJSON string) *table.Table {
	t.Helper()
	arrowSchema, err := table.SchemaToArrowSchema(tbl.Schema(), nil, true, false)
	require.NoError(t, err)
	at := arrowTableFromJSON(t, arrowSchema, rowsJSON)
	defer at.Release()

	updated, err := tbl.AppendTable(context.Background(), at, 1024, nil)
	require.NoError(t, err)

	return updated
}

func TestCloneSnapshot_EmptyTable(t *testing.T) {
	cio := newCountingCloneIO()
	cat := newCloneTestCatalog(cio)

	_, curSchema := buildRichNestedSourceSchemas(true)
	f1002 := 1002
	spec, err := iceberg.NewPartitionSpecOpts(
		iceberg.WithSpecID(1),
		iceberg.AddPartitionFieldBySourceID(1, "id_bucket", iceberg.BucketTransform{NumBuckets: 8}, curSchema, &f1002),
	)
	require.NoError(t, err)
	order, err := table.NewSortOrder(2, []table.SortField{
		{SourceIDs: []int{1}, Transform: iceberg.IdentityTransform{}, Direction: table.SortDESC, NullOrder: table.NullsLast},
	})
	require.NoError(t, err)

	srcMeta, err := table.NewMetadataPreservingIDs(
		curSchema, &spec, order, "mem://warehouse/db/empty_src",
		iceberg.Properties{
			table.PropertyFormatVersion: "3",
			table.DefaultNameMappingKey: `[{"field-id":1,"names":["id"]}]`,
		},
		table.WithPreservedLastColumnID(30),
		table.WithPreservedLastPartitionID(1005),
	)
	require.NoError(t, err)
	src := cat.newTable(t, table.Identifier{"db", "empty_src"}, srcMeta)
	dst := cat.stageCloneDestination(t, src, table.Identifier{"db", "empty_dst"}, "mem://warehouse/db/empty_dst")

	cio.resetTracking()
	txn := dst.NewTransaction()
	res, err := txn.CloneSnapshot(context.Background(), src)
	require.NoError(t, err)
	assert.True(t, res.Empty)
	assert.Nil(t, res.SourceSnapshotID)
	assert.Nil(t, res.ClonedSnapshotID)
	assert.Zero(t, res.ManifestCount)
	cio.assertZeroDataOrDeleteReads(t)

	committed, err := txn.Commit(context.Background())
	require.NoError(t, err)
	assert.Nil(t, committed.CurrentSnapshot())
	assert.True(t, src.Schema().Equals(committed.Schema()))
	assert.True(t, src.Spec().Equals(committed.Spec()))
	assert.True(t, src.SortOrder().Equals(committed.SortOrder()))
	assert.Equal(t, 30, committed.Metadata().LastColumnID())
	assert.Equal(t, 1005, *committed.Metadata().LastPartitionSpecID())
	assert.Empty(t, readAllRowsSorted(t, committed))
}

func TestCloneSnapshot_PartitionedAndPartitionEvolved(t *testing.T) {
	cio := newCountingCloneIO()
	cat := newCloneTestCatalog(cio)

	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "region", Type: iceberg.PrimitiveTypes.String, Required: false},
		iceberg.NestedField{ID: 3, Name: "event_date", Type: iceberg.PrimitiveTypes.Date, Required: false},
	)
	f1000 := 1000
	spec0, err := iceberg.NewPartitionSpecOpts(
		iceberg.WithSpecID(0),
		iceberg.AddPartitionFieldBySourceID(2, "region", iceberg.IdentityTransform{}, sc, &f1000),
	)
	require.NoError(t, err)

	srcMeta, err := table.NewMetadata(sc, &spec0, table.UnsortedSortOrder, "mem://warehouse/db/part_src", iceberg.Properties{
		table.PropertyFormatVersion: "2",
	})
	require.NoError(t, err)
	src := cat.newTable(t, table.Identifier{"db", "part_src"}, srcMeta)

	// Write under spec 0 (partitioned by region).
	src = appendJSONRows(t, src, `[
		{"id": 1, "region": "us-east", "event_date": "2026-01-10"},
		{"id": 2, "region": "eu-west", "event_date": "2026-01-11"}
	]`)

	// Evolve partition spec: add event_date identity (spec 1).
	evolveTxn := src.NewTransaction()
	require.NoError(t, evolveTxn.UpdateSpec(true).AddField("event_date", iceberg.IdentityTransform{}, "event_date").Commit())
	src, err = evolveTxn.Commit(context.Background())
	require.NoError(t, err)

	// Write under spec 1 (region + event_date).
	src = appendJSONRows(t, src, `[
		{"id": 3, "region": "us-east", "event_date": "2026-02-01"},
		{"id": 4, "region": "ap-south", "event_date": "2026-02-02"}
	]`)

	// Evolve partition spec again: remove region (spec 2).
	evolveTxn2 := src.NewTransaction()
	require.NoError(t, evolveTxn2.UpdateSpec(true).RemoveField("region").Commit())
	src, err = evolveTxn2.Commit(context.Background())
	require.NoError(t, err)

	// Write under spec 2 (event_date only).
	src = appendJSONRows(t, src, `[
		{"id": 5, "region": "us-west", "event_date": "2026-03-15"}
	]`)
	require.Len(t, src.Metadata().PartitionSpecs(), 3)

	// Stage and zero-copy clone.
	dst := cat.stageCloneDestination(t, src, table.Identifier{"db", "part_dst"}, "mem://warehouse/db/part_dst")
	cio.resetTracking()

	cloneTxn := dst.NewTransaction()
	res, err := cloneTxn.CloneSnapshot(context.Background(), src, table.WithCloneSnapshotID(src.CurrentSnapshot().SnapshotID))
	require.NoError(t, err)
	cio.assertZeroDataOrDeleteReads(t)

	assert.False(t, res.Empty)
	assert.Equal(t, int64(5), res.DataFileCount)
	assert.GreaterOrEqual(t, res.ManifestCount, 3, "must write separate destination manifests per historical spec")
	for _, p := range res.WrittenManifestPaths {
		assert.True(t, strings.HasPrefix(p, "mem://warehouse/db/part_dst/"), "manifest must be destination-owned: %s", p)
	}
	assert.True(t, strings.HasPrefix(res.ManifestListPath, "mem://warehouse/db/part_dst/"))

	cloned, err := cloneTxn.Commit(context.Background())
	require.NoError(t, err)

	// Exact row parity on full scan and filtered scan across all 3 evolved specs.
	assert.Equal(t, readAllRowsSorted(t, src), readAllRowsSorted(t, cloned))
	filter := iceberg.EqualTo(iceberg.Reference("region"), "us-east")
	assert.Equal(t,
		readAllRowsSorted(t, src, table.WithRowFilter(filter)),
		readAllRowsSorted(t, cloned, table.WithRowFilter(filter)),
	)
}

func TestCloneSnapshot_SchemaEvolvedNestedAndDefaults(t *testing.T) {
	cio := newCountingCloneIO()
	cat := newCloneTestCatalog(cio)

	sc0 := iceberg.NewSchemaWithIdentifiers(0, []int{1},
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "drop_me", Type: iceberg.PrimitiveTypes.String, Required: false},
		iceberg.NestedField{
			ID:       3,
			Name:     "profile",
			Required: false,
			Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 4, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false},
			),
		},
		iceberg.NestedField{
			ID:       5,
			Name:     "tags",
			Required: false,
			Type:     iceberg.NewListType(6, iceberg.PrimitiveTypes.String, false),
		},
	)
	srcMeta, err := table.NewMetadata(sc0, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "mem://warehouse/db/nested_src", iceberg.Properties{
		table.PropertyFormatVersion: "3",
	})
	require.NoError(t, err)
	src := cat.newTable(t, table.Identifier{"db", "nested_src"}, srcMeta)

	src = appendJSONRows(t, src, `[
		{"id": 1, "drop_me": "bye", "profile": {"name": "alice"}, "tags": ["a", "b"]}
	]`)

	// Evolve schema: drop "drop_me", add column with default, add nested struct field.
	updTxn := src.NewTransaction()
	require.NoError(t, updTxn.UpdateSchema(true, false).
		DeleteColumn([]string{"drop_me"}).
		AddColumn([]string{"tier"}, iceberg.PrimitiveTypes.String, "membership tier", false, iceberg.StringLiteral("free")).
		AddColumn([]string{"profile", "score"}, iceberg.PrimitiveTypes.Int32, "", false, nil).
		Commit())
	src, err = updTxn.Commit(context.Background())
	require.NoError(t, err)

	src = appendJSONRows(t, src, `[
		{"id": 2, "profile": {"name": "bob", "score": 99}, "tags": ["c"], "tier": "pro"}
	]`)

	dst := cat.stageCloneDestination(t, src, table.Identifier{"db", "nested_dst"}, "mem://warehouse/db/nested_dst")
	cio.resetTracking()

	cloneTxn := dst.NewTransaction()
	_, err = cloneTxn.CloneSnapshot(context.Background(), src)
	require.NoError(t, err)
	cio.assertZeroDataOrDeleteReads(t)

	cloned, err := cloneTxn.Commit(context.Background())
	require.NoError(t, err)

	// Verify exact field IDs preserved without renumbering.
	assert.Equal(t, src.Metadata().LastColumnID(), cloned.Metadata().LastColumnID())
	wantSchemaJSON, err := json.Marshal(src.Schema())
	require.NoError(t, err)
	gotSchemaJSON, err := json.Marshal(cloned.Schema())
	require.NoError(t, err)
	assert.JSONEq(t, string(wantSchemaJSON), string(gotSchemaJSON))

	// Verify exact rows including initial-default backfill ("free") for row 1!
	wantRows := readAllRowsSorted(t, src)
	gotRows := readAllRowsSorted(t, cloned)
	assert.Equal(t, wantRows, gotRows)
	require.Len(t, gotRows, 2)
}

func TestCloneSnapshot_CompactedTable(t *testing.T) {
	cio := newCountingCloneIO()
	cat := newCloneTestCatalog(cio)

	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "val", Type: iceberg.PrimitiveTypes.String, Required: false},
	)
	srcMeta, err := table.NewMetadata(sc, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "mem://warehouse/db/compact_src", iceberg.Properties{
		table.PropertyFormatVersion: "2",
	})
	require.NoError(t, err)
	src := cat.newTable(t, table.Identifier{"db", "compact_src"}, srcMeta)

	// Write 3 small files across snapshots 1, 2, 3.
	src = appendJSONRows(t, src, `[{"id": 1, "val": "one"}]`)
	src = appendJSONRows(t, src, `[{"id": 2, "val": "two"}]`)
	src = appendJSONRows(t, src, `[{"id": 3, "val": "three"}]`)

	// Compact all 3 files via OverwriteTable (replaces old files with a single compacted file).
	arrowSchema, err := table.SchemaToArrowSchema(src.Schema(), nil, true, false)
	require.NoError(t, err)
	compactedAT := arrowTableFromJSON(t, arrowSchema, `[
		{"id": 1, "val": "one"},
		{"id": 2, "val": "two"},
		{"id": 3, "val": "three"}
	]`)
	defer compactedAT.Release()
	src, err = src.OverwriteTable(context.Background(), compactedAT, 1024, nil)
	require.NoError(t, err)

	// Add one more file after compaction.
	src = appendJSONRows(t, src, `[{"id": 4, "val": "four"}]`)

	dst := cat.stageCloneDestination(t, src, table.Identifier{"db", "compact_dst"}, "mem://warehouse/db/compact_dst")
	cio.resetTracking()

	cloneTxn := dst.NewTransaction()
	res, err := cloneTxn.CloneSnapshot(context.Background(), src)
	require.NoError(t, err)
	cio.assertZeroDataOrDeleteReads(t)

	// Only the 2 live files (1 compacted + 1 appended) should be cloned; the 3 replaced files are DELETED tombstones and excluded.
	assert.Equal(t, int64(2), res.DataFileCount)

	cloned, err := cloneTxn.Commit(context.Background())
	require.NoError(t, err)
	assert.Equal(t, readAllRowsSorted(t, src), readAllRowsSorted(t, cloned))
}

func TestCloneSnapshot_PositionDeletesEqualityDeletesAndMetadataPreservation(t *testing.T) {
	cio := newCountingCloneIO()
	cat := newCloneTestCatalog(cio)

	sc := iceberg.NewSchemaWithIdentifiers(0, []int{1},
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "val", Type: iceberg.PrimitiveTypes.String, Required: false},
	)
	srcMeta, err := table.NewMetadata(sc, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "mem://warehouse/db/del_src", iceberg.Properties{
		table.PropertyFormatVersion: "2",
		table.WriteDeleteModeKey:    table.WriteModeMergeOnRead,
	})
	require.NoError(t, err)
	src := cat.newTable(t, table.Identifier{"db", "del_src"}, srcMeta)

	// Snapshot 1 (seq 1): Data file 1 with ids 1..5.
	src = appendJSONRows(t, src, `[
		{"id": 1, "val": "a"},
		{"id": 2, "val": "b-old"},
		{"id": 3, "val": "c"},
		{"id": 4, "val": "d"},
		{"id": 5, "val": "e"}
	]`)

	// Snapshot 2 (seq 2): Equality delete for id in {2, 4}.
	eqDelSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false, Metadata: arrow.NewMetadata([]string{table.ArrowParquetFieldIDKey}, []string{"1"})},
	}, nil)
	eqRec1, _, err := array.RecordFromJSON(memory.DefaultAllocator, eqDelSchema, strings.NewReader(`[{"id": 2}, {"id": 4}]`))
	require.NoError(t, err)
	defer eqRec1.Release()
	eqRdr1, err := array.NewRecordReader(eqDelSchema, []arrow.RecordBatch{eqRec1})
	require.NoError(t, err)
	defer eqRdr1.Release()

	eqTxn1 := src.NewTransaction()
	require.NoError(t, eqTxn1.CommitEqualityDeletes(context.Background(), []int{1}, array.IterFromReader(eqRdr1), nil))
	src, err = eqTxn1.Commit(context.Background())
	require.NoError(t, err)

	// Snapshot 3 (seq 3): Data file 2 re-inserts id=2 ("b-new") and inserts id=6, 7.
	// Because seq 3 > seq 2, equality delete 1 MUST NOT delete "b-new"!
	src = appendJSONRows(t, src, `[
		{"id": 2, "val": "b-new"},
		{"id": 6, "val": "f"},
		{"id": 7, "val": "g"}
	]`)

	// Snapshot 4 (seq 4): Merge-on-read position delete removing id=6 from Data file 2.
	src, err = src.Delete(context.Background(), iceberg.EqualTo(iceberg.Reference("id"), int64(6)), nil)
	require.NoError(t, err)

	// Snapshot 5 (seq 5): Equality delete for id=5 (applies to seq 1 data file).
	eqRec2, _, err := array.RecordFromJSON(memory.DefaultAllocator, eqDelSchema, strings.NewReader(`[{"id": 5}]`))
	require.NoError(t, err)
	defer eqRec2.Release()
	eqRdr2, err := array.NewRecordReader(eqDelSchema, []arrow.RecordBatch{eqRec2})
	require.NoError(t, err)
	defer eqRdr2.Release()

	eqTxn2 := src.NewTransaction()
	require.NoError(t, eqTxn2.CommitEqualityDeletes(context.Background(), []int{1}, array.IterFromReader(eqRdr2), nil))
	src, err = eqTxn2.Commit(context.Background())
	require.NoError(t, err)

	// Verify source live rows before clone: {1:a, 2:b-new, 3:c, 7:g}.
	wantSourceRows := readAllRowsSorted(t, src)
	assert.Equal(t, []string{"1|a", "2|b-new", "3|c", "7|g"}, wantSourceRows)

	// Capture source live manifest entries (including resolved data sequence numbers,
	// metrics, equality field IDs, referenced data file) to verify 1:1 preservation.
	type entrySnapshot struct {
		content     iceberg.ManifestEntryContent
		format      iceberg.FileFormat
		count       int64
		size        int64
		dataSeq     int64
		eqIDs       []int
		refDataFile *string
		lowerBounds map[int][]byte
		upperBounds map[int][]byte
		keyMetadata []byte
	}
	collectLiveEntries := func(tbl *table.Table) map[string]entrySnapshot {
		out := make(map[string]entrySnapshot)
		manifests, err := tbl.CurrentSnapshot().Manifests(context.Background(), cio)
		require.NoError(t, err)
		for _, m := range manifests {
			for e, err := range m.Entries(context.Background(), cio, true) {
				require.NoError(t, err)
				df := e.DataFile()
				out[df.FilePath()] = entrySnapshot{
					content:     df.ContentType(),
					format:      df.FileFormat(),
					count:       df.Count(),
					size:        df.FileSizeBytes(),
					dataSeq:     e.DataSequenceNumber(),
					eqIDs:       df.EqualityFieldIDs(),
					refDataFile: df.ReferencedDataFile(),
					lowerBounds: df.LowerBoundValues(),
					upperBounds: df.UpperBoundValues(),
					keyMetadata: df.KeyMetadata(),
				}
			}
		}

		return out
	}
	srcEntries := collectLiveEntries(src)

	// Clone pinned snapshot into destination.
	dst := cat.stageCloneDestination(t, src, table.Identifier{"db", "del_dst"}, "mem://warehouse/db/del_dst")
	cio.resetTracking()

	cloneTxn := dst.NewTransaction()
	res, err := cloneTxn.CloneSnapshot(context.Background(), src)
	require.NoError(t, err)
	cio.assertZeroDataOrDeleteReads(t)

	assert.Equal(t, int64(2), res.DataFileCount)
	assert.Equal(t, int64(1), res.PositionDeleteCount)
	assert.Equal(t, int64(2), res.EqualityDeleteCount)
	assert.Greater(t, res.ClonedSequenceNumber, src.Metadata().LastSequenceNumber())

	cloned, err := cloneTxn.Commit(context.Background())
	require.NoError(t, err)
	require.NotNil(t, cloned.CurrentSnapshot().Summary)
	assert.Equal(t, table.OpOverwrite, cloned.CurrentSnapshot().Summary.Operation)
	incTasks, err := cloned.NewIncrementalAppendScan().PlanFiles(context.Background())
	require.NoError(t, err)
	assert.Empty(t, incTasks, "clone containing pos/eq deletes must not be treated as append-only by IncrementalAppendScan")

	// Verify every live entry preserved exact path, data sequence number, metrics,
	// equality field IDs, and referenced data file!
	dstEntries := collectLiveEntries(cloned)
	require.Equal(t, len(srcEntries), len(dstEntries))
	for path, want := range srcEntries {
		got, ok := dstEntries[path]
		require.True(t, ok, "cloned manifest missing file %q", path)
		assert.Equal(t, want.content, got.content)
		assert.Equal(t, want.format, got.format)
		assert.Equal(t, want.count, got.count)
		assert.Equal(t, want.size, got.size)
		assert.Equal(t, want.dataSeq, got.dataSeq, "DataSequenceNumber must be preserved for %q", path)
		assert.Equal(t, want.eqIDs, got.eqIDs)
		assert.Equal(t, want.refDataFile, got.refDataFile)
		assert.True(t, maps.EqualFunc(want.lowerBounds, got.lowerBounds, slices.Equal))
		assert.True(t, maps.EqualFunc(want.upperBounds, got.upperBounds, slices.Equal))
		assert.Equal(t, want.keyMetadata, got.keyMetadata)
	}

	// Verify exact row equality on scan!
	assert.Equal(t, wantSourceRows, readAllRowsSorted(t, cloned))

	// Crucial sequence ordering test: append id=4 (which was deleted by imported
	// equality delete at seq 2!) onto the clone. Future commit sequence number
	// MUST be > 5 so the newly written id=4 survives!
	cloned = appendJSONRows(t, cloned, `[{"id": 4, "val": "d-resurrected"}]`)
	assert.Greater(t, cloned.CurrentSnapshot().SequenceNumber, res.ClonedSequenceNumber)
	assert.Equal(t, []string{"1|a", "2|b-new", "3|c", "4|d-resurrected", "7|g"}, readAllRowsSorted(t, cloned))
}

func TestCloneSnapshot_PreservesKeyMetadataOnDataFiles(t *testing.T) {
	cio := newCountingCloneIO()
	cat := newCloneTestCatalog(cio)

	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	srcMeta, err := table.NewMetadata(sc, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "mem://warehouse/db/key_src", iceberg.Properties{
		table.PropertyFormatVersion: "2",
	})
	require.NoError(t, err)

	// Synthesize a source snapshot containing a data file with explicit KeyMetadata
	// and a position delete with ReferencedDataFile + KeyMetadata (without even
	// creating the Parquet bytes, proving zero reads of data/delete files!).
	dataPath := "mem://warehouse/db/key_src/data/encrypted-001.parquet"
	posDelPath := "mem://warehouse/db/key_src/data/encrypted-posdel-001.parquet"
	wantDataKey := []byte("wrapped-data-key-bytes")
	wantDelKey := []byte("wrapped-del-key-bytes")

	dfBuilder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData, dataPath, iceberg.ParquetFile, nil, nil, nil, 10, 4096)
	require.NoError(t, err)
	df := dfBuilder.KeyMetadata(wantDataKey).Build()

	delBuilder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes, posDelPath, iceberg.ParquetFile, nil, nil, nil, 2, 1024)
	require.NoError(t, err)
	delDF := delBuilder.KeyMetadata(wantDelKey).ReferencedDataFile(dataPath).Build()

	snapID := int64(100)
	var dataManBuf bytes.Buffer
	dataMan, err := iceberg.WriteManifest("mem://warehouse/db/key_src/metadata/m-data.avro", &dataManBuf, 2, *iceberg.UnpartitionedSpec, sc, snapID, []iceberg.ManifestEntry{
		iceberg.NewManifestEntryBuilder(iceberg.EntryStatusADDED, &snapID, df).DataSequenceNumber(3).Build(),
	})
	require.NoError(t, err)
	require.NoError(t, cio.WriteFile(context.Background(), dataMan.FilePath(), dataManBuf.Bytes()))

	var delManBuf bytes.Buffer
	delWr, err := iceberg.NewManifestWriter(2, &delManBuf, *iceberg.UnpartitionedSpec, sc, snapID, iceberg.WithManifestWriterContent(iceberg.ManifestContentDeletes))
	require.NoError(t, err)
	require.NoError(t, delWr.Add(iceberg.NewManifestEntryBuilder(iceberg.EntryStatusADDED, &snapID, delDF).DataSequenceNumber(4).Build()))
	require.NoError(t, delWr.Close())
	delMan, err := delWr.ToManifestFile("mem://warehouse/db/key_src/metadata/m-del.avro", int64(delManBuf.Len()), iceberg.WithManifestFileContent(iceberg.ManifestContentDeletes))
	require.NoError(t, err)
	require.NoError(t, cio.WriteFile(context.Background(), delMan.FilePath(), delManBuf.Bytes()))

	var listBuf bytes.Buffer
	seq := int64(4)
	require.NoError(t, iceberg.WriteManifestList(2, &listBuf, snapID, nil, &seq, 0, []iceberg.ManifestFile{dataMan, delMan}))
	listPath := "mem://warehouse/db/key_src/metadata/snap-100.avro"
	require.NoError(t, cio.WriteFile(context.Background(), listPath, listBuf.Bytes()))

	bldr, err := table.MetadataBuilderFromBase(srcMeta, "")
	require.NoError(t, err)
	require.NoError(t, bldr.AddSnapshot(&table.Snapshot{
		SnapshotID:     snapID,
		SequenceNumber: seq,
		TimestampMs:    time.Now().UnixMilli(),
		ManifestList:   listPath,
		Summary:        &table.Summary{Operation: table.OpAppend},
	}))
	require.NoError(t, bldr.SetSnapshotRef(table.MainBranch, snapID, table.BranchRef))
	srcMeta, err = bldr.Build()
	require.NoError(t, err)
	src := cat.newTable(t, table.Identifier{"db", "key_src"}, srcMeta)

	dst := cat.stageCloneDestination(t, src, table.Identifier{"db", "key_dst"}, "mem://warehouse/db/key_dst")
	cio.resetTracking()

	txn := dst.NewTransaction()
	res, err := txn.CloneSnapshot(context.Background(), src)
	require.NoError(t, err)
	cio.assertZeroDataOrDeleteReads(t)
	assert.Equal(t, int64(1), res.DataFileCount)
	assert.Equal(t, int64(1), res.PositionDeleteCount)

	cloned, err := txn.Commit(context.Background())
	require.NoError(t, err)

	manifests, err := cloned.CurrentSnapshot().Manifests(context.Background(), cio)
	require.NoError(t, err)
	require.Len(t, manifests, 2)
	for _, m := range manifests {
		for e, err := range m.Entries(context.Background(), cio, true) {
			require.NoError(t, err)
			f := e.DataFile()
			switch f.FilePath() {
			case dataPath:
				assert.Equal(t, wantDataKey, f.KeyMetadata())
				assert.Equal(t, int64(3), e.DataSequenceNumber())
			case posDelPath:
				assert.Equal(t, wantDelKey, f.KeyMetadata())
				assert.Equal(t, int64(4), e.DataSequenceNumber())
				require.NotNil(t, f.ReferencedDataFile())
				assert.Equal(t, dataPath, *f.ReferencedDataFile())
			default:
				t.Fatalf("unexpected file path %q", f.FilePath())
			}
		}
	}
}

func TestCloneSnapshot_V3DeletionVectorsRowLineageAndUnsupportedGuards(t *testing.T) {
	cio := newCountingCloneIO()
	cat := newCloneTestCatalog(cio)

	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "val", Type: iceberg.PrimitiveTypes.String, Required: false},
	)
	srcMeta, err := table.NewMetadata(sc, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "mem://warehouse/db/v3_src", iceberg.Properties{
		table.PropertyFormatVersion: "3",
		table.WriteDeleteModeKey:    table.WriteModeMergeOnRead,
	})
	require.NoError(t, err)
	src := cat.newTable(t, table.Identifier{"db", "v3_src"}, srcMeta)

	// Append rows and apply a v3 merge-on-read delete (produces a Puffin deletion vector!).
	src = appendJSONRows(t, src, `[
		{"id": 1, "val": "one"},
		{"id": 2, "val": "two"},
		{"id": 3, "val": "three"}
	]`)
	src, err = src.Delete(context.Background(), iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil)
	require.NoError(t, err)
	src = appendJSONRows(t, src, `[{"id": 4, "val": "four"}]`)

	// Happy path: v3 destination staged with NewStagedMetadataFromSource preserves next-row-id and DVs!
	dst := cat.stageCloneDestination(t, src, table.Identifier{"db", "v3_dst"}, "mem://warehouse/db/v3_dst")
	cio.resetTracking()

	cloneTxn := dst.NewTransaction()
	res, err := cloneTxn.CloneSnapshot(context.Background(), src)
	require.NoError(t, err)
	cio.assertZeroDataOrDeleteReads(t)
	assert.Equal(t, int64(2), res.DataFileCount)
	assert.Equal(t, int64(1), res.DeletionVectorCount)

	cloned, err := cloneTxn.Commit(context.Background())
	require.NoError(t, err)
	require.NotNil(t, cloned.CurrentSnapshot().Summary)
	assert.Equal(t, table.OpOverwrite, cloned.CurrentSnapshot().Summary.Operation)
	incTasks, err := cloned.NewIncrementalAppendScan().PlanFiles(context.Background())
	require.NoError(t, err)
	assert.Empty(t, incTasks, "clone containing pos/eq deletes must not be treated as append-only by IncrementalAppendScan")

	// Verify exact rows AND exact v3 row-lineage (_row_id, _last_updated_sequence_number)!
	assert.Equal(t,
		readAllRowsSorted(t, src, table.WithRowLineage()),
		readAllRowsSorted(t, cloned, table.WithRowLineage()),
	)

	// Future write on v3 clone gets non-overlapping _row_id >= cloned.Metadata().NextRowID().
	clonedRows := readAllRowsSorted(t, cloned, table.WithRowLineage())
	nextRowID := cloned.Metadata().NextRowID()
	cloned = appendJSONRows(t, cloned, `[{"id": 5, "val": "five"}]`)
	rowsWithLineage := readAllRowsSorted(t, cloned, table.WithRowLineage())
	require.Len(t, rowsWithLineage, 4)
	assert.Equal(t, clonedRows, rowsWithLineage[:3])
	assert.True(t, strings.HasPrefix(rowsWithLineage[3], fmt.Sprintf("5|five|%d|", nextRowID)), rowsWithLineage[3])

	// Guard 1: Cloning v3 source into v2 destination must fail explicitly with ErrCloneUnsupported.
	v2DstMeta, err := table.NewMetadataPreservingIDs(sc, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "mem://warehouse/db/v2_dst", iceberg.Properties{
		table.PropertyFormatVersion: "2",
	})
	require.NoError(t, err)
	v2Dst := cat.newTable(t, table.Identifier{"db", "v2_dst"}, v2DstMeta)
	_, err = v2Dst.NewTransaction().CloneSnapshot(context.Background(), src)
	require.ErrorIs(t, err, table.ErrCloneUnsupported)

	// Guard 2: Cloning v3 source with row lineage into a v3 destination whose next-row-id
	// was NOT preserved (still 0) must fail explicitly with ErrCloneUnsupported instead of
	// corrupting row lineage!
	v3ResetDstMeta, err := table.NewMetadataPreservingIDs(sc, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "mem://warehouse/db/v3_reset_dst", iceberg.Properties{
		table.PropertyFormatVersion: "3",
	})
	require.NoError(t, err)
	v3ResetDst := cat.newTable(t, table.Identifier{"db", "v3_reset_dst"}, v3ResetDstMeta)
	_, err = v3ResetDst.NewTransaction().CloneSnapshot(context.Background(), src)
	require.ErrorIs(t, err, table.ErrCloneUnsupported)

	// Guard 3: Encrypted manifest list (snapshot.KeyID != nil) must fail explicitly with ErrCloneUnsupported.
	encSrcMeta, err := table.NewMetadata(sc, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "mem://warehouse/db/enc_src", iceberg.Properties{
		table.PropertyFormatVersion: "3",
	})
	require.NoError(t, err)
	encBldr, err := table.MetadataBuilderFromBase(encSrcMeta, "")
	require.NoError(t, err)
	keyID := "k1"
	firstRow := int64(0)
	addedRows := int64(0)
	require.NoError(t, encBldr.AddSnapshot(&table.Snapshot{
		SnapshotID:     999,
		SequenceNumber: 1,
		TimestampMs:    time.Now().UnixMilli(),
		ManifestList:   "mem://warehouse/db/enc_src/metadata/snap-999.avro",
		Summary:        &table.Summary{Operation: table.OpAppend},
		FirstRowID:     &firstRow,
		AddedRows:      &addedRows,
		KeyID:          &keyID,
	}))
	require.NoError(t, encBldr.SetSnapshotRef(table.MainBranch, 999, table.BranchRef))
	encBuilt, err := encBldr.Build()
	require.NoError(t, err)
	encSrc := cat.newTable(t, table.Identifier{"db", "enc_src"}, encBuilt)
	encDst := cat.stageCloneDestination(t, encSrc, table.Identifier{"db", "enc_dst"}, "mem://warehouse/db/enc_dst")
	_, err = encDst.NewTransaction().CloneSnapshot(context.Background(), encSrc)
	require.ErrorIs(t, err, table.ErrCloneUnsupported)
}

func TestCloneSnapshot_CloneOfCloneSurvivesAncestorRemoval(t *testing.T) {
	cio := newCountingCloneIO()
	cat := newCloneTestCatalog(cio)

	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "val", Type: iceberg.PrimitiveTypes.String, Required: false},
	)
	metaA, err := table.NewMetadata(sc, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "mem://warehouse/db/tbl_a", iceberg.Properties{
		table.PropertyFormatVersion: "2",
		table.WriteDeleteModeKey:    table.WriteModeMergeOnRead,
	})
	require.NoError(t, err)
	tblA := cat.newTable(t, table.Identifier{"db", "tbl_a"}, metaA)
	tblA = appendJSONRows(t, tblA, `[{"id": 1, "val": "a"}, {"id": 2, "val": "b"}, {"id": 3, "val": "c"}]`)
	tblA, err = tblA.Delete(context.Background(), iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil)
	require.NoError(t, err)

	// Clone A -> B.
	tblB := cat.stageCloneDestination(t, tblA, table.Identifier{"db", "tbl_b"}, "mem://warehouse/db/tbl_b")
	txnB := tblB.NewTransaction()
	resB, err := txnB.CloneSnapshot(context.Background(), tblA)
	require.NoError(t, err)
	tblB, err = txnB.Commit(context.Background())
	require.NoError(t, err)

	// Clone B -> C.
	tblC := cat.stageCloneDestination(t, tblB, table.Identifier{"db", "tbl_c"}, "mem://warehouse/db/tbl_c")
	cio.resetTracking()
	txnC := tblC.NewTransaction()
	resC, err := txnC.CloneSnapshot(context.Background(), tblB)
	require.NoError(t, err)
	cio.assertZeroDataOrDeleteReads(t)
	tblC, err = txnC.Commit(context.Background())
	require.NoError(t, err)

	// Remove ALL metadata/manifests/manifest-lists belonging to BOTH ancestor B AND original A!
	// Only the shared immutable Parquet data/delete files remain.
	for _, p := range append(slices.Clone(resB.WrittenManifestPaths), resB.ManifestListPath) {
		require.NoError(t, cio.Remove(context.Background(), p))
	}
	manifestsA, err := tblA.CurrentSnapshot().Manifests(context.Background(), cio)
	require.NoError(t, err)
	for _, m := range manifestsA {
		require.NoError(t, cio.Remove(context.Background(), m.FilePath()))
	}
	require.NoError(t, cio.Remove(context.Background(), tblA.CurrentSnapshot().ManifestList))

	// C must still be 100% readable because it owns its own manifests & manifest list!
	assert.NotEmpty(t, resC.WrittenManifestPaths)
	assert.Equal(t, []string{"1|a", "3|c"}, readAllRowsSorted(t, tblC))
}

func TestCloneSnapshot_ExpiringCloneKeepsSourceFiles(t *testing.T) {
	cat := newCloneTestCatalog(newCountingCloneIO())
	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	srcMeta, err := table.NewMetadata(sc, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "mem://warehouse/db/gc_src", iceberg.Properties{
		table.PropertyFormatVersion: "2",
	})
	require.NoError(t, err)
	src := cat.newTable(t, table.Identifier{"db", "gc_src"}, srcMeta)
	src = appendJSONRows(t, src, `[{"id": 1}, {"id": 2}]`)

	// Even a destination that explicitly enables GC must not keep it on.
	dst := cat.stageCloneDestination(t, src, table.Identifier{"db", "gc_dst"}, "mem://warehouse/db/gc_dst",
		table.WithPreservedProperties(iceberg.Properties{table.GCEnabledKey: "true"}))
	txn := dst.NewTransaction()
	res, err := txn.CloneSnapshot(t.Context(), src)
	require.NoError(t, err)
	dst, err = txn.Commit(t.Context())
	require.NoError(t, err)

	// Drop the cloned file from the clone, then expire the cloned snapshot.
	dst, err = dst.Delete(t.Context(), iceberg.AlwaysTrue{}, nil)
	require.NoError(t, err)
	expire := dst.NewTransaction()
	expireErr := expire.ExpireSnapshots(t.Context(), table.WithExpireSnapshotIDs(*res.ClonedSnapshotID))
	if expireErr == nil {
		_, err = expire.Commit(t.Context())
		require.NoError(t, err)
	}

	assert.Equal(t, []string{"1", "2"}, readAllRowsSorted(t, src))
	assert.ErrorContains(t, expireErr, "GC is disabled")
}

func TestCloneSnapshot_V3RejectsDestinationWithOtherBranchSnapshots(t *testing.T) {
	cat := newCloneTestCatalog(newCountingCloneIO())
	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	newTable := func(name, version string) *table.Table {
		meta, err := table.NewMetadata(sc, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "mem://warehouse/db/"+name,
			iceberg.Properties{table.PropertyFormatVersion: version})
		require.NoError(t, err)

		return cat.newTable(t, table.Identifier{"db", name}, meta)
	}
	v3Src := appendJSONRows(t, newTable("rowid_src", "3"), `[{"id": 1}]`)
	v2Src := appendJSONRows(t, newTable("rowid_v2_src", "2"), `[{"id": 1}]`)
	// main is empty, but another branch already uses row IDs 0 and 1.
	dst := newTable("rowid_dst", "3")
	other, err := dst.NewTransactionOnBranch("other")
	require.NoError(t, err)
	arrowSchema, err := table.SchemaToArrowSchema(sc, nil, true, false)
	require.NoError(t, err)
	rows := arrowTableFromJSON(t, arrowSchema, `[{"id": 10}, {"id": 11}]`)
	defer rows.Release()
	require.NoError(t, other.AppendTable(t.Context(), rows, 1024, nil))
	dst, err = other.Commit(t.Context())
	require.NoError(t, err)
	require.Nil(t, dst.CurrentSnapshot())

	_, err = dst.NewTransaction().CloneSnapshot(t.Context(), v3Src)
	require.ErrorIs(t, err, table.ErrCloneUnsupported)
	assert.ErrorContains(t, err, "without snapshots")

	// REST catalogs load unreferenced snapshots only when they are needed.
	bldr, err := table.MetadataBuilderFromBase(dst.Metadata(), "")
	require.NoError(t, err)
	require.NoError(t, bldr.RemoveSnapshotRef("other"))
	unreferenced, err := bldr.Build()
	require.NoError(t, err)
	raw, err := json.Marshal(unreferenced)
	require.NoError(t, err)
	deferred, err := table.ParseMetadataBytesDeferredSnapshots(raw)
	require.NoError(t, err)
	_, err = cat.newTable(t, table.Identifier{"db", "rowid_deferred_dst"}, deferred).NewTransaction().CloneSnapshot(t.Context(), v3Src)
	require.ErrorIs(t, err, table.ErrCloneUnsupported)
	assert.ErrorContains(t, err, "without snapshots")

	// A v2 source has no row IDs, so the destination assigns new ones.
	txn := dst.NewTransaction()
	_, err = txn.CloneSnapshot(t.Context(), v2Src)
	require.NoError(t, err)
	dst, err = txn.Commit(t.Context())
	require.NoError(t, err)
	got := readAllRowsSorted(t, dst, table.WithRowLineage())
	require.Len(t, got, 1)
	assert.True(t, strings.HasPrefix(got[0], "1|2|"), "expected row ID 2, got %s", got[0])
}

func TestCloneSnapshot_V3RejectsConcurrentCommitOnOtherBranch(t *testing.T) {
	cat := newCloneTestCatalog(newCountingCloneIO())
	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	srcMeta, err := table.NewMetadata(sc, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "mem://warehouse/db/rowid_race_src",
		iceberg.Properties{table.PropertyFormatVersion: "3"})
	require.NoError(t, err)
	src := appendJSONRows(t, cat.newTable(t, table.Identifier{"db", "rowid_race_src"}, srcMeta), `[{"id": 1}]`)
	arrowSchema, err := table.SchemaToArrowSchema(sc, nil, true, false)
	require.NoError(t, err)
	rows := arrowTableFromJSON(t, arrowSchema, `[{"id": 10}]`)
	defer rows.Release()

	for name, stage := range map[string]func(*table.Transaction) error{
		"append": func(txn *table.Transaction) error { return txn.AppendTable(t.Context(), rows, 1024, nil) },
		"clone of the same source": func(txn *table.Transaction) error {
			_, err := txn.CloneSnapshot(t.Context(), src)

			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			ident := table.Identifier{"db", "rowid_race_dst"}
			dst := cat.stageCloneDestination(t, src, ident, "mem://warehouse/db/rowid_race_dst")
			clone := dst.NewTransaction()
			_, err := clone.CloneSnapshot(t.Context(), src)
			require.NoError(t, err)

			other, err := dst.NewTransactionOnBranch("other")
			require.NoError(t, err)
			require.NoError(t, stage(other))
			_, err = other.Commit(t.Context())
			require.NoError(t, err)

			_, err = clone.Commit(t.Context())
			require.ErrorIs(t, err, table.ErrCommitFailed)
			latest, err := cat.LoadTable(t.Context(), ident)
			require.NoError(t, err)
			assert.Nil(t, latest.CurrentSnapshot())
			assert.Len(t, latest.Metadata().Snapshots(), 1)
		})
	}
}

func TestCloneSnapshot_IndependentWritesOnSourceAndClone(t *testing.T) {
	cio := newCountingCloneIO()
	cat := newCloneTestCatalog(cio)

	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "val", Type: iceberg.PrimitiveTypes.String, Required: false},
	)
	srcMeta, err := table.NewMetadata(sc, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "mem://warehouse/db/ind_src", iceberg.Properties{
		table.PropertyFormatVersion: "2",
	})
	require.NoError(t, err)
	src := cat.newTable(t, table.Identifier{"db", "ind_src"}, srcMeta)
	src = appendJSONRows(t, src, `[{"id": 1, "val": "s1"}, {"id": 2, "val": "s2"}, {"id": 3, "val": "s3"}]`)

	dst := cat.stageCloneDestination(t, src, table.Identifier{"db", "ind_dst"}, "mem://warehouse/db/ind_dst")
	cloneTxn := dst.NewTransaction()
	_, err = cloneTxn.CloneSnapshot(context.Background(), src)
	require.NoError(t, err)
	dst, err = cloneTxn.Commit(context.Background())
	require.NoError(t, err)

	// Independent mutations on source: append 100, delete 1.
	src = appendJSONRows(t, src, `[{"id": 100, "val": "src-only"}]`)
	src, err = src.Delete(context.Background(), iceberg.EqualTo(iceberg.Reference("id"), int64(1)), nil)
	require.NoError(t, err)

	// Independent mutations on clone: append 200, delete 2.
	dst = appendJSONRows(t, dst, `[{"id": 200, "val": "dst-only"}]`)
	dst, err = dst.Delete(context.Background(), iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil)
	require.NoError(t, err)

	assert.Equal(t, []string{"100|src-only", "2|s2", "3|s3"}, readAllRowsSorted(t, src))
	assert.Equal(t, []string{"1|s1", "200|dst-only", "3|s3"}, readAllRowsSorted(t, dst))
}

func TestCloneSnapshot_BoundedBatchingContextCancelAndSafeRollback(t *testing.T) {
	cio := newCountingCloneIO()
	cat := newCloneTestCatalog(cio)

	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	srcMeta, err := table.NewMetadata(sc, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "mem://warehouse/db/batch_src", iceberg.Properties{
		table.PropertyFormatVersion: "2",
	})
	require.NoError(t, err)
	src := cat.newTable(t, table.Identifier{"db", "batch_src"}, srcMeta)

	// Write 5 separate data files across 5 appends.
	for i := 1; i <= 5; i++ {
		src = appendJSONRows(t, src, fmt.Sprintf(`[{"id": %d}]`, i))
	}

	// 1. Bounded batching: max 2 entries per destination manifest -> 3 destination manifests.
	dst1 := cat.stageCloneDestination(t, src, table.Identifier{"db", "batch_dst_1"}, "mem://warehouse/db/batch_dst_1")
	cio.resetTracking()
	txn1 := dst1.NewTransaction()
	res1, err := txn1.CloneSnapshot(context.Background(), src,
		table.WithCloneMaxEntriesPerManifest(2),
		table.WithCloneMaxConcurrency(2),
	)
	require.NoError(t, err)
	cio.assertZeroDataOrDeleteReads(t)
	assert.Equal(t, int64(5), res1.DataFileCount)
	assert.Equal(t, 3, res1.ManifestCount)
	assert.Len(t, res1.WrittenManifestPaths, 3)

	// Post-stage abort via CleanupStagedFiles must remove ONLY destination manifests/manifest-list
	// and NEVER touch any shared source file!
	require.NoError(t, txn1.CleanupStagedFiles(context.Background()))
	cio.assertZeroRemovesUnder(t, "mem://warehouse/db/batch_src/")
	for _, p := range res1.WrittenManifestPaths {
		assert.False(t, cio.exists(p), "destination manifest %q should have been cleaned up", p)
	}
	assert.False(t, cio.exists(res1.ManifestListPath), "destination manifest list should have been cleaned up")

	// Source table must still be 100% intact!
	assert.Equal(t, []string{"1", "2", "3", "4", "5"}, readAllRowsSorted(t, src))

	// 2. Mid-clone write error (fail on 2nd destination manifest Create):
	// First destination manifest must be rolled back automatically, with ZERO deletes under source prefix!
	dst2 := cat.stageCloneDestination(t, src, table.Identifier{"db", "batch_dst_2"}, "mem://warehouse/db/batch_dst_2")
	cio.resetTracking()
	cio.mu.Lock()
	cio.failOnCreateNum = 2
	cio.injectedErr = errors.New("disk full on 2nd manifest")
	cio.mu.Unlock()

	txn2 := dst2.NewTransaction()
	_, err = txn2.CloneSnapshot(context.Background(), src, table.WithCloneMaxEntriesPerManifest(2))
	require.ErrorContains(t, err, "disk full on 2nd manifest")
	cio.assertZeroDataOrDeleteReads(t)
	cio.assertZeroRemovesUnder(t, "mem://warehouse/db/batch_src/")

	// Confirm the 1st destination manifest created before the failure was deleted!
	cio.mu.Lock()
	createdBeforeFail := slices.Clone(cio.createdPaths)
	cio.mu.Unlock()
	require.Len(t, createdBeforeFail, 1)
	assert.True(t, strings.HasPrefix(createdBeforeFail[0], "mem://warehouse/db/batch_dst_2/"))
	assert.False(t, cio.exists(createdBeforeFail[0]), "partially written destination manifest must be cleaned up on error")

	// 3. Context cancellation before clone starts fails immediately with context.Canceled.
	dst3 := cat.stageCloneDestination(t, src, table.Identifier{"db", "batch_dst_3"}, "mem://warehouse/db/batch_dst_3")
	cio.resetTracking()
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = dst3.NewTransaction().CloneSnapshot(cancelCtx, src)
	require.ErrorIs(t, err, context.Canceled)
	cio.assertZeroRemovesUnder(t, "mem://warehouse/db/batch_src/")
}

func TestCloneSnapshot_PinnedHistoricalSnapshot(t *testing.T) {
	cio := newCountingCloneIO()
	cat := newCloneTestCatalog(cio)

	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	srcMeta, err := table.NewMetadata(sc, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "mem://warehouse/db/pin_src", iceberg.Properties{
		table.PropertyFormatVersion: "2",
	})
	require.NoError(t, err)
	src := cat.newTable(t, table.Identifier{"db", "pin_src"}, srcMeta)

	src = appendJSONRows(t, src, `[{"id": 1}, {"id": 2}]`)
	pinnedSnapID := src.CurrentSnapshot().SnapshotID

	// Source advances with more writes after pinnedSnapID.
	src = appendJSONRows(t, src, `[{"id": 3}, {"id": 4}]`)
	require.NotEqual(t, pinnedSnapID, src.CurrentSnapshot().SnapshotID)

	dst := cat.stageCloneDestination(t, src, table.Identifier{"db", "pin_dst"}, "mem://warehouse/db/pin_dst")
	cio.resetTracking()

	txn := dst.NewTransaction()
	res, err := txn.CloneSnapshot(context.Background(), src, table.WithCloneSnapshotID(pinnedSnapID))
	require.NoError(t, err)
	cio.assertZeroDataOrDeleteReads(t)
	require.NotNil(t, res.SourceSnapshotID)
	assert.Equal(t, pinnedSnapID, *res.SourceSnapshotID)
	assert.Equal(t, int64(1), res.DataFileCount)

	cloned, err := txn.Commit(context.Background())
	require.NoError(t, err)
	assert.Equal(t, []string{"1", "2"}, readAllRowsSorted(t, cloned))
	assert.Equal(t, []string{"1", "2", "3", "4"}, readAllRowsSorted(t, src))

	// Unknown snapshot ID fails with ErrSnapshotNotFound.
	dstMissing := cat.stageCloneDestination(t, src, table.Identifier{"db", "pin_missing"}, "mem://warehouse/db/pin_missing")
	_, err = dstMissing.NewTransaction().CloneSnapshot(context.Background(), src, table.WithCloneSnapshotID(999999))
	require.ErrorIs(t, err, table.ErrSnapshotNotFound)
}

// TestCloneSnapshot_OperationAndIncrementalAppendScan verifies that:
//   - A data-only clone sets Summary.Operation == OpAppend and IncrementalAppendScan
//     returns its added data files.
//   - A clone importing deletes (position deletes, equality deletes, or v3 DVs)
//     sets Summary.Operation == OpOverwrite so IncrementalAppendScan does NOT
//     treat it as append-only and never leaks deleted rows.
func TestCloneSnapshot_OperationAndIncrementalAppendScan(t *testing.T) {
	cio := newCountingCloneIO()
	cat := newCloneTestCatalog(cio)

	sc := iceberg.NewSchemaWithIdentifiers(0, []int{1},
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "val", Type: iceberg.PrimitiveTypes.String, Required: false},
	)

	// 1. Data-only clone -> OpAppend.
	dataOnlyMeta, err := table.NewMetadata(sc, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "mem://warehouse/db/op_data_src", iceberg.Properties{
		table.PropertyFormatVersion: "2",
	})
	require.NoError(t, err)
	dataOnlySrc := cat.newTable(t, table.Identifier{"db", "op_data_src"}, dataOnlyMeta)
	dataOnlySrc = appendJSONRows(t, dataOnlySrc, `[{"id": 1, "val": "a"}, {"id": 2, "val": "b"}]`)

	dataOnlyDst := cat.stageCloneDestination(t, dataOnlySrc, table.Identifier{"db", "op_data_dst"}, "mem://warehouse/db/op_data_dst")
	dataTxn := dataOnlyDst.NewTransaction()
	dataRes, err := dataTxn.CloneSnapshot(context.Background(), dataOnlySrc)
	require.NoError(t, err)
	assert.Zero(t, dataRes.PositionDeleteCount)
	assert.Zero(t, dataRes.EqualityDeleteCount)
	assert.Zero(t, dataRes.DeletionVectorCount)
	dataOnlyCloned, err := dataTxn.Commit(context.Background())
	require.NoError(t, err)
	require.NotNil(t, dataOnlyCloned.CurrentSnapshot().Summary)
	assert.Equal(t, table.OpAppend, dataOnlyCloned.CurrentSnapshot().Summary.Operation)

	appendTasks, err := dataOnlyCloned.NewIncrementalAppendScan().PlanFiles(context.Background())
	require.NoError(t, err)
	assert.Len(t, appendTasks, 1, "data-only OpAppend clone should be planned by IncrementalAppendScan")

	// 2. Clone containing position deletes -> OpOverwrite, skipped by IncrementalAppendScan.
	posDelMeta, err := table.NewMetadata(sc, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "mem://warehouse/db/op_posdel_src", iceberg.Properties{
		table.PropertyFormatVersion: "2",
		table.WriteDeleteModeKey:    table.WriteModeMergeOnRead,
	})
	require.NoError(t, err)
	posDelSrc := cat.newTable(t, table.Identifier{"db", "op_posdel_src"}, posDelMeta)
	posDelSrc = appendJSONRows(t, posDelSrc, `[{"id": 1, "val": "a"}, {"id": 2, "val": "b"}, {"id": 3, "val": "c"}]`)
	posDelSrc, err = posDelSrc.Delete(context.Background(), iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil)
	require.NoError(t, err)

	posDelDst := cat.stageCloneDestination(t, posDelSrc, table.Identifier{"db", "op_posdel_dst"}, "mem://warehouse/db/op_posdel_dst")
	posDelTxn := posDelDst.NewTransaction()
	posDelRes, err := posDelTxn.CloneSnapshot(context.Background(), posDelSrc)
	require.NoError(t, err)
	assert.Equal(t, int64(1), posDelRes.PositionDeleteCount)
	posDelCloned, err := posDelTxn.Commit(context.Background())
	require.NoError(t, err)
	require.NotNil(t, posDelCloned.CurrentSnapshot().Summary)
	assert.Equal(t, table.OpOverwrite, posDelCloned.CurrentSnapshot().Summary.Operation)

	posDelIncTasks, err := posDelCloned.NewIncrementalAppendScan().PlanFiles(context.Background())
	require.NoError(t, err)
	assert.Empty(t, posDelIncTasks, "OpOverwrite clone with position deletes must not leak deleted rows via IncrementalAppendScan")
	assert.Equal(t, []string{"1|a", "3|c"}, readAllRowsSorted(t, posDelCloned))

	// 3. Clone containing v3 deletion vector -> OpOverwrite, skipped by IncrementalAppendScan.
	dvMeta, err := table.NewMetadata(sc, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "mem://warehouse/db/op_dv_src", iceberg.Properties{
		table.PropertyFormatVersion: "3",
		table.WriteDeleteModeKey:    table.WriteModeMergeOnRead,
	})
	require.NoError(t, err)
	dvSrc := cat.newTable(t, table.Identifier{"db", "op_dv_src"}, dvMeta)
	dvSrc = appendJSONRows(t, dvSrc, `[{"id": 10, "val": "x"}, {"id": 20, "val": "y"}]`)
	dvSrc, err = dvSrc.Delete(context.Background(), iceberg.EqualTo(iceberg.Reference("id"), int64(20)), nil)
	require.NoError(t, err)

	dvDst := cat.stageCloneDestination(t, dvSrc, table.Identifier{"db", "op_dv_dst"}, "mem://warehouse/db/op_dv_dst")
	dvTxn := dvDst.NewTransaction()
	dvRes, err := dvTxn.CloneSnapshot(context.Background(), dvSrc)
	require.NoError(t, err)
	assert.Equal(t, int64(1), dvRes.DeletionVectorCount)
	dvCloned, err := dvTxn.Commit(context.Background())
	require.NoError(t, err)
	require.NotNil(t, dvCloned.CurrentSnapshot().Summary)
	assert.Equal(t, table.OpOverwrite, dvCloned.CurrentSnapshot().Summary.Operation)

	dvIncTasks, err := dvCloned.NewIncrementalAppendScan().PlanFiles(context.Background())
	require.NoError(t, err)
	assert.Empty(t, dvIncTasks, "OpOverwrite clone with DVs must not leak deleted rows via IncrementalAppendScan")
	assert.Equal(t, []string{"10|x"}, readAllRowsSorted(t, dvCloned))
}

// TestCloneSnapshot_RejectsSpecAndSchemaContentMismatch verifies that
// CloneSnapshot compares full partition spec and schema content (not just
// numeric IDs) and fails closed BEFORE creating any destination files when a
// destination has the same spec ID or schema ID with mismatched content.
func TestCloneSnapshot_RejectsSpecAndSchemaContentMismatch(t *testing.T) {
	cio := newCountingCloneIO()
	cat := newCloneTestCatalog(cio)

	srcSchema := iceberg.NewSchemaWithIdentifiers(0, []int{1},
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 5, Name: "region", Type: iceberg.PrimitiveTypes.String, Required: false},
	)
	f1000 := 1000
	srcSpec, err := iceberg.NewPartitionSpecOpts(
		iceberg.WithSpecID(0),
		iceberg.AddPartitionFieldBySourceID(5, "region", iceberg.IdentityTransform{}, srcSchema, &f1000),
	)
	require.NoError(t, err)

	srcMeta, err := table.NewMetadataPreservingIDs(srcSchema, &srcSpec, table.UnsortedSortOrder, "mem://warehouse/db/mismatch_src", nil,
		table.WithPreservedFormatVersion(2))
	require.NoError(t, err)
	src := cat.newTable(t, table.Identifier{"db", "mismatch_src"}, srcMeta)
	src = appendJSONRows(t, src, `[{"id": 1, "region": "us"}, {"id": 2, "region": "eu"}]`)

	// Case A: Same spec ID (0), different transform / field ID / source ID.
	t.Run("mismatched partition spec with same ID", func(t *testing.T) {
		f1001 := 1001
		badSpec, err := iceberg.NewPartitionSpecOpts(
			iceberg.WithSpecID(0),
			iceberg.AddPartitionFieldBySourceID(5, "region_trunc", iceberg.TruncateTransform{Width: 1}, srcSchema, &f1001),
		)
		require.NoError(t, err)
		dstMeta, err := table.NewMetadataPreservingIDs(srcSchema, &badSpec, table.UnsortedSortOrder, "mem://warehouse/db/mismatch_spec_dst", nil,
			table.WithPreservedFormatVersion(2))
		require.NoError(t, err)
		dst := cat.newTable(t, table.Identifier{"db", "mismatch_spec_dst"}, dstMeta)

		cio.resetTracking()
		_, err = dst.NewTransaction().CloneSnapshot(context.Background(), src)
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
		cio.mu.Lock()
		created := slices.Clone(cio.createdPaths)
		cio.mu.Unlock()
		assert.Empty(t, created, "must fail before writing any destination manifest files")
	})

	// Case B: Same schema ID (0), renumbered field IDs (id:1, region:2 instead of id:1, region:5).
	t.Run("mismatched schema field IDs with same schema ID", func(t *testing.T) {
		renumberedSchema := iceberg.NewSchemaWithIdentifiers(0, []int{1},
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
			iceberg.NestedField{ID: 2, Name: "region", Type: iceberg.PrimitiveTypes.String, Required: false},
		)
		renumberedSpec, err := iceberg.NewPartitionSpecOpts(
			iceberg.WithSpecID(0),
			iceberg.AddPartitionFieldBySourceID(2, "region", iceberg.IdentityTransform{}, renumberedSchema, &f1000),
		)
		require.NoError(t, err)
		dstMeta, err := table.NewMetadataPreservingIDs(renumberedSchema, &renumberedSpec, table.UnsortedSortOrder, "mem://warehouse/db/mismatch_schema_ids_dst", nil,
			table.WithPreservedFormatVersion(2))
		require.NoError(t, err)
		dst := cat.newTable(t, table.Identifier{"db", "mismatch_schema_ids_dst"}, dstMeta)

		cio.resetTracking()
		_, err = dst.NewTransaction().CloneSnapshot(context.Background(), src)
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
		cio.mu.Lock()
		created := slices.Clone(cio.createdPaths)
		cio.mu.Unlock()
		assert.Empty(t, created, "must fail before writing any destination manifest files")
	})

	// Case C: Same schema ID (0) and same field IDs, but different column type (Int32 vs Int64).
	t.Run("mismatched schema column type with same schema ID", func(t *testing.T) {
		wrongTypeSchema := iceberg.NewSchemaWithIdentifiers(0, []int{1},
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
			iceberg.NestedField{ID: 5, Name: "region", Type: iceberg.PrimitiveTypes.String, Required: false},
		)
		dstMeta, err := table.NewMetadataPreservingIDs(wrongTypeSchema, &srcSpec, table.UnsortedSortOrder, "mem://warehouse/db/mismatch_schema_type_dst", nil,
			table.WithPreservedFormatVersion(2))
		require.NoError(t, err)
		dst := cat.newTable(t, table.Identifier{"db", "mismatch_schema_type_dst"}, dstMeta)

		cio.resetTracking()
		_, err = dst.NewTransaction().CloneSnapshot(context.Background(), src)
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
		cio.mu.Lock()
		created := slices.Clone(cio.createdPaths)
		cio.mu.Unlock()
		assert.Empty(t, created, "must fail before writing any destination manifest files")
	})
}

// TestCloneSnapshot_DataAndFileSequenceNumbers verifies explicitly that
// DataSequenceNumber is preserved verbatim from source manifest entries while
// FileSequenceNumber inherits the new clone snapshot's sequence number on read.
func TestCloneSnapshot_DataAndFileSequenceNumbers(t *testing.T) {
	cio := newCountingCloneIO()
	cat := newCloneTestCatalog(cio)

	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "val", Type: iceberg.PrimitiveTypes.String, Required: false},
	)
	srcMeta, err := table.NewMetadata(sc, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "mem://warehouse/db/seq_src", iceberg.Properties{
		table.PropertyFormatVersion: "2",
		table.WriteDeleteModeKey:    table.WriteModeMergeOnRead,
	})
	require.NoError(t, err)
	src := cat.newTable(t, table.Identifier{"db", "seq_src"}, srcMeta)
	src = appendJSONRows(t, src, `[{"id": 1, "val": "a"}, {"id": 2, "val": "b"}]`) // seq 1
	src = appendJSONRows(t, src, `[{"id": 3, "val": "c"}]`)                        // seq 2
	src, err = src.Delete(context.Background(), iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil)
	require.NoError(t, err) // seq 3

	// Record source data sequence numbers by file path.
	srcManifests, err := src.CurrentSnapshot().Manifests(context.Background(), cio)
	require.NoError(t, err)
	wantDataSeqByPath := make(map[string]int64)
	for _, m := range srcManifests {
		for entry, err := range m.Entries(context.Background(), cio, true) {
			require.NoError(t, err)
			if entry.Status() == iceberg.EntryStatusDELETED {
				continue
			}
			wantDataSeqByPath[entry.DataFile().FilePath()] = entry.DataSequenceNumber()
		}
	}
	require.Len(t, wantDataSeqByPath, 3)

	dst := cat.stageCloneDestination(t, src, table.Identifier{"db", "seq_dst"}, "mem://warehouse/db/seq_dst")
	txn := dst.NewTransaction()
	res, err := txn.CloneSnapshot(context.Background(), src)
	require.NoError(t, err)
	cloned, err := txn.Commit(context.Background())
	require.NoError(t, err)
	assert.Greater(t, res.ClonedSequenceNumber, int64(3))

	dstManifests, err := cloned.CurrentSnapshot().Manifests(context.Background(), cio)
	require.NoError(t, err)
	seen := 0
	for _, m := range dstManifests {
		for entry, err := range m.Entries(context.Background(), cio, true) {
			require.NoError(t, err)
			path := entry.DataFile().FilePath()
			wantDataSeq, ok := wantDataSeqByPath[path]
			require.True(t, ok, "unexpected file path %q", path)
			assert.Equal(t, wantDataSeq, entry.DataSequenceNumber(), "DataSequenceNumber must be preserved verbatim for %q", path)
			require.NotNil(t, entry.FileSequenceNumber(), "FileSequenceNumber must be inherited on read for %q", path)
			assert.Equal(t, res.ClonedSequenceNumber, *entry.FileSequenceNumber(), "FileSequenceNumber must inherit the clone snapshot sequence number for %q", path)
			seen++
		}
	}
	assert.Equal(t, len(wantDataSeqByPath), seen)
}

// TestCloneSnapshot_V2ToV3RejectsNonDVPositionDeletes verifies that cloning a
// v2 source containing live non-DV position deletes into a v3 destination fails
// closed with ErrCloneUnsupported per the Iceberg v3 specification.
func TestCloneSnapshot_V2ToV3RejectsNonDVPositionDeletes(t *testing.T) {
	cio := newCountingCloneIO()
	cat := newCloneTestCatalog(cio)

	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "val", Type: iceberg.PrimitiveTypes.String, Required: false},
	)
	srcMeta, err := table.NewMetadata(sc, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "mem://warehouse/db/v2_posdel_src", iceberg.Properties{
		table.PropertyFormatVersion: "2",
		table.WriteDeleteModeKey:    table.WriteModeMergeOnRead,
	})
	require.NoError(t, err)
	src := cat.newTable(t, table.Identifier{"db", "v2_posdel_src"}, srcMeta)
	src = appendJSONRows(t, src, `[{"id": 1, "val": "a"}, {"id": 2, "val": "b"}]`)
	src, err = src.Delete(context.Background(), iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil)
	require.NoError(t, err)

	// Stage a v3 destination table derived from the v2 source.
	dstMeta, err := table.NewStagedMetadataFromSource(src.Metadata(), "mem://warehouse/db/v3_posdel_dst",
		table.WithPreservedFormatVersion(3))
	require.NoError(t, err)
	dst := cat.newTable(t, table.Identifier{"db", "v3_posdel_dst"}, dstMeta)

	cio.resetTracking()
	_, err = dst.NewTransaction().CloneSnapshot(context.Background(), src)
	require.ErrorIs(t, err, table.ErrCloneUnsupported)
	cio.assertZeroRemovesUnder(t, "mem://warehouse/db/v2_posdel_src/")
}

func TestCloneSnapshot_RejectsConcurrentCommitOnDestinationBranch(t *testing.T) {
	cio := newCountingCloneIO()
	cat := newCloneTestCatalog(cio)

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "val", Type: iceberg.PrimitiveTypes.String},
	)
	srcMeta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "mem://warehouse/db/race_src", iceberg.Properties{
		table.PropertyFormatVersion: "2",
	})
	require.NoError(t, err)
	src := cat.newTable(t, table.Identifier{"db", "race_src"}, srcMeta)
	src = appendJSONRows(t, src, `[{"id": 1, "val": "from-source"}]`)

	// Existing empty destination table (NOT a staged create).
	dstMeta, err := table.NewStagedMetadataFromSource(src.Metadata(), "mem://warehouse/db/race_dst")
	require.NoError(t, err)
	dst := cat.newTable(t, table.Identifier{"db", "race_dst"}, dstMeta)

	// Stage the clone against the empty destination table.
	cloneTx := dst.NewTransaction()
	_, err = cloneTx.CloneSnapshot(context.Background(), src)
	require.NoError(t, err)

	// Before cloneTx commits, another writer concurrently commits to main on dst.
	concurrentDst := appendJSONRows(t, dst, `[{"id": 99, "val": "concurrent-writer"}]`)
	concurrentSnapID := concurrentDst.CurrentSnapshot().SnapshotID

	// cloneTx.Commit must fail closed (ErrCommitFailed) instead of overwriting main.
	_, err = cloneTx.Commit(context.Background())
	require.ErrorIs(t, err, table.ErrCommitFailed)

	// Verify the concurrent writer's snapshot is still intact on main.
	latest, err := cat.LoadTable(context.Background(), table.Identifier{"db", "race_dst"})
	require.NoError(t, err)
	require.NotNil(t, latest.CurrentSnapshot())
	assert.Equal(t, concurrentSnapID, latest.CurrentSnapshot().SnapshotID)
	assert.Equal(t, []string{"99|concurrent-writer"}, readAllRowsSorted(t, latest))
}

func TestCloneSnapshot_PreservesPromotedPartitionColumnHistoricalManifestType(t *testing.T) {
	cio := newCountingCloneIO()
	cat := newCloneTestCatalog(cio)

	// Schema 0: partition column p is int32.
	schema0 := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "p", Type: iceberg.PrimitiveTypes.Int32},
	)
	spec0 := iceberg.NewPartitionSpecID(0,
		iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1000, Transform: iceberg.IdentityTransform{}, Name: "p"},
	)
	srcMeta, err := table.NewMetadata(schema0, &spec0, table.UnsortedSortOrder, "mem://warehouse/db/promo_src", iceberg.Properties{
		table.PropertyFormatVersion: "2",
	})
	require.NoError(t, err)
	src := cat.newTable(t, table.Identifier{"db", "promo_src"}, srcMeta)
	src = appendJSONRows(t, src, `[{"id": 1, "p": 42}]`)

	// Evolve source schema: promote partition source column p from int32 -> int64.
	tx := src.NewTransaction()
	require.NoError(t, tx.UpdateSchema(false, false).UpdateColumn([]string{"p"}, table.ColumnUpdate{
		FieldType: iceberg.Optional[iceberg.Type]{Valid: true, Val: iceberg.PrimitiveTypes.Int64},
	}).Commit())
	src, err = tx.Commit(context.Background())
	require.NoError(t, err)
	src = appendJSONRows(t, src, `[{"id": 2, "p": 5000000000}]`)

	// Stage destination from evolved source metadata (preserves both schema 0 and schema 1).
	dst := cat.stageCloneDestination(t, src, table.Identifier{"db", "promo_dst"}, "mem://warehouse/db/promo_dst")

	cloneTx := dst.NewTransaction()
	res, err := cloneTx.CloneSnapshot(context.Background(), src)
	require.NoError(t, err)
	assert.Equal(t, int64(2), res.DataFileCount)
	assert.Equal(t, 2, res.ManifestCount, "entries from schema 0 (int32) and schema 1 (int64) must stay in separate manifests")
	cloned, err := cloneTx.Commit(context.Background())
	require.NoError(t, err)

	// Verify both historical int32 and promoted int64 partition values read back accurately.
	manifests, err := cloned.CurrentSnapshot().Manifests(context.Background(), cio)
	require.NoError(t, err)
	require.Len(t, manifests, 2)
	var seenSchemaIDs []int
	for _, mf := range manifests {
		f, openErr := cio.Open(context.Background(), mf.FilePath())
		require.NoError(t, openErr)
		rd, rdErr := iceberg.NewManifestReader(mf, f)
		require.NoError(t, rdErr)
		sid, sidErr := rd.SchemaID()
		require.NoError(t, sidErr)
		seenSchemaIDs = append(seenSchemaIDs, sid)
		require.NoError(t, rd.Close())
		require.NoError(t, f.Close())
	}
	assert.ElementsMatch(t, []int{0, 1}, seenSchemaIDs)
	assert.Equal(t, []string{"1|42", "2|5000000000"}, readAllRowsSorted(t, cloned))
}
