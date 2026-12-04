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
	"fmt"
	"iter"
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/catalog"
	"github.com/artie-labs/iceberg-go/catalog/sql"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/stretchr/testify/require"
	"github.com/uptrace/bun/driver/sqliteshim"
)

var cdcSchema = iceberg.NewSchemaWithIdentifiers(0, []int{1},
	iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	iceberg.NestedField{ID: 2, Name: "ver", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	iceberg.NestedField{ID: 3, Name: "payload", Type: iceberg.PrimitiveTypes.String, Required: true},
)

func newCDCCatalog(tb testing.TB) catalog.Catalog {
	tb.Helper()
	cat, err := catalog.Load(context.Background(), "default", iceberg.Properties{
		"uri":          ":memory:",
		"type":         "sql",
		sql.DriverKey:  sqliteshim.ShimName,
		sql.DialectKey: string(sql.SQLite),
		"warehouse":    "file://" + tb.TempDir(),
	})
	require.NoError(tb, err)
	tb.Cleanup(func() { _ = cat.Close() })
	require.NoError(tb, cat.CreateNamespace(context.Background(), table.Identifier{"default"}, nil))

	return cat
}

func newCDCTable(tb testing.TB, cat catalog.Catalog, name string) *table.Table {
	tb.Helper()
	tbl, err := cat.CreateTable(context.Background(), table.Identifier{"default", name}, cdcSchema,
		catalog.WithProperties(iceberg.Properties{"format-version": "2"}))
	require.NoError(tb, err)

	return tbl
}

// cdcGen produces a fixed-seed stream of CDC batches: 60% inserts, 30%
// updates and 10% deletes of distinct live keys.
type cdcGen struct {
	rng         *rand.Rand
	nextID      int64
	live        []int64
	ver         map[int64]int64
	upSc, keySc *arrow.Schema
}

func newCDCGen(tb testing.TB) *cdcGen {
	tb.Helper()
	upSc, err := table.SchemaToArrowSchema(cdcSchema, nil, true, false)
	require.NoError(tb, err)
	keySc, err := table.SchemaToArrowSchema(iceberg.NewSchema(0, cdcSchema.Field(0)), nil, true, false)
	require.NoError(tb, err)

	return &cdcGen{
		rng:   rand.New(rand.NewPCG(1, 2)),
		ver:   map[int64]int64{},
		upSc:  upSc,
		keySc: keySc,
	}
}

func (g *cdcGen) batch(n int, batchNo int64) (upserts, keys arrow.RecordBatch) {
	nUpd := min(n*3/10, len(g.live))
	nDel := min(n/10, len(g.live)-nUpd)

	picked := make([]int64, nUpd+nDel)
	for i := range picked {
		j := g.rng.IntN(len(g.live))
		picked[i] = g.live[j]
		g.live[j] = g.live[len(g.live)-1]
		g.live = g.live[:len(g.live)-1]
	}
	updates := picked[:nUpd]
	for _, k := range picked[nUpd:] {
		delete(g.ver, k)
	}

	up := array.NewRecordBuilder(memory.DefaultAllocator, g.upSc)
	defer up.Release()
	addUpsert := func(id int64) {
		up.Field(0).(*array.Int64Builder).Append(id)
		up.Field(1).(*array.Int64Builder).Append(batchNo)
		up.Field(2).(*array.StringBuilder).Append(fmt.Sprintf("%016x%016x", g.rng.Uint64(), g.rng.Uint64()))
		g.ver[id] = batchNo
	}
	for range n - nUpd - nDel {
		g.nextID++
		addUpsert(g.nextID)
		g.live = append(g.live, g.nextID)
	}
	for _, id := range updates {
		addUpsert(id)
	}
	g.live = append(g.live, updates...)

	kb := array.NewRecordBuilder(memory.DefaultAllocator, g.keySc)
	defer kb.Release()
	kb.Field(0).(*array.Int64Builder).AppendValues(picked, nil)

	return up.NewRecordBatch(), kb.NewRecordBatch()
}

func cdcOneBatch(rec arrow.RecordBatch) iter.Seq2[arrow.RecordBatch, error] {
	return func(yield func(arrow.RecordBatch, error) bool) { yield(rec, nil) }
}

// cdcCommitBatch writes upserts as data files and keys as equality deletes,
// then commits both in one snapshot. The returned duration covers only the
// snapshot production and catalog commit.
func cdcCommitBatch(ctx context.Context, tbl *table.Table, upserts, keys arrow.RecordBatch) (*table.Table, time.Duration, error) {
	defer keys.Release()

	var data []iceberg.DataFile
	for df, err := range table.WriteRecords(ctx, tbl, upserts.Schema(), cdcOneBatch(upserts)) {
		if err != nil {
			return nil, 0, err
		}
		data = append(data, df)
	}

	tx := tbl.NewTransaction()
	var dels []iceberg.DataFile
	if keys.NumRows() > 0 {
		var err error
		if dels, err = tx.WriteEqualityDeletes(ctx, []int{1}, cdcOneBatch(keys)); err != nil {
			return nil, 0, err
		}
	}

	start := time.Now()
	rd := tx.NewRowDelta(nil)
	if len(data) > 0 {
		rd.AddRows(data...)
	}
	if len(dels) > 0 {
		rd.AddDeletes(dels...)
	}
	if err := rd.Commit(ctx); err != nil {
		return nil, 0, err
	}
	tbl, err := tx.Commit(ctx)

	return tbl, time.Since(start), err
}

func TestCDCWriteReplay(t *testing.T) {
	ctx := context.Background()
	tbl := newCDCTable(t, newCDCCatalog(t), "cdc_replay")
	gen := newCDCGen(t)

	for batchNo := range int64(6) {
		n := 50
		if batchNo == 0 {
			n = 100
		}
		up, keys := gen.batch(n, batchNo)
		var err error
		tbl, _, err = cdcCommitBatch(ctx, tbl, up, keys)
		require.NoError(t, err)
	}

	out, err := tbl.Scan().ToArrowTable(ctx)
	require.NoError(t, err)
	defer out.Release()

	got := map[int64]int64{}
	ids, vers := out.Column(0).Data().Chunks(), out.Column(1).Data().Chunks()
	for i := range ids {
		idArr, verArr := ids[i].(*array.Int64), vers[i].(*array.Int64)
		for j := range idArr.Len() {
			got[idArr.Value(j)] = verArr.Value(j)
		}
	}

	t.Run("row count matches live keys", func(t *testing.T) {
		require.EqualValues(t, len(gen.live), out.NumRows())
	})

	t.Run("each live key has its latest version", func(t *testing.T) {
		require.Equal(t, gen.ver, got)
	})
}

func BenchmarkCDCWrite(b *testing.B) {
	const seedRows, commits, events = 2000, 100, 200

	b.Run(fmt.Sprintf("seed=%d/commits=%d/events=%d", seedRows, commits, events), func(b *testing.B) {
		ctx := context.Background()
		cat := newCDCCatalog(b)
		var (
			lat []time.Duration
			tbl *table.Table
			ops int
		)

		b.ReportAllocs()
		for b.Loop() {
			b.StopTimer()
			tbl = newCDCTable(b, cat, fmt.Sprintf("cdc_%d", ops))
			gen := newCDCGen(b)
			up, keys := gen.batch(seedRows, 0)
			var err error
			tbl, _, err = cdcCommitBatch(ctx, tbl, up, keys)
			require.NoError(b, err)
			b.StartTimer()

			for c := range int64(commits) {
				up, keys := gen.batch(events, c+1)
				var d time.Duration
				tbl, d, err = cdcCommitBatch(ctx, tbl, up, keys)
				if err != nil {
					b.Fatal(err)
				}
				lat = append(lat, d)
			}
			ops++
		}

		slices.Sort(lat)
		pct := func(q int) float64 {
			i := (len(lat)*q+99)/100 - 1

			return float64(lat[i].Microseconds()) / 1000
		}
		b.ReportMetric(float64(events*commits*ops)/b.Elapsed().Seconds(), "events/sec")
		b.ReportMetric(pct(50), "p50-commit-ms")
		b.ReportMetric(pct(99), "p99-commit-ms")
		for _, key := range []string{"total-data-files", "total-delete-files"} {
			n, err := strconv.Atoi(tbl.CurrentSnapshot().Summary.Properties[key])
			require.NoError(b, err)
			b.ReportMetric(float64(n), key[len("total-"):])
		}
	})
}
