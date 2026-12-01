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
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/catalog"
	gluecat "github.com/artie-labs/iceberg-go/catalog/glue"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/aws/aws-sdk-go-v2/aws"
	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/smithy-go/middleware"
)

// The round-trip oracle on a Glue catalog. The Go scan runs after every op; the Spark read at the end runs only when
// ORACLE_SPARK_GLUE_CATALOG names a Spark catalog on the same Glue catalog. Glue-only ops join the random mix:
// rename a column, drop and recreate the table, a commit whose UpdateTable fails before Glue sees it (the new metadata
// file is already written), one whose UpdateTable Glue accepts but the client sees fail, and (ORACLE_GLUE_LOCKING=1,
// real Glue only) two writers committing from the same snapshot. ORACLE_GLUE_CONCURRENT=gated or staggered makes every
// Glue-only op that concurrent commit, of that kind, to race Glue's lock more often.
//
//	ORACLE_CATALOG=glue ICEBERG_GLUE_DATABASE=db ICEBERG_GLUE_WAREHOUSE=s3://bucket/wh ORACLE_SEEDS=1,2 make integration-oracle-glue
//
// ICEBERG_GLUE_ENDPOINT points Glue and S3 at a mock; credentials and region come from the AWS default chain.
func TestGlueRoundTripOracle(t *testing.T) {
	if os.Getenv("ORACLE_CATALOG") != "glue" || os.Getenv("ORACLE_SEEDS") == "" {
		t.Skip("set ORACLE_CATALOG=glue and ORACLE_SEEDS to run the Glue round-trip oracle")
	}
	db, warehouse := os.Getenv("ICEBERG_GLUE_DATABASE"), os.Getenv("ICEBERG_GLUE_WAREHOUSE")
	if db == "" || warehouse == "" {
		t.Fatal("set ICEBERG_GLUE_DATABASE and ICEBERG_GLUE_WAREHOUSE")
	}
	endpoint := os.Getenv("ICEBERG_GLUE_ENDPOINT")
	g := &glueOracle{locking: os.Getenv("ORACLE_GLUE_LOCKING") == "1", strict: os.Getenv("ORACLE_GLUE_STRICT") == "1", force: os.Getenv("ORACLE_GLUE_CONCURRENT")}
	if g.force != "" && g.force != "gated" && g.force != "staggered" {
		t.Fatalf("ORACLE_GLUE_CONCURRENT must be gated or staggered, not %q", g.force)
	}
	if g.force != "" && !g.locking {
		t.Fatal("ORACLE_GLUE_CONCURRENT needs ORACLE_GLUE_LOCKING=1")
	}

	ctx := context.Background()
	opts := []func(*config.LoadOptions) error{config.WithAPIOptions([]func(*middleware.Stack) error{g.middleware})}
	props := iceberg.Properties{"warehouse": warehouse}
	if endpoint != "" {
		opts = append(opts, config.WithBaseEndpoint(endpoint))
		props[iceio.S3EndpointURL] = endpoint
	}
	cfg, err := config.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		t.Fatal(err)
	}
	if g.locking && cfg.BaseEndpoint != nil {
		t.Fatal("ORACLE_GLUE_LOCKING=1 needs real Glue: a mock without optimistic locking reports false lost updates")
	}
	props[iceio.S3Region] = cfg.Region
	g.client = glue.NewFromConfig(cfg)
	cat, err := gluecat.NewCatalog(gluecat.WithAwsConfig(cfg), gluecat.WithAwsProperties(gluecat.AwsProperties(props)))
	if err != nil {
		t.Fatal(err)
	}
	exists, err := cat.CheckNamespaceExists(ctx, catalog.ToIdentifier(db))
	switch {
	case err != nil:
		t.Fatal(err)
	case !exists && endpoint == "":
		t.Fatalf("Glue database %s does not exist", db)
	case !exists:
		if err := cat.CreateNamespace(ctx, catalog.ToIdentifier(db), nil); err != nil {
			t.Fatal(err)
		}
	}

	spark := ""
	if c := os.Getenv("ORACLE_SPARK_GLUE_CATALOG"); c != "" {
		spark = c + "." + db
	} else {
		t.Log("Spark appends and the Spark read are skipped: ORACLE_SPARK_GLUE_CATALOG is not set")
	}
	if !g.locking {
		t.Log("concurrent commit op is off: set ORACLE_GLUE_LOCKING=1 on real Glue")
	}
	prefix := os.Getenv("ORACLE_TABLE_PREFIX")
	if prefix == "" {
		prefix = "go_oracle_glue"
	}
	prefix = fmt.Sprintf("%s_%d", prefix, time.Now().Unix())

	seeds, steps, err := oracleSeeds()
	if err != nil {
		t.Fatal(err)
	}
	for _, seed := range seeds {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			g.tally = map[string]int{}
			e := &oracleEnv{t: t, ctx: ctx, cat: cat, ns: db, prefix: prefix, spark: spark, glue: g}
			msg := e.runOracle(seed, steps)
			t.Logf("seed=%d Glue ops: %v", seed, g.tally)
			if msg != "" {
				t.Errorf("oracle mismatch: replay with ORACLE_SEEDS=%d ORACLE_STEPS=%d\n%s", seed, steps, msg)
			}
		})
	}
}

var errInjected = errors.New("injected UpdateTable failure")

const (
	faultNone int32 = iota
	faultBefore
	faultAfter
)

// glueOracle hooks the Glue client: fault fails the next UpdateTable before it is sent (faultBefore) or after Glue
// accepted it (faultAfter), and barrier holds UpdateTable calls until two have arrived, so both writers pass their
// reads before either one commits. tally counts the Glue ops of one seed.
type glueOracle struct {
	client  *glue.Client
	locking bool
	strict  bool
	force   string
	fault   atomic.Int32
	barrier atomic.Pointer[barrier]
	tally   map[string]int
}

type barrier struct {
	n    atomic.Int32
	done chan struct{}
}

func (g *glueOracle) middleware(stack *middleware.Stack) error {
	return stack.Initialize.Add(middleware.InitializeMiddlewareFunc("oracleHook",
		func(ctx context.Context, in middleware.InitializeInput, next middleware.InitializeHandler) (middleware.InitializeOutput, middleware.Metadata, error) {
			if awsmiddleware.GetServiceID(ctx) == "Glue" && awsmiddleware.GetOperationName(ctx) == "UpdateTable" {
				if g.fault.CompareAndSwap(faultBefore, faultNone) {
					return middleware.InitializeOutput{}, middleware.Metadata{}, errInjected
				}
				if g.fault.CompareAndSwap(faultAfter, faultNone) {
					if _, _, err := next.HandleInitialize(ctx, in); err != nil {
						return middleware.InitializeOutput{}, middleware.Metadata{}, err
					}

					return middleware.InitializeOutput{}, middleware.Metadata{}, errInjected
				}
				if b := g.barrier.Load(); b != nil {
					if b.n.Add(1) == 2 {
						close(b.done)
					}
					select {
					case <-b.done:
					case <-time.After(30 * time.Second):
					}
				}
			}

			return next.HandleInitialize(ctx, in)
		}), middleware.After)
}

var oracleGlueTypes = map[iceberg.Type]string{
	iceberg.PrimitiveTypes.Int32: "int", iceberg.PrimitiveTypes.Int64: "bigint", iceberg.PrimitiveTypes.String: "string",
	iceberg.PrimitiveTypes.Bool: "boolean", iceberg.PrimitiveTypes.Float64: "double", iceberg.PrimitiveTypes.Date: "date",
}

// checkColumns compares the Glue table's current StorageDescriptor columns and metadata location with tbl.
func (g *glueOracle) checkColumns(ctx context.Context, ident table.Identifier, tbl *table.Table) error {
	out, err := g.client.GetTable(ctx, &glue.GetTableInput{DatabaseName: aws.String(ident[0]), Name: aws.String(ident[1])})
	if err != nil {
		return fmt.Errorf("glue get table: %w", err)
	}
	if loc := out.Table.Parameters["metadata_location"]; loc != tbl.MetadataLocation() {
		return fmt.Errorf("glue metadata_location %s, table %s", loc, tbl.MetadataLocation())
	}
	var got, want []string
	for _, c := range out.Table.StorageDescriptor.Columns {
		if c.Parameters["iceberg.field.current"] == "true" {
			got = append(got, fmt.Sprintf("%s %s id=%s", aws.ToString(c.Name), aws.ToString(c.Type), c.Parameters["iceberg.field.id"]))
		}
	}
	for _, f := range tbl.Schema().Fields() {
		want = append(want, fmt.Sprintf("%s %s id=%d", f.Name, oracleGlueTypes[f.Type], f.ID))
	}
	if !slices.Equal(got, want) {
		return fmt.Errorf("glue columns differ from the schema:\n  glue:    %v\n  iceberg: %v", got, want)
	}

	return nil
}

// scratchRows makes rows that the model must not keep, for commits that are expected to fail.
func (o *oracle) scratchRows(n int) []map[string]any {
	rows := o.newRows(n)
	for _, r := range rows {
		delete(o.rows, r["id"].(int64))
	}
	o.written -= n

	return rows
}

// glueStep runs one Glue-only op. recreated reports that the table was dropped and created again.
func (e *oracleEnv) glueStep(o *oracle, tbl *table.Table, ident table.Identifier, props iceberg.Properties) (_ *table.Table, recreated bool, err error) {
	ops := []string{"recreate", "fault", "fault-after"}
	if len(o.cols) > 2 { // never rename id or c0: upsert keys on them
		ops = append(ops, "rename")
	}
	if e.glue.locking {
		ops = append(ops, "concurrent")
	}
	op := ops[o.rng.Intn(len(ops))]
	if e.glue.force != "" {
		op = "concurrent"
	}
	if op != "concurrent" {
		e.glue.tally[op]++
	}
	switch op {
	case "rename":
		i := 2 + o.rng.Intn(len(o.cols)-2)
		from, to := o.cols[i].name, o.cols[i].name+"_r" // add column names are c%d, so _r never collides
		o.ops = append(o.ops, fmt.Sprintf("glue rename column %s to %s", from, to))
		tx := tbl.NewTransaction()
		if err := tx.UpdateSchema(true, false).RenameColumn([]string{from}, to).Commit(); err != nil {
			return nil, false, fmt.Errorf("rename column: %w", err)
		}
		if tbl, err = tx.Commit(e.ctx); err != nil {
			return nil, false, fmt.Errorf("rename column commit: %w", err)
		}
		o.cols[i].name = to
		for _, r := range slices.Concat(slices.Collect(maps.Values(o.rows)), o.dead) {
			r[to] = r[from]
			delete(r, from)
		}

		return tbl, false, e.glue.checkColumns(e.ctx, ident, tbl)

	case "recreate":
		o.ops = append(o.ops, "glue drop table and create it again")
		if err := e.cat.DropTable(e.ctx, ident); err != nil {
			return nil, false, fmt.Errorf("drop: %w", err)
		}
		if _, err := e.cat.LoadTable(e.ctx, ident); !errors.Is(err, catalog.ErrNoSuchTable) {
			return nil, false, fmt.Errorf("load after drop: want ErrNoSuchTable, got %v", err)
		}
		fresh, err := e.cat.CreateTable(e.ctx, ident, tbl.Schema(), catalog.WithProperties(props))
		if err != nil {
			return nil, false, fmt.Errorf("recreate: %w", err)
		}
		if _, err := goAppend(e.ctx, tbl, o.scratchRows(1)); err == nil {
			return nil, false, errors.New("an append through a handle on the dropped table committed to the new table")
		}
		clear(o.rows)
		rows := o.newRows(1 + o.rng.Intn(10))
		o.ops = append(o.ops, fmt.Sprintf("go append %d rows", len(rows)))
		if tbl, err = goAppend(e.ctx, fresh, rows); err != nil {
			return nil, false, fmt.Errorf("append after recreate: %w", err)
		}

		return tbl, true, e.glue.checkColumns(e.ctx, ident, tbl)

	case "fault":
		rows := o.scratchRows(1 + o.rng.Intn(10))
		o.ops = append(o.ops, fmt.Sprintf("glue append %d rows, UpdateTable fails before Glue sees it", len(rows)))
		before := tbl.MetadataLocation()
		e.glue.fault.Store(faultBefore)
		_, err = goAppend(e.ctx, tbl, rows)
		e.glue.fault.Store(faultNone)
		if !errors.Is(err, errInjected) {
			return nil, false, fmt.Errorf("append with injected failure: want %v, got %v", errInjected, err)
		}
		fresh, err := e.cat.LoadTable(e.ctx, ident)
		if err != nil {
			return nil, false, fmt.Errorf("reload after injected failure: %w", err)
		}
		if fresh.MetadataLocation() != before {
			return nil, false, fmt.Errorf("metadata location moved from %s to %s after a failed commit", before, fresh.MetadataLocation())
		}

		return fresh, false, nil

	case "fault-after":
		rows := o.newRows(1 + o.rng.Intn(10))
		o.ops = append(o.ops, fmt.Sprintf("glue append %d rows, Glue accepts UpdateTable but the client sees an error", len(rows)))
		before := tbl.MetadataLocation()
		e.glue.fault.Store(faultAfter)
		_, err = goAppend(e.ctx, tbl, rows)
		e.glue.fault.Store(faultNone)
		if !errors.Is(err, errInjected) {
			return nil, false, fmt.Errorf("append with injected response failure: want %v, got %v", errInjected, err)
		}
		fresh, err := e.cat.LoadTable(e.ctx, ident)
		if err != nil {
			return nil, false, fmt.Errorf("reload after injected response failure: %w", err)
		}
		if fresh.MetadataLocation() == before {
			return nil, false, fmt.Errorf("metadata location stayed at %s although Glue accepted the commit", before)
		}

		return fresh, false, nil

	default:
		tbl, err = e.concurrentAppend(o, ident)

		return tbl, false, err
	}
}

// concurrentAppend loads two handles on one snapshot and appends through both. Exactly one wins; the loser must get a
// retryable ErrCommitFailed and succeed after a reload. Gated runs hold both UpdateTable calls so Glue's VersionId
// check decides; staggered runs let the loser commit after the winner returned, so the client-side requirement check
// decides. A staggered loser with a plain "requirement failed" error is logged and counted; ORACLE_GLUE_STRICT=1 fails.
func (e *oracleEnv) concurrentAppend(o *oracle, ident table.Identifier) (*table.Table, error) {
	var handles [2]*table.Table
	for i := range handles {
		h, err := e.cat.LoadTable(e.ctx, ident)
		if err != nil {
			return nil, fmt.Errorf("load handle %d: %w", i, err)
		}
		handles[i] = h
	}
	rows := [2][]map[string]any{o.newRows(1 + o.rng.Intn(5)), o.newRows(1 + o.rng.Intn(5))}
	gated := o.rng.Intn(2) == 0
	if e.glue.force != "" {
		gated = e.glue.force == "gated"
	}
	o.ops = append(o.ops, fmt.Sprintf("glue concurrent append %d + %d rows from snapshot %d, gated=%v",
		len(rows[0]), len(rows[1]), handles[0].CurrentSnapshot().SnapshotID, gated))
	e.glue.tally[fmt.Sprintf("concurrent gated=%v", gated)]++

	var errs [2]error
	if gated {
		e.glue.barrier.Store(&barrier{done: make(chan struct{})})
		var wg sync.WaitGroup
		for i := range handles {
			wg.Go(func() { _, errs[i] = goAppend(e.ctx, handles[i], rows[i]) })
		}
		wg.Wait()
		e.glue.barrier.Store(nil)
	} else {
		for i := range handles {
			_, errs[i] = goAppend(e.ctx, handles[i], rows[i])
		}
	}

	loser := slices.IndexFunc(errs[:], func(err error) bool { return err != nil })
	switch {
	case loser < 0:
		fresh, err := e.cat.LoadTable(e.ctx, ident)
		if err != nil {
			return nil, fmt.Errorf("both writers committed; reload: %w", err)
		}
		got, err := goScan(e.ctx, fresh)
		if err != nil {
			return nil, fmt.Errorf("both writers committed; scan: %w", err)
		}
		if d := o.diff(got); d != "" {
			return nil, fmt.Errorf("both writers committed from the same snapshot: lost update:\n%s", d)
		}

		return fresh, nil
	case errs[1-loser] != nil:
		return nil, fmt.Errorf("both writers failed: %v; %v", errs[0], errs[1])
	case !errors.Is(errs[loser], table.ErrCommitFailed):
		if gated || e.glue.strict || !strings.Contains(errs[loser].Error(), "requirement failed") {
			return nil, fmt.Errorf("losing writer got a non-retryable error: %w", errs[loser])
		}
		e.glue.tally["staggered loser not ErrCommitFailed"]++
		e.t.Logf("KNOWN FINDING: staggered losing writer got %q, not table.ErrCommitFailed (ORACLE_GLUE_STRICT=1 fails on it)", errs[loser])
	}
	fresh, err := e.cat.LoadTable(e.ctx, ident)
	if err != nil {
		return nil, fmt.Errorf("reload for retry: %w", err)
	}
	tbl, err := goAppend(e.ctx, fresh, rows[loser])
	if err != nil {
		return nil, fmt.Errorf("retry after reload: %w", err)
	}

	return tbl, nil
}
