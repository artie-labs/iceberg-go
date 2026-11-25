<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one
  ~ or more contributor license agreements.  See the NOTICE file
  ~ distributed with this work for additional information
  ~ regarding copyright ownership.  The ASF licenses this file
  ~ to you under the Apache License, Version 2.0 (the
  ~ "License"); you may not use this file except in compliance
  ~ with the License.  You may obtain a copy of the License at
  ~
  ~   http://www.apache.org/licenses/LICENSE-2.0
  ~
  ~ Unless required by applicable law or agreed to in writing,
  ~ software distributed under the License is distributed on an
  ~ "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  ~ KIND, either express or implied.  See the License for the
  ~ specific language governing permissions and limitations
  ~ under the License.
-->

# Getting Started

Create an Iceberg table in a local SQLite catalog, append three rows with Arrow,
and read the rows back. The program uses a fresh temporary catalog and warehouse
on each run and removes them when it exits.

## Install

This walkthrough uses Iceberg Go v0.7.0 and requires Go 1.25.9 or later.
Create a new directory and run:

```sh
go mod init iceberg-go-tutorial
<<<<<<< HEAD
go get github.com/artie-labs/iceberg-go@latest
go get github.com/apache/arrow-go/v18@latest
go get github.com/uptrace/bun/driver/sqliteshim@latest
```

`iceberg-go` itself only registers the local file system. For S3, GCS, or Azure Blob you would also blank-import the matching backend package, such as `github.com/artie-labs/iceberg-go/io/gocloud/s3`. We are staying on local disk for this tutorial.
=======
go get github.com/apache/iceberg-go@v0.7.0 \
  github.com/apache/arrow-go/v18@v18.8.0 \
  github.com/uptrace/bun/driver/sqliteshim@v1.2.18
```

## Create, write, and read a table
>>>>>>> adcaa2cc (docs: make Getting Started runnable on a released version (apache/iceberg-go#2682))

Save the following as `main.go`. The SQL catalog stores table registrations in
SQLite. The Iceberg metadata and Parquet data files go in the local warehouse.

```go
package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"

<<<<<<< HEAD
    "github.com/artie-labs/iceberg-go"
    sqlcat "github.com/artie-labs/iceberg-go/catalog/sql"
    "github.com/uptrace/bun/driver/sqliteshim"
=======
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	_ "github.com/apache/iceberg-go/catalog/sql"
	"github.com/uptrace/bun/driver/sqliteshim"
>>>>>>> adcaa2cc (docs: make Getting Started runnable on a released version (apache/iceberg-go#2682))
)

func run(ctx context.Context) error {
	dir, err := os.MkdirTemp("", "iceberg-tutorial-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)

	cat, err := catalog.Load(ctx, "tutorial", iceberg.Properties{
		"type":        "sql",
		"uri":         "file:" + filepath.Join(dir, "catalog.db"),
		"sql.driver":  sqliteshim.ShimName,
		"sql.dialect": "sqlite",
		"warehouse":   "file://" + filepath.Join(dir, "warehouse"),
	})
	if err != nil {
		return err
	}
	if closer, ok := cat.(io.Closer); ok {
		defer closer.Close()
	}

	if err := cat.CreateNamespace(ctx, catalog.ToIdentifier("taxi"), nil); err != nil {
		return err
	}
	trips := catalog.ToIdentifier("taxi", "trips")
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "trip_id", Type: iceberg.PrimitiveTypes.Int64, Required: true})
	tbl, err := cat.CreateTable(ctx, trips, schema)
	if err != nil {
		return err
	}

	arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "trip_id", Type: arrow.PrimitiveTypes.Int64}}, nil)
	records := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer records.Release()
	records.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)
	batch := records.NewRecord()
	defer batch.Release()
	input := array.NewTableFromRecords(arrowSchema, []arrow.Record{batch})
	defer input.Release()
	tbl, err = tbl.AppendTable(ctx, input, 1024, nil)
	if err != nil {
		return err
	}

	output, err := tbl.Scan().ToArrowTable(ctx)
	if err != nil {
		return err
	}
	defer output.Release()
	if tbl.CurrentSnapshot() == nil || output.NumRows() != 3 {
		return fmt.Errorf("expected a committed snapshot and 3 rows, got %d rows", output.NumRows())
	}
	fmt.Printf("Read %d rows from taxi.trips and verified a committed snapshot.\n", output.NumRows())
	return nil
}

func main() {
	if err := run(context.Background()); err != nil {
		log.Fatal(err)
	}
}
```

Run the program:

<<<<<<< HEAD
## 3. Create a namespace and a table

Iceberg organizes tables under namespaces (the analog of databases). We will create one and put a table inside it.

```go
import (
    "github.com/artie-labs/iceberg-go/catalog"
    "github.com/artie-labs/iceberg-go/table"
)

func createTrips(ctx context.Context, cat *sqlcat.Catalog) (*table.Table, error) {
    ns := table.Identifier{"taxi"}
    if err := cat.CreateNamespace(ctx, ns, nil); err != nil {
        return nil, err
    }

    schema := iceberg.NewSchema(1,
        iceberg.NestedField{ID: 1, Name: "trip_id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
        iceberg.NestedField{ID: 2, Name: "fare", Type: iceberg.PrimitiveTypes.Float64, Required: false},
        iceberg.NestedField{ID: 3, Name: "borough", Type: iceberg.PrimitiveTypes.String, Required: false},
    )

    ident := catalog.ToIdentifier("taxi", "trips")
    return cat.CreateTable(ctx, ident, schema)
}
=======
```sh
go mod tidy
go run .
>>>>>>> adcaa2cc (docs: make Getting Started runnable on a released version (apache/iceberg-go#2682))
```

```text
Read 3 rows from taxi.trips and verified a committed snapshot.
```

<<<<<<< HEAD
`AppendTable` returns a refreshed `*table.Table` reflecting the new snapshot.

## 5. Read the data back

```go
func readAll(ctx context.Context, tbl *table.Table) error {
    arrowTbl, err := tbl.Scan().ToArrowTable(ctx)
    if err != nil {
        return err
    }
    defer arrowTbl.Release()

    log.Printf("read %d rows in %d columns", arrowTbl.NumRows(), arrowTbl.NumCols())
    return nil
}
```

For larger tables, use streaming so only one batch is in memory at a time:

```go
arrowSchema, batches, err := tbl.Scan().ToArrowRecords(ctx)
if err != nil {
    return err
}
log.Printf("scan schema: %s", arrowSchema)

for batch, err := range batches {
    if err != nil {
        return err
    }
    log.Printf("batch with %d rows", batch.NumRows())
    batch.Release()
}
```

## 6. Filter and project

Use the [predicate DSL](./row-filter-syntax.md) to push filters down into the scan, and `WithSelectedFields` to project columns:

```go
filter := iceberg.GreaterThan(iceberg.Reference("fare"), float64(10.0))

arrowTbl, err := tbl.Scan(
    table.WithSelectedFields("trip_id", "fare"),
    table.WithRowFilter(filter),
).ToArrowTable(ctx)
```

## 7. Evolve the schema

Most schema changes go through a transaction. Add a `tip` column:

```go
import "github.com/artie-labs/iceberg-go/table"

func addTipColumn(ctx context.Context, tbl *table.Table) (*table.Table, error) {
    txn := tbl.NewTransaction()

    err := table.NewUpdateSchema(txn, true /* caseSensitive */, false /* allowIncompatible */).
        AddColumn([]string{"tip"}, iceberg.PrimitiveTypes.Float64, "Tip in dollars", false, nil).
        Commit()
    if err != nil {
        return nil, err
    }

    return txn.Commit(ctx)
}
```

The returned table has the new schema and a fresh metadata file.

## 8. Branch the table

A branch is a named ref that points at a snapshot. Creating one requires a metadata commit that adds the ref - `NewTransactionOnBranch` only writes to a branch that already exists. Two steps:

```go
import "github.com/artie-labs/iceberg-go/table"

// Step 1: create the branch via Catalog.CommitTable.
func createExperimentBranch(ctx context.Context, cat *sqlcat.Catalog, tbl *table.Table) (*table.Table, error) {
    snap := tbl.CurrentSnapshot()
    update := table.NewSetSnapshotRefUpdate(
        "experiment", snap.SnapshotID, table.BranchRef,
        0 /* maxRefAgeMs */, 0 /* maxSnapshotAgeMs */, 0 /* minSnapshotsToKeep */,
    )
    reqs := []table.Requirement{
        table.AssertTableUUID(tbl.Metadata().TableUUID()),
        table.AssertRefSnapshotID("experiment", nil), // branch must not yet exist
    }
    if _, _, err := cat.CommitTable(ctx, tbl.Identifier(), reqs, []table.Update{update}); err != nil {
        return nil, err
    }
    // Reload so subsequent transactions see the new ref.
    return cat.LoadTable(ctx, tbl.Identifier())
}

// Step 2: open a transaction on the branch and write.
func writeOnBranch(ctx context.Context, tbl *table.Table, arrowTbl arrow.Table) (*table.Table, error) {
    txn, err := tbl.NewTransactionOnBranch("experiment")
    if err != nil {
        return nil, err
    }
    if err := txn.AppendTable(ctx, arrowTbl, 1024, nil); err != nil {
        return nil, err
    }
    return txn.Commit(ctx)
}
```

Reads can target the branch with `tbl.Scan().UseRef("experiment")`.
=======
The append returns a new table handle with the committed snapshot. The scan
uses that handle to read the rows back.
>>>>>>> adcaa2cc (docs: make Getting Started runnable on a released version (apache/iceberg-go#2682))

## Where to go next

- [Filter and project columns](./api.md#projection-and-filters) or
  [stream Arrow record batches](./api.md#streaming-record-batches).
- [Evolve a schema](./api.md#schema-evolution) or
  [work with branches and tags](./api.md#branches-and-tags).
- [Configure another catalog](./configuration.md#catalog-options) or
  [inspect a table from the CLI](./cli.md#inspecting-tables).
- For an S3, GCS, or Azure warehouse, see
  [file-system credentials](./configuration.md#file-system-credentials) for
  backend imports and credentials.
- See [Releases](./releases.md#using-a-release) for other library versions and
  [API](./api.md) for examples that follow the development branch.
