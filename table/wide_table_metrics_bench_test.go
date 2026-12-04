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
	"fmt"
	"io"
	"path/filepath"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/catalog"
	"github.com/artie-labs/iceberg-go/table"
)

// BenchmarkWideTableWriteMetrics appends to a 150-column table. "inferred"
// collects metrics for the first 100 columns only; "explicit_truncate16"
// collects them for all columns.
func BenchmarkWideTableWriteMetrics(b *testing.B) {
	const columns, rows = 150, 50_000

	fields := make([]iceberg.NestedField, columns)
	for i := range fields {
		typ := iceberg.Type(iceberg.PrimitiveTypes.String)
		if i%2 == 1 {
			typ = iceberg.PrimitiveTypes.Int64
		}
		fields[i] = iceberg.NestedField{ID: i + 1, Name: fmt.Sprintf("col_%d", i), Type: typ, Required: true}
	}
	sc := iceberg.NewSchema(0, fields...)
	arrSchema, err := table.SchemaToArrowSchema(sc, nil, false, false)
	if err != nil {
		b.Fatal(err)
	}

	bldr := array.NewRecordBuilder(memory.DefaultAllocator, arrSchema)
	for c := range columns {
		for r := range rows {
			switch fb := bldr.Field(c).(type) {
			case *array.StringBuilder:
				fb.Append(fmt.Sprintf("value-%d-%d", c, r))
			case *array.Int64Builder:
				fb.Append(int64(c*rows + r))
			}
		}
	}
	batch := bldr.NewRecordBatch()
	bldr.Release()
	defer batch.Release()

	for _, bc := range []struct {
		name  string
		props iceberg.Properties
	}{
		{name: "inferred", props: iceberg.Properties{}},
		{name: "explicit_truncate16", props: iceberg.Properties{table.DefaultWriteMetricsModeKey: "truncate(16)"}},
	} {
		b.Run(bc.name, func(b *testing.B) {
			ctx := b.Context()
			cat, err := catalog.Load(ctx, "benchmark", iceberg.Properties{
				"type":        "sql",
				"uri":         ":memory:",
				"sql.dialect": "sqlite",
				"sql.driver":  "sqlite",
				"warehouse":   "file://" + filepath.ToSlash(b.TempDir()),
			})
			if err != nil {
				b.Fatal(err)
			}
			if c, ok := cat.(io.Closer); ok {
				b.Cleanup(func() { _ = c.Close() })
			}
			if err := cat.CreateNamespace(ctx, table.Identifier{"benchmark"}, iceberg.Properties{}); err != nil {
				b.Fatal(err)
			}
			tbl, err := cat.CreateTable(ctx, table.Identifier{"benchmark", "wide"}, sc, catalog.WithProperties(bc.props))
			if err != nil {
				b.Fatal(err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				reader, err := array.NewRecordReader(arrSchema, []arrow.RecordBatch{batch})
				if err != nil {
					b.Fatal(err)
				}
				tbl, err = tbl.Append(ctx, reader, iceberg.Properties{})
				reader.Release()
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
