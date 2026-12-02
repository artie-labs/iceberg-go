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
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
)

const (
	multiDeleteFileBenchmarkFiles   = 8
	multiDeleteFileBenchmarkLatency = time.Millisecond
)

type slowOpenIO struct {
	iceio.IO
	latency time.Duration
}

func (fs *slowOpenIO) Open(ctx context.Context, name string) (iceio.File, error) {
	time.Sleep(fs.latency)

	return fs.IO.Open(ctx, name)
}

func BenchmarkLazyPositionDeleteLoadingManyDeleteFiles(b *testing.B) {
	mem := iceio.NewMemFS()
	dataPath := "mem://benchmark/data/data-0.parquet"
	deleteFiles := make([]iceberg.DataFile, multiDeleteFileBenchmarkFiles)
	for i := range deleteFiles {
		path := fmt.Sprintf("mem://benchmark/deletes/pos-%02d.parquet", i)
		benchmarkWritePosDeleteParquet(b, mem, path,
			fmt.Sprintf(`[{"file_path":%q,"pos":%d}]`, dataPath, i))
		builder, err := iceberg.NewDataFileBuilder(
			*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
			path, iceberg.ParquetFile, nil, nil, nil, 1, 128)
		if err != nil {
			b.Fatal(err)
		}
		deleteFiles[i] = builder.Build()
	}
	builder, err := iceberg.NewDataFileBuilder(
		*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
		dataPath, iceberg.ParquetFile, nil, nil, nil, 1, 128)
	if err != nil {
		b.Fatal(err)
	}
	tasks := []FileScanTask{{File: builder.Build(), DeleteFiles: deleteFiles}}
	fs := &slowOpenIO{IO: mem, latency: multiDeleteFileBenchmarkLatency}

	b.ReportAllocs()
	for b.Loop() {
		loader := newLazyPositionDeleteLoader(fs, tasks)
		bitmap, err := loader.load(b.Context(), 0, dataPath)
		if err != nil {
			b.Fatal(err)
		}
		if bitmap.Cardinality() != multiDeleteFileBenchmarkFiles {
			b.Fatalf("got %d deleted positions, want %d",
				bitmap.Cardinality(), multiDeleteFileBenchmarkFiles)
		}
		loader.release()
	}
}

func BenchmarkLazyEqualityDeleteLoadingManyDeleteFiles(b *testing.B) {
	mem := iceio.NewMemFS()
	tableSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	deleteFiles := make([]iceberg.DataFile, multiDeleteFileBenchmarkFiles)
	for i := range deleteFiles {
		path := fmt.Sprintf("mem://benchmark/deletes/eq-%02d.parquet", i)
		writeEqualityDeleteParquetToMemFS(b, mem, path, fmt.Sprintf(`[{"id": %d}]`, i))
		deleteFiles[i] = newEqualityDeleteSetAssemblyTestFile(b, path, []int{1})
	}
	task := FileScanTask{EqualityDeleteFiles: deleteFiles}
	fs := &slowOpenIO{IO: mem, latency: multiDeleteFileBenchmarkLatency}

	b.ReportAllocs()
	for b.Loop() {
		loader, err := newLazyEqualityDeleteLoader(fs, tableSchema, nil, nil, []FileScanTask{task})
		if err != nil {
			b.Fatal(err)
		}
		sets, err := loader.load(b.Context(), task)
		if err != nil {
			b.Fatal(err)
		}
		if len(sets) != 1 || len(sets[0].fileSets) != multiDeleteFileBenchmarkFiles {
			b.Fatalf("got %d delete sets, want one with %d files",
				len(sets), multiDeleteFileBenchmarkFiles)
		}
	}
}
