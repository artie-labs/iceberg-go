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
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/artie-labs/iceberg-go/table/dv"
)

func BenchmarkPositionDeletesToDV(b *testing.B) {
	const (
		numFiles     = 32
		posPerFile   = 32 * 1024
		rowsPerBatch = 8192
	)

	paths := make([]string, numFiles)
	for i := range paths {
		paths[i] = fmt.Sprintf("s3://bucket/warehouse/db/tbl/data/part-%05d-0f3c2a1e-6b1d-4c55-9a43-1f2e3d4c5b6a.parquet", i)
	}

	pathBldr := array.NewStringBuilder(memory.DefaultAllocator)
	posBldr := array.NewInt64Builder(memory.DefaultAllocator)
	var batches []arrow.RecordBatch
	for _, p := range paths {
		for j := range posPerFile {
			pathBldr.Append(p)
			posBldr.Append(int64(2 * j))
			if pathBldr.Len() == rowsPerBatch {
				batches = append(batches, array.NewRecordBatch(PositionalDeleteArrowSchema,
					[]arrow.Array{pathBldr.NewArray(), posBldr.NewArray()}, rowsPerBatch))
			}
		}
	}

	seeds := make(map[string]*dv.RoaringPositionBitmap, numFiles)
	for _, p := range paths {
		seed := dv.NewRoaringPositionBitmap()
		for j := range posPerFile / 2 {
			seed.Set(uint64(2 * j))
		}
		seeds[p] = seed
	}

	mb := newPositionDeleteUnpartitionedMetadata(b, 3)
	contexts := unpartitionedContexts(paths...)

	for _, tc := range []struct {
		name  string
		seeds map[string]*dv.RoaringPositionBitmap
	}{
		{name: "no_seed", seeds: nil},
		{name: "half_seeded", seeds: seeds},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				itr := func(yield func(arrow.RecordBatch, error) bool) {
					for _, batch := range batches {
						if !yield(batch, nil) {
							return
						}
					}
				}
				for _, err := range positionDeleteRecordsToDataFiles(b.Context(), "mem://bench", mb, contexts,
					recordWritingArgs{sc: PositionalDeleteArrowSchema, itr: itr, fs: iceio.NewMemFS(), existingDVs: tc.seeds}) {
					if err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}
