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
	const rowsPerBatch = 8192
	mb := newPositionDeleteUnpartitionedMetadata(b, 3)

	for _, tc := range []struct {
		name       string
		numFiles   int
		posPerFile int
		seeded     bool
		alternate  bool
	}{
		{name: "no_seed", numFiles: 32, posPerFile: 32 * 1024},
		{name: "half_seeded", numFiles: 32, posPerFile: 32 * 1024, seeded: true},
		{name: "alternating", numFiles: 4, posPerFile: 256 * 1024, alternate: true},
		{name: "alternating_seeded", numFiles: 4, posPerFile: 256 * 1024, seeded: true, alternate: true},
	} {
		paths := make([]string, tc.numFiles)
		for i := range paths {
			paths[i] = fmt.Sprintf("s3://bucket/warehouse/db/tbl/data/part-%05d-0f3c2a1e-6b1d-4c55-9a43-1f2e3d4c5b6a.parquet", i)
		}

		pathBldr := array.NewStringBuilder(memory.DefaultAllocator)
		posBldr := array.NewInt64Builder(memory.DefaultAllocator)
		var batches []arrow.RecordBatch
		flush := func() {
			if n := pathBldr.Len(); n > 0 {
				batches = append(batches, array.NewRecordBatch(PositionalDeleteArrowSchema,
					[]arrow.Array{pathBldr.NewArray(), posBldr.NewArray()}, int64(n)))
			}
		}
		add := func(p string, j int) {
			pathBldr.Append(p)
			posBldr.Append(int64(2 * j))
			if pathBldr.Len() == rowsPerBatch {
				flush()
			}
		}
		if tc.alternate {
			for j := range tc.posPerFile {
				for _, p := range paths {
					add(p, j)
				}
			}
		} else {
			for _, p := range paths {
				for j := range tc.posPerFile {
					add(p, j)
				}
			}
		}
		flush()

		var seeds map[string]*dv.RoaringPositionBitmap
		if tc.seeded {
			seeds = make(map[string]*dv.RoaringPositionBitmap, tc.numFiles)
			for _, p := range paths {
				seed := dv.NewRoaringPositionBitmap()
				for j := range tc.posPerFile / 2 {
					seed.Set(uint64(2 * j))
				}
				seeds[p] = seed
			}
		}
		contexts := unpartitionedContexts(paths...)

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
					recordWritingArgs{sc: PositionalDeleteArrowSchema, itr: itr, fs: iceio.NewMemFS(), existingDVs: seeds}) {
					if err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}
