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

package dv

import (
	"context"
	"fmt"
	"testing"

	iceio "github.com/artie-labs/iceberg-go/io"
)

type discardWriteFS struct{ iceio.WriteFileIO }

func (discardWriteFS) WriteFile(context.Context, string, []byte) error { return nil }

func BenchmarkDVWriterFlush(b *testing.B) {
	for _, tt := range []struct {
		shape            string
		files, positions int
	}{
		{"sparse", 1, 100_000},
		{"sparse", 16, 100_000},
		{"sparse", 64, 100_000},
		{"sparse", 64, 10},
		{"sparse", 1024, 10},
		{"contiguous", 64, 100_000},
		{"contiguous", 1024, 100_000},
	} {
		b.Run(fmt.Sprintf("%s/files=%d/positions=%d", tt.shape, tt.files, tt.positions), func(b *testing.B) {
			bitmaps := make([]*RoaringPositionBitmap, tt.files)
			for i := range bitmaps {
				bitmaps[i] = NewRoaringPositionBitmap()
				if tt.shape == "contiguous" {
					bitmaps[i].SetRange(0, uint64(tt.positions))

					continue
				}
				for j := range tt.positions {
					bitmaps[i].Set(uint64(j) * 32)
				}
			}

			b.ReportAllocs()
			for b.Loop() {
				w := NewDVWriter(discardWriteFS{}, unpartitionedResolver())
				for i, bm := range bitmaps {
					path := fmt.Sprintf("s3://bucket/data/file-%d.parquet", i)
					w.entries[path] = &dvEntry{bitmap: bm}
					w.order = append(w.order, path)
				}
				if _, err := w.Flush(b.Context(), "mem://bench/dv.puffin"); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkDVWriterAddSinglePosition(b *testing.B) {
	w := NewDVWriter(nil, nil)
	const dataFilePath = "s3://bucket/data/file.parquet"
	// Seed a fixed-size bitmap so the timed loop does not measure bitmap growth.
	if err := w.Add(dataFilePath, []int64{0}, 0, nil); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		if err := w.Add(dataFilePath, []int64{1}, 0, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDVWriterAddPosition(b *testing.B) {
	w := NewDVWriter(nil, nil)
	const dataFilePath = "s3://bucket/data/file.parquet"
	// Seed a fixed-size bitmap so the timed loop does not measure bitmap growth.
	if err := w.AddPosition(dataFilePath, 0, 0, nil); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		if err := w.AddPosition(dataFilePath, 1, 0, nil); err != nil {
			b.Fatal(err)
		}
	}
}
