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

import "testing"

var keepMaskBenchmarkSink []byte

func BenchmarkKeepMaskBatchRange(b *testing.B) {
	const (
		fileRows  int64  = 10_000_000
		start     uint64 = 4_000_000
		batchSize uint64 = 65_536
	)
	bitmap := NewRoaringPositionBitmap()
	for i := range uint64(16) {
		bitmap.Set(start + 1 + i*2_048)
	}
	bitmap.Set(uint64(fileRows - 1))

	b.Run("full_file", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			keepMaskBenchmarkSink = bitmap.KeepMaskBytes(fileRows)
		}
	})
	b.Run("affected_batch", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			keepMaskBenchmarkSink = bitmap.KeepMaskForRange(start, start+batchSize)
		}
	})
	b.Run("clean_batch", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			keepMaskBenchmarkSink = bitmap.KeepMaskForRange(0, batchSize)
		}
	})
}

func BenchmarkKeepMaskForRange(b *testing.B) {
	const (
		fileRows  uint64 = 10_000_000
		start     uint64 = 4_000_007
		batchSize uint64 = 131_072
	)
	setEvery := func(bitmap *RoaringPositionBitmap, from, to, every uint64) {
		for pos := from; pos < to; pos += every {
			bitmap.Set(pos)
		}
	}
	uniform := func(every uint64) func(*RoaringPositionBitmap) {
		return func(bitmap *RoaringPositionBitmap) { setEvery(bitmap, 0, fileRows, every) }
	}
	// Up to 4096 deletes in one 64Ki chunk stay in an array container.
	cluster := func(bitmap *RoaringPositionBitmap) { setEvery(bitmap, start, start+6_000, 2) }
	for _, tc := range []struct {
		name   string
		start  uint64
		length uint64
		setup  func(*RoaringPositionBitmap)
	}{
		{name: "sparse", start: start, length: batchSize, setup: uniform(4_096)},
		{name: "1pct", start: start, length: batchSize, setup: uniform(100)},
		{name: "6pct", start: start, length: batchSize, setup: uniform(16)},
		{name: "10pct", start: start, length: batchSize, setup: uniform(10)},
		{name: "10pct_mid_chunk", start: start + 32_768, length: batchSize, setup: uniform(10)},
		{name: "50pct", start: start, length: batchSize, setup: uniform(2)},
		{
			name: "runs_100_on_100_off", start: start, length: batchSize,
			setup: func(bitmap *RoaringPositionBitmap) {
				for pos := uint64(0); pos < fileRows; pos += 200 {
					bitmap.SetRange(pos, pos+100)
				}
				bitmap.RunLengthEncode()
			},
		},
		{name: "array_cluster", start: start, length: 6_000, setup: cluster},
		{name: "array_cluster_4096", start: start, length: 4_096, setup: cluster},
		{name: "array_cluster_1024", start: start, length: 1_024, setup: cluster},
		{
			name: "array_consecutive_8192", start: start, length: 8_192,
			setup: func(bitmap *RoaringPositionBitmap) { setEvery(bitmap, start, start+4_000, 1) },
		},
		{
			name: "array_clusters_3_chunks", start: start, length: batchSize,
			setup: func(bitmap *RoaringPositionBitmap) {
				setEvery(bitmap, start, start+4_000, 1)
				setEvery(bitmap, 62<<16, 62<<16+4_000, 1)
				setEvery(bitmap, 63<<16, 63<<16+2_000, 1)
			},
		},
		{
			// 16384 containers ahead of the range.
			name: "array_clusters_3_chunks_deep", start: 1<<30 + 2_311, length: batchSize,
			setup: func(bitmap *RoaringPositionBitmap) {
				for pos := uint64(0); pos < 1<<30; pos += 1 << 16 {
					bitmap.Set(pos)
				}
				setEvery(bitmap, 1<<30+2_311, 1<<30+6_311, 1)
				setEvery(bitmap, 1<<30+1<<16, 1<<30+1<<16+4_000, 1)
				setEvery(bitmap, 1<<30+2<<16, 1<<30+2<<16+2_000, 1)
			},
		},
	} {
		b.Run(tc.name, func(b *testing.B) {
			bitmap := NewRoaringPositionBitmap()
			tc.setup(bitmap)
			b.ReportAllocs()
			for b.Loop() {
				keepMaskBenchmarkSink = bitmap.KeepMaskForRange(tc.start, tc.start+tc.length)
			}
		})
	}
}
