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
	"math/rand"
	"testing"
)

func TestKeepMaskForRange(t *testing.T) {
	const boundary uint64 = 1 << 32

	for _, tc := range []struct {
		name      string
		start     uint64
		length    uint64
		positions []uint64
	}{
		{name: "empty range", start: 100, positions: []uint64{100}},
		{name: "clean range", start: 100, length: 9, positions: []uint64{99, 109}},
		{name: "unaligned offset", start: 5, length: 9, positions: []uint64{5, 7, 11, 13}},
		{name: "one byte", start: 10, length: 8, positions: []uint64{10, 17}},
		{name: "across buckets", start: boundary - 3, length: 9, positions: []uint64{boundary - 1, boundary, boundary + 3}},
		{name: "high bucket", start: (1 << 63) + 11, length: 11, positions: []uint64{(1 << 63) + 12, (1 << 63) + 20}},
		{name: "dense", start: 101, length: 25},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bitmap := NewRoaringPositionBitmap()
			for _, pos := range tc.positions {
				bitmap.Set(pos)
			}
			if tc.name == "dense" {
				bitmap.SetRange(100, 128)
				bitmap.RunLengthEncode()
			}

			assertKeepMaskForRange(t, bitmap, tc.start, tc.length)
		})
	}
}

func TestKeepMaskForRangeDense(t *testing.T) {
	const boundary uint64 = 1 << 32

	for _, tc := range []struct {
		name   string
		start  uint64
		length uint64
		setup  func(*RoaringPositionBitmap)
	}{
		{
			name: "mid bitmap", start: 100_003, length: 70_000,
			setup: func(b *RoaringPositionBitmap) { setEvery(b, 0, 300_000, 2) },
		},
		{
			name: "mixed containers", start: 1_000, length: 200_000,
			setup: func(b *RoaringPositionBitmap) {
				setEvery(b, 0, 65_536, 3)
				setEvery(b, 65_536, 131_072, 50)
				b.SetRange(131_072, 180_000)
				b.RunLengthEncode()
			},
		},
		{
			name: "across buckets", start: boundary - 40_001, length: 80_000,
			setup: func(b *RoaringPositionBitmap) { setEvery(b, boundary-100_000, boundary+100_000, 2) },
		},
		{
			name: "run", start: 70_001, length: 100_000,
			setup: func(b *RoaringPositionBitmap) {
				b.SetRange(0, 1_000_000)
				b.RunLengthEncode()
			},
		},
		{
			name: "range cardinality 511", start: 1_001, length: 1_022,
			setup: func(b *RoaringPositionBitmap) { setEvery(b, 0, 65_536, 2) },
		},
		{
			name: "range cardinality 512", start: 1_001, length: 1_024,
			setup: func(b *RoaringPositionBitmap) { setEvery(b, 0, 65_536, 2) },
		},
		{
			name: "range cardinality 513", start: 1_001, length: 1_026,
			setup: func(b *RoaringPositionBitmap) { setEvery(b, 0, 65_536, 2) },
		},
		{
			name: "chunk cardinality 4096", start: 100, length: 8_192,
			setup: func(b *RoaringPositionBitmap) { setEvery(b, 0, 4_096, 1) },
		},
		{
			name: "chunk cardinality 4097", start: 100, length: 8_192,
			setup: func(b *RoaringPositionBitmap) { setEvery(b, 0, 4_097, 1) },
		},
		{
			name: "array cluster", start: 70_000, length: 6_000,
			setup: func(b *RoaringPositionBitmap) { setEvery(b, 70_000, 76_000, 2) },
		},
		{
			name: "array and bitmap chunks", start: 60_001, length: 140_000,
			setup: func(b *RoaringPositionBitmap) {
				setEvery(b, 60_000, 66_000, 2)
				setEvery(b, 65_536, 131_072, 3)
				setEvery(b, 131_072, 137_072, 2)
			},
		},
		{
			name: "clean range between dense runs", start: 100_000, length: 100_000,
			setup: func(b *RoaringPositionBitmap) {
				setEvery(b, 0, 100_000, 2)
				setEvery(b, 200_000, 300_000, 2)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bitmap := NewRoaringPositionBitmap()
			tc.setup(bitmap)
			assertKeepMaskForRange(t, bitmap, tc.start, tc.length)
		})
	}
}

func TestKeepMaskForRangeRandomized(t *testing.T) {
	random := rand.New(rand.NewSource(27))
	for _, base := range []uint64{0, 31, (1 << 32) - 50, 1 << 32, (3 << 32) + 50} {
		for _, length := range []uint64{0, 1, 7, 8, 9, 63, 64, 127} {
			bitmap := NewRoaringPositionBitmap()
			for range 80 {
				bitmap.Set(base + uint64(random.Intn(150)))
			}
			assertKeepMaskForRange(t, bitmap, base, length)
		}
	}
}

func setEvery(bitmap *RoaringPositionBitmap, from, to, every uint64) {
	for pos := from; pos < to; pos += every {
		bitmap.Set(pos)
	}
}

func assertKeepMaskForRange(t *testing.T, bitmap *RoaringPositionBitmap, start, length uint64) {
	t.Helper()
	got := bitmap.KeepMaskForRange(start, start+length)
	hasDelete := false
	for i := range length {
		if bitmap.Contains(start + i) {
			hasDelete = true

			break
		}
	}
	if !hasDelete {
		if got != nil {
			t.Fatalf("clean range [%d, %d): expected nil mask, got %v", start, start+length, got)
		}

		return
	}
	if want := int((length + 7) / 8); len(got) != want {
		t.Fatalf("mask length = %d, want %d", len(got), want)
	}
	for i := range length {
		keep := got[i>>3]&(1<<(i&7)) != 0
		if want := !bitmap.Contains(start + i); keep != want {
			t.Errorf("position %d: keep = %t, want %t", start+i, keep, want)
		}
	}
	for i := length; i < uint64(len(got)*8); i++ {
		if got[i>>3]&(1<<(i&7)) != 0 {
			t.Errorf("padding bit %d not cleared", i)
		}
	}
}

func TestForEachUnsetInRangeMatchesKeepMask(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	for _, tc := range []struct {
		name       string
		start, end uint64
		keepEvery  int
		bucketBase uint64
	}{
		{"bitmap container", 0, 65536, 4096, 0},
		{"unaligned", 1234, 70001, 64, 0},
		{"half", 7, 130000, 2, 0},
		{"run container", 0, 65536, 1 << 30, 0},
		{"cross bucket", 1<<32 - 5000, 1<<32 + 5000, 16, 1<<32 - 5000},
		{"bucket end", 1<<32 - 3000, 1 << 32, 8, 1<<32 - 3000},
		{"missing bucket", 2 << 32, 2<<32 + 100, 2, 1 << 32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bm := NewRoaringPositionBitmap()
			for pos := tc.bucketBase; pos < tc.end+100 && pos < tc.bucketBase+200000; pos++ {
				if r.Intn(tc.keepEvery) != 0 {
					bm.Set(pos)
				}
			}
			if tc.keepEvery > 1<<20 {
				bm.RunLengthEncode()
			}
			mask := bm.KeepMaskForRange(tc.start, tc.end)
			var want []uint64
			for off := range tc.end - tc.start {
				if mask == nil || mask[off>>3]&(1<<(off&7)) != 0 {
					want = append(want, off)
				}
			}
			var got []uint64
			bm.ForEachUnsetInRange(tc.start, tc.end, func(off uint64) { got = append(got, off) })
			if len(got) != len(want) {
				t.Fatalf("got %d unset, want %d", len(got), len(want))
			}
			for i := range got {
				if got[i] != want[i] {
					t.Fatalf("offset %d: got %d, want %d", i, got[i], want[i])
				}
			}
			if card := bm.CardinalityInRange(tc.start, tc.end); card != tc.end-tc.start-uint64(len(want)) {
				t.Fatalf("cardinality %d, want %d", card, tc.end-tc.start-uint64(len(want)))
			}
		})
	}
}
