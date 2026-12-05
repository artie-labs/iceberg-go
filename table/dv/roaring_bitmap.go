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
	"encoding/binary"
	"fmt"
	"io"
	"iter"
	"maps"
	"slices"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go/puffin"
)

// maxBitmapCount is the maximum number of 32-bit bitmap keys allowed during
// deserialization. This prevents CPU/memory exhaustion from absurd counts
// in malformed input. Derived from puffin.DefaultMaxBlobSize / 8 (minimum
// per-bitmap overhead: 4-byte key + at least 4 bytes of roaring data).
var maxBitmapCount = uint64(puffin.DefaultMaxBlobSize / 8)

// RoaringPositionBitmap supports 64-bit positions using a sparse map of
// 32-bit Roaring bitmaps. Positions are split into a 32-bit key
// (high bits) and 32-bit value (low bits).
//
// Compatible with the Java Iceberg RoaringPositionBitmap serialization format.
type RoaringPositionBitmap struct {
	bitmaps map[uint32]*roaring.Bitmap
}

// NewRoaringPositionBitmap creates an empty bitmap.
func NewRoaringPositionBitmap() *RoaringPositionBitmap {
	return &RoaringPositionBitmap{
		bitmaps: make(map[uint32]*roaring.Bitmap),
	}
}

// Set marks a position in the bitmap.
func (b *RoaringPositionBitmap) Set(pos uint64) {
	b.bucket(uint32(pos >> 32)).Add(uint32(pos))
}

// SetInt64s marks every position in positions. It is fastest when positions
// are sorted, but any order is accepted. A negative position returns an
// error, and the bitmap may then hold only some of the positions.
func (b *RoaringPositionBitmap) SetInt64s(positions []int64) error {
	var buf [256]uint32
	var bm *roaring.Bitmap
	key, n := int64(-1), 0
	flush := func() {
		if n > 0 {
			bm.AddMany(buf[:n])
			n = 0
		}
	}
	for _, pos := range positions {
		if pos < 0 {
			return fmt.Errorf("negative pos %d", pos)
		}
		if n == len(buf) {
			flush()
		}
		if pos>>32 != key {
			flush()
			key = pos >> 32
			bm = b.bucket(uint32(key))
		}
		buf[n] = uint32(pos)
		n++
	}
	flush()

	return nil
}

// SetRange marks every position in [startInclusive, endExclusive), like Java's
// setRange. An empty or inverted range is a no-op.
func (b *RoaringPositionBitmap) SetRange(startInclusive, endExclusive uint64) {
	if startInclusive >= endExclusive {
		return
	}

	// Bucket off the last included position: a range ending exactly on a
	// bucket boundary must not allocate an empty bitmap for the bucket above.
	lastPos := endExclusive - 1
	startKey, endKey := uint32(startInclusive>>32), uint32(lastPos>>32)

	// roaring's AddRange is [start, end) over 32-bit values but takes uint64
	// bounds so that a whole bucket can be expressed as [0, 1<<32).
	if startKey == endKey {
		b.bucket(startKey).AddRange(uint64(uint32(startInclusive)), uint64(uint32(lastPos))+1)

		return
	}

	b.bucket(startKey).AddRange(uint64(uint32(startInclusive)), 1<<32)
	for key := startKey + 1; key < endKey; key++ {
		b.bucket(key).AddRange(0, 1<<32)
	}
	b.bucket(endKey).AddRange(0, uint64(uint32(lastPos))+1)
}

// RunLengthEncode re-encodes each bucket's containers as runs wherever runs
// are more compact, like Java's runLengthEncode. Membership and cardinality
// are unchanged.
func (b *RoaringPositionBitmap) RunLengthEncode() {
	for _, bm := range b.bitmaps {
		bm.RunOptimize()
	}
}

// bucket returns the 32-bit bitmap holding the low bits for key, allocating it
// on first use.
func (b *RoaringPositionBitmap) bucket(key uint32) *roaring.Bitmap {
	bm, ok := b.bitmaps[key]
	if !ok {
		bm = roaring.New()
		b.bitmaps[key] = bm
	}

	return bm
}

// Or merges every position set in other into b. Buckets present only in
// other are cloned so the two bitmaps stay independent after the merge;
// shared buckets are unioned in place. A nil other is a no-op. Used to fold a
// previously written deletion vector into a new one when a data file that
// already has a DV receives more deletes.
func (b *RoaringPositionBitmap) Or(other *RoaringPositionBitmap) {
	if other == nil {
		return
	}
	for key, obm := range other.bitmaps {
		if bm, ok := b.bitmaps[key]; ok {
			bm.Or(obm)

			continue
		}
		b.bitmaps[key] = obm.Clone()
	}
}

// Contains checks if a position is set.
func (b *RoaringPositionBitmap) Contains(pos uint64) bool {
	key := uint32(pos >> 32)
	low := uint32(pos)
	bm, ok := b.bitmaps[key]
	if !ok {
		return false
	}

	return bm.Contains(low)
}

// Positions returns an iterator over every set position in ascending
// order. The positions yielded are the same 64-bit values passed to Set,
// mirroring Java's RoaringPositionBitmap#forEach.
//
// The bitmap must not be modified while iterating: the key set is
// captured up front while each bucket is consulted lazily, so a
// concurrent or re-entrant Set/Or produces an inconsistent view (as
// with the rest of the type, which is not safe for concurrent use).
func (b *RoaringPositionBitmap) Positions() iter.Seq[uint64] {
	return func(yield func(uint64) bool) {
		for _, key := range slices.Sorted(maps.Keys(b.bitmaps)) {
			high := uint64(key) << 32
			it := b.bitmaps[key].Iterator()
			for it.HasNext() {
				if !yield(high | uint64(it.Next())) {
					return
				}
			}
		}
	}
}

// IsEmpty returns true if no positions are set. Returns true both for the
// no-bucket case and for the (currently impossible-via-public-API) case
// where a bucket exists but its inner roaring bitmap has zero cardinality
// — the latter only matters if a future Remove-style method ever lets a
// bucket drop to empty without being deleted from the map.
func (b *RoaringPositionBitmap) IsEmpty() bool {
	return b.Cardinality() == 0
}

// Cardinality returns the total number of set positions.
func (b *RoaringPositionBitmap) Cardinality() int64 {
	var c int64
	for _, bm := range b.bitmaps {
		c += int64(bm.GetCardinality())
	}

	return c
}

// SizeInBytes estimates the memory held by the bitmap, including a fixed
// overhead for the bitmap and for each 32-bit key.
func (b *RoaringPositionBitmap) SizeInBytes() int64 {
	size := int64(200)
	for _, bm := range b.bitmaps {
		size += 144 + int64(bm.GetSizeInBytes())
	}

	return size
}

// Serialize writes in the Iceberg portable format (little-endian):
//   - bitmap count (8 bytes, LE): number of non-empty bitmaps
//   - for each bitmap in ascending key order: key (4 bytes, LE) + roaring portable data
//
// Only non-empty bitmaps are written, matching Java Iceberg behavior.
func (b *RoaringPositionBitmap) Serialize(w io.Writer) error {
	keys := make([]uint32, 0, len(b.bitmaps))
	for k, bm := range b.bitmaps {
		if bm.GetCardinality() > 0 {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)

	var scratch [8]byte
	binary.LittleEndian.PutUint64(scratch[:], uint64(len(keys)))
	if _, err := w.Write(scratch[:]); err != nil {
		return fmt.Errorf("write bitmap count: %w", err)
	}
	for _, key := range keys {
		binary.LittleEndian.PutUint32(scratch[:4], key)
		if _, err := w.Write(scratch[:4]); err != nil {
			return fmt.Errorf("write key %d: %w", key, err)
		}
		if _, err := b.bitmaps[key].WriteTo(w); err != nil {
			return fmt.Errorf("write bitmap %d: %w", key, err)
		}
	}

	return nil
}

// serializedSize returns the exact size of the portable bitmap encoding after
// RunLengthEncode has been called. Empty buckets are omitted by Serialize and
// therefore do not contribute.
func (b *RoaringPositionBitmap) serializedSize() uint64 {
	size := uint64(8) // bitmap count
	for _, bm := range b.bitmaps {
		if bm.GetCardinality() > 0 {
			size += 4 + bm.GetSerializedSizeInBytes() // bucket key + bitmap
		}
	}

	return size
}

// DeserializeRoaringPositionBitmap reads a bitmap from the Iceberg portable format.
// Format: [count] { [key][bitmap] } .....{[key_n][bitmap_n]}
//
// The returned bitmap shares memory with data, so data must not be modified
// while the bitmap or any bitmap merged from it is in use. Mutating the
// returned bitmap copies the affected containers and leaves data unchanged.
func DeserializeRoaringPositionBitmap(data []byte) (*RoaringPositionBitmap, error) {
	if len(data) < 8 {
		return nil, fmt.Errorf("read bitmap count: %w", io.ErrUnexpectedEOF)
	}
	count := binary.LittleEndian.Uint64(data)
	if count > maxBitmapCount {
		return nil, fmt.Errorf("bitmap count %d exceeds maximum allowed %d", count, maxBitmapCount)
	}

	b := &RoaringPositionBitmap{
		bitmaps: make(map[uint32]*roaring.Bitmap, count),
	}
	off := 8
	var lastKey uint32

	for i := range count {
		if len(data)-off < 4 {
			return nil, fmt.Errorf("read key %d: %w", i, io.ErrUnexpectedEOF)
		}
		key := binary.LittleEndian.Uint32(data[off:])
		off += 4
		if i > 0 && key <= lastKey {
			return nil, fmt.Errorf("keys must be ascending: got %d after %d", key, lastKey)
		}

		bm := roaring.New()
		n, err := bm.FromBuffer(data[off:])
		if err != nil {
			return nil, fmt.Errorf("read bitmap for key %d: %w", key, err)
		}
		off += int(n)
		b.bitmaps[key] = bm
		lastKey = key
	}
	if off != len(data) {
		return nil, fmt.Errorf("trailing data after bitmaps: %d bytes", len(data)-off)
	}

	return b, nil
}

// KeepMaskBytes returns a bit-packed []byte of length ⌈length/8⌉ where bit i
// (LSB-first within a byte) is 1 iff position i is NOT in the bitmap. The
// layout matches Arrow Boolean buffer convention so callers can wrap the
// result via memory.NewBufferBytes / array.NewBoolean without re-packing.
//
// length bounds the range of positions the caller cares about — typically the
// data file's row count. Bits past length-1 in the final byte are cleared.
// Positions in the bitmap that fall outside [0, length) are ignored, so a
// caller can safely pass a length smaller than the bitmap's max position
// (e.g. when the file row count is below a stale upper bound).
//
// Bucket-key arithmetic is exact: each 32-bit bucket covers exactly 2^32
// positions, so per-bucket bit offsets are 8-byte-aligned and the writer can
// pack inverted dense words straight in. bitutil.BitmapWordWriter handles
// host-endianness internally (PutNextWord LE-packs regardless of platform),
// so the helper is portable on any GOARCH.
func (b *RoaringPositionBitmap) KeepMaskBytes(length int64) []byte {
	if length <= 0 {
		return nil
	}
	out := make([]byte, bitutil.BytesForBits(length))
	// Pre-fill ALL bits to 1 (keep) before any bucket write. BitmapWordWriter
	// does full-word stores (not read-modify-write), so the un-deleted bits
	// in each 8-byte word land at 1 only because this initialization
	// happened. A future refactor that moves bucket writes before the
	// memory.Set, or removes it entirely, would silently corrupt the mask.
	memory.Set(out, 0xFF)

	for key, bm := range b.bitmaps {
		bucketBitBase := uint64(key) << 32
		if bucketBitBase >= uint64(length) {
			continue
		}
		bucketBits := min(uint64(length)-bucketBitBase, 1<<32)
		if bm.CardinalityInRange(0, bucketBits) < bm.DenseSize() {
			it := bm.Iterator()
			for it.HasNext() {
				pos := uint64(it.Next())
				if pos >= bucketBits {
					break
				}
				globalPos := bucketBitBase + pos
				out[globalPos>>3] &^= byte(1 << (globalPos & 7))
			}

			continue
		}

		dense := bm.ToDense()
		if len(dense) == 0 {
			continue
		}
		// Cap the bucket's bit range to what fits in `length`.
		bucketBits = min(uint64(len(dense))*64, uint64(length)-bucketBitBase)
		// bucketBitBase = key << 32 is always 8-byte-aligned, so the
		// BitmapWordWriter runs with offset=0 internally. The trailing-byte
		// loop below relies on that alignment — PutNextTrailingByte's
		// validBits=8 path is byte-aligned only when offset == 0.
		wr := bitutil.NewBitmapWordWriter(out, int(bucketBitBase), int(bucketBits))
		full := int(bucketBits / 64)
		for i := range full {
			wr.PutNextWord(^dense[i])
		}
		if rem := int(bucketBits & 63); rem > 0 {
			last := ^dense[full]
			for rem > 0 {
				valid := min(rem, 8)
				wr.PutNextTrailingByte(byte(last), valid)
				last >>= 8
				rem -= valid
			}
		}
	}
	// Pad bits past length-1 in the trailing byte must be 0; the writer can
	// paint into them when bucketBits stops mid-byte, so the clear has to
	// happen after all bucket writes complete.
	if pad := int64(len(out))*8 - length; pad > 0 {
		bitutil.SetBitsTo(out, length, pad, false)
	}

	return out
}

// ContainsAllInRange reports whether every position in [start, end) is set.
// It returns false for an empty range.
func (b *RoaringPositionBitmap) ContainsAllInRange(start, end uint64) bool {
	if start >= end {
		return false
	}

	for start < end {
		base := start >> 32 << 32
		lo, hi := start-base, min(end-base, uint64(1)<<32)
		bm := b.bitmaps[uint32(start>>32)]
		if bm == nil || bm.CardinalityInRange(lo, hi) != hi-lo {
			return false
		}
		start = base + hi
	}

	return true
}

// CardinalityInRange returns the number of set positions in [start, end).
func (b *RoaringPositionBitmap) CardinalityInRange(start, end uint64) uint64 {
	var n uint64
	for start < end {
		base := start >> 32 << 32
		lo, hi := start-base, min(end-base, uint64(1)<<32)
		if bm := b.bitmaps[uint32(start>>32)]; bm != nil {
			n += bm.CardinalityInRange(lo, hi)
		}
		start = base + hi
	}

	return n
}

// ForEachUnsetInRange calls fn, in order, with the offset from start of each
// position in [start, end) that is not set. It does not allocate a mask, and
// skips fully set blocks, so it suits ranges that are mostly set.
func (b *RoaringPositionBitmap) ForEachUnsetInRange(start, end uint64, fn func(offset uint64)) {
	const block = 1024
	for from := start; from < end; {
		base := from >> 32 << 32
		lo, hi := from-base, min(end-base, uint64(1)<<32)
		bm := b.bitmaps[uint32(from>>32)]
		// roaring's UnsetIterator skips unset bits in bitmap containers, so
		// walk the set positions and report the gaps.
		var it roaring.IntIterator
		if bm != nil {
			it.Initialize(bm)
		}
		for blockLo := lo; blockLo < hi; blockLo += block {
			blockHi := min(blockLo+block, hi)
			next := blockLo
			if bm != nil {
				if bm.CardinalityInRange(blockLo, blockHi) == blockHi-blockLo {
					continue
				}
				it.AdvanceIfNeeded(uint32(blockLo))
				for it.HasNext() {
					pos := uint64(it.PeekNext())
					if pos >= blockHi {
						break
					}
					it.Next()
					for ; next < pos; next++ {
						fn(base + next - start)
					}
					next = pos + 1
				}
			}
			for ; next < blockHi; next++ {
				fn(base + next - start)
			}
		}
		from = base + hi
	}
}

// KeepMaskForRange returns a bit-packed Arrow Boolean keep-mask for [start, end).
// A nil result means the range contains no deletes. Only an affected range
// allocates a mask, so a scan does not need one bit for every row in the file.
// The mask is indexed relative to start, including across 32-bit buckets.
func (b *RoaringPositionBitmap) KeepMaskForRange(start, end uint64) []byte {
	if start >= end {
		return nil
	}

	var out []byte
	for key, bm := range b.bitmaps {
		base := uint64(key) << 32
		if end <= base {
			continue
		}

		lo := uint64(0)
		if start > base {
			lo = start - base
			if lo >= 1<<32 {
				continue
			}
		}
		hi := min(end-base, uint64(1)<<32)
		if lo >= hi {
			continue
		}
		card := bm.CardinalityInRange(lo, hi)
		if card == 0 {
			continue
		}

		if out == nil {
			out = make([]byte, bitutil.BytesForBits(int64(end-start)))
			memory.Set(out, 0xFF)
		}

		if card < 512 || card*16 <= hi-lo {
			it := bm.Iterator()
			it.AdvanceIfNeeded(uint32(lo))
			for it.HasNext() {
				pos := uint64(it.Next())
				if pos >= hi {
					break
				}
				clearPos(out, base+pos-start)
			}

			continue
		}

		// The single-value iterator is fast on a 64Ki chunk with at most 4096
		// values, which roaring stores as an array unless run encoded. Larger
		// chunks are bitmap or run containers: they go into window, and a copy
		// clipped with And is drained in batches. One iterator serves all
		// chunks, because each new iterator seeks from the first container.
		var window *roaring.Bitmap
		it := &roaring.IntIterator{}
		it.Initialize(bm)
		it.AdvanceIfNeeded(uint32(lo))
		pos, ok := uint64(it.Next()), true
		for ok && pos < hi {
			chunk := pos >> 16 << 16
			from := max(chunk, lo)
			limit := min(chunk+1<<16, hi)
			n := bm.CardinalityInRange(from, limit)
			if n < 512 || (n <= 4096 && bm.CardinalityInRange(chunk, chunk+1<<16) <= 4096) {
				clearPos(out, base+pos-start)
				pos, ok = clearUntil(out, it, limit, base, start)

				continue
			}
			if window == nil {
				window = roaring.New()
			}
			window.AddRange(from, limit)
			if limit == hi {
				break
			}
			it.AdvanceIfNeeded(uint32(limit))
			if ok = it.HasNext(); ok {
				pos = uint64(it.Next())
			}
		}
		if window == nil {
			continue
		}

		many := roaring.And(bm, window).ManyIterator()
		var buf [512]uint32
		for n := many.NextMany(buf[:]); n > 0; n = many.NextMany(buf[:]) {
			for _, pos := range buf[:n] {
				clearPos(out, base+uint64(pos)-start)
			}
		}
	}

	if out != nil {
		if pad := int64(len(out))*8 - int64(end-start); pad > 0 {
			bitutil.SetBitsTo(out, int64(end-start), pad, false)
		}
	}

	return out
}

// clearUntil clears deletes below limit from out. It returns the first delete
// at or after limit, which it has taken from the iterator.
func clearUntil(out []byte, it *roaring.IntIterator, limit, base, start uint64) (uint64, bool) {
	for it.HasNext() {
		pos := uint64(it.Next())
		if pos >= limit {
			return pos, true
		}
		clearPos(out, base+pos-start)
	}

	return 0, false
}

func clearPos(out []byte, offset uint64) {
	out[offset>>3] &^= byte(1 << (offset & 7))
}
