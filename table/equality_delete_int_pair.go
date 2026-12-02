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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package table

import (
	"encoding/binary"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
)

// intPairEqualityDeleteSet indexes two int or long equality fields by their
// sign-extended values. Keys with a null are kept apart so that rows without
// nulls probe a plain two-word key.
type intPairEqualityDeleteSet struct {
	keys     set[[2]uint64]
	nullKeys set[intPairNullKey]
	widths   [2]int
}

type intPairNullKey struct {
	values [2]uint64
	nulls  uint8
}

func intPairKeyWidth(typ iceberg.Type) int {
	switch typ.(type) {
	case iceberg.Int32Type:
		return 4
	case iceberg.Int64Type:
		return 8
	default:
		return 0
	}
}

func (e *equalityDeleteSet) intPairSet(fileSchema *iceberg.Schema) *intPairEqualityDeleteSet {
	if fileSchema == nil || len(e.fieldIDs) != 2 || len(e.fieldTypes) != 2 {
		return nil
	}

	var widths [2]int
	for i, fieldID := range e.fieldIDs {
		field, ok := fileSchema.FindFieldByID(fieldID)
		if !ok {
			return nil
		}
		widths[i] = intPairKeyWidth(e.fieldTypes[i])
		// Only int to long widening is allowed; other mismatches keep the
		// generic path and its promotion errors.
		if fileWidth := intPairKeyWidth(field.Type); fileWidth == 0 || widths[i] < fileWidth {
			return nil
		}
	}

	e.intPairOnce.Do(func() {
		result := &intPairEqualityDeleteSet{
			keys:     make(set[[2]uint64], len(e.keys)),
			nullKeys: make(set[intPairNullKey]),
			widths:   widths,
		}
		for key := range e.keys {
			var values [2]uint64
			var nulls uint8
			pos := 0
			for i, width := range widths {
				switch {
				case pos < len(key) && key[pos] == 0:
					nulls |= 1 << i
					pos++
				case pos+1+width <= len(key) && key[pos] == 1:
					raw := []byte(key[pos+1 : pos+1+width])
					if width == 4 {
						values[i] = uint64(int64(int32(binary.BigEndian.Uint32(raw))))
					} else {
						values[i] = binary.BigEndian.Uint64(raw)
					}
					pos += 1 + width
				default:
					return
				}
			}
			if pos != len(key) {
				return
			}

			if nulls == 0 {
				result.keys[values] = struct{}{}

				continue
			}
			result.nullKeys[intPairNullKey{values: values, nulls: nulls}] = struct{}{}
		}
		e.intPair = result
	})

	return e.intPair
}

// applyIntPair returns false for Arrow types other than int32 and int64, so
// callers can fall back to the generic field encoders.
func (m *equalityDeleteMask) applyIntPair(left, right arrow.Array, deleteSet *intPairEqualityDeleteSet, mem memory.Allocator) bool {
	switch values := left.(type) {
	case *array.Int32:
		return applyIntPairRight(m, values.Int32Values(), left, right, deleteSet, mem)
	case *array.Int64:
		if deleteSet.widths[0] != 8 {
			return false
		}

		return applyIntPairRight(m, values.Int64Values(), left, right, deleteSet, mem)
	default:
		return false
	}
}

func applyIntPairRight[L int32 | int64](m *equalityDeleteMask, leftValues []L, left, right arrow.Array,
	deleteSet *intPairEqualityDeleteSet, mem memory.Allocator,
) bool {
	switch values := right.(type) {
	case *array.Int32:
		applyIntPairValues(m, leftValues, values.Int32Values(), left, right, deleteSet, mem)
	case *array.Int64:
		if deleteSet.widths[1] != 8 {
			return false
		}
		applyIntPairValues(m, leftValues, values.Int64Values(), left, right, deleteSet, mem)
	default:
		return false
	}

	return true
}

func applyIntPairValues[L, R int32 | int64](m *equalityDeleteMask, leftValues []L, rightValues []R,
	left, right arrow.Array, deleteSet *intPairEqualityDeleteSet, mem memory.Allocator,
) {
	numRows := left.Len()
	hasNulls := left.NullN() > 0 || right.NullN() > 0
	for row := range numRows {
		if m.bits != nil && !bitutil.BitIsSet(m.bits, row) {
			continue
		}

		// The value slot under a null is undefined and may be missing.
		var values [2]uint64
		var nulls uint8
		if hasNulls && left.IsNull(row) {
			nulls |= 1
		} else {
			values[0] = uint64(int64(leftValues[row]))
		}
		if hasNulls && right.IsNull(row) {
			nulls |= 2
		} else {
			values[1] = uint64(int64(rightValues[row]))
		}

		if nulls == 0 {
			if _, deleted := deleteSet.keys[values]; !deleted {
				continue
			}
		} else if _, deleted := deleteSet.nullKeys[intPairNullKey{values: values, nulls: nulls}]; !deleted {
			continue
		}
		m.ensure(mem, numRows)
		bitutil.ClearBit(m.bits, row)
	}
}
