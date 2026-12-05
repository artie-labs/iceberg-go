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
	"encoding/binary"
	"math"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/internal"
	tblutils "github.com/artie-labs/iceberg-go/table/internal"
	"github.com/twmb/murmur3"
)

type partitionKeyKind uint8

const (
	partitionKeyAny partitionKeyKind = iota
	partitionKeyInt
	partitionKeyString
)

// partitionKey is one level of a partition map lookup. Fields with a
// partitionKeyBinder use the int or string kind, so rows are grouped without
// boxing. Other fields carry the converted value in v; v is nil for null.
type partitionKey struct {
	kind partitionKeyKind
	i    int64
	s    string
	v    any
}

// partitionKeyBinder reads one partition field's keys from a batch column.
// box turns an int key into the per-row path's value when a partition is new.
type partitionKeyBinder struct {
	bind func(arrow.Array) func(row int) partitionKey
	box  func(int64) any
}

// bindPartitionKeys returns a binder for identity, year, month, day, hour,
// bucket and truncate transforms on top-level int, long, date, timestamp(tz)
// and string sources, or nil when the field must use valueAt.
// Keys keep the per-row path's narrowing and box to the same Go types.
func bindPartitionKeys(transform iceberg.Transform, sourceType iceberg.Type, arrowType arrow.DataType) *partitionKeyBinder {
	if arrowType.ID() == arrow.STRING && sourceType.Equals(iceberg.PrimitiveTypes.String) {
		return bindStringPartitionKeys(transform)
	}

	bind, box := intPartitionSource(sourceType, arrowType)
	if bind == nil {
		return nil
	}
	keys := func(fn func(int64) int64, box func(int64) any) *partitionKeyBinder {
		return &partitionKeyBinder{bind: bind(fn), box: box}
	}
	_, isDate := sourceType.(iceberg.DateType)
	isTimestamp := arrowType.ID() == arrow.TIMESTAMP
	days := func(v int64) int64 {
		if isTimestamp {
			return int64(int32(internal.FloorDiv(v, int64(24*time.Hour/time.Microsecond))))
		}

		return v
	}

	switch transform := transform.(type) {
	case iceberg.IdentityTransform:
		return keys(nil, box)
	case iceberg.YearTransform:
		if isDate || isTimestamp {
			return keys(func(v int64) int64 {
				year, _ := yearMonthFromDays(days(v))

				return int64(int32(year - 1970))
			}, boxInt32)
		}
	case iceberg.MonthTransform:
		if isDate || isTimestamp {
			return keys(func(v int64) int64 {
				year, month := yearMonthFromDays(days(v))

				return int64(int32((year-1970)*12 + month - 1))
			}, boxInt32)
		}
	case iceberg.DayTransform:
		if isDate || isTimestamp {
			return keys(days, func(v int64) any { return iceberg.Date(int32(v)) })
		}
	case iceberg.HourTransform:
		if isTimestamp {
			return keys(func(v int64) int64 {
				return int64(int32(internal.FloorDiv(v, int64(time.Hour/time.Microsecond))))
			}, boxInt32)
		}
	case iceberg.BucketTransform:
		if n, ok := int32Param(transform.NumBuckets); ok {
			return keys(func(v int64) int64 {
				var b [8]byte
				binary.LittleEndian.PutUint64(b[:], uint64(v))

				return bucketKey(murmur3.Sum32(b[:]), n)
			}, boxInt32)
		}
	case iceberg.TruncateTransform:
		w, ok := int32Param(transform.Width)
		if !ok {
			return nil
		}
		switch sourceType.(type) {
		case iceberg.Int32Type:
			return keys(func(v int64) int64 { return int64(internal.FloorDiv(int32(v), w) * w) }, box)
		case iceberg.Int64Type:
			return keys(func(v int64) int64 { return internal.FloorDiv(v, int64(w)) * int64(w) }, box)
		}
	}

	return nil
}

func bindStringPartitionKeys(transform iceberg.Transform) *partitionKeyBinder {
	switch transform := transform.(type) {
	case iceberg.IdentityTransform:
		// Direct on purpose: a per-row call through a captured func is not inlined.
		return &partitionKeyBinder{bind: func(col arrow.Array) func(int) partitionKey {
			strs := col.(*array.String)

			return func(row int) partitionKey {
				if strs.IsNull(row) {
					return partitionKey{}
				}

				return partitionKey{kind: partitionKeyString, s: strs.Value(row)}
			}
		}}
	case iceberg.BucketTransform:
		if n, ok := int32Param(transform.NumBuckets); ok {
			return &partitionKeyBinder{bind: bindStringKeys(func(s string) partitionKey {
				return partitionKey{kind: partitionKeyInt, i: bucketKey(murmur3.StringSum32(s), n)}
			}), box: boxInt32}
		}
	case iceberg.TruncateTransform:
		if w, ok := int32Param(transform.Width); ok {
			return &partitionKeyBinder{bind: bindStringKeys(func(s string) partitionKey {
				return partitionKey{kind: partitionKeyString, s: tblutils.TruncateString(s, int(w))}
			})}
		}
	}

	return nil
}

func bindStringKeys(fn func(string) partitionKey) func(arrow.Array) func(int) partitionKey {
	return func(col arrow.Array) func(int) partitionKey {
		strs := col.(*array.String)

		return func(row int) partitionKey {
			if strs.IsNull(row) {
				return partitionKey{}
			}

			return fn(strs.Value(row))
		}
	}
}

func boxInt32(v int64) any { return int32(v) }

func int32Param(v int) (int32, bool) {
	return int32(v), v > 0 && v <= math.MaxInt32
}

func bucketKey(hash uint32, n int32) int64 {
	return int64((int32(hash) & math.MaxInt32) % n)
}

type intKeyBinder func(fn func(int64) int64) func(arrow.Array) func(int) partitionKey

func intPartitionSource(sourceType iceberg.Type, arrowType arrow.DataType) (intKeyBinder, func(int64) any) {
	switch sourceType.(type) {
	case iceberg.Int32Type:
		if arrowType.ID() == arrow.INT32 {
			return bindIntKeys((*array.Int32).Int32Values), func(v int64) any { return int32(v) }
		}
	case iceberg.Int64Type:
		if arrowType.ID() == arrow.INT64 {
			return bindIntKeys((*array.Int64).Int64Values), func(v int64) any { return v }
		}
	case iceberg.DateType:
		if arrowType.ID() == arrow.DATE32 {
			return bindIntKeys((*array.Date32).Date32Values), func(v int64) any { return iceberg.Date(int32(v)) }
		}
	case iceberg.TimestampType, iceberg.TimestampTzType:
		if ts, ok := arrowType.(*arrow.TimestampType); ok && ts.Unit == arrow.Microsecond {
			return bindIntKeys((*array.Timestamp).TimestampValues), func(v int64) any { return iceberg.Timestamp(v) }
		}
	}

	return nil, nil
}

// bindIntKeys reads int keys from typed column values; a nil fn keeps them as is.
func bindIntKeys[A arrow.Array, T ~int32 | ~int64](values func(A) []T) intKeyBinder {
	return func(fn func(int64) int64) func(arrow.Array) func(int) partitionKey {
		return func(col arrow.Array) func(int) partitionKey {
			vals, valid, offset := values(col.(A)), col.NullBitmapBytes(), col.Data().Offset()

			return func(row int) partitionKey {
				if len(valid) != 0 && bitutil.BitIsNotSet(valid, offset+row) {
					return partitionKey{}
				}
				if fn == nil {
					return partitionKey{kind: partitionKeyInt, i: int64(vals[row])}
				}

				return partitionKey{kind: partitionKeyInt, i: fn(int64(vals[row]))}
			}
		}
	}
}

func yearMonthFromDays(days int64) (int, int) {
	year, month, _ := time.Unix(days*86_400, 0).UTC().Date()

	return year, int(month)
}
