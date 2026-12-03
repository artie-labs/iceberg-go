// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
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
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/artie-labs/iceberg-go"
)

func newWriterCacheFixture(tb testing.TB, partitionCount int) (*partitionedFanoutWriter, []*partitionInfo) {
	tb.Helper()
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "day", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 2, Name: "region", Type: iceberg.PrimitiveTypes.String},
	)
	spec := iceberg.NewPartitionSpec(
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Transform: iceberg.IdentityTransform{}, Name: "day"},
		iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1001, Transform: iceberg.IdentityTransform{}, Name: "region"},
	)
	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "day", Type: arrow.PrimitiveTypes.Int32},
		{Name: "region", Type: arrow.BinaryTypes.String},
	}, nil)
	plan, err := newPartitionExtractionPlan(spec, schema, arrowSchema)
	if err != nil {
		tb.Fatal(err)
	}

	factory := &writerFactory{currentSpec: spec}
	p := &partitionedFanoutWriter{partitionSpec: spec, schema: schema, writerFactory: factory, plan: plan}
	parts := make([]*partitionInfo, partitionCount)
	for i := range parts {
		rec := partitionRecord{int32(19000 + i/4), fmt.Sprintf("region-%d", i%4)}
		parts[i] = &partitionInfo{partitionRec: rec, partitionValues: map[int]any{1000: rec[0], 1001: rec[1]}}
		key := rollingWriterKey{spec.ID(), p.partitionPath(rec)}
		factory.writers.Store(key, &RollingDataWriter{key: key, factory: factory})
	}

	return p, parts
}

func TestFanoutWriterCache(t *testing.T) {
	ctx := context.Background()

	t.Run("reuses writer across batches", func(t *testing.T) {
		p, parts := newWriterCacheFixture(t, 1)
		cache := &writerCache{}
		first, err := p.writerFor(ctx, cache, parts[0], nil)
		if err != nil {
			t.Fatal(err)
		}
		p.writerFactory.writers.Store(first.key, &RollingDataWriter{key: first.key, factory: p.writerFactory})

		second, err := p.writerFor(ctx, cache, parts[0], nil)
		if err != nil {
			t.Fatal(err)
		}
		if second != first {
			t.Fatal("cached writer was not reused")
		}
	})

	t.Run("goes back to the factory once the writer is unregistered", func(t *testing.T) {
		p, parts := newWriterCacheFixture(t, 1)
		cache := &writerCache{}
		first, err := p.writerFor(ctx, cache, parts[0], nil)
		if err != nil {
			t.Fatal(err)
		}
		first.unregister()
		replacement := &RollingDataWriter{key: first.key, factory: p.writerFactory}
		p.writerFactory.writers.Store(first.key, replacement)

		second, err := p.writerFor(ctx, cache, parts[0], nil)
		if err != nil {
			t.Fatal(err)
		}
		if second != replacement {
			t.Fatal("unregistered writer was returned from the cache")
		}
	})

	t.Run("keeps string keys after the batch buffer changes", func(t *testing.T) {
		buf := []byte("aaaabbbb")
		cache := &writerCache{}
		writer := &RollingDataWriter{}
		cache.put(partitionRecord{unsafe.String(&buf[0], 4), unsafe.String(&buf[4], 4)}, writer)
		copy(buf, "zzzzzzzz")

		if got := cache.get(partitionRecord{"aaaa", "bbbb"}); got != writer {
			t.Fatal("cached string key changed with the batch buffer")
		}
	})
}

func BenchmarkFanoutWriterLookup(b *testing.B) {
	ctx := context.Background()
	for _, partitionCount := range []int{16, 1024} {
		b.Run(fmt.Sprintf("partitions_%d", partitionCount), func(b *testing.B) {
			p, parts := newWriterCacheFixture(b, partitionCount)

			b.Run("format_and_load", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					for _, part := range parts {
						_, err := p.writerFactory.getOrCreateRollingDataWriter(ctx, p.partitionPath(part.partitionRec), part.partitionValues, nil, p.writerFactory.currentSpec)
						if err != nil {
							b.Fatal(err)
						}
					}
				}
			})
			b.Run("cached", func(b *testing.B) {
				cache := &writerCache{}
				b.ReportAllocs()
				for b.Loop() {
					for _, part := range parts {
						if _, err := p.writerFor(ctx, cache, part, nil); err != nil {
							b.Fatal(err)
						}
					}
				}
			})
		})
	}
}
