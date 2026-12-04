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
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
)

func BenchmarkPositionDeletePartitionedFanoutWrite(b *testing.B) {
	const partitions, filesPerPartition = 16, 16

	mb, err := NewMetadataBuilder(2)
	if err != nil {
		b.Fatal(err)
	}
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		FieldID: 1000, SourceIDs: []int{1}, Name: "id", Transform: iceberg.IdentityTransform{},
	})
	unsorted := UnsortedSortOrder
	for _, err := range []error{
		mb.AddSchema(iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true})),
		mb.SetCurrentSchemaID(0),
		mb.AddPartitionSpec(&spec, true),
		mb.SetDefaultSpecID(0),
		mb.AddSortOrder(&unsorted),
		mb.SetDefaultSortOrderID(0),
	} {
		if err != nil {
			b.Fatal(err)
		}
	}

	for _, tc := range []struct {
		name                       string
		batchesPerFile, rowsPerBat int
	}{
		{name: "small_batches", batchesPerFile: 32, rowsPerBat: 64},
		{name: "large_batches", batchesPerFile: 4, rowsPerBat: 8192},
		{name: "one_batch_per_file", batchesPerFile: 1, rowsPerBat: 64},
	} {
		b.Run(tc.name, func(b *testing.B) {
			contexts := make(map[string]partitionContext, partitions*filesPerPartition)
			var batches []arrow.RecordBatch
			pathBldr := array.NewStringBuilder(memory.DefaultAllocator)
			posBldr := array.NewInt64Builder(memory.DefaultAllocator)
			for part := range partitions {
				for file := range filesPerPartition {
					path := fmt.Sprintf("s3://bucket/db/tbl/data/id=%02d/part-%03d.parquet", part, file)
					contexts[path] = partitionContext{partitionData: map[int]any{1000: int32(part)}, specID: 0}
					for batch := range tc.batchesPerFile {
						for row := range tc.rowsPerBat {
							pathBldr.Append(path)
							posBldr.Append(int64(batch*tc.rowsPerBat + row))
						}
						batches = append(batches, array.NewRecordBatch(PositionalDeleteArrowSchema,
							[]arrow.Array{pathBldr.NewArray(), posBldr.NewArray()}, int64(tc.rowsPerBat)))
					}
				}
			}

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
					recordWritingArgs{sc: PositionalDeleteArrowSchema, itr: itr, fs: iceio.NewMemFS()}) {
					if err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}
