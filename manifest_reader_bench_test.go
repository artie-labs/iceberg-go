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

package iceberg

import (
	"bytes"
	"fmt"
	"testing"
)

func BenchmarkNewManifestReader(b *testing.B) {
	for _, version := range []int{1, 2} {
		b.Run(fmt.Sprintf("v%d", version), func(b *testing.B) {
			buf, file := writeManifestReaderBenchManifest(b, version)

			b.ReportAllocs()
			for b.Loop() {
				rd, err := newManifestReader(file, bytes.NewReader(buf), nil)
				if err != nil {
					b.Fatal(err)
				}
				if err := rd.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func writeManifestReaderBenchManifest(tb testing.TB, version int) ([]byte, ManifestFile) {
	tb.Helper()

	schema := NewSchema(1,
		NestedField{ID: 1, Name: "id", Type: PrimitiveTypes.Int64, Required: true},
		NestedField{ID: 2, Name: "ts", Type: PrimitiveTypes.Timestamp, Required: true},
		NestedField{ID: 3, Name: "category", Type: PrimitiveTypes.String, Required: true},
	)
	spec := NewPartitionSpecID(0,
		PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "id_bucket", Transform: BucketTransform{NumBuckets: 16}},
		PartitionField{SourceIDs: []int{2}, FieldID: 1001, Name: "ts_day", Transform: DayTransform{}},
		PartitionField{SourceIDs: []int{3}, FieldID: 1002, Name: "category", Transform: IdentityTransform{}},
	)

	snapshotID := int64(1)
	entries := make([]ManifestEntry, 10)
	for i := range entries {
		builder, err := NewDataFileBuilder(
			spec,
			EntryContentData,
			fmt.Sprintf("s3://bucket/data/%05d.parquet", i),
			ParquetFile,
			map[int]any{1000: int32(i), 1001: Date(19000 + i), 1002: fmt.Sprintf("c%d", i)},
			nil,
			nil,
			100,
			1024,
		)
		if err != nil {
			tb.Fatal(err)
		}
		entries[i] = NewManifestEntry(EntryStatusADDED, &snapshotID, nil, nil, builder.Build())
	}

	var buf bytes.Buffer
	file, err := WriteManifest("s3://bucket/metadata/manifest.avro", &buf, version, spec, schema, snapshotID, entries)
	if err != nil {
		tb.Fatal(err)
	}

	return buf.Bytes(), file
}
