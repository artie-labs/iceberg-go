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
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
)

var canonicalPartitionKeyBenchmarkSink string

func BenchmarkCanonicalPartitionKey(b *testing.B) {
	for _, tc := range []struct {
		name      string
		partition map[int]any
	}{
		{
			name:      "fields=1/int32",
			partition: map[int]any{1: int32(1)},
		},
		{
			name: "fields=2/int32",
			partition: map[int]any{
				1: int32(1), 2: int32(2),
			},
		},
		{
			name: "fields=4/int32",
			partition: map[int]any{
				1: int32(1), 2: int32(2), 3: int32(3), 4: int32(4),
			},
		},
		{
			name: "fields=8/mixed",
			partition: map[int]any{
				1: int32(1), 2: "two", 3: int64(3), 4: "four",
				5: int32(5), 6: "six", 7: int64(7), 8: "eight",
			},
		},
		{
			name: "fields=4/binary-string",
			partition: map[int]any{
				1: []byte("one"), 2: "two", 3: []byte("three"), 4: "four",
			},
		},
		{
			name: "fields=16/mixed",
			partition: map[int]any{
				1: int32(1), 2: "two", 3: int64(3), 4: "four",
				5: int32(5), 6: "six", 7: int64(7), 8: "eight",
				9: int32(9), 10: "ten", 11: int64(11), 12: "twelve",
				13: int32(13), 14: "fourteen", 15: int64(15), 16: "sixteen",
			},
		},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				key, err := canonicalPartitionKey(7, tc.partition)
				if err != nil {
					b.Fatal(err)
				}
				canonicalPartitionKeyBenchmarkSink = key
			}
		})
	}
}

func BenchmarkConflictValidationSharedManifestReads(b *testing.B) {
	for _, entryCount := range []int{1_000, 10_000} {
		for _, validatorCount := range []int{2, 8} {
			b.Run(fmt.Sprintf("entries=%d/validators=%d", entryCount, validatorCount), func(b *testing.B) {
				baseContext := newConflictValidationBenchmarkContext(b, 1, entryCount)
				fs := baseContext.fs.(*conflictValidationBenchmarkIO)
				visit := func(Snapshot, iceberg.ManifestEntry) error { return nil }

				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					// Each iteration models one commit attempt. Validators
					// within that attempt share the context and its cache.
					ctx := &conflictContext{fs: baseContext.fs, concurrent: baseContext.concurrent}
					for range validatorCount {
						if err := ctx.forEachAddedEntry(iceberg.ManifestContentData, visit); err != nil {
							b.Fatal(err)
						}
					}
				}
				b.ReportMetric(float64(fs.opens.Load())/float64(b.N), "backend-opens/op")
				b.ReportMetric(float64(fs.bytes.Load())/float64(b.N), "backend-bytes/op")
			})
		}
	}
}

func BenchmarkConflictValidationMixedValidators(b *testing.B) {
	for _, entryCount := range []int{1_000, 10_000} {
		b.Run(fmt.Sprintf("entries=%d", entryCount), func(b *testing.B) {
			baseContext := newConflictValidationBenchmarkContext(b, 1, entryCount)
			fs := baseContext.fs.(*conflictValidationBenchmarkIO)
			referencedPath := "data-0.parquet"

			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				ctx := &conflictContext{
					current:    baseContext.current,
					branch:     baseContext.branch,
					fs:         baseContext.fs,
					concurrent: baseContext.concurrent,
				}
				if err := validateDataFilesExist(ctx, []string{referencedPath}, nil); err != nil {
					b.Fatal(err)
				}

				err := validateAddedDataFilesMatchingFilter(ctx, iceberg.AlwaysTrue{}, ctx.caseSensitive)
				if !errors.Is(err, ErrConflictingDataFiles) {
					b.Fatalf("validateAddedDataFilesMatchingFilter() error = %v", err)
				}
			}
			b.ReportMetric(float64(fs.opens.Load())/float64(b.N), "backend-opens/op")
			b.ReportMetric(float64(fs.bytes.Load())/float64(b.N), "backend-bytes/op")
		})
	}
}

func BenchmarkConflictValidationDataFilesExist(b *testing.B) {
	const entryCount = 16_000
	for _, tc := range []struct {
		manifests  int
		referenced string
	}{
		{manifests: 1, referenced: "all"},
		{manifests: 16, referenced: "all"},
		{manifests: 16, referenced: "first"},
		{manifests: 16, referenced: "second"},
		{manifests: 16, referenced: "middle"},
		{manifests: 16, referenced: "last"},
		{manifests: 64, referenced: "second"},
	} {
		b.Run(fmt.Sprintf("manifests=%d/referenced=%s", tc.manifests, tc.referenced), func(b *testing.B) {
			baseContext := newConflictValidationBenchmarkContext(b, tc.manifests, entryCount)
			fs := baseContext.fs.(*conflictValidationBenchmarkIO)
			perManifest := entryCount / tc.manifests
			var manifestIdx []int
			switch tc.referenced {
			case "all":
				for i := range tc.manifests {
					manifestIdx = append(manifestIdx, i)
				}
			case "first":
				manifestIdx = []int{0}
			case "second":
				manifestIdx = []int{1}
			case "middle":
				manifestIdx = []int{tc.manifests / 2}
			case "last":
				manifestIdx = []int{tc.manifests - 1}
			}
			referenced := make([]string, len(manifestIdx))
			for i, m := range manifestIdx {
				referenced[i] = fmt.Sprintf("data-%d.parquet", m*perManifest)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				ctx := &conflictContext{
					current: baseContext.current,
					branch:  baseContext.branch,
					fs:      baseContext.fs,
				}
				if err := validateDataFilesExist(ctx, referenced, nil); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(fs.opens.Load())/float64(b.N), "backend-opens/op")
			b.ReportMetric(float64(fs.bytes.Load())/float64(b.N), "backend-bytes/op")
		})
	}
}

type conflictValidationBenchmarkIO struct {
	iceio.IO
	opens atomic.Int64
	bytes atomic.Int64
}

func (f *conflictValidationBenchmarkIO) Open(_ context.Context, name string) (iceio.File, error) {
	f.opens.Add(1)

	file, err := f.IO.Open(context.Background(), name)
	if err != nil {
		return nil, err
	}

	return &conflictValidationBenchmarkFile{File: file, owner: f}, nil
}

type conflictValidationBenchmarkFile struct {
	iceio.File
	owner *conflictValidationBenchmarkIO
}

func (f *conflictValidationBenchmarkFile) Read(p []byte) (int, error) {
	n, err := f.File.Read(p)
	f.owner.bytes.Add(int64(n))

	return n, err
}

func (f *conflictValidationBenchmarkFile) ReadAt(p []byte, offset int64) (int, error) {
	n, err := f.File.ReadAt(p, offset)
	f.owner.bytes.Add(int64(n))

	return n, err
}

func newConflictValidationBenchmarkContext(b *testing.B, manifestCount, entryCount int) *conflictContext {
	b.Helper()

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	spec := *iceberg.UnpartitionedSpec
	snapshotID := int64(2)
	entries := make([]iceberg.ManifestEntry, entryCount)
	for i := range entryCount {
		dataFile, err := iceberg.NewDataFileBuilder(
			spec,
			iceberg.EntryContentData,
			fmt.Sprintf("data-%d.parquet", i),
			iceberg.ParquetFile,
			nil,
			nil,
			nil,
			1,
			1024,
		)
		if err != nil {
			b.Fatal(err)
		}
		entries[i] = iceberg.NewManifestEntryBuilder(iceberg.EntryStatusADDED, &snapshotID, dataFile.Build()).
			DataSequenceNumber(1).
			Build()
	}

	manifestListPath := "mem://conflict-validation-benchmark/manifest-list.avro"
	baseFS := iceio.NewMemFS()

	perManifest := entryCount / manifestCount
	manifests := make([]iceberg.ManifestFile, manifestCount)
	for i := range manifestCount {
		manifestPath := fmt.Sprintf("mem://conflict-validation-benchmark/manifest-%d.avro", i)
		var manifest bytes.Buffer
		mf, err := iceberg.WriteManifest(manifestPath, &manifest, 2, spec, schema, snapshotID, entries[i*perManifest:(i+1)*perManifest])
		if err != nil {
			b.Fatal(err)
		}
		if err := baseFS.WriteFile(context.Background(), manifestPath, manifest.Bytes()); err != nil {
			b.Fatal(err)
		}
		manifests[i] = mf
	}

	var manifestList bytes.Buffer
	sequenceNumber := int64(1)
	if err := iceberg.WriteManifestList(2, &manifestList, snapshotID, nil, &sequenceNumber, 0, manifests); err != nil {
		b.Fatal(err)
	}
	if err := baseFS.WriteFile(context.Background(), manifestListPath, manifestList.Bytes()); err != nil {
		b.Fatal(err)
	}

	baseID := int64(1)
	baseMeta, err := NewMetadata(
		schema,
		&spec,
		UnsortedSortOrder,
		"mem://conflict-validation-benchmark",
		iceberg.Properties{PropertyFormatVersion: "2"},
	)
	if err != nil {
		b.Fatal(err)
	}
	baseBuilder, err := MetadataBuilderFromBase(baseMeta, "")
	if err != nil {
		b.Fatal(err)
	}
	baseSnapshot := Snapshot{
		SnapshotID:     baseID,
		SequenceNumber: 1,
		TimestampMs:    baseMeta.LastUpdatedMillis() + 1,
		ManifestList:   "mem://conflict-validation-benchmark/base-manifest-list.avro",
		Summary:        &Summary{Operation: OpAppend},
	}
	if err := baseBuilder.AddSnapshot(&baseSnapshot); err != nil {
		b.Fatal(err)
	}
	if err := baseBuilder.SetSnapshotRef(MainBranch, baseID, BranchRef); err != nil {
		b.Fatal(err)
	}
	baseMeta, err = baseBuilder.Build()
	if err != nil {
		b.Fatal(err)
	}
	currentBuilder, err := MetadataBuilderFromBase(baseMeta, "")
	if err != nil {
		b.Fatal(err)
	}
	concurrentSnapshot := Snapshot{
		SnapshotID:       snapshotID,
		ParentSnapshotID: &baseID,
		SequenceNumber:   2,
		TimestampMs:      baseMeta.LastUpdatedMillis() + 2,
		ManifestList:     manifestListPath,
		Summary:          &Summary{Operation: OpAppend},
	}
	if err := currentBuilder.AddSnapshot(&concurrentSnapshot); err != nil {
		b.Fatal(err)
	}
	if err := currentBuilder.SetSnapshotRef(MainBranch, snapshotID, BranchRef); err != nil {
		b.Fatal(err)
	}
	currentMeta, err := currentBuilder.Build()
	if err != nil {
		b.Fatal(err)
	}

	return &conflictContext{
		current: currentMeta,
		branch:  MainBranch,
		fs:      &conflictValidationBenchmarkIO{IO: baseFS},
		concurrent: []Snapshot{
			concurrentSnapshot,
		},
	}
}

// BenchmarkConflictValidationInheritedManifests models concurrent appends to a
// table with existing manifests: every concurrent manifest list carries the
// base manifests and the earlier concurrent ones next to its own.
func BenchmarkConflictValidationInheritedManifests(b *testing.B) {
	for _, tc := range []struct{ baseManifests, concurrent int }{
		{baseManifests: 16, concurrent: 4},
		{baseManifests: 64, concurrent: 8},
	} {
		b.Run(fmt.Sprintf("base=%d/concurrent=%d", tc.baseManifests, tc.concurrent), func(b *testing.B) {
			fs, concurrent := newInheritedManifestsBenchmark(b, tc.baseManifests, tc.concurrent, 500)
			visit := func(Snapshot, iceberg.ManifestEntry) error { return nil }

			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				ctx := &conflictContext{ctx: context.Background(), fs: fs, concurrent: concurrent}
				if err := ctx.forEachAddedEntry(iceberg.ManifestContentData, visit); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(fs.opens.Load())/float64(b.N), "backend-opens/op")
		})
	}
}

func newInheritedManifestsBenchmark(b *testing.B, baseManifests, concurrent, entriesPerManifest int) (*conflictValidationBenchmarkIO, []Snapshot) {
	b.Helper()

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	spec := *iceberg.UnpartitionedSpec
	memFS := iceio.NewMemFS()
	writeManifest := func(snapshotID int64, n int) iceberg.ManifestFile {
		entries := make([]iceberg.ManifestEntry, entriesPerManifest)
		for i := range entries {
			dataFile, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData,
				fmt.Sprintf("data-%d-%d.parquet", n, i), iceberg.ParquetFile, nil, nil, nil, 1, 1024)
			if err != nil {
				b.Fatal(err)
			}
			entries[i] = iceberg.NewManifestEntryBuilder(iceberg.EntryStatusADDED, &snapshotID, dataFile.Build()).
				DataSequenceNumber(snapshotID).
				Build()
		}
		path := fmt.Sprintf("mem://inherited-manifests/manifest-%d.avro", n)
		var buf bytes.Buffer
		if _, err := iceberg.WriteManifest(path, &buf, 2, spec, schema, snapshotID, entries); err != nil {
			b.Fatal(err)
		}
		if err := memFS.WriteFile(context.Background(), path, buf.Bytes()); err != nil {
			b.Fatal(err)
		}

		return iceberg.NewManifestBuilder(2, path, int64(buf.Len()), 0, snapshotID).
			SequenceNumber(snapshotID, snapshotID).
			AddedFiles(int32(entriesPerManifest)).
			Build()
	}

	var manifests []iceberg.ManifestFile
	for n := range baseManifests {
		manifests = append(manifests, writeManifest(1, n))
	}
	snapshots := make([]Snapshot, concurrent)
	for i := range snapshots {
		snapshotID := int64(i + 2)
		manifests = append([]iceberg.ManifestFile{writeManifest(snapshotID, baseManifests+i)}, manifests...)
		listPath := fmt.Sprintf("mem://inherited-manifests/list-%d.avro", snapshotID)
		var buf bytes.Buffer
		if err := iceberg.WriteManifestList(2, &buf, snapshotID, nil, &snapshotID, 0, manifests); err != nil {
			b.Fatal(err)
		}
		if err := memFS.WriteFile(context.Background(), listPath, buf.Bytes()); err != nil {
			b.Fatal(err)
		}
		snapshots[i] = Snapshot{SnapshotID: snapshotID, ManifestList: listPath}
	}

	return &conflictValidationBenchmarkIO{IO: memFS}, snapshots
}
