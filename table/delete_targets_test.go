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
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/stretchr/testify/require"
)

// openCountingIO counts opens and sleeps on each one.
type openCountingIO struct {
	iceio.IO
	latency time.Duration
	opens   atomic.Int64
}

func (f *openCountingIO) Open(ctx context.Context, name string) (iceio.File, error) {
	f.opens.Add(1)
	time.Sleep(f.latency)

	return f.IO.Open(ctx, name)
}

type deleteTargetsFixture struct {
	txn   *Transaction
	fs    *openCountingIO
	specs map[int]iceberg.PartitionSpec
}

func targetPartition(spec iceberg.PartitionSpec, value any) map[int]any {
	return map[int]any{spec.Field(0).FieldID: value}
}

func targetDataPath(specID int, value any, i int) string {
	return fmt.Sprintf("mem://data/s%d-p%v-%03d.parquet", specID, value, i)
}

// newDeleteTargetsFixture writes, for each partition value of spec 0 (identity) and spec 1 (bucket), one delete
// manifest with perPartition deletion vectors, one partition-scoped position delete and one equality delete.
func newDeleteTargetsFixture(tb testing.TB, values []any, perPartition int) deleteTargetsFixture {
	tb.Helper()

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: false},
	)
	identity := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{1}, FieldID: 1000, Name: "id", Transform: iceberg.IdentityTransform{},
	})
	meta, err := NewMetadata(schema, &identity, UnsortedSortOrder, "mem://table",
		iceberg.Properties{PropertyFormatVersion: "3"})
	require.NoError(tb, err)
	builder, err := MetadataBuilderFromBase(meta, "")
	require.NoError(tb, err)
	bucket := iceberg.NewPartitionSpecID(1, iceberg.PartitionField{
		SourceIDs: []int{1}, FieldID: 1001, Name: "id_bucket", Transform: iceberg.BucketTransform{NumBuckets: 16},
	})
	require.NoError(tb, builder.AddPartitionSpec(&bucket, false))

	mem := iceio.NewMemFS()
	snapshotID, seq, firstRowID, addedRows := int64(1), int64(1), int64(0), int64(0)
	specs := make(map[int]iceberg.PartitionSpec)
	var manifests []iceberg.ManifestFile
	for specID := range 2 {
		spec, err := builder.GetSpecByID(specID)
		require.NoError(tb, err)
		specs[specID] = *spec
		for _, value := range values {
			partition := targetPartition(*spec, value)
			var buf bytes.Buffer
			w, err := iceberg.NewManifestWriter(3, &buf, *spec, schema, snapshotID,
				iceberg.WithManifestWriterContent(iceberg.ManifestContentDeletes))
			require.NoError(tb, err)
			add := func(content iceberg.ManifestEntryContent, kind string, format iceberg.FileFormat) *iceberg.DataFileBuilder {
				b, err := iceberg.NewDataFileBuilder(*spec, content, fmt.Sprintf("mem://deletes/%s-s%d-p%v", kind, specID, value),
					format, partition, nil, nil, 1, 64)
				require.NoError(tb, err)

				return b
			}
			put := func(df iceberg.DataFile) {
				require.NoError(tb, w.Add(iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, &seq, &seq, df)))
			}
			for i := range perPartition {
				put(add(iceberg.EntryContentPosDeletes, "dv", iceberg.PuffinFile).
					ReferencedDataFile(targetDataPath(specID, value, i)).ContentOffset(int64(i)).ContentSizeInBytes(1).Build())
			}
			put(add(iceberg.EntryContentPosDeletes, "pos", iceberg.ParquetFile).Build())
			put(add(iceberg.EntryContentEqDeletes, "eq", iceberg.ParquetFile).EqualityFieldIDs([]int{1}).Build())
			require.NoError(tb, w.Close())

			path := fmt.Sprintf("mem://metadata/s%d-p%v.avro", specID, value)
			mf, err := w.ToManifestFile(path, int64(buf.Len()))
			require.NoError(tb, err)
			require.NotEmpty(tb, mf.Partitions())
			require.NoError(tb, mem.WriteFile(context.Background(), path, buf.Bytes()))
			manifests = append(manifests, mf)
		}
	}

	var list bytes.Buffer
	require.NoError(tb, iceberg.WriteManifestList(3, &list, snapshotID, nil, &seq, 0, manifests))
	require.NoError(tb, mem.WriteFile(context.Background(), "mem://metadata/snap.avro", list.Bytes()))
	snap := Snapshot{
		SnapshotID: snapshotID, SequenceNumber: seq, ManifestList: "mem://metadata/snap.avro",
		TimestampMs: meta.LastUpdatedMillis() + 1, Summary: &Summary{Operation: OpDelete},
		FirstRowID: &firstRowID, AddedRows: &addedRows,
	}
	require.NoError(tb, builder.AddSnapshot(&snap))
	require.NoError(tb, builder.SetSnapshotRef(MainBranch, snapshotID, BranchRef))
	meta, err = builder.Build()
	require.NoError(tb, err)

	fs := &openCountingIO{IO: mem}
	tbl := New(Identifier{"db", "targets"}, meta, "mem://table/metadata.json",
		func(context.Context) (iceio.IO, error) { return fs, nil }, nil)

	return deleteTargetsFixture{txn: tbl.NewTransaction(), fs: fs, specs: specs}
}

func (f deleteTargetsFixture) target(tb testing.TB, specID int, value any, i int) iceberg.ManifestEntry {
	tb.Helper()
	spec := f.specs[specID]
	b, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData, targetDataPath(specID, value, i),
		iceberg.ParquetFile, targetPartition(spec, value), nil, nil, 1, 64)
	require.NoError(tb, err)
	snapshotID, seq := int64(1), int64(0)

	return iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, &seq, &seq, b.Build())
}

func TestClassifyLiveDeletesForFiles(t *testing.T) {
	values := []any{int32(0), int32(3), int32(7), nil}
	type target struct {
		specID int
		value  any
		i      int
	}
	tests := []struct {
		name      string
		targets   []target
		wantOpens int64
	}{
		{name: "identity partition", targets: []target{{0, int32(3), 0}, {0, int32(3), 1}}, wantOpens: 1},
		{name: "bucket partition", targets: []target{{1, int32(7), 2}}, wantOpens: 1},
		{name: "null partition", targets: []target{{1, nil, 0}}, wantOpens: 1},
		{name: "two specs", targets: []target{{0, int32(0), 0}, {1, int32(3), 1}, {1, nil, 2}}, wantOpens: 3},
		{name: "file without deletes", targets: []target{{0, int32(7), 9}}, wantOpens: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newDeleteTargetsFixture(t, values, 4)
			full, err := f.txn.classifyLiveDeletes(t.Context(), f.fs)
			require.NoError(t, err)
			fullDVs, err := buildDVIndex(full.dvEntries)
			require.NoError(t, err)
			fullPos, err := buildPositionalDeleteIndex(full.positionalDeleteEntries)
			require.NoError(t, err)

			var entries []iceberg.ManifestEntry
			var files []iceberg.DataFile
			for _, tg := range tt.targets {
				entry := f.target(t, tg.specID, tg.value, tg.i)
				entries = append(entries, entry)
				files = append(files, entry.DataFile())
			}
			f.fs.opens.Store(0)
			pruned, err := f.txn.classifyLiveDeletesForFiles(t.Context(), f.fs, files)
			require.NoError(t, err)
			require.Equal(t, tt.wantOpens+1, f.fs.opens.Load())
			require.Empty(t, pruned.equalityDeleteEntries)

			prunedDVs, err := buildDVIndex(pruned.dvEntries)
			require.NoError(t, err)
			prunedPos, err := buildPositionalDeleteIndex(pruned.positionalDeleteEntries)
			require.NoError(t, err)
			for _, entry := range entries {
				path := entry.DataFile().FilePath()
				want, wantOK := fullDVs[path]
				got, gotOK := prunedDVs[path]
				require.Equal(t, wantOK, gotOK, path)
				if wantOK {
					require.Equal(t, want.DataFile().ContentOffset(), got.DataFile().ContentOffset(), path)
				}
				wantPos, err := fullPos.forDataFile(entry)
				require.NoError(t, err)
				gotPos, err := prunedPos.forDataFile(entry)
				require.NoError(t, err)
				require.NotEmpty(t, gotPos, path)
				require.Equal(t, wantPos, gotPos, path)
			}
		})
	}
}

// BenchmarkReadDeletesForTargetFiles reads the deletes for two data files in a table of 128 partitions over two specs,
// each with its own delete manifest of 50 deletion vectors, with 1ms per open: all reads every manifest, pruned two.
func BenchmarkReadDeletesForTargetFiles(b *testing.B) {
	values := make([]any, 64)
	for i := range values {
		values[i] = int32(i)
	}
	f := newDeleteTargetsFixture(b, values, 50)
	f.fs.latency = time.Millisecond
	files := []iceberg.DataFile{f.target(b, 0, int32(7), 0).DataFile(), f.target(b, 1, int32(7), 1).DataFile()}

	run := func(b *testing.B, read func() (classifiedManifestEntries, error)) {
		b.ReportAllocs()
		f.fs.opens.Store(0)
		for b.Loop() {
			if _, err := read(); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(f.fs.opens.Load())/float64(b.N), "opens/op")
	}
	b.Run("all", func(b *testing.B) {
		run(b, func() (classifiedManifestEntries, error) { return f.txn.classifyLiveDeletes(b.Context(), f.fs) })
	})
	b.Run("pruned", func(b *testing.B) {
		run(b, func() (classifiedManifestEntries, error) {
			return f.txn.classifyLiveDeletesForFiles(b.Context(), f.fs, files)
		})
	})
}
