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
	"sync"
	"testing"
	"time"

	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/stretchr/testify/require"
)

// deleteManifestIO records opened paths, sleeps on each open and fails opens of failPath.
type deleteManifestIO struct {
	iceio.IO
	latency  time.Duration
	failPath string

	mu     sync.Mutex
	opened []string
}

var errDeleteManifestOpen = errors.New("open failed")

func (f *deleteManifestIO) Open(ctx context.Context, name string) (iceio.File, error) {
	f.mu.Lock()
	f.opened = append(f.opened, name)
	f.mu.Unlock()
	time.Sleep(f.latency)
	if name == f.failPath {
		return nil, errDeleteManifestOpen
	}

	return f.IO.Open(ctx, name)
}

// writeDeleteManifests writes liveCount manifests of ADDED position deletes and
// deadCount manifests of only DELETED entries, interleaved in one manifest list.
func writeDeleteManifests(tb testing.TB, mem *iceio.MemFS, liveCount, deadCount, perManifest int) Snapshot {
	tb.Helper()

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	spec := *iceberg.UnpartitionedSpec
	snapshotID := int64(1)
	seq := int64(1)

	write := func(name string, status iceberg.ManifestEntryStatus) iceberg.ManifestFile {
		var buf bytes.Buffer
		w, err := iceberg.NewManifestWriter(2, &buf, spec, schema, snapshotID,
			iceberg.WithManifestWriterContent(iceberg.ManifestContentDeletes))
		require.NoError(tb, err)
		for i := range perManifest {
			df, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentPosDeletes,
				fmt.Sprintf("mem://deletes/%s-%03d.parquet", name, i), iceberg.ParquetFile,
				nil, nil, nil, 1, 128)
			require.NoError(tb, err)
			entry := iceberg.NewManifestEntry(status, &snapshotID, &seq, &seq, df.Build())
			if status == iceberg.EntryStatusDELETED {
				require.NoError(tb, w.Delete(entry))
			} else {
				require.NoError(tb, w.Add(entry))
			}
		}
		require.NoError(tb, w.Close())
		path := "mem://metadata/" + name + ".avro"
		mf, err := w.ToManifestFile(path, int64(buf.Len()))
		require.NoError(tb, err)
		require.NoError(tb, mem.WriteFile(context.Background(), path, buf.Bytes()))

		return mf
	}

	var manifests []iceberg.ManifestFile
	for i := range max(liveCount, deadCount) {
		if i < liveCount {
			manifests = append(manifests, write(fmt.Sprintf("live-%02d", i), iceberg.EntryStatusADDED))
		}
		if i < deadCount {
			manifests = append(manifests, write(fmt.Sprintf("dead-%02d", i), iceberg.EntryStatusDELETED))
		}
	}

	var list bytes.Buffer
	require.NoError(tb, iceberg.WriteManifestList(2, &list, snapshotID, nil, &seq, 0, manifests))
	require.NoError(tb, mem.WriteFile(context.Background(), "mem://metadata/snap.avro", list.Bytes()))

	return Snapshot{SnapshotID: snapshotID, SequenceNumber: seq, ManifestList: "mem://metadata/snap.avro"}
}

func TestLiveDeleteEntries(t *testing.T) {
	t.Run("matches serial read in manifest order", func(t *testing.T) {
		mem := iceio.NewMemFS()
		snap := writeDeleteManifests(t, mem, 20, 3, 5)

		var want, got []string
		for entry, err := range snap.entries(t.Context(), mem, iceberg.ManifestContentDeletes, true) {
			require.NoError(t, err)
			want = append(want, entry.DataFile().FilePath())
		}
		for entry, err := range snap.liveDeleteEntries(t.Context(), mem) {
			require.NoError(t, err)
			got = append(got, entry.DataFile().FilePath())
		}
		require.Len(t, got, 100)
		require.Equal(t, want, got)
	})

	t.Run("skips manifests without live files", func(t *testing.T) {
		mem := iceio.NewMemFS()
		snap := writeDeleteManifests(t, mem, 2, 2, 3)
		fs := &deleteManifestIO{IO: mem}

		for _, err := range snap.liveDeleteEntries(t.Context(), fs) {
			require.NoError(t, err)
		}
		for _, path := range fs.opened {
			require.NotContains(t, path, "dead-")
		}
		require.Len(t, fs.opened, 3)
	})

	t.Run("returns read errors", func(t *testing.T) {
		mem := iceio.NewMemFS()
		snap := writeDeleteManifests(t, mem, 10, 0, 1)
		fs := &deleteManifestIO{IO: mem, failPath: "mem://metadata/live-09.avro"}

		var gotErr error
		for _, err := range snap.liveDeleteEntries(t.Context(), fs) {
			if err != nil {
				gotErr = err
			}
		}
		require.ErrorIs(t, gotErr, errDeleteManifestOpen)
	})
}

// BenchmarkReadDeletesLiveManifests reads the live delete entries of a snapshot
// with 32 live and 8 fully deleted delete manifests, with 1ms per open.
func BenchmarkReadDeletesLiveManifests(b *testing.B) {
	mem := iceio.NewMemFS()
	snap := writeDeleteManifests(b, mem, 32, 8, 50)

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	meta, err := NewMetadata(schema, iceberg.UnpartitionedSpec, UnsortedSortOrder, "mem://table",
		iceberg.Properties{PropertyFormatVersion: "2"})
	require.NoError(b, err)
	builder, err := MetadataBuilderFromBase(meta, "")
	require.NoError(b, err)
	snap.TimestampMs = meta.LastUpdatedMillis() + 1
	snap.Summary = &Summary{Operation: OpDelete}
	require.NoError(b, builder.AddSnapshot(&snap))
	require.NoError(b, builder.SetSnapshotRef(MainBranch, snap.SnapshotID, BranchRef))
	meta, err = builder.Build()
	require.NoError(b, err)

	fs := &deleteManifestIO{IO: mem, latency: time.Millisecond}
	tbl := New(Identifier{"db", "bench"}, meta, "mem://table/metadata.json",
		func(context.Context) (iceio.IO, error) { return fs, nil }, nil)
	txn := tbl.NewTransaction()

	b.ReportAllocs()
	for b.Loop() {
		fs.opened = fs.opened[:0]
		classified, err := txn.classifyLiveDeletes(b.Context(), fs)
		if err != nil {
			b.Fatal(err)
		}
		if n := len(classified.positionalDeleteEntries); n != 32*50 {
			b.Fatalf("got %d position deletes, want %d", n, 32*50)
		}
	}
	b.ReportMetric(float64(len(fs.opened)), "opens/op")
}
