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
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

// mergeReadIO runs before ahead of each open.
type mergeReadIO struct {
	*memIO
	before func(ctx context.Context, name string) error
}

var errMergeReadOpen = errors.New("open failed")

func (f *mergeReadIO) Open(ctx context.Context, name string) (iceio.File, error) {
	if f.before != nil {
		if err := f.before(ctx, name); err != nil {
			return nil, err
		}
	}

	return f.memIO.Open(ctx, name)
}

func sleepBeforeOpen(d time.Duration) func(context.Context, string) error {
	return func(context.Context, string) error {
		time.Sleep(d)

		return nil
	}
}

// waitFor polls cond until it holds or five seconds pass.
func waitFor(cond func() bool) bool {
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(time.Millisecond)
	}

	return true
}

// newMergeReadManager writes count manifests of perManifest entries and
// returns a manager that merges them into one bin.
func newMergeReadManager(tb testing.TB, fs *mergeReadIO, count, perManifest int) (manifestMergeManager, []iceberg.ManifestFile, []string) {
	tb.Helper()
	spec := iceberg.NewPartitionSpec()
	schema := simpleSchema()
	meta, err := NewMetadata(schema, &spec, UnsortedSortOrder, "table-location", nil)
	require.NoError(tb, err)
	tbl := New(Identifier{"db", "merge"}, meta, "metadata.json",
		func(context.Context) (iceio.IO, error) { return fs, nil }, nil)
	prod := newRewriteManifestsProducer(tbl.NewTransaction(), fs, iceberg.Properties{}, rewriteManifestsCfg{})

	snapshotID, seq := int64(1), int64(1)
	manifests := make([]iceberg.ManifestFile, 0, count)
	var dataPaths []string
	var total int64
	for i := range count {
		entries := make([]iceberg.ManifestEntry, 0, perManifest)
		for j := range perManifest {
			path := fmt.Sprintf("file://data-%d-%d.parquet", i, j)
			builder, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData, path,
				iceberg.ParquetFile, nil, nil, nil, 1, 100)
			require.NoError(tb, err)
			entries = append(entries, iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, &seq, nil, builder.Build()))
			dataPaths = append(dataPaths, path)
		}
		manifestPath := fmt.Sprintf("table-location/metadata/input-%d.avro", i)
		var buf bytes.Buffer
		manifest, err := iceberg.WriteManifest(manifestPath, &buf, 2, spec, schema, snapshotID, entries)
		require.NoError(tb, err)
		require.NoError(tb, fs.WriteFile(context.Background(), manifestPath, buf.Bytes()))
		manifests = append(manifests, manifest)
		total += manifest.Length()
	}

	return manifestMergeManager{
		targetSizeBytes:  2 * total,
		mergeEnabled:     true,
		mergeConcurrency: 1,
		snap:             prod,
	}, manifests, dataPaths
}

func TestManifestMergePrefetch(t *testing.T) {
	t.Run("keeps bin order when later manifests arrive first", func(t *testing.T) {
		fs := &mergeReadIO{memIO: newMemIO(1<<30, nil)}
		mgr, manifests, want := newMergeReadManager(t, fs, 12, 3)
		fs.before = func(_ context.Context, name string) error {
			for i, m := range manifests {
				if m.FilePath() == name {
					time.Sleep(time.Duration(len(manifests)-i) * time.Millisecond)
				}
			}

			return nil
		}

		merged, err := mgr.mergeManifests(manifests)
		require.NoError(t, err)
		require.Len(t, merged, 1)
		var got []string
		for entry, err := range merged[0].Entries(context.Background(), fs, false) {
			require.NoError(t, err)
			require.Equal(t, iceberg.EntryStatusEXISTING, entry.Status())
			got = append(got, entry.DataFile().FilePath())
		}
		require.Equal(t, want, got)
	})

	t.Run("reads at most 8 manifests ahead of the decoder", func(t *testing.T) {
		var opens, opensWhenFirstReturned atomic.Int64
		fs := &mergeReadIO{memIO: newMemIO(1<<30, nil)}
		mgr, manifests, _ := newMergeReadManager(t, fs, 24, 1)
		fs.before = func(_ context.Context, name string) error {
			opens.Add(1)
			if name == manifests[0].FilePath() {
				waitFor(func() bool { return opens.Load() >= 8 })
				// Give reads that are not bounded by the decoder time to start.
				time.Sleep(20 * time.Millisecond)
				opensWhenFirstReturned.Store(opens.Load())
			}

			return nil
		}

		_, err := mgr.mergeManifests(manifests)
		require.NoError(t, err)
		require.EqualValues(t, 8, opensWhenFirstReturned.Load())
		require.EqualValues(t, 24, opens.Load())
	})

	t.Run("returns the open error, skips reads not started and joins reads in flight", func(t *testing.T) {
		defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
		var opens, inFlight, timedOut atomic.Int64
		fs := &mergeReadIO{memIO: newMemIO(1<<30, nil)}
		mgr, manifests, _ := newMergeReadManager(t, fs, 24, 1)
		fs.before = func(ctx context.Context, name string) error {
			opens.Add(1)
			inFlight.Add(1)
			defer inFlight.Add(-1)
			if name == manifests[0].FilePath() {
				if !waitFor(func() bool { return inFlight.Load() >= 8 }) {
					return errors.New("reads did not run concurrently")
				}

				return errMergeReadOpen
			}
			select {
			case <-ctx.Done():
				// Return late, so a missing join leaves reads in flight.
				time.Sleep(20 * time.Millisecond)

				return ctx.Err()
			case <-time.After(5 * time.Second):
				timedOut.Add(1)

				return nil
			}
		}

		_, err := mgr.mergeManifests(manifests)
		require.ErrorIs(t, err, errMergeReadOpen)
		require.EqualValues(t, 8, opens.Load())
		require.Zero(t, inFlight.Load())
		require.Zero(t, timedOut.Load())
	})
}

// BenchmarkManifestMergeBinRead merges one bin of 32 manifests whose opens
// each take 1ms, as a remote object store GET would.
func BenchmarkManifestMergeBinRead(b *testing.B) {
	fs := &mergeReadIO{memIO: newMemIO(1<<30, nil), before: sleepBeforeOpen(time.Millisecond)}
	mgr, manifests, _ := newMergeReadManager(b, fs, 32, 20)

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		merged, err := mgr.mergeManifests(manifests)
		if err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		for _, m := range merged {
			if err := fs.Remove(context.Background(), m.FilePath()); err != nil {
				b.Fatal(err)
			}
		}
		b.StartTimer()
	}
}
