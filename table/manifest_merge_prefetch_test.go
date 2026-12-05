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
	"slices"
	"sync"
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

	t.Run("caps manifests read or buffered across bins", func(t *testing.T) {
		var opens, opensAtRelease atomic.Int64
		var once sync.Once
		release := make(chan struct{})
		fs := &mergeReadIO{memIO: newMemIO(1<<30, nil)}
		mgr, manifests, want := newMergeReadManager(t, fs, 64, 1)
		mergeInBinsOf8(&mgr, manifests)
		fs.before = func(context.Context, string) error {
			opens.Add(1)
			// No open returns until release, so this counts reads in flight.
			once.Do(func() {
				time.AfterFunc(100*time.Millisecond, func() {
					opensAtRelease.Store(opens.Load())
					close(release)
				})
			})
			<-release

			return nil
		}

		merged, err := mgr.mergeManifests(manifests)
		require.NoError(t, err)
		require.Len(t, merged, 8)
		require.LessOrEqual(t, opensAtRelease.Load(), int64(8))
		var got []string
		for _, mf := range merged {
			for entry, err := range mf.Entries(context.Background(), fs, false) {
				require.NoError(t, err)
				got = append(got, entry.DataFile().FilePath())
			}
		}
		require.ElementsMatch(t, want, got)
	})

	t.Run("returns when the operation is cancelled while bins wait for tokens", func(t *testing.T) {
		defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
		var inFlight atomic.Int64
		fs := &mergeReadIO{memIO: newMemIO(1<<30, nil)}
		mgr, manifests, _ := newMergeReadManager(t, fs, 64, 1)
		mergeInBinsOf8(&mgr, manifests)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		mgr.ctx = ctx
		fs.before = func(ctx context.Context, _ string) error {
			inFlight.Add(1)
			<-ctx.Done()

			return ctx.Err()
		}

		errs := make(chan error, 1)
		go func() {
			_, err := mgr.mergeManifests(manifests)
			errs <- err
		}()
		require.True(t, waitFor(func() bool { return inFlight.Load() >= 8 }))
		cancel()
		select {
		case err := <-errs:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(10 * time.Second):
			t.Fatal("merge did not return after cancel")
		}
	})

	t.Run("a failed bin returns its tokens to the other bins", func(t *testing.T) {
		defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
		fail := make(chan struct{})
		fs := &mergeReadIO{memIO: newMemIO(1<<30, nil)}
		_, manifests, _ := newMergeReadManager(t, fs, 16, 1)
		failing, other := manifests[:8], manifests[8:]
		fs.before = func(ctx context.Context, name string) error {
			if name == failing[0].FilePath() {
				<-fail

				return errMergeReadOpen
			}
			if hasManifestPath(failing, name) {
				<-ctx.Done()

				return ctx.Err()
			}

			return nil
		}

		tokens := make(chan struct{}, manifestMergePrefetchLimit)
		ctx := context.Background()
		failed := make(chan error, 1)
		go func() {
			for _, err := range prefetchManifests(ctx, fs, failing, tokens) {
				failed <- err

				return
			}
		}()
		require.True(t, waitFor(func() bool { return len(tokens) == cap(tokens) }))

		read := make(chan int, 1)
		go func() {
			n := 0
			for _, err := range prefetchManifests(ctx, fs, other, tokens) {
				if err != nil {
					break
				}
				n++
			}
			read <- n
		}()
		// Let the other bin reach the wait for a token before the failure.
		time.Sleep(20 * time.Millisecond)
		close(fail)
		select {
		case err := <-failed:
			require.ErrorIs(t, err, errMergeReadOpen)
		case <-time.After(10 * time.Second):
			t.Fatal("failing bin did not return")
		}
		select {
		case n := <-read:
			require.Equal(t, len(other), n)
		case <-time.After(10 * time.Second):
			t.Fatal("other bin did not get the tokens back")
		}
		require.Zero(t, len(tokens))
	})

	t.Run("caps manifests buffered across bins while the consumers wait", func(t *testing.T) {
		defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
		var opens, parked atomic.Int64
		fs := &mergeReadIO{memIO: newMemIO(1<<30, nil), before: func(context.Context, string) error {
			opens.Add(1)

			return nil
		}}
		_, manifests, _ := newMergeReadManager(t, fs, 16, 1)
		tokens := make(chan struct{}, manifestMergePrefetchLimit)
		resume := make(chan struct{})
		release := sync.OnceFunc(func() { close(resume) })
		defer release()
		read := make(chan int, 2)
		consume := func(bin []iceberg.ManifestFile) {
			n := 0
			for _, err := range prefetchManifests(context.Background(), fs, bin, tokens) {
				if err != nil {
					break
				}
				if n == 0 {
					parked.Add(1)
					<-resume
				}
				n++
			}
			read <- n
		}

		go consume(manifests[:8])
		require.True(t, waitFor(func() bool { return parked.Load() == 1 }))
		go consume(manifests[8:])
		require.True(t, waitFor(func() bool { return parked.Load() == 2 }))
		// Give reads that are not bounded by the tokens time to start.
		time.Sleep(20 * time.Millisecond)
		// Each bin also holds the manifest it has yielded.
		require.LessOrEqual(t, opens.Load(), int64(manifestMergePrefetchLimit+2))

		release()
		for range 2 {
			require.Equal(t, 8, <-read)
		}
		require.Zero(t, len(tokens))
	})

	t.Run("a bin waiting for a token returns when its operation is cancelled", func(t *testing.T) {
		defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
		fs := &mergeReadIO{memIO: newMemIO(1<<30, nil)}
		_, manifests, _ := newMergeReadManager(t, fs, 16, 1)
		holding := manifests[:8]
		hold := make(chan struct{})
		fs.before = func(_ context.Context, name string) error {
			// These opens ignore ctx, so the first bin keeps every token.
			if hasManifestPath(holding, name) {
				<-hold
			}

			return nil
		}
		tokens := make(chan struct{}, manifestMergePrefetchLimit)

		firstDone := make(chan struct{})
		go func() {
			defer close(firstDone)
			for _, err := range prefetchManifests(context.Background(), fs, holding, tokens) {
				if err != nil {
					return
				}
			}
		}()
		defer func() { <-firstDone }()
		unblock := sync.OnceFunc(func() { close(hold) })
		defer unblock()
		require.True(t, waitFor(func() bool { return len(tokens) == cap(tokens) }))

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		errs := make(chan error, 1)
		go func() {
			for _, err := range prefetchManifests(ctx, fs, manifests[8:], tokens) {
				errs <- err

				return
			}
		}()
		// Let the second bin reach the wait for a token.
		time.Sleep(20 * time.Millisecond)
		cancel()
		select {
		case err := <-errs:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(2 * time.Second):
			t.Fatal("bin waiting for a token did not return after cancel")
		}
		require.Len(t, tokens, cap(tokens))
	})
}

// mergeInBinsOf8 makes mgr merge manifests in bins of 8, 8 bins at a time.
func mergeInBinsOf8(mgr *manifestMergeManager, manifests []iceberg.ManifestFile) {
	var n int64
	for _, m := range manifests {
		n = max(n, m.Length())
	}
	mgr.mergeConcurrency = 8
	mgr.targetSizeBytes = 8*n + n/2
}

func hasManifestPath(manifests []iceberg.ManifestFile, name string) bool {
	return slices.ContainsFunc(manifests, func(m iceberg.ManifestFile) bool { return m.FilePath() == name })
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

// BenchmarkManifestMergeManyBinRead merges 8 bins of 8 manifests, 8 at a time,
// whose opens each take 1ms.
func BenchmarkManifestMergeManyBinRead(b *testing.B) {
	fs := &mergeReadIO{memIO: newMemIO(1<<30, nil), before: sleepBeforeOpen(time.Millisecond)}
	mgr, manifests, _ := newMergeReadManager(b, fs, 64, 20)
	mergeInBinsOf8(&mgr, manifests)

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

// BenchmarkManifestClusterRead clusters 32 manifests into 4 keys, whose opens
// each take 1ms.
func BenchmarkManifestClusterRead(b *testing.B) {
	fs := &mergeReadIO{memIO: newMemIO(1<<30, nil), before: sleepBeforeOpen(time.Millisecond)}
	mgr, manifests, _ := newMergeReadManager(b, fs, 32, 20)
	mgr.clusterBy = func(df iceberg.DataFile) any {
		_, entry := dataFileIndexes(df.FilePath())

		return entry % 4
	}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		clustered, err := mgr.mergeManifests(manifests)
		if err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		for _, m := range clustered {
			if err := fs.Remove(context.Background(), m.FilePath()); err != nil {
				b.Fatal(err)
			}
		}
		b.StartTimer()
	}
}
