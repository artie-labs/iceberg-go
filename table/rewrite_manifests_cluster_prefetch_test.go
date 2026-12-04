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
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/artie-labs/iceberg-go"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

// dataFileIndexes parses the manifest and entry index from a path written by
// newMergeReadManager.
func dataFileIndexes(path string) (manifest, entry int) {
	if _, err := fmt.Sscanf(path, "file://data-%d-%d.parquet", &manifest, &entry); err != nil {
		panic(err)
	}

	return manifest, entry
}

func clusterByManifestIndex(df iceberg.DataFile) any {
	manifest, _ := dataFileIndexes(df.FilePath())

	return manifest
}

func TestManifestClusterPrefetch(t *testing.T) {
	t.Run("reads manifests concurrently", func(t *testing.T) {
		var inFlight atomic.Int64
		gate := make(chan struct{})
		fs := &mergeReadIO{memIO: newMemIO(1<<30, nil)}
		mgr, manifests, _ := newMergeReadManager(t, fs, 8, 1)
		mgr.clusterBy = func(iceberg.DataFile) any { return "all" }
		fs.before = func(context.Context, string) error {
			inFlight.Add(1)
			defer inFlight.Add(-1)
			<-gate

			return nil
		}

		errs := make(chan error, 1)
		go func() {
			_, err := mgr.mergeManifests(manifests)
			errs <- err
		}()
		concurrent := waitFor(func() bool { return inFlight.Load() >= 2 })
		close(gate)
		require.NoError(t, <-errs)
		require.True(t, concurrent, "manifests were read one at a time")
	})

	t.Run("keeps manifest order", func(t *testing.T) {
		fs := &mergeReadIO{memIO: newMemIO(1<<30, nil)}
		mgr, manifests, _ := newMergeReadManager(t, fs, 12, 3)
		mgr.clusterBy = clusterByManifestIndex
		fs.before = func(_ context.Context, name string) error {
			for i, m := range manifests {
				if m.FilePath() == name {
					time.Sleep(time.Duration(len(manifests)-i) * time.Millisecond)
				}
			}

			return nil
		}

		clustered, err := mgr.mergeManifests(manifests)
		require.NoError(t, err)
		require.Len(t, clustered, len(manifests))
		for i, mf := range clustered {
			n := 0
			for entry, err := range mf.Entries(context.Background(), fs, false) {
				require.NoError(t, err)
				require.Equal(t, i, clusterByManifestIndex(entry.DataFile()))
				n++
			}
			require.Equal(t, 3, n)
		}
	})

	t.Run("pairs each manifest with its own bytes", func(t *testing.T) {
		spec0 := iceberg.NewPartitionSpec()
		spec1 := iceberg.NewPartitionSpecID(1)
		fs := &mergeReadIO{memIO: newMemIO(1<<20, nil)}
		txn := createTestTransaction(t, fs, spec0)
		txn.meta.specs = append(txn.meta.specs, spec1)
		prod := newRewriteManifestsProducer(txn, fs, iceberg.Properties{}, rewriteManifestsCfg{targetSizeBytes: 8 << 20})

		var manifests []iceberg.ManifestFile
		for i, spec := range []iceberg.PartitionSpec{spec0, spec1} {
			seq := int64(10 + i)
			df := newTestDataFile(t, spec, fmt.Sprintf("file://spec-%d.parquet", i), nil)
			entry := iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &prod.snapshotID, &seq, nil, df)
			path := fmt.Sprintf("table-location/metadata/spec-%d.avro", i)
			var buf bytes.Buffer
			mf, err := iceberg.WriteManifest(path, &buf, 2, spec, simpleSchema(), prod.snapshotID, []iceberg.ManifestEntry{entry})
			require.NoError(t, err)
			require.NoError(t, fs.WriteFile(context.Background(), path, buf.Bytes()))
			manifests = append(manifests, mf)
		}
		fs.before = func(_ context.Context, name string) error {
			if name == manifests[0].FilePath() {
				time.Sleep(20 * time.Millisecond)
			}

			return nil
		}

		mgr := manifestMergeManager{targetSizeBytes: 8 << 20, mergeEnabled: true, clusterBy: func(iceberg.DataFile) any { return "same" }, snap: prod}
		clustered, err := mgr.mergeManifests(manifests)
		require.NoError(t, err)
		require.Len(t, clustered, 2)
		fs.before = nil
		for _, mf := range clustered {
			specID := int64(mf.PartitionSpecID())
			n := 0
			for entry, err := range mf.Entries(context.Background(), fs, false) {
				require.NoError(t, err)
				require.Equal(t, fmt.Sprintf("file://spec-%d.parquet", specID), entry.DataFile().FilePath())
				require.Equal(t, 10+specID, entry.DataSequenceNumber())
				n++
			}
			require.Equal(t, 1, n)
		}
	})

	t.Run("returns the open error and joins reads", func(t *testing.T) {
		defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
		var inFlight atomic.Int64
		fs := &mergeReadIO{memIO: newMemIO(1<<30, nil)}
		mgr, manifests, _ := newMergeReadManager(t, fs, 12, 1)
		mgr.clusterBy = clusterByManifestIndex
		fs.before = func(ctx context.Context, name string) error {
			inFlight.Add(1)
			defer inFlight.Add(-1)
			switch {
			case name == manifests[3].FilePath():
				return errMergeReadOpen
			case hasManifestPath(manifests[4:], name):
				<-ctx.Done()
				// Return late, so a missing join leaves reads in flight.
				time.Sleep(20 * time.Millisecond)

				return ctx.Err()
			}

			return nil
		}

		before := memKeys(fs.memIO)
		_, err := mgr.mergeManifests(manifests)
		require.ErrorIs(t, err, errMergeReadOpen)
		require.Zero(t, inFlight.Load())
		require.Equal(t, before, memKeys(fs.memIO), "clustered outputs must be removed")
	})
}
