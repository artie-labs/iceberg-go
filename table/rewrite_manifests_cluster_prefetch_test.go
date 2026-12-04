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

	t.Run("returns the open error and joins reads", func(t *testing.T) {
		defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
		fs := &mergeReadIO{memIO: newMemIO(1<<30, nil)}
		mgr, manifests, _ := newMergeReadManager(t, fs, 12, 1)
		mgr.clusterBy = clusterByManifestIndex
		fs.before = func(ctx context.Context, name string) error {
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
		require.Equal(t, before, memKeys(fs.memIO), "clustered outputs must be removed")
	})
}
