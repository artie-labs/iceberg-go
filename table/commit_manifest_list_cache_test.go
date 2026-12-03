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
	"fmt"
	"strconv"
	"testing"

	"github.com/artie-labs/iceberg-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCommitPrimesManifestListCache(t *testing.T) {
	for _, version := range []int{2, 3} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			ctx := t.Context()
			spec := iceberg.NewPartitionSpec()
			meta, err := NewMetadata(simpleSchema(), &spec, UnsortedSortOrder, "mem://cache-test",
				iceberg.Properties{PropertyFormatVersion: strconv.Itoa(version)})
			require.NoError(t, err)
			fs := &commitManifestListBenchIO{trackingIO: newTrackingIO()}
			tbl := New(Identifier{"db", "t"}, meta, "mem://cache-test/metadata/v1.json", testFSF(fs),
				&sequentialCatalog{metadata: meta})

			commit := func(tbl *Table, name string) *Table {
				sp := newFastAppendFilesProducer(OpAppend, tbl.NewTransaction(), fs, nil, nil)
				sp.appendDataFile(newTestDataFile(t, spec, "mem://cache-test/data/"+name+".parquet", nil))
				updates, reqs, err := sp.commit(ctx)
				require.NoError(t, err)
				next, err := tbl.doCommit(ctx, updates, reqs, withCommitBranch(MainBranch))
				require.NoError(t, err)

				return next
			}

			tbl = commit(tbl, "a")
			tbl = commit(tbl, "b")
			head := *tbl.CurrentSnapshot()

			opens := fs.listOpens.Load()
			cached, err := tbl.manifestCache.manifests(ctx, head, fs)
			require.NoError(t, err)
			assert.Equal(t, opens, fs.listOpens.Load(), "primed list should not be read back")

			direct, err := head.Manifests(ctx, fs)
			require.NoError(t, err)
			assert.Equal(t, direct, cached)

			opens = fs.listOpens.Load()
			commit(tbl, "c")
			assert.Equal(t, opens, fs.listOpens.Load(), "next commit should not read the parent list")
		})
	}
}
