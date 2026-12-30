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

package maintenance

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"testing"

	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// heapAtOpenIO records the live heap when path is opened.
type heapAtOpenIO struct {
	iceio.IO
	path string
	heap uint64
}

func (h *heapAtOpenIO) Open(ctx context.Context, name string) (iceio.File, error) {
	if name == h.path {
		h.heap = liveHeap()
	}

	return h.IO.Open(ctx, name)
}

func liveHeap() uint64 {
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)

	return stats.HeapAlloc
}

// Every snapshot's list names the same manifests, so the memory held while reading the last list must not grow with the
// number of lists read before it. Holding them all takes about 16 MB here.
func TestGetReferencedFilesDropsManifestLists(t *testing.T) {
	const snapshotCount, manifestCount = 200, 500

	base := newTrackingIO()
	manifests := make([]iceberg.ManifestFile, manifestCount)
	for i := range manifests {
		manifests[i] = writeManifest(t, base, 1, 1, fmt.Sprintf("s3://bucket/meta/m%d.avro", i), fmt.Sprintf("s3://bucket/data/%d.parquet", i))
	}
	snapshots := make([]string, snapshotCount)
	var listPath string
	for i := range snapshots {
		listPath = fmt.Sprintf("s3://bucket/meta/snap-%d.avro", i+1)
		writeManifestList(t, base, int64(i+1), listPath, manifests)
		snapshots[i] = fmt.Sprintf(`{"snapshot-id":%d,"timestamp-ms":%d,"manifest-list":%q}`, i+1, (i+1)*1000, listPath)
	}
	meta, err := table.ParseMetadataString(buildMetaJSON(metaJSONOpts{snapshots: strings.Join(snapshots, ",")}))
	require.NoError(t, err)

	fs := &heapAtOpenIO{IO: base, path: listPath}
	tbl := table.New(table.Identifier{"ns", "tbl"}, meta, "metadata.json", testFSF(fs), nil)
	before := liveHeap()
	referenced, err := getReferencedFiles(t.Context(), tbl, fs, 1, true)
	require.NoError(t, err)

	// Two non-snapshot references: metadata.json and the version hint.
	assert.Len(t, referenced, 2+snapshotCount+2*manifestCount)
	assert.Less(t, int64(fs.heap)-int64(before), int64(4<<20))
}
