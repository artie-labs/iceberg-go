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
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/internal"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/stretchr/testify/require"
)

func TestMergeAppendDeleteManifestsFailureCleanup(t *testing.T) {
	t.Run("a failed delete merge removes the merged data manifest", func(t *testing.T) {
		fs := &mergeReadIO{memIO: newMemIO(1<<30, nil)}
		spec := iceberg.NewPartitionSpec()
		schema := simpleSchema()
		meta, err := NewMetadata(schema, &spec, UnsortedSortOrder, "table-location",
			iceberg.Properties{ManifestMergeEnabledKey: "true", ManifestMinMergeCountKey: "2"})
		require.NoError(t, err)
		tbl := New(Identifier{"db", "merge"}, meta, "metadata.json",
			func(context.Context) (iceio.IO, error) { return fs, nil }, nil)
		prod := newMergeAppendFilesProducer(OpAppend, tbl.NewTransaction(), fs, nil, nil)

		writeManifest := func(name string, content iceberg.ManifestContent, entryContent iceberg.ManifestEntryContent) iceberg.ManifestFile {
			snapshotID, seq := int64(1), int64(1)
			builder, err := iceberg.NewDataFileBuilder(spec, entryContent, "file://"+name+".parquet",
				iceberg.ParquetFile, nil, nil, nil, 1, 100)
			require.NoError(t, err)
			var buf bytes.Buffer
			counter := &internal.CountingWriter{W: &buf}
			w, err := iceberg.NewManifestWriter(2, counter, spec, schema, snapshotID, iceberg.WithManifestWriterContent(content))
			require.NoError(t, err)
			require.NoError(t, w.Add(iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, &seq, nil, builder.Build())))
			path := "table-location/metadata/" + name + ".avro"
			require.NoError(t, w.Close())
			mf, err := w.ToManifestFile(path, counter.Count)
			require.NoError(t, err)
			require.NoError(t, fs.WriteFile(t.Context(), path, buf.Bytes()))

			return mf
		}

		var manifests []iceberg.ManifestFile
		for i := range 2 {
			manifests = append(manifests, writeManifest(fmt.Sprintf("data-%d", i), iceberg.ManifestContentData, iceberg.EntryContentData))
		}
		for i := range 2 {
			manifests = append(manifests, writeManifest(fmt.Sprintf("delete-%d", i), iceberg.ManifestContentDeletes, iceberg.EntryContentPosDeletes))
		}
		before := slices.Sorted(maps.Keys(fs.files))
		var dataOpens atomic.Int64
		fs.before = func(_ context.Context, name string) error {
			if strings.Contains(name, "/delete-") {
				return errMergeReadOpen
			}
			if strings.Contains(name, "/data-") {
				dataOpens.Add(1)
			}

			return nil
		}

		_, err = prod.processManifests(t.Context(), manifests)
		require.ErrorIs(t, err, errMergeReadOpen)
		require.EqualValues(t, 2, dataOpens.Load(), "the data manifests must merge before the delete merge fails")
		require.Equal(t, before, slices.Sorted(maps.Keys(fs.files)))
	})
}
