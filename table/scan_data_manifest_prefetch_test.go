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
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

const deleteOverlapLocation = "mem://delete-overlap/table"

type openHookIO struct {
	iceio.IO
	onOpen func(ctx context.Context, name string) error
}

func (o *openHookIO) Open(ctx context.Context, name string) (iceio.File, error) {
	if err := o.onOpen(ctx, name); err != nil {
		return nil, err
	}

	return o.IO.Open(ctx, name)
}

func isDataManifest(name string) bool   { return strings.Contains(name, "/metadata/data-") }
func isDeleteManifest(name string) bool { return strings.Contains(name, "/metadata/deletes-") }

// deleteOverlapTable builds a v3 table whose data manifest i holds files
// i-a and i-b at sequence 1. Delete manifest j holds, at sequence 2, a
// position delete for j-a, a deletion vector for j-b and an equality delete.
func deleteOverlapTable(
	t testing.TB, dataManifests, deleteManifests int, onOpen func(context.Context, string) error, opts ...Option,
) *Table {
	t.Helper()
	ctx := context.Background()
	fs := iceio.NewMemFS()
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64})
	spec := iceberg.NewPartitionSpec()
	const snapshotID, seq = int64(1), int64(2)

	dataPath := func(i int, suffix string) string {
		return fmt.Sprintf("%s/data/%d-%s.parquet", deleteOverlapLocation, i, suffix)
	}
	file := func(content iceberg.ManifestEntryContent, path string, format iceberg.FileFormat) *iceberg.DataFileBuilder {
		builder, err := iceberg.NewDataFileBuilder(spec, content, path, format, nil, nil, nil, 1, 100)
		require.NoError(t, err)

		return builder
	}
	writeManifest := func(path string, content iceberg.ManifestContent, entries []iceberg.ManifestEntry) iceberg.ManifestFile {
		var buf bytes.Buffer
		writer, err := iceberg.NewManifestWriter(3, &buf, spec, schema, snapshotID,
			iceberg.WithManifestWriterContent(content))
		require.NoError(t, err)
		for _, entry := range entries {
			require.NoError(t, writer.Add(entry))
		}
		require.NoError(t, writer.Close())
		manifest, err := writer.ToManifestFile(path, int64(buf.Len()), iceberg.WithManifestFileContent(content))
		require.NoError(t, err)
		require.NoError(t, fs.WriteFile(ctx, path, buf.Bytes()))

		return manifest
	}

	var manifests []iceberg.ManifestFile
	for i := range dataManifests {
		var entries []iceberg.ManifestEntry
		for _, suffix := range []string{"a", "b"} {
			df := file(iceberg.EntryContentData, dataPath(i, suffix), iceberg.ParquetFile).Build()
			entries = append(entries, iceberg.NewManifestEntry(iceberg.EntryStatusADDED, new(snapshotID), new(int64(1)), new(int64(1)), df))
		}
		manifests = append(manifests, writeManifest(
			fmt.Sprintf("%s/metadata/data-%d.avro", deleteOverlapLocation, i), iceberg.ManifestContentData, entries))
	}
	for j := range deleteManifests {
		pos := file(iceberg.EntryContentPosDeletes, fmt.Sprintf("%s/data/pos-%d.parquet", deleteOverlapLocation, j), iceberg.ParquetFile).
			ReferencedDataFile(dataPath(j, "a")).Build()
		dv := file(iceberg.EntryContentPosDeletes, fmt.Sprintf("%s/data/dv-%d.puffin", deleteOverlapLocation, j), iceberg.PuffinFile).
			ReferencedDataFile(dataPath(j, "b")).ContentOffset(0).ContentSizeInBytes(10).Build()
		eq := file(iceberg.EntryContentEqDeletes, fmt.Sprintf("%s/data/eq-%d.parquet", deleteOverlapLocation, j), iceberg.ParquetFile).
			EqualityFieldIDs([]int{1}).Build()
		var entries []iceberg.ManifestEntry
		for _, df := range []iceberg.DataFile{pos, dv, eq} {
			entries = append(entries, iceberg.NewManifestEntry(iceberg.EntryStatusADDED, new(snapshotID), new(seq), new(seq), df))
		}
		manifests = append(manifests, writeManifest(
			fmt.Sprintf("%s/metadata/deletes-%d.avro", deleteOverlapLocation, j), iceberg.ManifestContentDeletes, entries))
	}

	listPath := deleteOverlapLocation + "/metadata/snap.avro"
	var listBuf bytes.Buffer
	require.NoError(t, iceberg.WriteManifestList(3, &listBuf, snapshotID, nil, new(seq), 0, manifests))
	require.NoError(t, fs.WriteFile(ctx, listPath, listBuf.Bytes()))

	meta, err := NewMetadata(schema, &spec, UnsortedSortOrder, deleteOverlapLocation,
		iceberg.Properties{PropertyFormatVersion: "3"})
	require.NoError(t, err)
	builder, err := MetadataBuilderFromBase(meta, "")
	require.NoError(t, err)
	require.NoError(t, builder.AddSnapshot(&Snapshot{
		SnapshotID: snapshotID, SequenceNumber: seq, TimestampMs: meta.LastUpdatedMillis() + 1,
		ManifestList: listPath, Summary: &Summary{Operation: OpAppend},
		FirstRowID: new(int64(0)), AddedRows: new(int64(2 * dataManifests)),
	}))
	require.NoError(t, builder.SetSnapshotRef(MainBranch, snapshotID, BranchRef))
	metadata, err := builder.Build()
	require.NoError(t, err)
	hooked := &openHookIO{IO: fs, onOpen: onOpen}

	return New(Identifier{"db", "tbl"}, metadata, "metadata.json",
		func(context.Context) (iceio.IO, error) { return hooked, nil }, nil, opts...)
}

func taskDeletes(tasks []FileScanTask) []string {
	paths := func(files []iceberg.DataFile) []string {
		out := make([]string, 0, len(files))
		for _, f := range files {
			out = append(out, f.FilePath())
		}

		return out
	}
	out := make([]string, 0, len(tasks))
	for _, task := range tasks {
		out = append(out, fmt.Sprintf("%s pos=%v eq=%v dv=%v", task.File.FilePath(),
			paths(task.DeleteFiles), paths(task.EqualityDeleteFiles), paths(task.DeletionVectorFiles)))
	}

	return out
}

func TestPlanFilesStartsDataManifestReadsDuringDeletePhase(t *testing.T) {
	t.Run("data manifest read starts before the delete manifest read ends", func(t *testing.T) {
		dataSeen := make(chan struct{})
		var once sync.Once
		tbl := deleteOverlapTable(t, 2, 1, func(ctx context.Context, name string) error {
			switch {
			case isDataManifest(name):
				once.Do(func() { close(dataSeen) })
			case isDeleteManifest(name):
				select {
				case <-dataSeen:
				case <-time.After(5 * time.Second):
					return errors.New("no data manifest read started during the delete phase")
				}
			}

			return nil
		})

		tasks, err := tbl.Scan(WithMaxConcurrency(4)).PlanFiles(t.Context())
		require.NoError(t, err)
		eq := "[" + deleteOverlapLocation + "/data/eq-0.parquet]"
		require.Equal(t, []string{
			deleteOverlapLocation + "/data/0-a.parquet pos=[" + deleteOverlapLocation + "/data/pos-0.parquet] eq=" + eq + " dv=[]",
			deleteOverlapLocation + "/data/0-b.parquet pos=[] eq=" + eq + " dv=[" + deleteOverlapLocation + "/data/dv-0.puffin]",
			deleteOverlapLocation + "/data/1-a.parquet pos=[] eq=" + eq + " dv=[]",
			deleteOverlapLocation + "/data/1-b.parquet pos=[] eq=" + eq + " dv=[]",
		}, taskDeletes(tasks))
	})
}

func TestPlanFilesDataManifestPrefetchMatchesSerialPlan(t *testing.T) {
	data0 := deleteOverlapLocation + "/metadata/data-0.avro"
	// failFirstOpen fails the first open of that manifest, which is its prefetch.
	newTable := func(t *testing.T, failFirstOpen string, opts ...Option) (*Table, func() map[string]int) {
		var mu sync.Mutex
		opens := map[string]int{}
		tbl := deleteOverlapTable(t, 8, 2, func(_ context.Context, name string) error {
			if !isDataManifest(name) && !isDeleteManifest(name) {
				return nil
			}
			mu.Lock()
			defer mu.Unlock()
			opens[name]++
			if name == failFirstOpen && opens[name] == 1 {
				return errors.New("prefetch open failed")
			}

			return nil
		}, opts...)

		return tbl, func() map[string]int {
			mu.Lock()
			defer mu.Unlock()
			out := maps.Clone(opens)
			clear(opens)

			return out
		}
	}
	plan := func(t *testing.T, tbl *Table, concurrency int) []string {
		tasks, err := tbl.Scan(WithMaxConcurrency(concurrency)).PlanFiles(t.Context())
		require.NoError(t, err)

		return taskDeletes(tasks)
	}
	requireOpens := func(t *testing.T, opens map[string]int, want map[string]int) {
		require.Len(t, opens, 10)
		for name, n := range opens {
			require.Equal(t, cmp.Or(want[name], 1), n, name)
		}
	}

	var serial []string
	t.Run("serial", func(t *testing.T) {
		tbl, opens := newTable(t, "")
		serial = plan(t, tbl, 1)
		requireOpens(t, opens(), nil)
		require.Len(t, serial, 16)
		joined := strings.Join(serial, "\n")
		require.Contains(t, joined, "pos-1.parquet")
		require.Contains(t, joined, "dv-1.puffin")
		require.Contains(t, joined, "eq-1.parquet")
	})
	for _, concurrency := range []int{4, 8} {
		t.Run(fmt.Sprintf("concurrency_%d", concurrency), func(t *testing.T) {
			tbl, opens := newTable(t, "")
			require.Equal(t, serial, plan(t, tbl, concurrency))
			requireOpens(t, opens(), nil)
		})
		t.Run(fmt.Sprintf("concurrency_%d_content_cache", concurrency), func(t *testing.T) {
			tbl, opens := newTable(t, "", WithSavedConfig(iceberg.Properties{IOManifestCacheEnabledKey: "true"}))
			require.Equal(t, serial, plan(t, tbl, concurrency))
			requireOpens(t, opens(), nil)
			require.Equal(t, serial, plan(t, tbl, concurrency))
			require.Empty(t, opens())
		})
		t.Run(fmt.Sprintf("concurrency_%d_prefetch_error_falls_back", concurrency), func(t *testing.T) {
			tbl, opens := newTable(t, data0)
			require.Equal(t, serial, plan(t, tbl, concurrency))
			requireOpens(t, opens(), map[string]int{data0: 2})
		})
	}
}

func TestPlanFilesDataManifestPrefetchJoinedOnDeleteError(t *testing.T) {
	t.Run("delete manifest error stops data prefetch", func(t *testing.T) {
		defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
		var dataOpens atomic.Int64
		tbl := deleteOverlapTable(t, 4, 1, func(ctx context.Context, name string) error {
			switch {
			case isDataManifest(name):
				dataOpens.Add(1)
				<-ctx.Done()

				return ctx.Err()
			case isDeleteManifest(name):
				deadline := time.Now().Add(5 * time.Second)
				for dataOpens.Load() < 3 && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}

				return errors.New("delete manifest failed")
			}

			return nil
		})

		_, err := tbl.Scan(WithMaxConcurrency(4)).PlanFiles(t.Context())
		require.ErrorContains(t, err, "delete manifest failed")
		require.EqualValues(t, 3, dataOpens.Load())
	})
}
