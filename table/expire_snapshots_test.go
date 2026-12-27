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
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// noRemoveIO wraps a WriteFileIO and implements BulkRemovableIO. It records all
// Remove and DeleteFiles calls and fails immediately when failOnRemove is true.
type noRemoveIO struct {
	base         iceio.WriteFileIO
	failOnRemove bool

	mu          sync.Mutex
	openCount   map[string]int
	removed     []string
	bulkDeleted [][]string
}

var (
	_ iceio.WriteFileIO     = (*noRemoveIO)(nil)
	_ iceio.BulkRemovableIO = (*noRemoveIO)(nil)
)

func newNoRemoveIO(base iceio.WriteFileIO, failOnRemove bool) *noRemoveIO {
	return &noRemoveIO{
		base:         base,
		failOnRemove: failOnRemove,
		openCount:    make(map[string]int),
	}
}

func (io *noRemoveIO) Open(ctx context.Context, name string) (iceio.File, error) {
	io.mu.Lock()
	io.openCount[name]++
	io.mu.Unlock()

	return io.base.Open(ctx, name)
}

func (io *noRemoveIO) Create(ctx context.Context, name string) (iceio.FileWriter, error) {
	return io.base.Create(ctx, name)
}

func (io *noRemoveIO) WriteFile(ctx context.Context, name string, content []byte) error {
	return io.base.WriteFile(ctx, name, content)
}

func (io *noRemoveIO) Remove(ctx context.Context, name string) error {
	io.mu.Lock()
	io.removed = append(io.removed, name)
	fail := io.failOnRemove
	io.mu.Unlock()

	if fail {
		return fmt.Errorf("unexpected FileIO.Remove call for %q", name)
	}

	return io.base.Remove(ctx, name)
}

func (io *noRemoveIO) DeleteFiles(ctx context.Context, paths []string) ([]string, error) {
	io.mu.Lock()
	io.bulkDeleted = append(io.bulkDeleted, slices.Clone(paths))
	fail := io.failOnRemove
	io.mu.Unlock()

	if fail {
		return nil, fmt.Errorf("unexpected BulkRemovableIO.DeleteFiles call for %v", paths)
	}

	var deleted []string
	var res error
	for _, p := range paths {
		if err := io.base.Remove(ctx, p); err != nil {
			res = errors.Join(res, err)
		} else {
			deleted = append(deleted, p)
		}
	}

	return deleted, res
}

func (io *noRemoveIO) totalRemoveCalls() int {
	io.mu.Lock()
	defer io.mu.Unlock()

	return len(io.removed) + len(io.bulkDeleted)
}

// metadataLogCatalog is an in-memory catalog that advances metadata location
// on every commit so MetadataBuilder appends/trims metadata-log realistically.
type metadataLogCatalog struct {
	mu           sync.Mutex
	metadata     Metadata
	metadataLoc  string
	version      int
	commitCalls  int
	rejectCommit error
}

func (c *metadataLogCatalog) LoadTable(_ context.Context, ident Identifier) (*Table, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	return New(ident, c.metadata, c.metadataLoc, nil, c), nil
}

func (c *metadataLogCatalog) CommitTable(_ context.Context, _ Identifier, reqs []Requirement, updates []Update) (Metadata, string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.commitCalls++

	if c.rejectCommit != nil {
		return nil, "", c.rejectCommit
	}
	for _, r := range reqs {
		if err := r.Validate(c.metadata); err != nil {
			return nil, "", fmt.Errorf("%w: %w", ErrCommitFailed, err)
		}
	}

	nextMeta, err := UpdateTableMetadata(c.metadata, updates, c.metadataLoc)
	if err != nil {
		return nil, "", err
	}
	c.version++
	nextLoc := fmt.Sprintf("%s/metadata/v%d.metadata.json", nextMeta.Location(), c.version)
	c.metadata = nextMeta
	c.metadataLoc = nextLoc

	return nextMeta, nextLoc, nil
}

type manifestEntrySpec struct {
	status         iceberg.ManifestEntryStatus
	content        iceberg.ManifestEntryContent
	format         iceberg.FileFormat
	path           string
	referencedFile string
	contentOffset  *int64
	contentSize    *int64
}

func writeCustomManifest(
	t testing.TB,
	wfs iceio.WriteFileIO,
	version int,
	snapshotID, seqNum int64,
	manifestPath string,
	manifestContent iceberg.ManifestContent,
	entrySpecs []manifestEntrySpec,
) iceberg.ManifestFile {
	t.Helper()

	dataSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "x", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	spec := iceberg.NewPartitionSpec()

	entries := make([]iceberg.ManifestEntry, 0, len(entrySpecs))
	var added, existing, deleted int32
	for _, es := range entrySpecs {
		format := es.format
		if format == "" {
			format = iceberg.ParquetFile
		}
		dfb, err := iceberg.NewDataFileBuilder(
			spec, es.content, es.path, format,
			nil, nil, nil, 1, 1024,
		)
		require.NoError(t, err)
		if es.referencedFile != "" {
			dfb.ReferencedDataFile(es.referencedFile)
		}
		if es.contentOffset != nil {
			dfb.ContentOffset(*es.contentOffset)
		}
		if es.contentSize != nil {
			dfb.ContentSizeInBytes(*es.contentSize)
		}
		entry := iceberg.NewManifestEntryBuilder(es.status, &snapshotID, dfb.Build()).
			DataSequenceNumber(seqNum).
			Build()
		entries = append(entries, entry)
		switch es.status {
		case iceberg.EntryStatusADDED:
			added++
		case iceberg.EntryStatusEXISTING:
			existing++
		case iceberg.EntryStatusDELETED:
			deleted++
		}
	}

	var buf bytes.Buffer
	mw, err := iceberg.NewManifestWriter(version, &buf, spec, dataSchema, snapshotID, iceberg.WithManifestWriterContent(manifestContent))
	require.NoError(t, err)
	for _, entry := range entries {
		require.NoError(t, mw.Add(entry))
	}
	require.NoError(t, mw.Close())
	require.NoError(t, wfs.WriteFile(context.Background(), manifestPath, buf.Bytes()))

	mb := iceberg.NewManifestBuilder(version, manifestPath, int64(buf.Len()), 0, snapshotID).
		Content(manifestContent).
		SequenceNumber(seqNum, seqNum).
		AddedFiles(added).
		ExistingFiles(existing).
		DeletedFiles(deleted)
	if added > 0 {
		mb.AddedRows(int64(added))
	}
	if existing > 0 {
		mb.ExistingRows(int64(existing))
	}
	if deleted > 0 {
		mb.DeletedRows(int64(deleted))
	}

	return mb.Build()
}

func writeCustomManifestList(
	t testing.TB,
	wfs iceio.WriteFileIO,
	version int,
	snapshotID int64,
	seqNum int64,
	listPath string,
	manifests []iceberg.ManifestFile,
) {
	t.Helper()

	var buf bytes.Buffer
	require.NoError(t, iceberg.WriteManifestList(version, &buf, snapshotID, nil, &seqNum, 0, manifests))
	require.NoError(t, wfs.WriteFile(context.Background(), listPath, buf.Bytes()))
}

func TestExpireSnapshotsMetadataOnlyReportsAllCandidateTypesWithZeroRemoves(t *testing.T) {
	const (
		loc            = "s3://bucket/table"
		oldMetaFile    = loc + "/metadata/v0.metadata.json"
		curMetaFile    = loc + "/metadata/v1.metadata.json"
		list1          = loc + "/metadata/snap-1.avro"
		list2          = loc + "/metadata/snap-2.avro"
		list3          = loc + "/metadata/snap-3.avro"
		dataMan1       = loc + "/metadata/m-data-1.avro"
		delMan1        = loc + "/metadata/m-del-1.avro"
		dataMan2       = loc + "/metadata/m-data-2.avro"
		delMan2        = loc + "/metadata/m-del-2.avro"
		dataMan3       = loc + "/metadata/m-data-3.avro"
		delMan3        = loc + "/metadata/m-del-3.avro"
		data1Orphan    = loc + "/data/data-1.parquet"
		dataShared     = loc + "/data/data-shared.parquet"
		data3Live      = loc + "/data/data-3.parquet"
		posDel1Orphan  = loc + "/data/pos-del-1.parquet"
		eqDel1Orphan   = loc + "/data/eq-del-1.parquet"
		dvOrphanPuffin = loc + "/data/dv-orphan.puffin"
		dvSharedPuffin = loc + "/data/dv-shared.puffin"
		posDel3Live    = loc + "/data/pos-del-3.parquet"
		stats1         = loc + "/metadata/stats-1.puffin"
		partStats1     = loc + "/metadata/part-stats-1.puffin"
		stats3         = loc + "/metadata/stats-3.puffin"
	)

	tio := newTrackingIO()
	guardIO := newNoRemoveIO(tio, true)

	off0, sz100 := int64(0), int64(100)
	off100, sz50 := int64(100), int64(50)

	// Snapshot 1 (expired): data1Orphan + dataShared, posDel1Orphan + eqDel1Orphan + dvOrphanPuffin + dvSharedPuffin (offset 0)
	mData1 := writeCustomManifest(t, tio, 3, 1, 1, dataMan1, iceberg.ManifestContentData, []manifestEntrySpec{
		{status: iceberg.EntryStatusADDED, content: iceberg.EntryContentData, path: data1Orphan},
		{status: iceberg.EntryStatusADDED, content: iceberg.EntryContentData, path: dataShared},
	})
	mDel1 := writeCustomManifest(t, tio, 3, 1, 1, delMan1, iceberg.ManifestContentDeletes, []manifestEntrySpec{
		{status: iceberg.EntryStatusADDED, content: iceberg.EntryContentPosDeletes, path: posDel1Orphan},
		{status: iceberg.EntryStatusADDED, content: iceberg.EntryContentEqDeletes, path: eqDel1Orphan},
		{status: iceberg.EntryStatusADDED, content: iceberg.EntryContentPosDeletes, format: iceberg.PuffinFile, path: dvOrphanPuffin, referencedFile: data1Orphan, contentOffset: &off0, contentSize: &sz100},
		{status: iceberg.EntryStatusADDED, content: iceberg.EntryContentPosDeletes, format: iceberg.PuffinFile, path: dvSharedPuffin, referencedFile: data1Orphan, contentOffset: &off0, contentSize: &sz100},
	})
	writeCustomManifestList(t, tio, 3, 1, 1, list1, []iceberg.ManifestFile{mData1, mDel1})

	// Snapshot 2 (expired): shares mData1 and adds its own dataMan2 (DELETED data1Orphan) and delMan2 (DELETED posDel1Orphan)
	mData2 := writeCustomManifest(t, tio, 3, 2, 2, dataMan2, iceberg.ManifestContentData, []manifestEntrySpec{
		{status: iceberg.EntryStatusDELETED, content: iceberg.EntryContentData, path: data1Orphan},
	})
	mDel2 := writeCustomManifest(t, tio, 3, 2, 2, delMan2, iceberg.ManifestContentDeletes, []manifestEntrySpec{
		{status: iceberg.EntryStatusDELETED, content: iceberg.EntryContentPosDeletes, path: posDel1Orphan},
	})
	writeCustomManifestList(t, tio, 3, 2, 2, list2, []iceberg.ManifestFile{mData1, mData2, mDel2})

	// Snapshot 3 (retained main head): keeps dataShared (EXISTING), adds data3Live, keeps dvSharedPuffin (at offset 100) + posDel3Live.
	mData3 := writeCustomManifest(t, tio, 3, 3, 3, dataMan3, iceberg.ManifestContentData, []manifestEntrySpec{
		{status: iceberg.EntryStatusEXISTING, content: iceberg.EntryContentData, path: dataShared},
		{status: iceberg.EntryStatusADDED, content: iceberg.EntryContentData, path: data3Live},
	})
	mDel3 := writeCustomManifest(t, tio, 3, 3, 3, delMan3, iceberg.ManifestContentDeletes, []manifestEntrySpec{
		{status: iceberg.EntryStatusADDED, content: iceberg.EntryContentPosDeletes, path: posDel3Live},
		{status: iceberg.EntryStatusADDED, content: iceberg.EntryContentPosDeletes, format: iceberg.PuffinFile, path: dvSharedPuffin, referencedFile: data3Live, contentOffset: &off100, contentSize: &sz50},
	})
	writeCustomManifestList(t, tio, 3, 3, 3, list3, []iceberg.ManifestFile{mData3, mDel3})

	allPayloadFiles := []string{
		oldMetaFile, curMetaFile,
		data1Orphan, dataShared, data3Live,
		posDel1Orphan, eqDel1Orphan, dvOrphanPuffin, dvSharedPuffin, posDel3Live,
		stats1, partStats1, stats3,
	}
	for _, path := range allPayloadFiles {
		tio.files[path] = []byte("payload")
	}

	rawMeta := fmt.Sprintf(`{
	  "format-version": 3,
	  "table-uuid": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
	  "location": %q,
	  "last-sequence-number": 3,
	  "last-updated-ms": 3000,
	  "last-column-id": 1,
	  "current-schema-id": 0,
	  "schemas": [{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"x","required":true,"type":"long"}]}],
	  "default-spec-id": 0,
	  "partition-specs": [{"spec-id":0,"fields":[]}],
	  "last-partition-id": 0,
	  "default-sort-order-id": 0,
	  "sort-orders": [{"order-id":0,"fields":[]}],
	  "next-row-id": 100,
	  "properties": {
	    "write.metadata.delete-after-commit.enabled": "true",
	    "write.metadata.previous-versions-max": "1"
	  },
	  "current-snapshot-id": 3,
	  "refs": {
	    "main": {"snapshot-id": 3, "type": "branch"}
	  },
	  "snapshots": [
	    {"snapshot-id":1,"sequence-number":1,"timestamp-ms":1000,"manifest-list":%q,"first-row-id":0,"added-rows":2},
	    {"snapshot-id":2,"parent-snapshot-id":1,"sequence-number":2,"timestamp-ms":2000,"manifest-list":%q,"first-row-id":2,"added-rows":0},
	    {"snapshot-id":3,"parent-snapshot-id":2,"sequence-number":3,"timestamp-ms":3000,"manifest-list":%q,"first-row-id":2,"added-rows":1}
	  ],
	  "statistics": [
	    {"snapshot-id":1,"statistics-path":%q,"file-size-in-bytes":100,"file-footer-size-in-bytes":10,"blob-metadata":[]},
	    {"snapshot-id":3,"statistics-path":%q,"file-size-in-bytes":100,"file-footer-size-in-bytes":10,"blob-metadata":[]}
	  ],
	  "partition-statistics": [
	    {"snapshot-id":1,"statistics-path":%q,"file-size-in-bytes":50}
	  ],
	  "metadata-log": [
	    {"timestamp-ms":1000,"metadata-file":%q}
	  ]
	}`, loc, list1, list2, list3, stats1, stats3, partStats1, oldMetaFile)

	baseMeta, err := ParseMetadataString(rawMeta)
	require.NoError(t, err)

	cat := &metadataLogCatalog{
		metadata:    baseMeta,
		metadataLoc: curMetaFile,
		version:     1,
	}
	tbl := New(Identifier{"ns", "tbl"}, baseMeta, curMetaFile, testFSF(guardIO), cat)

	var (
		got       DeletionCandidates
		callCount int
	)
	tx := tbl.NewTransaction()
	require.NoError(t, tx.ExpireSnapshots(
		t.Context(),
		WithOlderThan(0),
		WithRetainLast(1),
		WithMetadataOnly(),
		WithDeletionCandidateConsumer(func(c DeletionCandidates) {
			callCount++
			got = c
		}),
	))

	committed, err := tx.Commit(t.Context())
	require.NoError(t, err)

	// Logical expiration committed cleanly.
	assert.Equal(t, []int64{3}, survivors(committed.Metadata()))
	assert.Equal(t, 1, cat.commitCalls)

	// Strictly ZERO Remove / DeleteFiles calls, even with delete-after-commit enabled.
	assert.Equal(t, 0, guardIO.totalRemoveCalls())
	for _, path := range allPayloadFiles {
		assert.Contains(t, tio.files, path, "physical file %s must not be deleted", path)
	}
	for _, path := range []string{list1, list2, list3, dataMan1, delMan1, dataMan2, delMan2, dataMan3, delMan3} {
		assert.Contains(t, tio.files, path, "metadata/manifest file %s must not be deleted", path)
	}

	// Consumer invoked exactly once with deduplicated, deterministically sorted candidates.
	require.Equal(t, 1, callCount)
	assert.False(t, got.Empty())
	assert.Equal(t, []int64{1, 2}, got.ExpiredSnapshotIDs)
	assert.Equal(t, []string{data1Orphan}, got.DataFiles)
	assert.Equal(t, []string{dvOrphanPuffin, eqDel1Orphan, posDel1Orphan}, got.DeleteFiles)
	assert.Equal(t, []string{dataMan1, dataMan2, delMan1, delMan2}, got.ManifestFiles)
	assert.Equal(t, []string{list1, list2}, got.ManifestListFiles)
	assert.Equal(t, []string{partStats1, stats1}, got.StatisticsFiles)
	assert.Equal(t, []string{oldMetaFile}, got.MetadataFiles)

	// Shared/retained files must NEVER appear in any candidate bucket.
	allReported := got.AllFiles()
	for _, retained := range []string{
		dataShared, data3Live, posDel3Live, dvSharedPuffin,
		dataMan3, delMan3, list3, stats3, curMetaFile, committed.MetadataLocation(),
	} {
		assert.NotContains(t, allReported, retained, "retained file %s must never be a deletion candidate", retained)
	}
	assert.True(t, slices.IsSorted(allReported))
}

func TestExpireSnapshotsMetadataOnlyExcludesFilesReferencedByRetainedBranchesAndTags(t *testing.T) {
	const (
		loc         = "s3://bucket/table"
		listTag     = loc + "/metadata/snap-tag.avro"
		listBranch  = loc + "/metadata/snap-branch.avro"
		listExpired = loc + "/metadata/snap-expired.avro"
		listMain    = loc + "/metadata/snap-main.avro"

		manTagShared    = loc + "/metadata/m-tag-shared.avro"
		manBranchShared = loc + "/metadata/m-branch-shared.avro"
		manExpiredOnly  = loc + "/metadata/m-expired-only.avro"
		manExpiredDel   = loc + "/metadata/m-expired-del.avro"
		manMain         = loc + "/metadata/m-main.avro"
		manTagDel       = loc + "/metadata/m-tag-del.avro"
		manBranchDel    = loc + "/metadata/m-branch-del.avro"

		dataTagShared       = loc + "/data/data-tag-shared.parquet"
		dataTagRewritten    = loc + "/data/data-tag-rewritten.parquet"
		dataBranchShared    = loc + "/data/data-branch-shared.parquet"
		dataBranchRewritten = loc + "/data/data-branch-rewritten.parquet"
		dataMainShared      = loc + "/data/data-main-shared.parquet"
		dataExpiredOnly     = loc + "/data/data-expired-only.parquet"

		delTagShared    = loc + "/data/del-tag-shared.parquet"
		delBranchShared = loc + "/data/del-branch-shared.parquet"
		delExpiredOnly  = loc + "/data/del-expired-only.parquet"
	)

	tio := newTrackingIO()
	guardIO := newNoRemoveIO(tio, true)

	// Tag snapshot 1 ("release-v1")
	mTag := writeCustomManifest(t, tio, 2, 1, 1, manTagShared, iceberg.ManifestContentData, []manifestEntrySpec{
		{status: iceberg.EntryStatusADDED, content: iceberg.EntryContentData, path: dataTagShared},
		{status: iceberg.EntryStatusADDED, content: iceberg.EntryContentData, path: dataTagRewritten},
	})
	mTagDel := writeCustomManifest(t, tio, 2, 1, 1, manTagDel, iceberg.ManifestContentDeletes, []manifestEntrySpec{
		{status: iceberg.EntryStatusADDED, content: iceberg.EntryContentPosDeletes, path: delTagShared},
	})
	writeCustomManifestList(t, tio, 2, 1, 1, listTag, []iceberg.ManifestFile{mTag, mTagDel})

	// Feature branch snapshot 2 ("feature")
	mBranch := writeCustomManifest(t, tio, 2, 2, 2, manBranchShared, iceberg.ManifestContentData, []manifestEntrySpec{
		{status: iceberg.EntryStatusADDED, content: iceberg.EntryContentData, path: dataBranchShared},
		{status: iceberg.EntryStatusADDED, content: iceberg.EntryContentData, path: dataBranchRewritten},
	})
	mBranchDel := writeCustomManifest(t, tio, 2, 2, 2, manBranchDel, iceberg.ManifestContentDeletes, []manifestEntrySpec{
		{status: iceberg.EntryStatusADDED, content: iceberg.EntryContentEqDeletes, path: delBranchShared},
	})
	writeCustomManifestList(t, tio, 2, 2, 2, listBranch, []iceberg.ManifestFile{mBranch, mBranchDel})

	// Expired snapshot 3: references mTag & mBranch by manifest reference, AND also
	// contains manExpiredOnly (with files rewritten from tag/branch/main plus an exclusive file)
	// and manExpiredDel (with delete files shared with tag/branch plus an exclusive delete file).
	mExpired := writeCustomManifest(t, tio, 2, 3, 3, manExpiredOnly, iceberg.ManifestContentData, []manifestEntrySpec{
		{status: iceberg.EntryStatusEXISTING, content: iceberg.EntryContentData, path: dataTagRewritten},
		{status: iceberg.EntryStatusEXISTING, content: iceberg.EntryContentData, path: dataBranchRewritten},
		{status: iceberg.EntryStatusADDED, content: iceberg.EntryContentData, path: dataMainShared},
		{status: iceberg.EntryStatusADDED, content: iceberg.EntryContentData, path: dataExpiredOnly},
	})
	mExpiredDel := writeCustomManifest(t, tio, 2, 3, 3, manExpiredDel, iceberg.ManifestContentDeletes, []manifestEntrySpec{
		{status: iceberg.EntryStatusEXISTING, content: iceberg.EntryContentPosDeletes, path: delTagShared},
		{status: iceberg.EntryStatusEXISTING, content: iceberg.EntryContentEqDeletes, path: delBranchShared},
		{status: iceberg.EntryStatusADDED, content: iceberg.EntryContentPosDeletes, path: delExpiredOnly},
	})
	writeCustomManifestList(t, tio, 2, 3, 3, listExpired, []iceberg.ManifestFile{mTag, mBranch, mExpired, mExpiredDel})

	// Main head snapshot 4
	mMain := writeCustomManifest(t, tio, 2, 4, 4, manMain, iceberg.ManifestContentData, []manifestEntrySpec{
		{status: iceberg.EntryStatusEXISTING, content: iceberg.EntryContentData, path: dataMainShared},
	})
	writeCustomManifestList(t, tio, 2, 4, 4, listMain, []iceberg.ManifestFile{mMain})

	rawMeta := fmt.Sprintf(`{
	  "format-version": 2,
	  "table-uuid": "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
	  "location": %q,
	  "last-sequence-number": 4,
	  "last-updated-ms": 4000,
	  "last-column-id": 1,
	  "current-schema-id": 0,
	  "schemas": [{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"x","required":true,"type":"long"}]}],
	  "default-spec-id": 0,
	  "partition-specs": [{"spec-id":0,"fields":[]}],
	  "last-partition-id": 0,
	  "default-sort-order-id": 0,
	  "sort-orders": [{"order-id":0,"fields":[]}],
	  "current-snapshot-id": 4,
	  "refs": {
	    "main": {"snapshot-id": 4, "type": "branch"},
	    "feature": {"snapshot-id": 2, "type": "branch"},
	    "release-v1": {"snapshot-id": 1, "type": "tag"}
	  },
	  "snapshots": [
	    {"snapshot-id":1,"sequence-number":1,"timestamp-ms":1000,"manifest-list":%q},
	    {"snapshot-id":2,"parent-snapshot-id":1,"sequence-number":2,"timestamp-ms":2000,"manifest-list":%q},
	    {"snapshot-id":3,"parent-snapshot-id":1,"sequence-number":3,"timestamp-ms":3000,"manifest-list":%q},
	    {"snapshot-id":4,"parent-snapshot-id":3,"sequence-number":4,"timestamp-ms":4000,"manifest-list":%q}
	  ]
	}`, loc, listTag, listBranch, listExpired, listMain)

	baseMeta, err := ParseMetadataString(rawMeta)
	require.NoError(t, err)

	cat := &metadataLogCatalog{metadata: baseMeta, metadataLoc: loc + "/metadata/v1.metadata.json", version: 1}
	tbl := New(Identifier{"ns", "tbl"}, baseMeta, cat.metadataLoc, testFSF(guardIO), cat)

	var got DeletionCandidates
	tx := tbl.NewTransaction()
	require.NoError(t, tx.ExpireSnapshots(
		t.Context(),
		WithOlderThan(0),
		WithRetainLast(1),
		WithMetadataOnly(),
		WithDeletionCandidateConsumer(func(c DeletionCandidates) {
			got = c
		}),
	))

	committed, err := tx.Commit(t.Context())
	require.NoError(t, err)

	// Snapshots 1 (tag), 2 (branch), and 4 (main) must survive; only snapshot 3 expires.
	assert.Equal(t, []int64{1, 2, 4}, survivors(committed.Metadata()))
	assert.Equal(t, 0, guardIO.totalRemoveCalls())

	// Only snapshot 3's exclusive manifests, manifest list, data file, and delete file are candidates.
	assert.Equal(t, []int64{3}, got.ExpiredSnapshotIDs)
	assert.Equal(t, []string{dataExpiredOnly}, got.DataFiles)
	assert.Equal(t, []string{delExpiredOnly}, got.DeleteFiles)
	assert.Equal(t, []string{manExpiredDel, manExpiredOnly}, got.ManifestFiles)
	assert.Equal(t, []string{listExpired}, got.ManifestListFiles)
	assert.Empty(t, got.StatisticsFiles)
	assert.Empty(t, got.MetadataFiles)

	// Every file referenced by tag, branch, or main must be strictly excluded.
	allReported := got.AllFiles()
	for _, protected := range []string{
		dataTagShared, dataTagRewritten, delTagShared, manTagShared, manTagDel, listTag,
		dataBranchShared, dataBranchRewritten, delBranchShared, manBranchShared, manBranchDel, listBranch,
		dataMainShared, manMain, listMain,
	} {
		assert.NotContains(t, allReported, protected, "protected file %s must never be included", protected)
	}
}

func TestExpireSnapshotsMetadataOnlyWorksWhenGCDisabled(t *testing.T) {
	t.Run("gc.enabled=false with delete-after-commit=true succeeds with zero removes", func(t *testing.T) {
		const (
			loc         = "s3://bucket/gc-disabled"
			oldMetaFile = loc + "/metadata/v0.metadata.json"
			curMetaFile = loc + "/metadata/v1.metadata.json"
			list1       = loc + "/metadata/snap-1.avro"
			list2       = loc + "/metadata/snap-2.avro"
			man1        = loc + "/metadata/m-1.avro"
			man2        = loc + "/metadata/m-2.avro"
			data1       = loc + "/data/file-1.parquet"
			data2       = loc + "/data/file-2.parquet"
		)

		tio := newTrackingIO()
		guardIO := newNoRemoveIO(tio, true)
		m1 := writeManifest(t, tio, 1, 1, man1, data1)
		m2 := writeManifest(t, tio, 2, 2, man2, data2)
		writeManifestList(t, tio, 1, list1, []iceberg.ManifestFile{m1})
		writeManifestList(t, tio, 2, list2, []iceberg.ManifestFile{m2})
		tio.files[data1] = []byte("d1")
		tio.files[data2] = []byte("d2")
		tio.files[oldMetaFile] = []byte("old-meta")

		rawMeta := fmt.Sprintf(`{
		  "format-version": 2,
		  "table-uuid": "cccccccc-cccc-cccc-cccc-cccccccccccc",
		  "location": %q,
		  "last-sequence-number": 2,
		  "last-updated-ms": 2000,
		  "last-column-id": 1,
		  "current-schema-id": 0,
		  "schemas": [{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"x","required":true,"type":"long"}]}],
		  "default-spec-id": 0,
		  "partition-specs": [{"spec-id":0,"fields":[]}],
		  "last-partition-id": 0,
		  "default-sort-order-id": 0,
		  "sort-orders": [{"order-id":0,"fields":[]}],
		  "properties": {
		    "gc.enabled": "false",
		    "write.metadata.delete-after-commit.enabled": "true",
		    "write.metadata.previous-versions-max": "1"
		  },
		  "current-snapshot-id": 2,
		  "refs": {"main": {"snapshot-id": 2, "type": "branch"}},
		  "snapshots": [
		    {"snapshot-id":1,"sequence-number":1,"timestamp-ms":1000,"manifest-list":%q},
		    {"snapshot-id":2,"parent-snapshot-id":1,"sequence-number":2,"timestamp-ms":2000,"manifest-list":%q}
		  ],
		  "metadata-log": [{"timestamp-ms":1000,"metadata-file":%q}]
		}`, loc, list1, list2, oldMetaFile)

		baseMeta, err := ParseMetadataString(rawMeta)
		require.NoError(t, err)
		cat := &metadataLogCatalog{metadata: baseMeta, metadataLoc: curMetaFile, version: 1}
		tbl := New(Identifier{"ns", "tbl"}, baseMeta, curMetaFile, testFSF(guardIO), cat)

		// Default ExpireSnapshots (without WithMetadataOnly) must still reject gc.enabled=false.
		defaultTx := tbl.NewTransaction()
		require.ErrorContains(t, defaultTx.ExpireSnapshots(t.Context(), WithOlderThan(0), WithRetainLast(1)), "GC is disabled")

		// Metadata-only ExpireSnapshots succeeds cleanly even with gc.enabled=false.
		var got DeletionCandidates
		tx := tbl.NewTransaction()
		require.NoError(t, tx.ExpireSnapshots(
			t.Context(),
			WithOlderThan(0),
			WithRetainLast(1),
			WithMetadataOnly(),
			WithDeletionCandidateConsumer(func(c DeletionCandidates) { got = c }),
		))
		committed, err := tx.Commit(t.Context())
		require.NoError(t, err)

		assert.Equal(t, []int64{2}, survivors(committed.Metadata()))
		assert.Equal(t, 0, guardIO.totalRemoveCalls())
		assert.Equal(t, []int64{1}, got.ExpiredSnapshotIDs)
		assert.Equal(t, []string{data1}, got.DataFiles)
		assert.Equal(t, []string{man1}, got.ManifestFiles)
		assert.Equal(t, []string{list1}, got.ManifestListFiles)
		assert.Equal(t, []string{oldMetaFile}, got.MetadataFiles)
		assert.Contains(t, tio.files, oldMetaFile)
		assert.Contains(t, tio.files, data1)
	})

	t.Run("peer disabling gc.enabled concurrently does not block metadata-only replay", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			fs, cat, tbl := newExpireReplayTable(t, nil)
			tbl, s1 := appendOnBranch(t, tbl, MainBranch, "s1")
			tbl, s2 := appendOnBranch(t, tbl, MainBranch, "s2")
			time.Sleep(time.Millisecond)

			guardIO := newNoRemoveIO(fs, true)
			guardedTbl := New(tbl.Identifier(), tbl.Metadata(), tbl.MetadataLocation(), testFSF(guardIO), cat)

			var got DeletionCandidates
			tx := guardedTbl.NewTransaction()
			require.NoError(t, tx.ExpireSnapshots(
				t.Context(),
				WithOlderThan(0),
				WithRetainLast(1),
				WithMetadataOnly(),
				WithDeletionCandidateConsumer(func(c DeletionCandidates) { got = c }),
			))

			peerUpdate(t, cat, NewSetPropertiesUpdate(iceberg.Properties{GCEnabledKey: "false"}))
			cat.failFirst = cat.attempts.Load() + 1

			committed, err := tx.Commit(t.Context())
			require.NoError(t, err)
			assert.Equal(t, []int64{s2}, survivors(committed.Metadata()))
			assert.Equal(t, []int64{s1}, got.ExpiredSnapshotIDs)
			assert.Equal(t, 0, guardIO.totalRemoveCalls())
		})
	})
}

func TestExpireSnapshotsDefaultPreservesPhysicalDeletionBehavior(t *testing.T) {
	const (
		loc         = "s3://bucket/default-expire"
		oldMetaFile = loc + "/metadata/v0.metadata.json"
		curMetaFile = loc + "/metadata/v1.metadata.json"
		list1       = loc + "/metadata/snap-1.avro"
		list2       = loc + "/metadata/snap-2.avro"
		man1        = loc + "/metadata/m-1.avro"
		delMan1     = loc + "/metadata/m-del-1.avro"
		man2        = loc + "/metadata/m-2.avro"
		data1       = loc + "/data/file-1.parquet"
		posDel1     = loc + "/data/pos-del-1.parquet"
		data2       = loc + "/data/file-2.parquet"
		stats1      = loc + "/metadata/stats-1.puffin"
	)

	for _, withConsumer := range []bool{false, true} {
		name := "without consumer"
		if withConsumer {
			name = "with consumer"
		}
		t.Run(name, func(t *testing.T) {
			tio := newTrackingIO()
			recIO := newNoRemoveIO(tio, false) // allows removals and records them

			m1 := writeCustomManifest(t, tio, 2, 1, 1, man1, iceberg.ManifestContentData, []manifestEntrySpec{
				{status: iceberg.EntryStatusADDED, content: iceberg.EntryContentData, path: data1},
			})
			md1 := writeCustomManifest(t, tio, 2, 1, 1, delMan1, iceberg.ManifestContentDeletes, []manifestEntrySpec{
				{status: iceberg.EntryStatusADDED, content: iceberg.EntryContentPosDeletes, path: posDel1},
			})
			m2 := writeCustomManifest(t, tio, 2, 2, 2, man2, iceberg.ManifestContentData, []manifestEntrySpec{
				{status: iceberg.EntryStatusADDED, content: iceberg.EntryContentData, path: data2},
			})
			writeCustomManifestList(t, tio, 2, 1, 1, list1, []iceberg.ManifestFile{m1, md1})
			writeCustomManifestList(t, tio, 2, 2, 2, list2, []iceberg.ManifestFile{m2})
			for _, p := range []string{data1, posDel1, data2, stats1, oldMetaFile} {
				tio.files[p] = []byte("payload")
			}

			rawMeta := fmt.Sprintf(`{
			  "format-version": 2,
			  "table-uuid": "dddddddd-dddd-dddd-dddd-dddddddddddd",
			  "location": %q,
			  "last-sequence-number": 2,
			  "last-updated-ms": 2000,
			  "last-column-id": 1,
			  "current-schema-id": 0,
			  "schemas": [{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"x","required":true,"type":"long"}]}],
			  "default-spec-id": 0,
			  "partition-specs": [{"spec-id":0,"fields":[]}],
			  "last-partition-id": 0,
			  "default-sort-order-id": 0,
			  "sort-orders": [{"order-id":0,"fields":[]}],
			  "properties": {
			    "write.metadata.delete-after-commit.enabled": "true",
			    "write.metadata.previous-versions-max": "1"
			  },
			  "current-snapshot-id": 2,
			  "refs": {"main": {"snapshot-id": 2, "type": "branch"}},
			  "snapshots": [
			    {"snapshot-id":1,"sequence-number":1,"timestamp-ms":1000,"manifest-list":%q},
			    {"snapshot-id":2,"parent-snapshot-id":1,"sequence-number":2,"timestamp-ms":2000,"manifest-list":%q}
			  ],
			  "statistics": [
			    {"snapshot-id":1,"statistics-path":%q,"file-size-in-bytes":100,"file-footer-size-in-bytes":10,"blob-metadata":[]}
			  ],
			  "metadata-log": [{"timestamp-ms":1000,"metadata-file":%q}]
			}`, loc, list1, list2, stats1, oldMetaFile)

			baseMeta, err := ParseMetadataString(rawMeta)
			require.NoError(t, err)
			cat := &metadataLogCatalog{metadata: baseMeta, metadataLoc: curMetaFile, version: 1}
			tbl := New(Identifier{"ns", "tbl"}, baseMeta, curMetaFile, testFSF(recIO), cat)

			var got DeletionCandidates
			opts := []ExpireSnapshotsOpt{WithOlderThan(0), WithRetainLast(1)}
			if withConsumer {
				opts = append(opts, WithDeletionCandidateConsumer(func(c DeletionCandidates) {
					got = c
					assert.NotContains(t, tio.files, data1, "cleanup must run before consumers")
				}))
			}

			tx := tbl.NewTransaction()
			require.NoError(t, tx.ExpireSnapshots(t.Context(), opts...))
			committed, err := tx.Commit(t.Context())
			require.NoError(t, err)

			assert.Equal(t, []int64{2}, survivors(committed.Metadata()))
			assert.Positive(t, recIO.totalRemoveCalls())
			for _, removed := range []string{data1, posDel1, man1, delMan1, list1, stats1, oldMetaFile} {
				assert.NotContains(t, tio.files, removed, "default ExpireSnapshots must physically delete %s", removed)
			}
			for _, kept := range []string{data2, man2, list2} {
				assert.Contains(t, tio.files, kept, "retained file %s must remain", kept)
			}
			if withConsumer {
				assert.Equal(t, []int64{1}, got.ExpiredSnapshotIDs)
				assert.Equal(t, []string{data1}, got.DataFiles)
				assert.Equal(t, []string{posDel1}, got.DeleteFiles)
				assert.Equal(t, []string{man1, delMan1}, got.ManifestFiles)
				assert.Equal(t, []string{list1}, got.ManifestListFiles)
				assert.Equal(t, []string{stats1}, got.StatisticsFiles)
				assert.Equal(t, []string{oldMetaFile}, got.MetadataFiles)
			}
		})
	}
}

func TestExpireSnapshotsMetadataOnlyNoOpEmitsEmptyCandidatesWithoutTouchingMetadata(t *testing.T) {
	t.Run("staged no-op does not commit and emits empty candidates", func(t *testing.T) {
		const (
			loc         = "s3://bucket/noop"
			curMetaFile = loc + "/metadata/v1.metadata.json"
			list1       = loc + "/metadata/snap-1.avro"
			man1        = loc + "/metadata/m-1.avro"
			data1       = loc + "/data/file-1.parquet"
		)

		tio := newTrackingIO()
		guardIO := newNoRemoveIO(tio, true)
		m1 := writeManifest(t, tio, 1, 1, man1, data1)
		writeManifestList(t, tio, 1, list1, []iceberg.ManifestFile{m1})

		rawMeta := fmt.Sprintf(`{
		  "format-version": 2,
		  "table-uuid": "eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee",
		  "location": %q,
		  "last-sequence-number": 1,
		  "last-updated-ms": %d,
		  "last-column-id": 1,
		  "current-schema-id": 0,
		  "schemas": [{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"x","required":true,"type":"long"}]}],
		  "default-spec-id": 0,
		  "partition-specs": [{"spec-id":0,"fields":[]}],
		  "last-partition-id": 0,
		  "default-sort-order-id": 0,
		  "sort-orders": [{"order-id":0,"fields":[]}],
		  "current-snapshot-id": 1,
		  "refs": {"main": {"snapshot-id": 1, "type": "branch"}},
		  "snapshots": [{"snapshot-id":1,"sequence-number":1,"timestamp-ms":%d,"manifest-list":%q}]
		}`, loc, time.Now().UnixMilli(), time.Now().UnixMilli(), list1)

		baseMeta, err := ParseMetadataString(rawMeta)
		require.NoError(t, err)
		cat := &metadataLogCatalog{metadata: baseMeta, metadataLoc: curMetaFile, version: 1}
		tbl := New(Identifier{"ns", "tbl"}, baseMeta, curMetaFile, testFSF(guardIO), cat)

		called := 0
		var got DeletionCandidates
		tx := tbl.NewTransaction()
		require.NoError(t, tx.ExpireSnapshots(
			t.Context(),
			WithOlderThan(time.Hour),
			WithRetainLast(10),
			WithMetadataOnly(),
			WithDeletionCandidateConsumer(func(c DeletionCandidates) {
				called++
				got = c
			}),
		))

		out, err := tx.Commit(t.Context())
		require.NoError(t, err)

		assert.Equal(t, 0, cat.commitCalls, "no-op expiration must not commit metadata")
		assert.Equal(t, curMetaFile, out.MetadataLocation())
		assert.Same(t, baseMeta, out.Metadata())
		assert.Equal(t, 0, guardIO.totalRemoveCalls())
		assert.Equal(t, 1, called)
		assert.True(t, got.Empty())
		assert.Empty(t, got.AllFiles())
	})

	t.Run("replay turning expiration into no-op emits empty candidates", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			fs, cat, tbl := newExpireReplayTable(t, nil)
			tbl, s1 := appendOnBranch(t, tbl, MainBranch, "s1")
			tbl, s2 := appendOnBranch(t, tbl, MainBranch, "s2")
			time.Sleep(time.Millisecond)

			guardIO := newNoRemoveIO(fs, true)
			guardedTbl := New(tbl.Identifier(), tbl.Metadata(), tbl.MetadataLocation(), testFSF(guardIO), cat)

			called := 0
			var got DeletionCandidates
			tx := guardedTbl.NewTransaction()
			require.NoError(t, tx.ExpireSnapshots(
				t.Context(),
				WithOlderThan(0),
				WithRetainLast(1),
				WithMetadataOnly(),
				WithDeletionCandidateConsumer(func(c DeletionCandidates) {
					called++
					got = c
				}),
			))

			// Peer tags s1 and appends nothing; inject conflict so tx replans and drops all removals.
			peerUpdate(t, cat, NewSetSnapshotRefUpdate("keep-s1", s1, TagRef, 0, 0, 0))
			cat.failFirst = cat.attempts.Load() + 1

			out, err := tx.Commit(t.Context())
			require.NoError(t, err)
			assert.Equal(t, sortedIDs(s1, s2), survivors(out.Metadata()))
			assert.Equal(t, 1, called)
			assert.True(t, got.Empty())
			assert.Equal(t, 0, guardIO.totalRemoveCalls())
		})
	})
}

func TestExpireSnapshotsMetadataOnlyMultiCommitRollbackAndRetry(t *testing.T) {
	t.Run("multi-commit transaction with append and two metadata-only expirations deduplicates candidates", func(t *testing.T) {
		const (
			list1     = "s3://bucket/meta/snap-1.avro"
			list2     = "s3://bucket/meta/snap-2.avro"
			list3     = "s3://bucket/meta/snap-3.avro"
			manifest1 = "s3://bucket/meta/manifest-1.avro"
			manifest2 = "s3://bucket/meta/manifest-2.avro"
			manifest3 = "s3://bucket/meta/manifest-3.avro"
			data1     = "s3://bucket/data/file-1.parquet"
			data2     = "s3://bucket/data/file-2.parquet"
			data3     = "s3://bucket/data/file-3.parquet"
		)

		tio := newTrackingIO()
		guardIO := newNoRemoveIO(tio, true)
		m1 := writeManifest(t, tio, 1, 1, manifest1, data1)
		m2 := writeManifest(t, tio, 2, 2, manifest2, data2)
		m3 := writeManifest(t, tio, 3, 3, manifest3, data3)
		writeManifestList(t, tio, 1, list1, []iceberg.ManifestFile{m1})
		writeManifestList(t, tio, 2, list2, []iceberg.ManifestFile{m1, m2})
		writeManifestList(t, tio, 3, list3, []iceberg.ManifestFile{m3})

		txn := newThreeSnapshotTxn(t, guardIO, list1, list2, list3)
		var got DeletionCandidates
		require.NoError(t, txn.SetProperties(iceberg.Properties{"note": "multi-op"}))
		require.NoError(t, txn.ExpireSnapshots(
			t.Context(),
			WithOlderThan(0),
			WithRetainLast(2),
			WithMetadataOnly(),
			WithDeletionCandidateConsumer(func(c DeletionCandidates) { got = c }),
		))
		require.NoError(t, txn.ExpireSnapshots(
			t.Context(),
			WithOlderThan(0),
			WithRetainLast(1),
			WithMetadataOnly(),
		))

		committed, err := txn.Commit(t.Context())
		require.NoError(t, err)

		assert.Equal(t, []int64{3}, survivors(committed.Metadata()))
		assert.Equal(t, "multi-op", committed.Properties()["note"])
		assert.Equal(t, 0, guardIO.totalRemoveCalls())
		assert.Equal(t, []int64{1, 2}, got.ExpiredSnapshotIDs)
		assert.Equal(t, []string{data1, data2}, got.DataFiles)
		assert.Equal(t, []string{manifest1, manifest2}, got.ManifestFiles)
		assert.Equal(t, []string{list1, list2}, got.ManifestListFiles)
	})

	t.Run("ref rollback followed by metadata-only expiration excludes rollback target files", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			fs, cat, tbl := newExpireReplayTable(t, nil)
			tbl, s1 := appendOnBranch(t, tbl, MainBranch, "f1")
			tbl, s2 := appendOnBranch(t, tbl, MainBranch, "f2")
			tbl, s3 := appendOnBranch(t, tbl, MainBranch, "f3")
			time.Sleep(time.Millisecond)

			guardIO := newNoRemoveIO(fs, true)
			guardedTbl := New(tbl.Identifier(), tbl.Metadata(), tbl.MetadataLocation(), testFSF(guardIO), cat)

			var got DeletionCandidates
			tx := guardedTbl.NewTransaction()
			require.NoError(t, tx.RollbackToSnapshot(s1))
			require.NoError(t, tx.ExpireSnapshots(
				t.Context(),
				WithOlderThan(0),
				WithRetainLast(1),
				WithMetadataOnly(),
				WithDeletionCandidateConsumer(func(c DeletionCandidates) { got = c }),
			))

			committed, err := tx.Commit(t.Context())
			require.NoError(t, err)

			assert.Equal(t, []int64{s1}, survivors(committed.Metadata()))
			assert.Equal(t, sortedIDs(s2, s3), got.ExpiredSnapshotIDs)
			assert.Equal(t, 0, guardIO.totalRemoveCalls())
			assert.NotContains(t, got.DataFiles, retryCleanupFile(t, "f1").FilePath())
			assert.Contains(t, got.DataFiles, retryCleanupFile(t, "f2").FilePath())
			assert.Contains(t, got.DataFiles, retryCleanupFile(t, "f3").FilePath())
		})
	})

	t.Run("OCC retry replans metadata-only expiration and excludes concurrently tagged snapshot", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			fs, cat, tbl := newExpireReplayTable(t, nil)
			tbl, s1 := appendOnBranch(t, tbl, MainBranch, "f1")
			tbl, s2 := appendOnBranch(t, tbl, MainBranch, "f2")
			tbl, s3 := appendOnBranch(t, tbl, MainBranch, "f3")
			time.Sleep(time.Millisecond)

			guardIO := newNoRemoveIO(fs, true)
			guardedTbl := New(tbl.Identifier(), tbl.Metadata(), tbl.MetadataLocation(), testFSF(guardIO), cat)

			var got DeletionCandidates
			tx := guardedTbl.NewTransaction()
			require.NoError(t, tx.ExpireSnapshots(
				t.Context(),
				WithOlderThan(0),
				WithRetainLast(1),
				WithMetadataOnly(),
				WithDeletionCandidateConsumer(func(c DeletionCandidates) { got = c }),
			))

			// Concurrent peer tags s2 and appends s4 on main.
			peerUpdate(t, cat, NewSetSnapshotRefUpdate("pinned-s2", s2, TagRef, 0, 0, 0))
			s4 := peerAppend(t, fs, cat, MainBranch, "f4")

			committed, err := tx.Commit(t.Context())
			require.NoError(t, err)

			// s2 inherits f1 and s4 inherits f3, so expiring s1 and s3 frees only
			// their manifest lists.
			assert.Equal(t, sortedIDs(s2, s4), survivors(committed.Metadata()))
			assert.Equal(t, sortedIDs(s1, s3), got.ExpiredSnapshotIDs)
			assert.Equal(t, 0, guardIO.totalRemoveCalls())
			for _, liveName := range []string{"f1", "f2", "f3", "f4"} {
				assert.NotContains(t, got.DataFiles, retryCleanupFile(t, liveName).FilePath())
			}
			assert.Len(t, got.ManifestListFiles, 2)
		})
	})

	t.Run("rejected commit does not invoke consumer", func(t *testing.T) {
		const (
			loc   = "s3://bucket/rejected"
			list1 = loc + "/metadata/snap-1.avro"
			list2 = loc + "/metadata/snap-2.avro"
			man1  = loc + "/metadata/m-1.avro"
			man2  = loc + "/metadata/m-2.avro"
			data1 = loc + "/data/file-1.parquet"
			data2 = loc + "/data/file-2.parquet"
		)

		tio := newTrackingIO()
		guardIO := newNoRemoveIO(tio, true)
		m1 := writeManifest(t, tio, 1, 1, man1, data1)
		m2 := writeManifest(t, tio, 2, 2, man2, data2)
		writeManifestList(t, tio, 1, list1, []iceberg.ManifestFile{m1})
		writeManifestList(t, tio, 2, list2, []iceberg.ManifestFile{m2})

		base, err := ParseMetadataString(buildMetaJSON(metaJSONOpts{
			snapshots: fmt.Sprintf(
				`{"snapshot-id":1,"timestamp-ms":1000,"manifest-list":%q},`+
					`{"snapshot-id":2,"parent-snapshot-id":1,"timestamp-ms":2000,"manifest-list":%q}`,
				list1, list2),
		}))
		require.NoError(t, err)
		b, err := MetadataBuilderFromBase(base, "")
		require.NoError(t, err)
		require.NoError(t, b.SetSnapshotRef(MainBranch, 2, BranchRef))
		meta, err := b.Build()
		require.NoError(t, err)

		cat := &metadataLogCatalog{
			metadata:     meta,
			metadataLoc:  loc + "/metadata/v1.metadata.json",
			version:      1,
			rejectCommit: fmt.Errorf("%w: catalog denied", ErrCommitRejected),
		}
		tbl := New(Identifier{"ns", "tbl"}, meta, cat.metadataLoc, testFSF(guardIO), cat)

		called := false
		tx := tbl.NewTransaction()
		require.NoError(t, tx.ExpireSnapshots(
			t.Context(),
			WithOlderThan(0),
			WithRetainLast(1),
			WithMetadataOnly(),
			WithDeletionCandidateConsumer(func(DeletionCandidates) { called = true }),
		))

		_, err = tx.Commit(t.Context())
		require.ErrorIs(t, err, ErrCommitRejected)
		assert.False(t, called)
		assert.Equal(t, 0, guardIO.totalRemoveCalls())
	})
}

func TestExpireSnapshotsCandidateFailureStillRunsCleanup(t *testing.T) {
	const (
		list1     = "s3://bucket/meta/snap-1.avro"
		list2     = "s3://bucket/meta/snap-2.avro"
		list3     = "s3://bucket/meta/snap-3.avro"
		manifest1 = "s3://bucket/meta/manifest-1.avro"
		manifest3 = "s3://bucket/meta/manifest-3.avro"
		data1     = "s3://bucket/data/file-1.parquet"
		data3     = "s3://bucket/data/file-3.parquet"
	)

	tio := newTrackingIO()
	m1 := writeManifest(t, tio, 1, 1, manifest1, data1)
	m3 := writeManifest(t, tio, 3, 3, manifest3, data3)
	writeManifestList(t, tio, 1, list1, []iceberg.ManifestFile{m1})
	writeManifestList(t, tio, 3, list3, []iceberg.ManifestFile{m3})
	tio.files[data1] = []byte("data")

	// list2 is missing, so collecting candidates for snapshot 2 fails.
	txn := newThreeSnapshotTxn(t, tio, list1, list2, list3)
	require.NoError(t, txn.ExpireSnapshots(t.Context(), WithOlderThan(0), WithRetainLast(2)))
	called := false
	require.NoError(t, txn.ExpireSnapshots(
		t.Context(),
		WithOlderThan(0),
		WithRetainLast(1),
		WithPostCommit(false),
		WithDeletionCandidateConsumer(func(DeletionCandidates) { called = true }),
	))

	committed, err := txn.Commit(t.Context())
	require.Error(t, err)
	require.NotNil(t, committed)
	assert.Equal(t, []int64{3}, survivors(committed.Metadata()))
	assert.False(t, called)
	for _, path := range []string{list1, manifest1, data1} {
		assert.NotContains(t, tio.files, path)
	}
	assert.Contains(t, tio.files, list3)
}

// conflictOnceCatalog lands a peer commit and reports a conflict on the first
// CommitTable call.
type conflictOnceCatalog struct {
	*metadataLogCatalog
	conflicted bool
}

func (c *conflictOnceCatalog) CommitTable(ctx context.Context, ident Identifier, reqs []Requirement, updates []Update) (Metadata, string, error) {
	if !c.conflicted {
		c.conflicted = true
		if _, _, err := c.metadataLogCatalog.CommitTable(ctx, ident, nil, []Update{
			NewSetPropertiesUpdate(iceberg.Properties{"peer": "true"}),
		}); err != nil {
			return nil, "", err
		}

		return nil, "", ErrCommitFailed
	}

	return c.metadataLogCatalog.CommitTable(ctx, ident, reqs, updates)
}

func TestCommitRetryDeletesMetadataPrunedFromRefreshedBase(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const metaDir = "s3://bucket/table/metadata/"

		base, err := ParseMetadataString(buildMetaJSON(metaJSONOpts{}))
		require.NoError(t, err)
		b, err := MetadataBuilderFromBase(base, metaDir+"v0.metadata.json")
		require.NoError(t, err)
		require.NoError(t, b.SetProperties(iceberg.Properties{
			MetadataDeleteAfterCommitEnabledKey: "true",
			MetadataPreviousVersionsMaxKey:      "1",
		}))
		meta, err := b.Build()
		require.NoError(t, err)

		tio := newTrackingIO()
		for _, name := range []string{"v0", "v1", "v2"} {
			tio.files[metaDir+name+".metadata.json"] = []byte("{}")
		}

		// The peer commit prunes v0 and writes v2, so the retry prunes v1.
		cat := &conflictOnceCatalog{metadataLogCatalog: &metadataLogCatalog{
			metadata: meta, metadataLoc: metaDir + "v1.metadata.json", version: 1,
		}}
		tbl := New(Identifier{"ns", "tbl"}, meta, cat.metadataLoc, testFSF(tio), cat)

		tx := tbl.NewTransaction()
		require.NoError(t, tx.SetProperties(iceberg.Properties{"note": "retry"}))
		committed, err := tx.Commit(t.Context())
		require.NoError(t, err)
		assert.Equal(t, "true", committed.Properties()["peer"])

		assert.NotContains(t, tio.files, metaDir+"v1.metadata.json")
		assert.Contains(t, tio.files, metaDir+"v0.metadata.json")
		assert.Contains(t, tio.files, metaDir+"v2.metadata.json")
	})
}

func TestExpireSnapshotsMetadataOnlyOptionValidationAndHelpers(t *testing.T) {
	t.Run("WithMetadataOnly conflicts with explicit WithPostCommit(true)", func(t *testing.T) {
		txn := newTransactionWithSnapshotRefs(t)
		err := txn.ExpireSnapshots(t.Context(), WithMetadataOnly(), WithPostCommit(true))
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)

		txn2 := newTransactionWithSnapshotRefs(t)
		err = txn2.ExpireSnapshots(t.Context(), WithPostCommit(true), WithMetadataOnly())
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)

		// The last WithPostCommit wins, wherever WithMetadataOnly appears.
		txn3 := newTransactionWithSnapshotRefs(t)
		require.NoError(t, txn3.ExpireSnapshots(t.Context(), WithMetadataOnly(), WithPostCommit(true), WithPostCommit(false)))
	})

	t.Run("WithMetadataOnly conflicts with a deleting expiration in the same transaction", func(t *testing.T) {
		for _, opts := range [][2][]ExpireSnapshotsOpt{
			{nil, {WithMetadataOnly()}},
			{{WithMetadataOnly()}, nil},
		} {
			txn := newTransactionWithSnapshotRefs(t)
			require.NoError(t, txn.ExpireSnapshots(t.Context(), opts[0]...))
			staged := len(txn.meta.updates)
			require.ErrorIs(t, txn.ExpireSnapshots(t.Context(), opts[1]...), iceberg.ErrInvalidArgument)
			assert.Len(t, txn.meta.updates, staged)
			require.NoError(t, txn.ExpireSnapshots(t.Context(), WithPostCommit(false)))
		}
	})

	t.Run("WithMetadataOnly with WithPostCommit(false) and without consumer skips manifest reads", func(t *testing.T) {
		const (
			list1 = "s3://bucket/meta/snap-1.avro"
			list2 = "s3://bucket/meta/snap-2.avro"
			list3 = "s3://bucket/meta/snap-3.avro"
		)
		tio := newTrackingIO()
		guardIO := newNoRemoveIO(tio, true)
		txn := newThreeSnapshotTxn(t, guardIO, list1, list2, list3)

		// Manifest list files don't even exist in tio; without a consumer,
		// metadata-only expiration should commit cleanly without opening them.
		require.NoError(t, txn.ExpireSnapshots(
			t.Context(),
			WithOlderThan(0),
			WithRetainLast(1),
			WithMetadataOnly(),
			WithPostCommit(false),
			WithDeletionCandidateConsumer(nil),
		))
		committed, err := txn.Commit(t.Context())
		require.NoError(t, err)
		assert.Equal(t, []int64{3}, survivors(committed.Metadata()))
		assert.Equal(t, 0, guardIO.totalRemoveCalls())
		assert.Empty(t, guardIO.openCount)
	})

	t.Run("DeletionCandidates Empty and AllFiles are deduplicated and sorted", func(t *testing.T) {
		var empty DeletionCandidates
		assert.True(t, empty.Empty())
		assert.Nil(t, empty.AllFiles())

		c := DeletionCandidates{
			ExpiredSnapshotIDs: []int64{1, 2},
			DataFiles:          []string{"s3://b/d2.parquet", "s3://b/d1.parquet"},
			DeleteFiles:        []string{"s3://b/del1.parquet"},
			ManifestFiles:      []string{"s3://b/m1.avro"},
			ManifestListFiles:  []string{"s3://b/ml1.avro"},
			StatisticsFiles:    []string{"s3://b/s1.puffin"},
			MetadataFiles:      []string{"s3://b/v0.metadata.json", "s3://b/d1.parquet", ""},
		}
		assert.False(t, c.Empty())
		assert.Equal(t, []string{
			"s3://b/d1.parquet",
			"s3://b/d2.parquet",
			"s3://b/del1.parquet",
			"s3://b/m1.avro",
			"s3://b/ml1.avro",
			"s3://b/s1.puffin",
			"s3://b/v0.metadata.json",
		}, c.AllFiles())
	})
}
