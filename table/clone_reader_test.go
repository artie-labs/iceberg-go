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
	"testing"

	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func writeTestCloneManifest(
	t *testing.T,
	memFS *iceio.MemFS,
	path string,
	version int,
	content iceberg.ManifestContent,
	spec iceberg.PartitionSpec,
	schema *iceberg.Schema,
	snapshotID int64,
	manifestSeqNum int64,
	entries []iceberg.ManifestEntry,
) iceberg.ManifestFile {
	t.Helper()

	var buf bytes.Buffer
	opts := []iceberg.ManifestWriterOption{iceberg.WithManifestWriterContent(content)}
	w, err := iceberg.NewManifestWriter(version, &buf, spec, schema, snapshotID, opts...)
	require.NoError(t, err)

	for _, e := range entries {
		switch e.Status() {
		case iceberg.EntryStatusADDED:
			require.NoError(t, w.Add(e))
		case iceberg.EntryStatusEXISTING:
			require.NoError(t, w.Existing(e))
		case iceberg.EntryStatusDELETED:
			require.NoError(t, w.Delete(e))
		default:
			t.Fatalf("unexpected manifest entry status %v", e.Status())
		}
	}
	require.NoError(t, w.Close())
	require.NoError(t, memFS.WriteFile(t.Context(), path, buf.Bytes()))

	mf := iceberg.NewManifestBuilder(version, path, int64(buf.Len()), int32(spec.ID()), snapshotID).
		Content(content).
		SequenceNumber(manifestSeqNum, manifestSeqNum).
		Build()

	return mf
}

func mustBuildTestDataFile(
	t *testing.T,
	content iceberg.ManifestEntryContent,
	path string,
	format iceberg.FileFormat,
	configure func(*iceberg.DataFileBuilder),
) iceberg.DataFile {
	t.Helper()

	b, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, content, path, format, nil, nil, nil, 10, 128)
	require.NoError(t, err)
	if configure != nil {
		configure(b)
	}

	return b.Build()
}

func TestReadLiveSourceEntriesFormatAndSequenceResolution(t *testing.T) {
	ctx := t.Context()
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	spec := *iceberg.UnpartitionedSpec

	t.Run("v2 data manifest skips deleted entries and preserves sequence numbers", func(t *testing.T) {
		memFS := iceio.NewMemFS()
		snapID := int64(101)
		existingSeq := int64(3)
		existingFileSeq := int64(4)
		deletedSeq := int64(2)

		dfAdded := mustBuildTestDataFile(t, iceberg.EntryContentData, "mem://src/data/added.parquet", iceberg.ParquetFile, nil)
		dfExisting := mustBuildTestDataFile(t, iceberg.EntryContentData, "mem://src/data/existing.parquet", iceberg.ParquetFile, nil)
		dfDeleted := mustBuildTestDataFile(t, iceberg.EntryContentData, "mem://src/data/deleted.parquet", iceberg.ParquetFile, nil)

		mf := writeTestCloneManifest(t, memFS, "mem://src/metadata/m-v2-data.avro", 2, iceberg.ManifestContentData, spec, schema, snapID, 7, []iceberg.ManifestEntry{
			iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapID, nil, nil, dfAdded),
			iceberg.NewManifestEntry(iceberg.EntryStatusEXISTING, &snapID, &existingSeq, &existingFileSeq, dfExisting),
			iceberg.NewManifestEntry(iceberg.EntryStatusDELETED, &snapID, &deletedSeq, &deletedSeq, dfDeleted),
		})

		got, err := readLiveSourceEntries(ctx, memFS, mf, 2)
		require.NoError(t, err)
		require.Len(t, got, 2)

		assert.Equal(t, iceberg.ManifestContentData, got[0].content)
		assert.Equal(t, dfAdded.FilePath(), got[0].file.FilePath())
		assert.Equal(t, int64(7), got[0].dataSeq)
		require.NotNil(t, got[0].fileSeq)
		assert.Equal(t, int64(7), *got[0].fileSeq)

		assert.Equal(t, dfExisting.FilePath(), got[1].file.FilePath())
		assert.Equal(t, int64(3), got[1].dataSeq)
		require.NotNil(t, got[1].fileSeq)
		assert.Equal(t, int64(4), *got[1].fileSeq)
	})

	t.Run("v1 destination forces dataSeq to zero and clears fileSeq", func(t *testing.T) {
		memFS := iceio.NewMemFS()
		snapID := int64(102)
		existingSeq := int64(5)
		existingFileSeq := int64(6)

		df := mustBuildTestDataFile(t, iceberg.EntryContentData, "mem://src/data/v2-to-v1.parquet", iceberg.ParquetFile, nil)
		mf := writeTestCloneManifest(t, memFS, "mem://src/metadata/m-v2-to-v1.avro", 2, iceberg.ManifestContentData, spec, schema, snapID, 8, []iceberg.ManifestEntry{
			iceberg.NewManifestEntry(iceberg.EntryStatusEXISTING, &snapID, &existingSeq, &existingFileSeq, df),
		})

		got, err := readLiveSourceEntries(ctx, memFS, mf, 1)
		require.NoError(t, err)
		require.Len(t, got, 1)
		assert.Equal(t, int64(0), got[0].dataSeq)
		assert.Nil(t, got[0].fileSeq)
	})

	t.Run("v1 source manifest resolves zero sequence number for v2 destination", func(t *testing.T) {
		memFS := iceio.NewMemFS()
		snapID := int64(103)

		df := mustBuildTestDataFile(t, iceberg.EntryContentData, "mem://src/data/v1.parquet", iceberg.ParquetFile, nil)
		mf := writeTestCloneManifest(t, memFS, "mem://src/metadata/m-v1.avro", 1, iceberg.ManifestContentData, spec, schema, snapID, 0, []iceberg.ManifestEntry{
			iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapID, nil, nil, df),
		})

		got, err := readLiveSourceEntries(ctx, memFS, mf, 2)
		require.NoError(t, err)
		require.Len(t, got, 1)
		assert.Equal(t, int64(0), got[0].dataSeq)
	})

	t.Run("existing entry without a sequence number is not given the manifest's", func(t *testing.T) {
		memFS := iceio.NewMemFS()
		snapID := int64(104)

		// v1 manifests hold no sequence numbers, so this entry has none to read.
		df := mustBuildTestDataFile(t, iceberg.EntryContentData, "mem://src/data/unset-seq.parquet", iceberg.ParquetFile, nil)
		v1 := writeTestCloneManifest(t, memFS, "mem://src/metadata/m-unset-seq.avro", 1, iceberg.ManifestContentData, spec, schema, snapID, 0, []iceberg.ManifestEntry{
			iceberg.NewManifestEntry(iceberg.EntryStatusEXISTING, &snapID, nil, nil, df),
		})
		mf := iceberg.NewManifestBuilder(2, v1.FilePath(), v1.Length(), int32(spec.ID()), snapID).
			Content(iceberg.ManifestContentData).
			SequenceNumber(9, 9).
			Build()

		_, err := readLiveSourceEntries(ctx, memFS, mf, 2)
		require.ErrorIs(t, err, ErrInvalidMetadata)
		assert.ErrorContains(t, err, "unresolved data sequence number")
	})

	t.Run("canceled context stops manifest entry reading", func(t *testing.T) {
		memFS := iceio.NewMemFS()
		snapID := int64(105)
		df := mustBuildTestDataFile(t, iceberg.EntryContentData, "mem://src/data/cancel.parquet", iceberg.ParquetFile, nil)
		mf := writeTestCloneManifest(t, memFS, "mem://src/metadata/m-cancel.avro", 2, iceberg.ManifestContentData, spec, schema, snapID, 1, []iceberg.ManifestEntry{
			iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapID, nil, nil, df),
		})

		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()
		_, err := readLiveSourceEntries(canceledCtx, memFS, mf, 2)
		require.ErrorIs(t, err, context.Canceled)
	})
}

func TestReadLiveSourceEntriesDeleteAndDVValidation(t *testing.T) {
	ctx := t.Context()
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	spec := *iceberg.UnpartitionedSpec

	t.Run("position delete accepted on v2, rejected on v1 and v3", func(t *testing.T) {
		memFS := iceio.NewMemFS()
		snapID := int64(201)
		posDel := mustBuildTestDataFile(t, iceberg.EntryContentPosDeletes, "mem://src/data/pos-del.parquet", iceberg.ParquetFile, nil)
		mf := writeTestCloneManifest(t, memFS, "mem://src/metadata/m-pos-del.avro", 2, iceberg.ManifestContentDeletes, spec, schema, snapID, 5, []iceberg.ManifestEntry{
			iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapID, nil, nil, posDel),
		})

		got, err := readLiveSourceEntries(ctx, memFS, mf, 2)
		require.NoError(t, err)
		require.Len(t, got, 1)
		assert.Equal(t, iceberg.ManifestContentDeletes, got[0].content)

		_, err = readLiveSourceEntries(ctx, memFS, mf, 1)
		require.ErrorIs(t, err, ErrCloneUnsupported)

		_, err = readLiveSourceEntries(ctx, memFS, mf, 3)
		require.ErrorIs(t, err, ErrCloneUnsupported)
	})

	t.Run("equality delete accepted on v2/v3, rejected on v1 and when equality field IDs are missing", func(t *testing.T) {
		memFS := iceio.NewMemFS()
		snapID := int64(202)
		eqDel := mustBuildTestDataFile(t, iceberg.EntryContentEqDeletes, "mem://src/data/eq-del.parquet", iceberg.ParquetFile, func(b *iceberg.DataFileBuilder) {
			b.EqualityFieldIDs([]int{1})
		})
		mf := writeTestCloneManifest(t, memFS, "mem://src/metadata/m-eq-del.avro", 2, iceberg.ManifestContentDeletes, spec, schema, snapID, 6, []iceberg.ManifestEntry{
			iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapID, nil, nil, eqDel),
		})

		got, err := readLiveSourceEntries(ctx, memFS, mf, 2)
		require.NoError(t, err)
		require.Len(t, got, 1)

		_, err = readLiveSourceEntries(ctx, memFS, mf, 1)
		require.ErrorIs(t, err, ErrCloneUnsupported)

		badEqDel := mustBuildTestDataFile(t, iceberg.EntryContentEqDeletes, "mem://src/data/eq-del-empty.parquet", iceberg.ParquetFile, nil)
		badMF := writeTestCloneManifest(t, memFS, "mem://src/metadata/m-eq-del-bad.avro", 2, iceberg.ManifestContentDeletes, spec, schema, snapID, 6, []iceberg.ManifestEntry{
			iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapID, nil, nil, badEqDel),
		})
		_, err = readLiveSourceEntries(ctx, memFS, badMF, 2)
		require.ErrorIs(t, err, ErrInvalidMetadata)
	})

	t.Run("deletion vector accepted on v3, rejected on v2 and when metadata is incomplete", func(t *testing.T) {
		memFS := iceio.NewMemFS()
		snapID := int64(203)
		validDV := mustBuildTestDataFile(t, iceberg.EntryContentPosDeletes, "mem://src/data/dv.puffin", iceberg.PuffinFile, func(b *iceberg.DataFileBuilder) {
			b.ReferencedDataFile("mem://src/data/f1.parquet")
			b.ContentOffset(16)
			b.ContentSizeInBytes(64)
		})
		mf := writeTestCloneManifest(t, memFS, "mem://src/metadata/m-dv.avro", 3, iceberg.ManifestContentDeletes, spec, schema, snapID, 7, []iceberg.ManifestEntry{
			iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapID, nil, nil, validDV),
		})

		got, err := readLiveSourceEntries(ctx, memFS, mf, 3)
		require.NoError(t, err)
		require.Len(t, got, 1)

		_, err = readLiveSourceEntries(ctx, memFS, mf, 2)
		require.ErrorIs(t, err, ErrCloneUnsupported)

		cases := []struct {
			name      string
			configure func(*iceberg.DataFileBuilder)
		}{
			{
				name: "missing referenced data file",
				configure: func(b *iceberg.DataFileBuilder) {
					b.ContentOffset(0)
					b.ContentSizeInBytes(32)
				},
			},
			{
				name: "negative content offset",
				configure: func(b *iceberg.DataFileBuilder) {
					b.ReferencedDataFile("mem://src/data/f1.parquet")
					b.ContentOffset(-1)
					b.ContentSizeInBytes(32)
				},
			},
			{
				name: "non-positive content size",
				configure: func(b *iceberg.DataFileBuilder) {
					b.ReferencedDataFile("mem://src/data/f1.parquet")
					b.ContentOffset(0)
					b.ContentSizeInBytes(0)
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				badDV := mustBuildTestDataFile(t, iceberg.EntryContentPosDeletes, "mem://src/data/bad-dv.puffin", iceberg.PuffinFile, tc.configure)
				badMF := writeTestCloneManifest(t, memFS, "mem://src/metadata/m-bad-dv-"+tc.name+".avro", 3, iceberg.ManifestContentDeletes, spec, schema, snapID, 7, []iceberg.ManifestEntry{
					iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapID, nil, nil, badDV),
				})
				_, err := readLiveSourceEntries(ctx, memFS, badMF, 3)
				require.ErrorIs(t, err, ErrInvalidMetadata)
			})
		}
	})
}

func TestResolveCloneEntrySchema(t *testing.T) {
	s0 := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "part", Type: iceberg.PrimitiveTypes.Int32, Required: false},
	)
	s1Promoted := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "part", Type: iceberg.PrimitiveTypes.Int64, Required: false},
	)
	s2SameTypes := iceberg.NewSchema(2,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "part", Type: iceberg.PrimitiveTypes.Int32, Required: false},
		iceberg.NestedField{ID: 3, Name: "extra", Type: iceberg.PrimitiveTypes.String, Required: false},
	)
	s0Mismatch := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "part", Type: iceberg.PrimitiveTypes.String, Required: false},
	)

	partSpec := iceberg.NewPartitionSpec(
		iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1000, Name: "part", Transform: iceberg.IdentityTransform{}},
	)
	voidPtr := &iceberg.VoidTransform{}
	voidSpec := iceberg.NewPartitionSpec(
		iceberg.PartitionField{SourceIDs: []int{99}, FieldID: 1000, Name: "dropped_val", Transform: iceberg.VoidTransform{}},
		iceberg.PartitionField{SourceIDs: []int{100}, FieldID: 1001, Name: "dropped_ptr", Transform: voidPtr},
		iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1002, Name: "part", Transform: iceberg.IdentityTransform{}},
	)

	meta, err := NewMetadata(s0, &partSpec, UnsortedSortOrder, "mem://dst/tbl", iceberg.Properties{PropertyFormatVersion: "2"})
	require.NoError(t, err)
	mb, err := MetadataBuilderFromBase(meta, "")
	require.NoError(t, err)

	t.Run("exact manifest schema ID match returns destination schema", func(t *testing.T) {
		got, err := resolveCloneEntrySchema(mb, s0, s2SameTypes, partSpec)
		require.NoError(t, err)
		assert.Equal(t, s0.ID, got.ID)
	})

	t.Run("manifest schema ID with mismatched content is rejected", func(t *testing.T) {
		_, err := resolveCloneEntrySchema(mb, s0Mismatch, s0, partSpec)
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	})

	t.Run("missing manifest schema ID falls back when non-void source types match (including pointer void transform)", func(t *testing.T) {
		got, err := resolveCloneEntrySchema(mb, s2SameTypes, s0, voidSpec)
		require.NoError(t, err)
		assert.Equal(t, s0.ID, got.ID)
	})

	t.Run("missing manifest schema ID rejects mismatched partition source type", func(t *testing.T) {
		_, err := resolveCloneEntrySchema(mb, s1Promoted, s0, partSpec)
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	})

	t.Run("nil manifestSchema returns fallbackSchema and fails closed when both are nil", func(t *testing.T) {
		got, err := resolveCloneEntrySchema(mb, nil, s0, partSpec)
		require.NoError(t, err)
		assert.Equal(t, s0, got)

		_, err = resolveCloneEntrySchema(mb, nil, nil, partSpec)
		require.ErrorIs(t, err, ErrInvalidMetadata)
	})

	t.Run("schema without a partition source column is rejected", func(t *testing.T) {
		missingSpec := iceberg.NewPartitionSpec(
			iceberg.PartitionField{SourceIDs: []int{3}, FieldID: 1000, Name: "extra", Transform: iceberg.IdentityTransform{}},
		)
		_, err := resolveCloneEntrySchema(mb, s0, s2SameTypes, missingSpec)
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
		assert.ErrorContains(t, err, "schema 0 lacks a source column of partition spec 0")

		_, err = resolveCloneEntrySchema(mb, nil, s0, missingSpec)
		require.ErrorIs(t, err, ErrInvalidMetadata)
	})

	t.Run("resolveSchemaForPartitionSpec reads the builder's schemas", func(t *testing.T) {
		assert.Equal(t, s0.ID, resolveSchemaForPartitionSpec(mb, partSpec).ID)
	})

	t.Run("missing manifest schema ID with nil fallbackSchema fails closed without panic", func(t *testing.T) {
		_, err := resolveCloneEntrySchema(mb, s2SameTypes, nil, partSpec)
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	})
}

func TestResolveSchemaForPartitionSpecInListAndFindSchemaByID(t *testing.T) {
	s0 := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "legacy_part", Type: iceberg.PrimitiveTypes.String, Required: false},
	)
	s1 := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "legacy_part", Type: iceberg.PrimitiveTypes.String, Required: false},
		iceberg.NestedField{ID: 3, Name: "extra", Type: iceberg.PrimitiveTypes.Int32, Required: false},
	)
	s2Dropped := iceberg.NewSchema(2,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 3, Name: "extra", Type: iceberg.PrimitiveTypes.Int32, Required: false},
	)

	legacySpec := iceberg.NewPartitionSpec(
		iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1000, Name: "legacy_part", Transform: iceberg.IdentityTransform{}},
	)
	voidPtrSpec := iceberg.NewPartitionSpec(
		iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1000, Name: "dropped_ptr", Transform: &iceberg.VoidTransform{}},
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1001, Name: "id", Transform: iceberg.IdentityTransform{}},
	)
	unmatchedSpec := iceberg.NewPartitionSpec(
		iceberg.PartitionField{SourceIDs: []int{999}, FieldID: 1000, Name: "missing", Transform: iceberg.IdentityTransform{}},
	)

	t.Run("selects highest-ID historical schema when current schema dropped source column", func(t *testing.T) {
		got := resolveSchemaForPartitionSpecInList([]*iceberg.Schema{s0, nil, s1, s2Dropped}, s2Dropped, legacySpec)
		require.NotNil(t, got)
		assert.Equal(t, 1, got.ID)
	})

	t.Run("prefers current schema when pointer VoidTransform is the only missing source", func(t *testing.T) {
		got := resolveSchemaForPartitionSpecInList([]*iceberg.Schema{s0, s1, s2Dropped}, s2Dropped, voidPtrSpec)
		require.NotNil(t, got)
		assert.Equal(t, 2, got.ID)
	})

	t.Run("falls back to current schema when no schema contains spec sources", func(t *testing.T) {
		got := resolveSchemaForPartitionSpecInList([]*iceberg.Schema{s0, s1, s2Dropped}, s2Dropped, unmatchedSpec)
		require.NotNil(t, got)
		assert.Equal(t, 2, got.ID)
	})

	t.Run("findSchemaByID skips nil entries and handles missing ID", func(t *testing.T) {
		assert.Equal(t, s1, findSchemaByID([]*iceberg.Schema{nil, s0, s1}, 1))
		assert.Nil(t, findSchemaByID([]*iceberg.Schema{nil, s0}, 99))
	})
}
