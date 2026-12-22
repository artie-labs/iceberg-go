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
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
)

// ErrCloneUnsupported is returned when a source table or snapshot uses a
// format-specific feature or state that cannot be safely zero-copy cloned
// without risking silent delete loss or row corruption.
var ErrCloneUnsupported = errors.New("unsupported snapshot clone feature")

type cloneLiveEntry struct {
	content iceberg.ManifestContent
	specID  int
	schema  *iceberg.Schema
	dataSeq int64
	fileSeq *int64
	file    iceberg.DataFile
}

func readLiveSourceEntries(
	ctx context.Context,
	srcFS iceio.IO,
	m iceberg.ManifestFile,
	dstFormatVersion int,
) ([]cloneLiveEntry, error) {
	specID := int(m.PartitionSpecID())
	manifestContent := m.ManifestContent()
	var entries []cloneLiveEntry

	f, err := srcFS.Open(ctx, m.FilePath())
	if err != nil {
		return nil, fmt.Errorf("read source manifest %q: %w", m.FilePath(), err)
	}
	defer f.Close()

	rd, err := iceberg.NewManifestReader(m, f)
	if err != nil {
		return nil, fmt.Errorf("read source manifest %q: %w", m.FilePath(), err)
	}
	defer rd.Close()

	manifestSchema, err := rd.Schema()
	if err != nil {
		return nil, fmt.Errorf("read source manifest %q schema: %w", m.FilePath(), err)
	}

	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		entry, err := rd.ReadEntry()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read source manifest %q: %w", m.FilePath(), err)
		}
		if entry.Status() == iceberg.EntryStatusDELETED {
			continue
		}

		df := entry.DataFile()
		if df == nil {
			return nil, fmt.Errorf("%w: manifest %q contains nil data file", ErrInvalidMetadata, m.FilePath())
		}

		// Validate content compatibility with destination format version.
		switch df.ContentType() {
		case iceberg.EntryContentData:
			if manifestContent != iceberg.ManifestContentData {
				return nil, fmt.Errorf("%w: data file %q found in delete manifest %q",
					ErrInvalidMetadata, df.FilePath(), m.FilePath())
			}
		case iceberg.EntryContentPosDeletes:
			if dstFormatVersion < 2 {
				return nil, fmt.Errorf("%w: position delete file %q requires format version >= 2 (destination is v%d)",
					ErrCloneUnsupported, df.FilePath(), dstFormatVersion)
			}
			if IsDeletionVector(df) {
				if dstFormatVersion < 3 {
					return nil, fmt.Errorf("%w: deletion vector %q requires format version >= 3 (destination is v%d)",
						ErrCloneUnsupported, df.FilePath(), dstFormatVersion)
				}
				ref := df.ReferencedDataFile()
				offset := df.ContentOffset()
				size := df.ContentSizeInBytes()
				if ref == nil || *ref == "" || offset == nil || *offset < 0 || size == nil || *size <= 0 {
					return nil, fmt.Errorf("%w: deletion vector %q is missing required reference/offset/size metadata",
						ErrInvalidMetadata, df.FilePath())
				}
			} else if dstFormatVersion >= 3 {
				return nil, fmt.Errorf("%w: non-DV position delete file %q cannot be added to v%d destination manifests (Iceberg v3 requires deletion vectors)",
					ErrCloneUnsupported, df.FilePath(), dstFormatVersion)
			}
		case iceberg.EntryContentEqDeletes:
			if dstFormatVersion < 2 {
				return nil, fmt.Errorf("%w: equality delete file %q requires format version >= 2 (destination is v%d)",
					ErrCloneUnsupported, df.FilePath(), dstFormatVersion)
			}
			if len(df.EqualityFieldIDs()) == 0 {
				return nil, fmt.Errorf("%w: equality delete file %q has no equality field IDs",
					ErrInvalidMetadata, df.FilePath())
			}
		default:
			return nil, fmt.Errorf("%w: unsupported manifest entry content type %v in %q",
				ErrCloneUnsupported, df.ContentType(), m.FilePath())
		}

		dataSeq := entry.DataSequenceNumber()
		if dstFormatVersion >= 2 {
			if dataSeq < 0 {
				if m.SequenceNumber() >= 0 {
					dataSeq = m.SequenceNumber()
				} else {
					return nil, fmt.Errorf("%w: live entry %q in manifest %q has unresolved data sequence number",
						ErrInvalidMetadata, df.FilePath(), m.FilePath())
				}
			}
		} else {
			dataSeq = 0
		}

		entries = append(entries, cloneLiveEntry{
			content: manifestContent,
			specID:  specID,
			schema:  manifestSchema,
			dataSeq: dataSeq,
			fileSeq: entry.FileSequenceNumber(),
			file:    df,
		})
	}

	return entries, nil
}

// resolveCloneEntrySchema selects the destination schema to encode a cloned
// manifest entry's partition tuple with. When the source manifest's own schema
// ID exists in destination metadata, it verifies content parity and uses that
// historical schema so type-promoted partition columns (e.g. int -> long)
// retain their original Avro partition encoding. Otherwise it falls back to
// fallbackSchema only if every non-void partition source field has an identical
// primitive type.
func resolveCloneEntrySchema(
	meta *MetadataBuilder,
	manifestSchema *iceberg.Schema,
	fallbackSchema *iceberg.Schema,
	spec iceberg.PartitionSpec,
) (*iceberg.Schema, error) {
	if manifestSchema == nil {
		return fallbackSchema, nil
	}
	if dstSchema, err := meta.GetSchemaByID(manifestSchema.ID); err == nil && dstSchema != nil {
		if !schemasEqualForParity(manifestSchema, dstSchema) {
			return nil, fmt.Errorf("%w: destination schema %d does not match source manifest schema %d",
				iceberg.ErrInvalidArgument, dstSchema.ID, manifestSchema.ID)
		}

		return dstSchema, nil
	}
	for _, f := range spec.Fields() {
		if _, isVoid := f.Transform.(iceberg.VoidTransform); isVoid {
			continue
		}
		for _, sourceID := range f.SourceIDs {
			srcField, srcOK := manifestSchema.FindFieldByID(sourceID)
			fbField, fbOK := fallbackSchema.FindFieldByID(sourceID)
			if !srcOK || !fbOK || !srcField.Type.Equals(fbField.Type) {
				return nil, fmt.Errorf("%w: destination lacks historical schema %d matching partition source field %d type (%v vs %v)",
					iceberg.ErrInvalidArgument, manifestSchema.ID, sourceID, srcField.Type, fbField.Type)
			}
		}
	}

	return fallbackSchema, nil
}

func findSchemaByID(schemas []*iceberg.Schema, id int) *iceberg.Schema {
	for _, s := range schemas {
		if s != nil && s.ID == id {
			return s
		}
	}

	return nil
}

// resolveSchemaForPartitionSpec returns a schema from meta that contains every
// non-void source column referenced by spec, preferring the current schema and
// otherwise selecting the highest-ID historical schema that matches. This
// ensures rewritten historical manifests encode partition tuples with their true
// primitive types rather than nulling dropped-column partition fields.
func resolveSchemaForPartitionSpec(meta *MetadataBuilder, spec iceberg.PartitionSpec) *iceberg.Schema {
	return resolveSchemaForPartitionSpecInList(meta.schemaList, meta.CurrentSchema(), spec)
}

func resolveSchemaForPartitionSpecInList(schemas []*iceberg.Schema, cur *iceberg.Schema, spec iceberg.PartitionSpec) *iceberg.Schema {
	if cur != nil && schemaContainsSpecSources(cur, spec) {
		return cur
	}

	var best *iceberg.Schema
	for _, s := range schemas {
		if s == nil || (cur != nil && s.ID == cur.ID) {
			continue
		}
		if schemaContainsSpecSources(s, spec) && (best == nil || s.ID > best.ID) {
			best = s
		}
	}
	if best != nil {
		return best
	}

	return cur
}

func schemaContainsSpecSources(schema *iceberg.Schema, spec iceberg.PartitionSpec) bool {
	for _, f := range spec.Fields() {
		if _, isVoid := f.Transform.(iceberg.VoidTransform); isVoid {
			continue
		}
		for _, sourceID := range f.SourceIDs {
			if _, ok := schema.FindFieldByID(sourceID); !ok {
				return false
			}
		}
	}

	return true
}
