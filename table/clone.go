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
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"runtime"
	"slices"
	"sync/atomic"
	"time"

	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/internal"
	"github.com/artie-labs/iceberg-go/internal/uuid"
	iceio "github.com/artie-labs/iceberg-go/io"
	"golang.org/x/sync/errgroup"
)

// ErrCloneUnsupported is returned when a source table or snapshot uses a
// format-specific feature or state that cannot be safely zero-copy cloned
// without risking silent delete loss or row corruption.
var ErrCloneUnsupported = errors.New("unsupported snapshot clone feature")

const (
	defaultCloneMaxEntriesPerManifest = 10_000
	defaultCloneMaxConcurrency        = 8
)

type cloneSnapshotCfg struct {
	snapshotID            *int64
	snapshotProps         iceberg.Properties
	maxEntriesPerManifest int
	maxConcurrency        int
	sourceFS              iceio.IO
}

// CloneSnapshotOption customizes zero-copy snapshot cloning via
// [Transaction.CloneSnapshot].
type CloneSnapshotOption func(*cloneSnapshotCfg)

func newCloneSnapshotCfg(opts []CloneSnapshotOption) cloneSnapshotCfg {
	cfg := cloneSnapshotCfg{
		maxEntriesPerManifest: defaultCloneMaxEntriesPerManifest,
		maxConcurrency:        min(runtime.GOMAXPROCS(0), defaultCloneMaxConcurrency),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	return cfg
}

// WithCloneSnapshotID pins the exact source snapshot ID to clone.
// When omitted, the source table's current snapshot is cloned, or the clone
// succeeds as a no-op if the source table is empty (has no current snapshot).
func WithCloneSnapshotID(snapshotID int64) CloneSnapshotOption {
	return func(cfg *cloneSnapshotCfg) {
		cfg.snapshotID = &snapshotID
	}
}

// WithCloneSnapshotProperties adds custom properties to the cloned snapshot's
// summary metadata.
func WithCloneSnapshotProperties(props iceberg.Properties) CloneSnapshotOption {
	return func(cfg *cloneSnapshotCfg) {
		if len(props) == 0 {
			return
		}
		if cfg.snapshotProps == nil {
			cfg.snapshotProps = iceberg.Properties{}
		}
		maps.Copy(cfg.snapshotProps, props)
	}
}

// WithCloneMaxEntriesPerManifest caps the number of live entries written to a
// single destination manifest before rolling over to a new manifest.
// The default is 10,000; non-positive values are ignored.
func WithCloneMaxEntriesPerManifest(n int) CloneSnapshotOption {
	return func(cfg *cloneSnapshotCfg) {
		if n > 0 {
			cfg.maxEntriesPerManifest = n
		}
	}
}

// WithCloneMaxConcurrency bounds concurrent source manifest reads during
// snapshot cloning. The default is min(GOMAXPROCS, 8); non-positive values are
// ignored.
func WithCloneMaxConcurrency(n int) CloneSnapshotOption {
	return func(cfg *cloneSnapshotCfg) {
		if n > 0 {
			cfg.maxConcurrency = n
		}
	}
}

// WithCloneSourceFS overrides the FileIO used to read source manifest lists
// and manifests. When unset, source.FS(ctx) is used.
func WithCloneSourceFS(fs iceio.IO) CloneSnapshotOption {
	return func(cfg *cloneSnapshotCfg) {
		cfg.sourceFS = fs
	}
}

// CloneSnapshotResult describes the metadata-only clone staged into a
// destination transaction.
type CloneSnapshotResult struct {
	// Empty is true when the source table had no current snapshot and no
	// explicit snapshot ID was requested, leaving the destination table empty.
	Empty bool
	// SourceSnapshotID is the pinned source snapshot ID, or nil when Empty.
	SourceSnapshotID *int64
	// ClonedSnapshotID is the new destination snapshot ID, or nil when Empty.
	ClonedSnapshotID *int64
	// ClonedSequenceNumber is the sequence number assigned to the cloned
	// snapshot (0 for v1 tables or when Empty).
	ClonedSequenceNumber int64
	// DataFileCount is the number of live data files referenced by the clone.
	DataFileCount int64
	// PositionDeleteCount is the number of live Parquet/ORC/Avro position
	// delete files referenced by the clone (excluding deletion vectors).
	PositionDeleteCount int64
	// EqualityDeleteCount is the number of live equality delete files
	// referenced by the clone.
	EqualityDeleteCount int64
	// DeletionVectorCount is the number of live v3 deletion vectors referenced
	// by the clone.
	DeletionVectorCount int64
	// ManifestCount is the number of destination-owned manifests written.
	ManifestCount int
	// WrittenManifestPaths lists every destination-owned manifest file written.
	WrittenManifestPaths []string
	// ManifestListPath is the destination-owned manifest list file written.
	ManifestListPath string
}

type cloneGroupKey struct {
	content  iceberg.ManifestContent
	specID   int
	schemaID int
}

type cloneLiveEntry struct {
	content iceberg.ManifestContent
	specID  int
	schema  *iceberg.Schema
	dataSeq int64
	fileSeq *int64
	file    iceberg.DataFile
}

// cloneManifestBatchWriter writes cloned entries that share a content type,
// partition spec and schema into destination manifests of at most maxEntries
// entries each. Call flush after the last add. After any error, call abort and
// remove every path passed to recordPath, since those files may be incomplete.
// It is not safe for concurrent use.
type cloneManifestBatchWriter struct {
	ctx             context.Context
	dstVersion      int
	wfs             iceio.WriteFileIO
	provider        LocationProvider
	commitUUID      uuid.UUID
	dstSnapshotID   int64
	spec            iceberg.PartitionSpec
	schema          *iceberg.Schema
	content         iceberg.ManifestContent
	maxEntries      int
	manifestCounter *atomic.Int32
	recordPath      func(string)

	wr        *iceberg.ManifestWriter
	out       io.WriteCloser
	counter   *internal.CountingWriter
	path      string
	entries   int
	manifests []iceberg.ManifestFile
}

func (w *cloneManifestBatchWriter) add(entry cloneLiveEntry) error {
	if err := w.ctx.Err(); err != nil {
		return err
	}
	if w.wr == nil {
		if err := w.open(); err != nil {
			return err
		}
	}

	var seqPtr *int64
	if w.dstVersion >= 2 {
		seq := entry.dataSeq
		seqPtr = &seq
	}
	// Preserve DataSequenceNumber verbatim from the source entry so relative
	// data-vs-delete applicability is unchanged. Leave FileSequenceNumber nil
	// because destination manifests are newly written for the clone snapshot
	// and entries inherit the new clone snapshot's sequence number on read.
	me := iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &w.dstSnapshotID, seqPtr, nil, entry.file)
	if err := w.wr.Add(me); err != nil {
		return err
	}
	w.entries++

	if w.entries >= w.maxEntries {
		return w.flush()
	}

	return nil
}

func (w *cloneManifestBatchWriter) open() error {
	fname := newManifestFileName(int(w.manifestCounter.Add(1)), w.commitUUID)
	path := w.provider.NewMetadataLocation(fname)

	out, err := w.wfs.Create(w.ctx, path)
	if err != nil {
		return fmt.Errorf("create destination manifest %q: %w", path, err)
	}
	w.recordPath(path)

	counter := &internal.CountingWriter{W: out}
	wr, err := iceberg.NewManifestWriter(
		w.dstVersion,
		counter,
		w.spec,
		w.schema,
		w.dstSnapshotID,
		iceberg.WithManifestWriterContent(w.content),
		iceberg.WithManifestWriterKeepRowIDs(),
	)
	if err != nil {
		return errors.Join(err, out.Close())
	}

	w.wr = wr
	w.out = out
	w.counter = counter
	w.path = path
	w.entries = 0

	return nil
}

func (w *cloneManifestBatchWriter) flush() error {
	if w.wr == nil {
		return nil
	}

	wr := w.wr
	out := w.out
	counter := w.counter
	path := w.path

	w.wr = nil
	w.out = nil
	w.counter = nil
	w.path = ""
	w.entries = 0

	closeErr := wr.Close()
	outCloseErr := out.Close()
	if err := errors.Join(closeErr, outCloseErr); err != nil {
		return err
	}

	mf, err := wr.ToManifestFile(path, counter.Count, iceberg.WithManifestFileContent(w.content))
	if err != nil {
		return err
	}
	w.manifests = append(w.manifests, mf)

	return nil
}

func (w *cloneManifestBatchWriter) abort() {
	if w.wr != nil {
		_ = w.wr.Close()
		w.wr = nil
	}
	if w.out != nil {
		_ = w.out.Close()
		w.out = nil
	}
}

// CloneSnapshot performs a zero-copy, metadata-only clone of a pinned snapshot
// from source into this destination transaction without reading or copying any
// Parquet data or delete files.
//
// It walks the source snapshot's live data and delete manifest entries (across
// all historical partition specs, including position deletes, equality deletes,
// and v3 deletion vectors), preserves each entry's DataSequenceNumber verbatim
// (while FileSequenceNumber inherits the new clone snapshot's sequence number
// for newly written destination manifests), preserves v3 row lineage IDs,
// writes destination-owned manifests and a destination-owned manifest list
// referencing the original immutable file paths, and stages the initial
// snapshot and branch ref update on t. When any delete files (position deletes,
// equality deletes, or deletion vectors) are imported, the staged snapshot uses
// [OpOverwrite] rather than [OpAppend] so incremental append scans never leak
// deleted rows.
//
// When source has no current snapshot and [WithCloneSnapshotID] is not
// specified, CloneSnapshot is a no-op returning CloneSnapshotResult{Empty: true}.
//
// The clone and source share data and delete files, and neither tracks the
// other's use of them. CloneSnapshot therefore sets [GCEnabledKey] to false on
// the destination, so that expiring its snapshots or purging it cannot delete
// source files; re-enable it only once the clone references no source files.
// The source is not modified: expiring, purging or orphan-cleaning it can still
// delete files that the clone needs.
//
// Cloning a v3 source requires a destination with no snapshots on any branch
// and a next-row-id at or above every imported row ID, as staged by
// [NewStagedMetadataFromSource].
//
// On error or context cancellation, CloneSnapshot removes ONLY destination-owned
// manifest and manifest-list files written during this call and NEVER deletes
// any shared source data, delete, or manifest files.
func (t *Transaction) CloneSnapshot(ctx context.Context, source *Table, opts ...CloneSnapshotOption) (*CloneSnapshotResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := t.checkActive(); err != nil {
		return nil, err
	}
	meta, err := t.txnMeta()
	if err != nil {
		return nil, err
	}
	if source == nil || source.Metadata() == nil {
		return nil, fmt.Errorf("%w: source table is nil", iceberg.ErrInvalidArgument)
	}
	srcMeta := source.Metadata()
	if err := ValidateNonOverlappingLocations(source.Location(), srcMeta.Properties(), meta.loc, meta.props, true); err != nil {
		return nil, err
	}
	if t.planningSnapshot(meta) != nil {
		return nil, fmt.Errorf("%w: destination branch already has a snapshot; snapshot clone requires an empty destination table or branch",
			ErrInvalidOperation)
	}

	if meta.formatVersion < srcMeta.FormatVersion() {
		return nil, fmt.Errorf("%w: cannot clone v%d source table into v%d destination table",
			ErrCloneUnsupported, srcMeta.FormatVersion(), meta.formatVersion)
	}

	cfg := newCloneSnapshotCfg(opts)

	var srcSnap *Snapshot
	if cfg.snapshotID != nil {
		srcSnap = source.SnapshotByID(*cfg.snapshotID)
		if srcSnap == nil {
			return nil, fmt.Errorf("%w: source snapshot %d", ErrSnapshotNotFound, *cfg.snapshotID)
		}
	} else {
		srcSnap = source.CurrentSnapshot()
		if srcSnap == nil {
			return &CloneSnapshotResult{Empty: true}, nil
		}
	}

	// Cloned v3 files keep the source's row IDs, which can repeat the IDs of
	// rows in the destination's other snapshots. If one is committed after this
	// check, it advances next-row-id, so the clone's first-row-id is behind and
	// its commit is rejected.
	if srcMeta.FormatVersion() >= minFormatVersionRowLineage {
		snapshots, err := meta.snapshotsForFullScan()
		if err != nil {
			return nil, err
		}
		if len(snapshots) > 0 {
			return nil, fmt.Errorf("%w: cloning a v%d source requires a destination without snapshots, as row IDs could repeat",
				ErrCloneUnsupported, srcMeta.FormatVersion())
		}
	}

	if srcSnap.KeyID != nil && *srcSnap.KeyID != "" {
		return nil, fmt.Errorf("%w: encrypted manifest list (key-id %q) is not supported for zero-copy clone",
			ErrCloneUnsupported, *srcSnap.KeyID)
	}

	// Always verify full content parity for the current schema so reads against
	// the destination's current schema (columns, types, defaults) cannot diverge
	// from the source even when the snapshot pins an older schema.
	srcCurSchema := srcMeta.CurrentSchema()
	dstCurSchema := meta.CurrentSchema()
	if srcCurSchema == nil || dstCurSchema == nil || !schemasEqualForParity(srcCurSchema, dstCurSchema) {
		return nil, fmt.Errorf("%w: destination current schema does not match source current schema",
			iceberg.ErrInvalidArgument)
	}

	// Verify full schema content parity for the snapshot schema (or current
	// schema when the snapshot carries no schema-id) before writing any files.
	var targetSchemaID int
	if srcSnap.SchemaID != nil {
		srcSnapSchema := findSchemaByID(srcMeta.Schemas(), *srcSnap.SchemaID)
		if srcSnapSchema == nil {
			return nil, fmt.Errorf("%w: source metadata missing schema %d referenced by snapshot %d",
				ErrInvalidMetadata, *srcSnap.SchemaID, srcSnap.SnapshotID)
		}
		dstSnapSchema, err := meta.GetSchemaByID(*srcSnap.SchemaID)
		if err != nil {
			return nil, fmt.Errorf("destination metadata missing source schema %d referenced by snapshot %d: %w",
				*srcSnap.SchemaID, srcSnap.SnapshotID, err)
		}
		if !schemasEqualForParity(srcSnapSchema, dstSnapSchema) {
			return nil, fmt.Errorf("%w: destination schema %d does not match source schema %d content",
				iceberg.ErrInvalidArgument, dstSnapSchema.ID, srcSnapSchema.ID)
		}
		targetSchemaID = *srcSnap.SchemaID
	} else {
		targetSchemaID = dstCurSchema.ID
	}

	srcFS := cfg.sourceFS
	if srcFS == nil {
		srcFS, err = source.FS(ctx)
		if err != nil {
			return nil, fmt.Errorf("resolve source file IO: %w", err)
		}
	}

	dstFS, err := t.tbl.fsF(ctx)
	if err != nil {
		return nil, fmt.Errorf("resolve destination file IO: %w", err)
	}
	dstWFS, err := requireWriteFileIO(dstFS)
	if err != nil {
		return nil, err
	}

	dstProvider, err := t.stagedLocationProvider()
	if err != nil {
		return nil, err
	}

	srcManifests, err := srcSnap.Manifests(ctx, srcFS)
	if err != nil {
		return nil, fmt.Errorf("read source manifest list for snapshot %d: %w", srcSnap.SnapshotID, err)
	}

	// Validate manifest-level compatibility before creating any destination files.
	liveSourceManifests := make([]iceberg.ManifestFile, 0, len(srcManifests))
	specByID := make(map[int]iceberg.PartitionSpec)
	schemaBySpecID := make(map[int]*iceberg.Schema)
	for _, m := range srcManifests {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(m.KeyMetadata()) > 0 {
			return nil, fmt.Errorf("%w: encrypted manifest %q is not supported for zero-copy clone",
				ErrCloneUnsupported, m.FilePath())
		}
		if m.ManifestContent() == iceberg.ManifestContentDeletes && meta.formatVersion < 2 {
			return nil, fmt.Errorf("%w: delete manifest %q cannot be cloned into v%d destination table",
				ErrCloneUnsupported, m.FilePath(), meta.formatVersion)
		}
		if !m.HasAddedFiles() && !m.HasExistingFiles() {
			continue
		}
		specID := int(m.PartitionSpecID())
		if _, ok := specByID[specID]; !ok {
			srcSpec := srcMeta.PartitionSpecByID(specID)
			if srcSpec == nil {
				return nil, fmt.Errorf("%w: source metadata missing partition spec %d referenced by manifest %q",
					ErrInvalidMetadata, specID, m.FilePath())
			}
			dstSpec, err := meta.GetSpecByID(specID)
			if err != nil {
				return nil, fmt.Errorf("destination metadata missing source partition spec %d referenced by manifest %q: %w",
					specID, m.FilePath(), err)
			}
			if !srcSpec.Equals(*dstSpec) {
				return nil, fmt.Errorf("%w: destination partition spec %d does not match source partition spec %d (referenced by manifest %q)",
					iceberg.ErrInvalidArgument, dstSpec.ID(), srcSpec.ID(), m.FilePath())
			}

			srcSpecSchema := resolveSchemaForPartitionSpecInList(srcMeta.Schemas(), srcMeta.CurrentSchema(), *srcSpec)
			dstSpecSchema := resolveSchemaForPartitionSpec(meta, *dstSpec)
			if srcSpecSchema == nil || dstSpecSchema == nil || !schemasEqualForParity(srcSpecSchema, dstSpecSchema) {
				return nil, fmt.Errorf("%w: destination schema for partition spec %d does not match source schema",
					iceberg.ErrInvalidArgument, specID)
			}

			specByID[specID] = *dstSpec
			schemaBySpecID[specID] = dstSpecSchema
		}
		liveSourceManifests = append(liveSourceManifests, m)
	}

	// Track ONLY destination-owned files written by this call so error cleanup
	// can never touch any shared source files.
	var writtenPaths []string
	var writtenManifestPaths []string
	staged := false
	writers := make(map[cloneGroupKey]*cloneManifestBatchWriter)
	defer func() {
		if !staged {
			for _, w := range writers {
				w.abort()
			}
			if len(writtenPaths) > 0 {
				_, _ = removeStagedPaths(context.WithoutCancel(ctx), dstWFS, writtenPaths)
			}
		}
	}()

	recordDestManifest := func(path string) {
		writtenPaths = append(writtenPaths, path)
		writtenManifestPaths = append(writtenManifestPaths, path)
	}

	dstSnapshotID := meta.newSnapshotID()
	commitUUID := uuid.New()
	var manifestCounter atomic.Int32

	var (
		ssc                  SnapshotSummaryCollector
		maxImportedSeq       int64
		maxImportedNextRowID int64
		dataFileCount        int64
		posDeleteCount       int64
		eqDeleteCount        int64
		dvCount              int64
	)
	ssc.setPartitionSummaryLimit(meta.props.GetInt(WritePartitionSummaryLimitKey, WritePartitionSummaryLimitDefault))

	getWriter := func(key cloneGroupKey, entrySchema *iceberg.Schema) *cloneManifestBatchWriter {
		if w, ok := writers[key]; ok {
			return w
		}
		w := &cloneManifestBatchWriter{
			ctx:             ctx,
			dstVersion:      meta.formatVersion,
			wfs:             dstWFS,
			provider:        dstProvider,
			commitUUID:      commitUUID,
			dstSnapshotID:   dstSnapshotID,
			spec:            specByID[key.specID],
			schema:          entrySchema,
			content:         key.content,
			maxEntries:      cfg.maxEntriesPerManifest,
			manifestCounter: &manifestCounter,
			recordPath:      recordDestManifest,
		}
		writers[key] = w

		return w
	}

	// Stream source manifests in bounded windows so concurrency and memory stay
	// bounded while honoring context cancellation cleanly.
	for window := range slices.Chunk(liveSourceManifests, cfg.maxConcurrency) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		windowEntries := make([][]cloneLiveEntry, len(window))
		g, gctx := errgroup.WithContext(ctx)
		for i, m := range window {
			g.Go(func() error {
				entries, err := readLiveSourceEntries(gctx, srcFS, m, meta.formatVersion)
				if err != nil {
					return err
				}
				windowEntries[i] = entries

				return nil
			})
		}
		if err := g.Wait(); err != nil {
			return nil, err
		}

		for _, entries := range windowEntries {
			for _, entry := range entries {
				if err := ctx.Err(); err != nil {
					return nil, err
				}

				if meta.formatVersion >= 2 {
					maxImportedSeq = max(maxImportedSeq, entry.dataSeq)
					if entry.fileSeq != nil {
						maxImportedSeq = max(maxImportedSeq, *entry.fileSeq)
					}
				}

				df := entry.file
				switch df.ContentType() {
				case iceberg.EntryContentData:
					dataFileCount++
					if meta.formatVersion >= minFormatVersionRowLineage {
						if firstRowID := df.FirstRowID(); firstRowID != nil {
							if *firstRowID < 0 || df.Count() < 0 {
								return nil, fmt.Errorf("%w: data file %q has invalid row lineage (first_row_id=%d, record_count=%d)",
									ErrInvalidRowLineage, df.FilePath(), *firstRowID, df.Count())
							}
							if df.Count() > math.MaxInt64-*firstRowID {
								return nil, fmt.Errorf("%w: data file %q row lineage overflows int64",
									ErrInvalidRowLineage, df.FilePath())
							}
							maxImportedNextRowID = max(maxImportedNextRowID, *firstRowID+df.Count())
						}
					}
				case iceberg.EntryContentPosDeletes:
					if IsDeletionVector(df) {
						dvCount++
					} else {
						posDeleteCount++
					}
				case iceberg.EntryContentEqDeletes:
					eqDeleteCount++
				}

				entrySchema, err := resolveCloneEntrySchema(meta, entry.schema, schemaBySpecID[entry.specID], specByID[entry.specID])
				if err != nil {
					return nil, err
				}
				key := cloneGroupKey{content: entry.content, specID: entry.specID, schemaID: entrySchema.ID}
				if err := getWriter(key, entrySchema).add(entry); err != nil {
					return nil, err
				}
				if err := ssc.addFile(df, entrySchema, specByID[entry.specID]); err != nil {
					return nil, err
				}
			}
		}
	}

	// Flush writers in deterministic order: data manifests first (by spec ID,
	// then schema ID), then delete manifests (by spec ID, then schema ID).
	keys := slices.Collect(maps.Keys(writers))
	slices.SortFunc(keys, func(a, b cloneGroupKey) int {
		if c := cmp.Compare(a.content, b.content); c != 0 {
			return c
		}
		if c := cmp.Compare(a.specID, b.specID); c != 0 {
			return c
		}

		return cmp.Compare(a.schemaID, b.schemaID)
	})

	var destManifests []iceberg.ManifestFile
	for _, key := range keys {
		w := writers[key]
		if err := w.flush(); err != nil {
			return nil, err
		}
		destManifests = append(destManifests, w.manifests...)
	}

	var dstSequenceNumber int64
	if meta.formatVersion >= 2 {
		seqFloor := max(meta.currentLastSequenceNumber(), maxImportedSeq, srcSnap.SequenceNumber)
		dstSequenceNumber = seqFloor + 1
	}

	var dstFirstRowID int64
	if meta.formatVersion >= minFormatVersionRowLineage {
		dstFirstRowID = meta.currentNextRowID()
		if maxImportedNextRowID > dstFirstRowID {
			return nil, fmt.Errorf("%w: destination next-row-id %d is behind imported v3 row-lineage high-water mark %d",
				ErrCloneUnsupported, dstFirstRowID, maxImportedNextRowID)
		}
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	manifestListName := fmt.Sprintf("snap-%d-0-%s.avro", dstSnapshotID, commitUUID)
	manifestListPath := dstProvider.NewMetadataLocation(manifestListName)
	writtenPaths = append(writtenPaths, manifestListPath)

	addedRows, err := writeManifestListFile(
		ctx,
		dstWFS,
		manifestListPath,
		meta.formatVersion,
		dstSnapshotID,
		dstSequenceNumber,
		dstFirstRowID,
		nil,
		destManifests,
		nil,
	)
	if err != nil {
		return nil, fmt.Errorf("write destination manifest list %q: %w", manifestListPath, err)
	}

	op := OpAppend
	if posDeleteCount > 0 || eqDeleteCount > 0 || dvCount > 0 {
		op = OpOverwrite
	}
	delta := ssc.build()
	maps.Copy(delta, cfg.snapshotProps)
	summary, err := updateSnapshotSummaries(Summary{
		Operation:  op,
		Properties: delta,
	}, nil)
	if err != nil {
		return nil, err
	}
	maps.Copy(summary.Properties, iceberg.EnvironmentContext())

	schemaID := targetSchemaID

	nowMs := max(time.Now().UnixMilli(), meta.lastUpdatedMS)
	snap := Snapshot{
		SnapshotID:       dstSnapshotID,
		ParentSnapshotID: nil,
		SequenceNumber:   dstSequenceNumber,
		TimestampMs:      nowMs,
		ManifestList:     manifestListPath,
		Summary:          &summary,
		SchemaID:         &schemaID,
	}
	if meta.formatVersion >= minFormatVersionRowLineage {
		firstRowID := dstFirstRowID
		snap.FirstRowID = &firstRowID
		snap.AddedRows = &addedRows
	}

	branch := cmp.Or(t.branch, MainBranch)
	updates := []Update{
		// The clone does not own the source's files, so expiring its snapshots
		// or purging it must not delete them.
		NewSetPropertiesUpdate(iceberg.Properties{GCEnabledKey: "false"}),
		NewAddSnapshotUpdate(&snap),
		meta.NewRetainingSnapshotRefUpdate(branch, dstSnapshotID, BranchRef),
	}
	reqs := []Requirement{AssertRefSnapshotID(branch, t.baseRefSnapshotID(branch))}
	if err := t.applyPinned(updates, reqs, []string{branch}); err != nil {
		return nil, err
	}

	staged = true
	t.recordStagedFiles(writtenPaths)

	srcSnapID := srcSnap.SnapshotID
	clonedSnapID := dstSnapshotID

	return &CloneSnapshotResult{
		Empty:                false,
		SourceSnapshotID:     &srcSnapID,
		ClonedSnapshotID:     &clonedSnapID,
		ClonedSequenceNumber: dstSequenceNumber,
		DataFileCount:        dataFileCount,
		PositionDeleteCount:  posDeleteCount,
		EqualityDeleteCount:  eqDeleteCount,
		DeletionVectorCount:  dvCount,
		ManifestCount:        len(destManifests),
		WrittenManifestPaths: writtenManifestPaths,
		ManifestListPath:     manifestListPath,
	}, nil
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
		// ReadEntry already enforces manifest-content vs file-content alignment.
		switch df.ContentType() {
		case iceberg.EntryContentData:
			// Supported across all format versions.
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
		var fileSeq *int64
		if dstFormatVersion >= 2 {
			// manifestEntry.inherit already populates SequenceNumber for ADDED
			// entries and initial-sequence manifests. A remaining negative value
			// indicates an EXISTING entry with an unset sequence number; assigning
			// the manifest's sequence number would make the file look newer than
			// earlier deletes and risk silent delete loss.
			if dataSeq < 0 {
				return nil, fmt.Errorf("%w: live entry %q in manifest %q has unresolved data sequence number",
					ErrInvalidMetadata, df.FilePath(), m.FilePath())
			}
			fileSeq = entry.FileSequenceNumber()
		} else {
			dataSeq = 0
		}

		entries = append(entries, cloneLiveEntry{
			content: manifestContent,
			specID:  specID,
			schema:  manifestSchema,
			dataSeq: dataSeq,
			fileSeq: fileSeq,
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
// primitive type. A schema without a non-void source column is always rejected,
// because its partition value would be written as null.
func resolveCloneEntrySchema(
	meta *MetadataBuilder,
	manifestSchema *iceberg.Schema,
	fallbackSchema *iceberg.Schema,
	spec iceberg.PartitionSpec,
) (*iceberg.Schema, error) {
	if manifestSchema == nil {
		if !schemaContainsSpecSources(fallbackSchema, spec) {
			return nil, fmt.Errorf("%w: missing manifest schema, and no fallback schema has the source columns of partition spec %d",
				ErrInvalidMetadata, spec.ID())
		}

		return fallbackSchema, nil
	}
	if meta != nil {
		if dstSchema, err := meta.GetSchemaByID(manifestSchema.ID); err == nil && dstSchema != nil {
			if !schemasEqualForParity(manifestSchema, dstSchema) {
				return nil, fmt.Errorf("%w: destination schema %d does not match source manifest schema %d",
					iceberg.ErrInvalidArgument, dstSchema.ID, manifestSchema.ID)
			}
			if !schemaContainsSpecSources(dstSchema, spec) {
				return nil, fmt.Errorf("%w: schema %d lacks a source column of partition spec %d",
					iceberg.ErrInvalidArgument, dstSchema.ID, spec.ID())
			}

			return dstSchema, nil
		}
	}
	if fallbackSchema == nil {
		return nil, fmt.Errorf("%w: destination lacks historical schema %d and has no fallback schema for partition spec %d",
			iceberg.ErrInvalidArgument, manifestSchema.ID, spec.ID())
	}
	for _, f := range spec.Fields() {
		if isVoidPartitionTransform(f.Transform) {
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
// otherwise selecting the highest-ID historical schema that matches. If no
// retained schema contains all non-void sources, it falls back to the current
// schema (and resolveCloneEntrySchema rejects any live entry whose partition
// source fields cannot be matched).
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
	if schema == nil {
		return false
	}
	for _, f := range spec.Fields() {
		if isVoidPartitionTransform(f.Transform) {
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

func isVoidPartitionTransform(t iceberg.Transform) bool {
	switch t.(type) {
	case iceberg.VoidTransform, *iceberg.VoidTransform:
		return true
	default:
		return false
	}
}
