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
	"maps"
	"slices"

	"golang.org/x/sync/errgroup"

	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
)

// ErrBranchMergeConflict is returned by [Transaction.MergeBranch] when two
// diverged branches cannot be merged safely at the file level without reading
// rows (overlapping removals, duplicate additions, position deletes targeting
// removed files, concurrent equality deletes, incomplete ancestry, or v3
// row-lineage conflicts).
var ErrBranchMergeConflict = errors.New("branch merge conflict")

// MergeBranchResult describes the outcome of [Transaction.MergeBranch].
type MergeBranchResult struct {
	FastForwarded      bool
	BaseSnapshotID     int64
	SourceSnapshotID   int64
	TargetSnapshotID   int64
	AddedDataFiles     int
	RemovedDataFiles   int
	AddedDeleteFiles   int
	RemovedDeleteFiles int
}

// MergeBranch merges changes from source into target at the file level without
// reading any data or delete file rows. Source is never modified.
//
// Both refs must be branches (an uninitialized main branch may fast-forward to
// source). Tags, missing branches, and self-merges return
// iceberg.ErrInvalidArgument. If source is already an ancestor of target, no
// snapshot is staged and both refs are pinned. If target has no snapshot yet or
// is an ancestor of source, target is fast-forwarded via
// [Transaction.FastForwardBranch]. Otherwise, file-level deltas from the lowest
// common ancestor are computed from manifests only, conflicts fail closed with
// [ErrBranchMergeConflict], and disjoint deltas are staged onto target
// (OpAppend for pure additions, OpOverwrite otherwise) with both refs pinned.
// For non-main targets, prefer [Table.NewTransactionOnBranch].
func (t *Transaction) MergeBranch(ctx context.Context, target, source string, snapshotProps iceberg.Properties) (*MergeBranchResult, error) {
	if err := t.checkActive(); err != nil {
		return nil, err
	}
	meta, err := t.txnMeta()
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if target == "" || source == "" {
		return nil, fmt.Errorf("%w: target and source branch names must not be empty", iceberg.ErrInvalidArgument)
	}
	if target == source {
		return nil, fmt.Errorf("%w: cannot merge branch %q into itself", iceberg.ErrInvalidArgument, target)
	}
	sourceSnap, err := resolveBranchSnapshot(meta, source, "source", false)
	if err != nil {
		return nil, err
	}
	targetSnap, err := resolveBranchSnapshot(meta, target, "target", target == MainBranch)
	if err != nil {
		return nil, err
	}
	if targetSnap == nil {
		if err := t.FastForwardBranch(target, source); err != nil {
			return nil, err
		}

		return &MergeBranchResult{FastForwarded: true, SourceSnapshotID: sourceSnap.SnapshotID, TargetSnapshotID: sourceSnap.SnapshotID}, nil
	}

	lookup := func(id int64) *Snapshot { s, _ := meta.SnapshotByID(id); return s }
	reqs := []Requirement{
		assertBranchRefSnapshotID(target, t.baseRefSnapshotID(target)),
		AssertRefSnapshotID(source, t.baseRefSnapshotID(source)),
	}
	pins := t.refsToPinForSnapshot(sourceSnap.SnapshotID, target, source)

	// Step 1: already merged (no-op) or fast-forward.
	if IsAncestorOf(targetSnap.SnapshotID, sourceSnap.SnapshotID, lookup) {
		if err := t.applyPinned(nil, reqs, pins); err != nil {
			return nil, err
		}

		return &MergeBranchResult{BaseSnapshotID: sourceSnap.SnapshotID, SourceSnapshotID: sourceSnap.SnapshotID, TargetSnapshotID: targetSnap.SnapshotID}, nil
	}
	if IsAncestorOf(sourceSnap.SnapshotID, targetSnap.SnapshotID, lookup) {
		if err := t.FastForwardBranch(target, source); err != nil {
			return nil, err
		}

		return &MergeBranchResult{FastForwarded: true, BaseSnapshotID: targetSnap.SnapshotID, SourceSnapshotID: sourceSnap.SnapshotID, TargetSnapshotID: sourceSnap.SnapshotID}, nil
	}

	// Step 2: resolve lowest common ancestor; fail closed if missing, incomplete, or v3.
	lca, err := findCommonAncestor(target, targetSnap.SnapshotID, source, sourceSnap.SnapshotID, lookup, t.tbl.snapshotHistoryRefsOnly)
	if err != nil {
		return nil, err
	}
	if meta.formatVersion >= 3 {
		return nil, fmt.Errorf("%w: %w: merging diverged v%d branches requires row ID reassignment to preserve row lineage",
			ErrBranchMergeConflict, iceberg.ErrNotImplemented, meta.formatVersion)
	}
	fs, err := t.tbl.fsF(ctx)
	if err != nil {
		return nil, err
	}
	wfs, err := requireWriteFileIO(fs)
	if err != nil {
		return nil, err
	}

	// Step 3: compute file-level deltas from LCA using manifests only.
	lcaManifests, err := t.parentManifests(ctx, *lca, fs)
	if err != nil {
		return nil, fmt.Errorf("read common ancestor snapshot %d manifests: %w", lca.SnapshotID, err)
	}
	sourceDelta, err := computeMergeDelta(ctx, t, fs, lcaManifests, sourceSnap)
	if err != nil {
		return nil, fmt.Errorf("compute source delta (%d -> %d): %w", lca.SnapshotID, sourceSnap.SnapshotID, err)
	}
	targetDelta, err := computeMergeDelta(ctx, t, fs, lcaManifests, targetSnap)
	if err != nil {
		return nil, fmt.Errorf("compute target delta (%d -> %d): %w", lca.SnapshotID, targetSnap.SnapshotID, err)
	}

	// Step 4: fail-closed conflict checks.
	if err := checkMergeBranchConflicts(target, source, sourceDelta, targetDelta); err != nil {
		return nil, err
	}

	// Step 5: apply disjoint source delta onto target.
	addedData, removedData := sortedMergeFiles(sourceDelta.addedData), sortedMergeFiles(sourceDelta.removedData)
	addedDeletes, removedDeletes := sortedMergeFiles(sourceDelta.addedDeletes), sortedMergeFiles(sourceDelta.removedDeletes)
	producer := t.buildMergeProducer(meta, wfs, target, targetSnap.SnapshotID, maps.Clone(snapshotProps), addedData, removedData, addedDeletes, removedDeletes)
	updates, _, err := producer.commit(ctx)
	if err != nil {
		return nil, err
	}
	if err := t.applyPinned(updates, reqs, pins); err != nil {
		return nil, err
	}

	return &MergeBranchResult{
		BaseSnapshotID: lca.SnapshotID, SourceSnapshotID: sourceSnap.SnapshotID, TargetSnapshotID: producer.snapshotID,
		AddedDataFiles: len(addedData), RemovedDataFiles: len(removedData), AddedDeleteFiles: len(addedDeletes), RemovedDeleteFiles: len(removedDeletes),
	}, nil
}

func resolveBranchSnapshot(meta *MetadataBuilder, name, role string, allowMissing bool) (*Snapshot, error) {
	ref, ok := meta.refs[name]
	if !ok {
		if allowMissing {
			return nil, nil
		}

		return nil, fmt.Errorf("%w: %s branch %q does not exist", iceberg.ErrInvalidArgument, role, name)
	}
	if ref.Type != BranchRef {
		return nil, fmt.Errorf("%w: %s ref %q is a %s, not a branch", iceberg.ErrInvalidArgument, role, name, ref.Type)
	}
	snap, err := meta.SnapshotByID(ref.SnapshotID)
	if err != nil {
		return nil, fmt.Errorf("%s branch %q references unknown snapshot %d: %w", role, name, ref.SnapshotID, err)
	}

	return snap, nil
}

func (t *Transaction) buildMergeProducer(
	meta *MetadataBuilder, wfs iceio.WriteFileIO, target string, parentID int64, props iceberg.Properties,
	addedData, removedData, addedDeletes, removedDeletes []iceberg.DataFile,
) *snapshotProducer {
	var producer *snapshotProducer
	if len(removedData) == 0 && len(addedDeletes) == 0 && len(removedDeletes) == 0 {
		producer = t.appendSnapshotProducer(meta, wfs, props)
	} else {
		producer = newOverwriteFilesProducer(OpOverwrite, t, wfs, nil, props)
		producer.setSkipDefaultValidator(true)
	}
	producer.targetBranch, producer.parentSnapshotID = target, parentID
	for _, df := range removedData {
		producer.deleteDataFile(df)
	}
	for _, df := range addedData {
		producer.appendDataFile(df)
	}
	for _, df := range addedDeletes {
		producer.appendDeleteFile(df)
	}
	for _, df := range removedDeletes {
		if IsDeletionVector(df) {
			producer.removeDeletionVector(df)
		} else {
			producer.removeDeleteFile(df)
		}
	}

	return producer
}

func findCommonAncestor(target string, targetID int64, source string, sourceID int64, lookup SnapshotLookup, refsOnly bool) (*Snapshot, error) {
	targetAncestors, targetComplete := AncestorsOfChecked(targetID, lookup)
	sourceAncestors, sourceComplete := AncestorsOfChecked(sourceID, lookup)
	targetSet := make(map[int64]struct{}, len(targetAncestors))
	for _, snap := range targetAncestors {
		targetSet[snap.SnapshotID] = struct{}{}
	}
	for i := range sourceAncestors {
		if _, ok := targetSet[sourceAncestors[i].SnapshotID]; ok {
			return &sourceAncestors[i], nil
		}
	}
	if !targetComplete || !sourceComplete {
		hint := ""
		if refsOnly {
			hint = " (REST snapshot-loading-mode=refs may omit ancestors; reload with snapshot-loading-mode=all)"
		}

		return nil, fmt.Errorf("%w: incomplete snapshot ancestry between target %q (%d) and source %q (%d)%s",
			ErrBranchMergeConflict, target, targetID, source, sourceID, hint)
	}

	return nil, fmt.Errorf("%w: target branch %q (%d) and source branch %q (%d) have no common ancestor",
		ErrBranchMergeConflict, target, targetID, source, sourceID)
}

type mergeFileEntry struct {
	file               iceberg.DataFile
	dataSequenceNumber int64
}

type mergeFileDelta struct {
	addedData, removedData       map[deletionVectorBlobKey]mergeFileEntry
	addedDeletes, removedDeletes map[deletionVectorBlobKey]mergeFileEntry
}

func computeMergeDelta(ctx context.Context, t *Transaction, fs iceio.IO, fromManifests []iceberg.ManifestFile, toSnap *Snapshot) (mergeFileDelta, error) {
	toManifests, err := t.parentManifests(ctx, *toSnap, fs)
	if err != nil {
		return mergeFileDelta{}, err
	}
	fromOnly, toOnly := uniqueSnapshotManifests(slices.Values(fromManifests), slices.Values(toManifests))
	if len(fromOnly) == 0 && len(toOnly) == 0 {
		return mergeFileDelta{}, nil
	}
	fromFiles, err := mergeLiveManifestEntries(ctx, fs, fromOnly)
	if err != nil {
		return mergeFileDelta{}, err
	}
	toFiles, err := mergeLiveManifestEntries(ctx, fs, toOnly)
	if err != nil {
		return mergeFileDelta{}, err
	}
	for key, fromEntry := range fromFiles {
		if toEntry, ok := toFiles[key]; ok {
			if fromEntry.file.ContentType() != toEntry.file.ContentType() {
				return mergeFileDelta{}, fmt.Errorf("%w: content file %q changed type between snapshots", ErrInvalidMetadata, key.path)
			}
			delete(fromFiles, key)
			delete(toFiles, key)
		}
	}
	classify := func(src map[deletionVectorBlobKey]mergeFileEntry) (data, dels map[deletionVectorBlobKey]mergeFileEntry) {
		data, dels = make(map[deletionVectorBlobKey]mergeFileEntry), make(map[deletionVectorBlobKey]mergeFileEntry)
		for k, e := range src {
			if e.file.ContentType() == iceberg.EntryContentData {
				data[k] = e
			} else {
				dels[k] = e
			}
		}

		return data, dels
	}
	removedData, removedDeletes := classify(fromFiles)
	addedData, addedDeletes := classify(toFiles)

	return mergeFileDelta{addedData, removedData, addedDeletes, removedDeletes}, nil
}

// mergeLiveManifestEntries reads full live manifest entries (including column
// statistics and file_path bounds) from manifests without opening data files.
func mergeLiveManifestEntries(ctx context.Context, fs iceio.IO, manifests []iceberg.ManifestFile) (map[deletionVectorBlobKey]mergeFileEntry, error) {
	byManifest := make([][]mergeFileEntry, len(manifests))
	group, gctx := errgroup.WithContext(ctx)
	group.SetLimit(min(8, len(manifests)))
	for i, m := range manifests {
		if gctx.Err() != nil || (!m.HasAddedFiles() && !m.HasExistingFiles()) {
			continue
		}
		group.Go(func() error {
			for entry, err := range m.Entries(gctx, fs, true) {
				if err != nil {
					return fmt.Errorf("manifest %q: %w", m.FilePath(), err)
				}
				byManifest[i] = append(byManifest[i], mergeFileEntry{entry.DataFile(), entry.DataSequenceNumber()})
			}

			return gctx.Err()
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	files := make(map[deletionVectorBlobKey]mergeFileEntry)
	for i, m := range manifests {
		for _, entry := range byManifest[i] {
			key, err := snapshotFileDiffKey(entry.file)
			if err != nil {
				return nil, fmt.Errorf("manifest %q: %w", m.FilePath(), err)
			}
			if _, dup := files[key]; dup {
				return nil, fmt.Errorf("%w: duplicate live content file %q in manifest %q", ErrInvalidMetadata, entry.file.FilePath(), m.FilePath())
			}
			files[key] = entry
		}
	}

	return files, ctx.Err()
}

func checkMergeBranchConflicts(target, source string, sourceDelta, targetDelta mergeFileDelta) error {
	for _, key := range sortedDeltaKeys(sourceDelta.removedData) {
		if _, ok := targetDelta.removedData[key]; ok {
			return fmt.Errorf("%w: data file %q was removed by both %q and %q", ErrBranchMergeConflict, key.path, target, source)
		}
	}
	for _, key := range sortedDeltaKeys(sourceDelta.removedDeletes) {
		if _, ok := targetDelta.removedDeletes[key]; ok {
			return fmt.Errorf("%w: delete file %q was removed by both %q and %q", ErrBranchMergeConflict, key.path, target, source)
		}
	}

	targetPaths := make(map[string]bool, len(targetDelta.addedData)+len(targetDelta.addedDeletes))
	targetDVRefs := make(map[string]string)
	for key := range targetDelta.addedData {
		targetPaths[key.path] = false
	}
	for key, entry := range targetDelta.addedDeletes {
		isDV := IsDeletionVector(entry.file)
		if _, seen := targetPaths[key.path]; !isDV || !seen {
			targetPaths[key.path] = isDV
		}
		if ref := explicitReferencedDataFile(entry.file); isDV && ref != "" {
			targetDVRefs[ref] = entry.file.FilePath()
		}
	}
	for _, key := range sortedDeltaKeys(sourceDelta.addedData) {
		if _, dup := targetPaths[key.path]; dup {
			return fmt.Errorf("%w: file path %q was added by both %q and %q", ErrBranchMergeConflict, key.path, target, source)
		}
	}
	for _, key := range sortedDeltaKeys(sourceDelta.addedDeletes) {
		entry := sourceDelta.addedDeletes[key]
		isDV := IsDeletionVector(entry.file)
		if _, dup := targetDelta.addedDeletes[key]; dup {
			return fmt.Errorf("%w: delete file %q was added by both %q and %q", ErrBranchMergeConflict, key.path, target, source)
		}
		if dvOnly, exists := targetPaths[key.path]; exists && (!isDV || !dvOnly) {
			return fmt.Errorf("%w: file path %q was added by both %q and %q", ErrBranchMergeConflict, key.path, target, source)
		}
		if ref := explicitReferencedDataFile(entry.file); isDV && ref != "" && targetDVRefs[ref] != "" {
			return fmt.Errorf("%w: both %q (%q) and %q (%q) added deletion vectors for data file %q",
				ErrBranchMergeConflict, target, targetDVRefs[ref], source, entry.file.FilePath(), ref)
		}
	}
	if err := checkDeletesAgainstDelta(source, target, sourceDelta, targetDelta); err != nil {
		return err
	}
	if err := checkDeletesAgainstDelta(target, source, targetDelta, sourceDelta); err != nil {
		return err
	}

	// Single merge snapshot assigns one sequence number to all added files;
	// reject if source added an equality delete after an added data file.
	for _, key := range sortedDeltaKeys(sourceDelta.addedDeletes) {
		if eq := sourceDelta.addedDeletes[key]; eq.file.ContentType() == iceberg.EntryContentEqDeletes && eq.dataSequenceNumber >= 0 {
			for _, dataKey := range sortedDeltaKeys(sourceDelta.addedData) {
				if df := sourceDelta.addedData[dataKey]; df.dataSequenceNumber >= 0 && df.dataSequenceNumber < eq.dataSequenceNumber {
					return fmt.Errorf("%w: %q added equality delete %q after data file %q; merging into a single snapshot cannot preserve delete sequence ordering",
						ErrBranchMergeConflict, source, eq.file.FilePath(), df.file.FilePath())
				}
			}
		}
	}

	return nil
}

func checkDeletesAgainstDelta(delBranch, otherBranch string, delDelta, otherDelta mergeFileDelta) error {
	var removedPartitions map[string]struct{}
	for _, key := range sortedDeltaKeys(delDelta.addedDeletes) {
		df := delDelta.addedDeletes[key].file
		if df.ContentType() == iceberg.EntryContentEqDeletes {
			if len(otherDelta.addedData) > 0 {
				return fmt.Errorf("%w: %q added equality delete %q while %q added or replaced data files",
					ErrBranchMergeConflict, delBranch, df.FilePath(), otherBranch)
			}
			continue
		}
		if df.ContentType() != iceberg.EntryContentPosDeletes || len(otherDelta.removedData) == 0 {
			continue
		}
		if ref := referencedDataFilePath(df); ref != "" {
			if _, removed := otherDelta.removedData[deletionVectorBlobKey{path: ref}]; removed {
				return fmt.Errorf("%w: %q added position delete %q referencing data file %q removed on %q",
					ErrBranchMergeConflict, delBranch, df.FilePath(), ref, otherBranch)
			}
			continue
		}
		if removedPartitions == nil {
			removedPartitions = make(map[string]struct{}, len(otherDelta.removedData))
			for _, entry := range otherDelta.removedData {
				pk, err := canonicalPartitionKey(entry.file.SpecID(), dataFilePartition(entry.file))
				if err != nil {
					return err
				}
				removedPartitions[pk] = struct{}{}
			}
		}
		partKey, err := canonicalPartitionKey(df.SpecID(), dataFilePartition(df))
		if err != nil {
			return fmt.Errorf("building partition conflict key for position delete %q (spec %d): %w", df.FilePath(), df.SpecID(), err)
		}
		if _, overlap := removedPartitions[partKey]; overlap {
			return fmt.Errorf("%w: %q added partition-scoped position delete %q overlapping partition of data file removed on %q",
				ErrBranchMergeConflict, delBranch, df.FilePath(), otherBranch)
		}
	}

	return nil
}

func sortedDeltaKeys(m map[deletionVectorBlobKey]mergeFileEntry) []deletionVectorBlobKey {
	keys := slices.Collect(maps.Keys(m))
	slices.SortFunc(keys, func(a, b deletionVectorBlobKey) int {
		return cmp.Or(cmp.Compare(a.path, b.path), cmp.Compare(a.offset, b.offset), cmp.Compare(a.length, b.length))
	})

	return keys
}

func sortedMergeFiles(m map[deletionVectorBlobKey]mergeFileEntry) []iceberg.DataFile {
	keys := sortedDeltaKeys(m)
	files := make([]iceberg.DataFile, len(keys))
	for i, k := range keys {
		files[i] = m[k].file
	}

	return files
}
