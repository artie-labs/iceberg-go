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
	"strconv"
	"strings"

	"golang.org/x/sync/errgroup"

	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
)

// ErrBranchMergeConflict is returned when diverged branches cannot be merged safely from manifests alone.
var ErrBranchMergeConflict = errors.New("branch merge conflict")

// MergeBranchResult describes the outcome of [Transaction.MergeBranch].
type MergeBranchResult struct {
	FastForwarded                                                          bool
	BaseSnapshotID, SourceSnapshotID, TargetSnapshotID                     int64
	AddedDataFiles, RemovedDataFiles, AddedDeleteFiles, RemovedDeleteFiles int
}

// MergeBranch merges source into target at the file level from manifests only
// (zero row reads; row-level key/filter conflicts are not inspected). Diverged
// merges fail closed with [ErrBranchMergeConflict] on file/delete conflicts,
// v3 row lineage, preserved pre-LCA seqnums, or repeated/shared provenance.
func (t *Transaction) MergeBranch(ctx context.Context, target, source string, snapshotProps iceberg.Properties) (*MergeBranchResult, error) {
	base, planning, err := t.planningTransaction()
	if err := cmp.Or(err, ctx.Err()); err != nil {
		return nil, err
	}
	result, err := planning.mergeBranch(ctx, target, source, snapshotProps)
	if err != nil {
		return nil, err
	}
	if err := t.publishPlanning(base, planning, nil, nil); err != nil {
		return nil, err
	}

	return result, nil
}

func (t *Transaction) mergeBranch(ctx context.Context, target, source string, snapshotProps iceberg.Properties) (*MergeBranchResult, error) {
	meta, err := t.txnMeta()
	if err != nil {
		return nil, err
	}
	if target == "" || source == "" || target == source {
		return nil, fmt.Errorf("%w: invalid branch merge %q <- %q", iceberg.ErrInvalidArgument, target, source)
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
		return mergeBranchResult(t.FastForwardBranch(target, source), true, 0, sourceSnap.SnapshotID, sourceSnap.SnapshotID)
	}
	lookup := metaSnapshotLookup(meta)
	reqs, pins := []Requirement{assertBranchRefSnapshotID(target, t.baseRefSnapshotID(target)), AssertRefSnapshotID(source, t.baseRefSnapshotID(source))}, t.refsToPinForSnapshot(sourceSnap.SnapshotID, target, source)
	if IsAncestorOf(targetSnap.SnapshotID, sourceSnap.SnapshotID, lookup) {
		return mergeBranchResult(t.applyPinned(nil, reqs, pins), false, sourceSnap.SnapshotID, sourceSnap.SnapshotID, targetSnap.SnapshotID)
	}
	if IsAncestorOf(sourceSnap.SnapshotID, targetSnap.SnapshotID, lookup) {
		return mergeBranchResult(t.FastForwardBranch(target, source), true, targetSnap.SnapshotID, sourceSnap.SnapshotID, sourceSnap.SnapshotID)
	}
	lca, targetSince, sourceSince, err := findCommonAncestor(target, targetSnap.SnapshotID, source, sourceSnap.SnapshotID, lookup, t.tbl.snapshotHistoryRefsOnly)
	if err != nil {
		return nil, err
	}
	if meta.formatVersion >= 3 {
		return nil, fmt.Errorf("%w: %w: merging diverged v%d branches requires row ID reassignment", ErrBranchMergeConflict, iceberg.ErrNotImplemented, meta.formatVersion)
	}
	sourceApplied, err := checkDisjointApplied(targetSince, sourceSince, lookup, ErrBranchMergeConflict, target, source)
	if err != nil {
		return nil, err
	}
	fs, err := t.tbl.fsF(ctx)
	if err != nil {
		return nil, err
	}
	wfs, err := requireWriteFileIO(fs)
	if err != nil {
		return nil, err
	}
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
	if err := checkMergeBranchConflicts(target, source, meta.formatVersion, lca.SequenceNumber, sourceDelta, targetDelta); err != nil {
		return nil, err
	}
	if len(sourceDelta.added)+len(sourceDelta.removed) == 0 {
		return mergeBranchResult(t.applyPinned(nil, reqs, pins), false, lca.SnapshotID, sourceSnap.SnapshotID, targetSnap.SnapshotID)
	}
	addedData, addedDeletes := splitSortedMergeFiles(sourceDelta.added)
	removedData, removedDeletes := splitSortedMergeFiles(sourceDelta.removed)
	props := make(iceberg.Properties, len(snapshotProps)+1)
	maps.Copy(props, snapshotProps)
	delete(props, "source-snapshot-id")
	delete(props, "wap.id")
	delete(props, "published-wap-id")
	props[mergeAppliedSnapshotIDsProp] = formatSnapshotIDList(sourceApplied)
	producer := t.appendSnapshotProducer(meta, wfs, props)
	if len(removedData)+len(addedDeletes)+len(removedDeletes) > 0 {
		producer = newOverwriteFilesProducer(OpOverwrite, t, wfs, nil, props)
		producer.setSkipDefaultValidator(true)
	}
	producer.targetBranch, producer.parentSnapshotID = target, targetSnap.SnapshotID
	for _, op := range []struct {
		files []iceberg.DataFile
		fn    func(iceberg.DataFile) *snapshotProducer
	}{{removedData, producer.deleteDataFile}, {addedData, producer.appendDataFile}, {addedDeletes, producer.appendDeleteFile}, {removedDeletes, producer.removeDeleteFile}} {
		for _, df := range op.files {
			op.fn(df)
		}
	}
	updates, _, err := producer.commit(ctx)
	if err != nil {
		return nil, err
	}
	if err := t.applyPinned(updates, reqs, pins); err != nil {
		return nil, err
	}

	return &MergeBranchResult{BaseSnapshotID: lca.SnapshotID, SourceSnapshotID: sourceSnap.SnapshotID, TargetSnapshotID: producer.snapshotID, AddedDataFiles: len(addedData), RemovedDataFiles: len(removedData), AddedDeleteFiles: len(addedDeletes), RemovedDeleteFiles: len(removedDeletes)}, nil
}

func mergeBranchResult(err error, ff bool, baseID, srcID, tgtID int64) (*MergeBranchResult, error) {
	if err != nil {
		return nil, err
	}

	return &MergeBranchResult{FastForwarded: ff, BaseSnapshotID: baseID, SourceSnapshotID: srcID, TargetSnapshotID: tgtID}, nil
}

func resolveBranchSnapshot(meta *MetadataBuilder, name, role string, allowMissing bool) (*Snapshot, error) {
	ref, ok := meta.refs[name]
	if !ok && allowMissing {
		return nil, nil
	}
	if !ok || ref.Type != BranchRef {
		return nil, fmt.Errorf("%w: %s ref %q is missing or not a branch", iceberg.ErrInvalidArgument, role, name)
	}
	snap, err := meta.SnapshotByID(ref.SnapshotID)
	if err != nil {
		return nil, fmt.Errorf("%s branch %q references unknown snapshot %d: %w", role, name, ref.SnapshotID, err)
	}

	return snap, nil
}

func findCommonAncestor(target string, targetID int64, source string, sourceID int64, lookup SnapshotLookup, refsOnly bool) (*Snapshot, []Snapshot, []Snapshot, error) {
	targetAncestors, targetComplete := AncestorsOfChecked(targetID, lookup)
	sourceAncestors, sourceComplete := AncestorsOfChecked(sourceID, lookup)
	targetIdx := make(map[int64]int, len(targetAncestors))
	for i, snap := range targetAncestors {
		targetIdx[snap.SnapshotID] = i
	}
	for i := range sourceAncestors {
		if j, ok := targetIdx[sourceAncestors[i].SnapshotID]; ok {
			return &sourceAncestors[i], targetAncestors[:j], sourceAncestors[:i], nil
		}
	}
	if !targetComplete || !sourceComplete {
		return nil, nil, nil, fmt.Errorf("%w: incomplete snapshot ancestry between target %q (%d) and source %q (%d) (refsOnly=%t)", ErrBranchMergeConflict, target, targetID, source, sourceID, refsOnly)
	}

	return nil, nil, nil, fmt.Errorf("%w: target branch %q (%d) and source branch %q (%d) have no common ancestor", ErrBranchMergeConflict, target, targetID, source, sourceID)
}

const mergeAppliedSnapshotIDsProp = "merge-applied-snapshot-ids"

func metaSnapshotLookup(meta *MetadataBuilder) SnapshotLookup {
	return func(id int64) *Snapshot {
		s, _ := meta.SnapshotByID(id)

		return s
	}
}

func setCherryPickAppliedProp(props iceberg.Properties, source *Snapshot, meta *MetadataBuilder) error {
	delete(props, mergeAppliedSnapshotIDsProp)
	applied, err := collectAppliedSnapshots([]Snapshot{*source}, metaSnapshotLookup(meta), ErrInvalidOperation)
	if err != nil {
		return err
	}
	if len(applied) > 1 {
		props[mergeAppliedSnapshotIDsProp] = formatSnapshotIDList(applied)
	}

	return nil
}

func formatSnapshotIDList(ids map[int64]struct{}) string {
	parts := make([]string, 0, len(ids))
	for _, id := range slices.Sorted(maps.Keys(ids)) {
		parts = append(parts, strconv.FormatInt(id, 10))
	}

	return strings.Join(parts, ",")
}

func checkDisjointApplied(targetSnaps, sourceSnaps []Snapshot, lookup SnapshotLookup, sentinel error, target, source string) (map[int64]struct{}, error) {
	sourceApplied, err := collectAppliedSnapshots(sourceSnaps, lookup, sentinel)
	if err != nil {
		return nil, err
	}
	targetApplied, err := collectAppliedSnapshots(targetSnaps, lookup, sentinel)
	if err != nil {
		return nil, err
	}
	for _, sid := range slices.Sorted(maps.Keys(sourceApplied)) {
		if _, overlap := targetApplied[sid]; overlap {
			return nil, fmt.Errorf("%w: snapshot %d has already been applied on target branch %q (from %q)", sentinel, sid, target, source)
		}
	}

	return sourceApplied, nil
}

func collectAppliedSnapshots(snaps []Snapshot, lookup SnapshotLookup, sentinel error) (map[int64]struct{}, error) {
	applied, queue := make(map[int64]struct{}, len(snaps)), slices.Clone(snaps)
	for _, s := range snaps {
		applied[s.SnapshotID] = struct{}{}
	}
	addID := func(id int64) {
		if _, seen := applied[id]; !seen {
			applied[id] = struct{}{}
			if s := lookup(id); s != nil {
				queue = append(queue, *s)
			}
		}
	}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if cur.Summary == nil {
			continue
		}
		if sid, err := strconv.ParseInt(cur.Summary.Properties["source-snapshot-id"], 10, 64); err == nil {
			addID(sid)
		}
		if raw := cur.Summary.Properties[mergeAppliedSnapshotIDsProp]; raw != "" {
			for part := range strings.SplitSeq(raw, ",") {
				sid, err := strconv.ParseInt(part, 10, 64)
				if err != nil {
					return nil, fmt.Errorf("%w: snapshot %d has malformed %s property", sentinel, cur.SnapshotID, mergeAppliedSnapshotIDsProp)
				}
				addID(sid)
			}
		}
	}

	return applied, nil
}

type mergeFileEntry struct {
	file               iceberg.DataFile
	dataSequenceNumber int64
}

type mergeFileDelta struct {
	added, removed map[deletionVectorBlobKey]mergeFileEntry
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
			if fromEntry.dataSequenceNumber != toEntry.dataSequenceNumber {
				return mergeFileDelta{}, fmt.Errorf("%w: content file %q changed sequence number from %d to %d", ErrBranchMergeConflict, key.path, fromEntry.dataSequenceNumber, toEntry.dataSequenceNumber)
			}
			delete(fromFiles, key)
			delete(toFiles, key)
		}
	}

	return mergeFileDelta{added: toFiles, removed: fromFiles}, nil
}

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

func checkMergeBranchConflicts(target, source string, formatVersion int, lcaSeqNum int64, sourceDelta, targetDelta mergeFileDelta) error {
	for _, key := range sortedDeltaKeys(sourceDelta.removed) {
		if _, ok := targetDelta.removed[key]; ok {
			return fmt.Errorf("%w: file %q was removed by both %q and %q", ErrBranchMergeConflict, key.path, target, source)
		}
	}
	targetPaths, targetHasData := make(map[string]struct{}, len(targetDelta.added)), false
	for key, e := range targetDelta.added {
		targetPaths[key.path], targetHasData = struct{}{}, targetHasData || e.file.ContentType() == iceberg.EntryContentData
	}
	minDataSeq, sourceHasData := int64(-1), false
	for _, key := range sortedDeltaKeys(sourceDelta.added) {
		entry := sourceDelta.added[key]
		if _, dup := targetPaths[key.path]; dup {
			return fmt.Errorf("%w: file path %q was added by both %q and %q", ErrBranchMergeConflict, key.path, target, source)
		}
		if formatVersion >= 2 && entry.dataSequenceNumber <= lcaSeqNum {
			return fmt.Errorf("%w: %q added file %q with preserved sequence number %d <= common ancestor sequence %d", ErrBranchMergeConflict, source, entry.file.FilePath(), entry.dataSequenceNumber, lcaSeqNum)
		}
		if entry.file.ContentType() == iceberg.EntryContentData {
			sourceHasData = true
			if entry.dataSequenceNumber >= 0 && (minDataSeq < 0 || entry.dataSequenceNumber < minDataSeq) {
				minDataSeq = entry.dataSequenceNumber
			}
		}
	}
	for _, key := range sortedDeltaKeys(sourceDelta.added) {
		if eq := sourceDelta.added[key]; minDataSeq >= 0 && eq.file.ContentType() == iceberg.EntryContentEqDeletes && eq.dataSequenceNumber > minDataSeq {
			return fmt.Errorf("%w: %q added equality delete %q after data file (seq %d); cannot preserve delete sequence ordering", ErrBranchMergeConflict, source, eq.file.FilePath(), minDataSeq)
		}
	}
	if err := cmp.Or(checkDeletesAgainstDelta(source, target, sourceDelta, targetDelta, sourceHasData, targetHasData, sourceHasData || targetHasData),
		checkDeletesAgainstDelta(target, source, targetDelta, sourceDelta, targetHasData, sourceHasData, false)); err != nil {
		return err
	}

	return nil
}

func checkDeletesAgainstDelta(delBranch, otherBranch string, delDelta, otherDelta mergeFileDelta, delHasData, otherHasData, checkPeerPos bool) error {
	removedParts, peerRefs, peerAllParts, peerPartScoped := map[string]bool{}, map[string]bool{}, map[string]bool{}, map[string]bool{}
	for _, e := range otherDelta.removed {
		if e.file.ContentType() == iceberg.EntryContentData {
			pk, err := canonicalPartitionKey(e.file.SpecID(), dataFilePartition(e.file))
			if err != nil {
				return err
			}
			removedParts[pk] = true
		}
	}
	for _, e := range otherDelta.added {
		if df := e.file; df.ContentType() == iceberg.EntryContentPosDeletes {
			pk, err := canonicalPartitionKey(df.SpecID(), dataFilePartition(df))
			if err != nil {
				return err
			}
			peerAllParts[pk] = true
			if ref := referencedDataFilePath(df); ref != "" {
				peerRefs[ref] = true
			} else {
				peerPartScoped[pk] = true
			}
		}
	}
	for _, key := range sortedDeltaKeys(delDelta.added) {
		df := delDelta.added[key].file
		if df.ContentType() == iceberg.EntryContentEqDeletes && (otherHasData || (delHasData && (len(peerAllParts) > 0 || len(removedParts) > 0))) {
			return fmt.Errorf("%w: %q added equality delete %q conflicting with %q changes", ErrBranchMergeConflict, delBranch, df.FilePath(), otherBranch)
		}
		if df.ContentType() != iceberg.EntryContentPosDeletes {
			continue
		}
		ref := referencedDataFilePath(df)
		if e, removed := otherDelta.removed[deletionVectorBlobKey{path: ref}]; ref != "" && removed && e.file.ContentType() == iceberg.EntryContentData {
			return fmt.Errorf("%w: %q added position delete %q referencing data file %q removed on %q", ErrBranchMergeConflict, delBranch, df.FilePath(), ref, otherBranch)
		}
		if (!checkPeerPos || len(peerAllParts) == 0) && ref != "" {
			continue
		}
		pk, err := canonicalPartitionKey(df.SpecID(), dataFilePartition(df))
		if err != nil {
			return fmt.Errorf("building partition conflict key for position delete %q (spec %d): %w", df.FilePath(), df.SpecID(), err)
		}
		if checkPeerPos && ((ref != "" && (peerRefs[ref] || peerPartScoped[pk])) || (ref == "" && peerAllParts[pk])) {
			return fmt.Errorf("%w: %q position delete %q overlaps %q position delete alongside new data", ErrBranchMergeConflict, delBranch, df.FilePath(), otherBranch)
		}
		if ref == "" && removedParts[pk] {
			return fmt.Errorf("%w: %q added partition-scoped position delete %q overlapping partition of data file removed on %q", ErrBranchMergeConflict, delBranch, df.FilePath(), otherBranch)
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

func splitSortedMergeFiles(m map[deletionVectorBlobKey]mergeFileEntry) (data, dels []iceberg.DataFile) {
	for _, k := range sortedDeltaKeys(m) {
		if f := m[k].file; f.ContentType() == iceberg.EntryContentData {
			data = append(data, f)
		} else {
			dels = append(dels, f)
		}
	}

	return data, dels
}
