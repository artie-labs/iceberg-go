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
// (zero row reads); source is unchanged. Diverged merges fail closed with
// [ErrBranchMergeConflict] on conflicts, v3 row lineage, preserved pre-LCA
// seqnums, or repeated/shared merge or cherry-pick provenance.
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
		return &MergeBranchResult{FastForwarded: true, SourceSnapshotID: sourceSnap.SnapshotID, TargetSnapshotID: sourceSnap.SnapshotID}, t.FastForwardBranch(target, source)
	}
	lookup := func(id int64) *Snapshot {
		s, _ := meta.SnapshotByID(id)

		return s
	}
	reqs := []Requirement{assertBranchRefSnapshotID(target, t.baseRefSnapshotID(target)), AssertRefSnapshotID(source, t.baseRefSnapshotID(source))}
	pins := t.refsToPinForSnapshot(sourceSnap.SnapshotID, target, source)
	if IsAncestorOf(targetSnap.SnapshotID, sourceSnap.SnapshotID, lookup) {
		return &MergeBranchResult{BaseSnapshotID: sourceSnap.SnapshotID, SourceSnapshotID: sourceSnap.SnapshotID, TargetSnapshotID: targetSnap.SnapshotID}, t.applyPinned(nil, reqs, pins)
	}
	if IsAncestorOf(sourceSnap.SnapshotID, targetSnap.SnapshotID, lookup) {
		return &MergeBranchResult{FastForwarded: true, BaseSnapshotID: targetSnap.SnapshotID, SourceSnapshotID: sourceSnap.SnapshotID, TargetSnapshotID: sourceSnap.SnapshotID}, t.FastForwardBranch(target, source)
	}
	lca, targetSince, sourceSince, err := findCommonAncestor(target, targetSnap.SnapshotID, source, sourceSnap.SnapshotID, lookup, t.tbl.snapshotHistoryRefsOnly)
	if err != nil {
		return nil, err
	}
	if meta.formatVersion >= 3 {
		return nil, fmt.Errorf("%w: %w: merging diverged v%d branches requires row ID reassignment", ErrBranchMergeConflict, iceberg.ErrNotImplemented, meta.formatVersion)
	}
	if err := checkRepeatedMergeHistory(target, source, targetSince, sourceSince, lookup); err != nil {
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
	addedData, removedData := sortedMergeFiles(sourceDelta.addedData), sortedMergeFiles(sourceDelta.removedData)
	addedDeletes, removedDeletes := sortedMergeFiles(sourceDelta.addedDeletes), sortedMergeFiles(sourceDelta.removedDeletes)
	if len(addedData)+len(removedData)+len(addedDeletes)+len(removedDeletes) == 0 {
		return &MergeBranchResult{BaseSnapshotID: lca.SnapshotID, SourceSnapshotID: sourceSnap.SnapshotID, TargetSnapshotID: targetSnap.SnapshotID}, t.applyPinned(nil, reqs, pins)
	}
	props := make(iceberg.Properties, len(snapshotProps)+2)
	maps.Copy(props, snapshotProps)
	delete(props, "source-snapshot-id")
	delete(props, "wap.id")
	delete(props, "published-wap-id")
	props[mergeSourceSnapshotIDProp], props[mergeBaseSnapshotIDProp] = strconv.FormatInt(sourceSnap.SnapshotID, 10), strconv.FormatInt(lca.SnapshotID, 10)
	var producer *snapshotProducer
	if len(removedData)+len(addedDeletes)+len(removedDeletes) == 0 {
		producer = t.appendSnapshotProducer(meta, wfs, props)
	} else {
		producer = newOverwriteFilesProducer(OpOverwrite, t, wfs, nil, props)
		producer.setSkipDefaultValidator(true)
	}
	producer.targetBranch, producer.parentSnapshotID = target, targetSnap.SnapshotID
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
		producer.removeDeleteFile(df)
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

func resolveBranchSnapshot(meta *MetadataBuilder, name, role string, allowMissing bool) (*Snapshot, error) {
	ref, ok := meta.refs[name]
	if !ok && allowMissing {
		return nil, nil
	}
	if !ok {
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

const (
	mergeSourceSnapshotIDProp = "merge-source-snapshot-id"
	mergeBaseSnapshotIDProp   = "merge-base-snapshot-id"
)

func checkRepeatedMergeHistory(target, source string, targetSince, sourceSince []Snapshot, lookup SnapshotLookup) error {
	targetApplied, err := collectAppliedSnapshots(targetSince, lookup, ErrBranchMergeConflict)
	if err != nil {
		return err
	}
	sourceApplied, err := collectAppliedSnapshots(sourceSince, lookup, ErrBranchMergeConflict)
	if err != nil {
		return err
	}
	for _, sid := range slices.Sorted(maps.Keys(sourceApplied)) {
		if _, overlap := targetApplied[sid]; overlap {
			return fmt.Errorf("%w: snapshot %d was already applied on both %q and %q", ErrBranchMergeConflict, sid, target, source)
		}
	}

	return nil
}

// collectAppliedSnapshots expands snaps to every snapshot ID they represent:
// themselves, cherry-picked source-snapshot-id markers, and (merge-base, merge-source].
func collectAppliedSnapshots(snaps []Snapshot, lookup SnapshotLookup, sentinel error) (map[int64]struct{}, error) {
	applied, queue := make(map[int64]struct{}, len(snaps)), make([]Snapshot, 0, len(snaps))
	for _, s := range snaps {
		if _, seen := applied[s.SnapshotID]; !seen {
			applied[s.SnapshotID], queue = struct{}{}, append(queue, s)
		}
	}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if cur.Summary == nil {
			continue
		}
		if sid, err := strconv.ParseInt(cur.Summary.Properties["source-snapshot-id"], 10, 64); err == nil {
			if _, seen := applied[sid]; !seen {
				applied[sid] = struct{}{}
				if s := lookup(sid); s != nil && s.Summary != nil && s.Summary.Properties[mergeSourceSnapshotIDProp] != "" {
					queue = append(queue, *s)
				}
			}
		}
		rawSrc := cur.Summary.Properties[mergeSourceSnapshotIDProp]
		if rawSrc == "" {
			continue
		}
		srcID, err1 := strconv.ParseInt(rawSrc, 10, 64)
		baseID, err2 := strconv.ParseInt(cur.Summary.Properties[mergeBaseSnapshotIDProp], 10, 64)
		if err1 != nil || err2 != nil {
			return nil, fmt.Errorf("%w: snapshot %d has malformed merge provenance markers", sentinel, cur.SnapshotID)
		}
		for id, visited := srcID, map[int64]struct{}{}; id != baseID; {
			if _, loop := visited[id]; loop {
				return nil, fmt.Errorf("%w: cycle in merge provenance for snapshot %d", sentinel, cur.SnapshotID)
			}
			visited[id] = struct{}{}
			s := lookup(id)
			if s == nil || s.ParentSnapshotID == nil {
				return nil, fmt.Errorf("%w: merged source snapshot %d (base %d) recorded by snapshot %d is missing from history", sentinel, id, baseID, cur.SnapshotID)
			}
			if _, seen := applied[s.SnapshotID]; !seen {
				applied[s.SnapshotID], queue = struct{}{}, append(queue, *s)
			}
			id = *s.ParentSnapshotID
		}
	}

	return applied, nil
}

type mergeFileEntry struct {
	file               iceberg.DataFile
	dataSequenceNumber int64
}

type mergeFileDelta struct {
	addedData, removedData, addedDeletes, removedDeletes map[deletionVectorBlobKey]mergeFileEntry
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
	var d mergeFileDelta
	for _, side := range []struct {
		src        map[deletionVectorBlobKey]mergeFileEntry
		data, dels *map[deletionVectorBlobKey]mergeFileEntry
	}{{fromFiles, &d.removedData, &d.removedDeletes}, {toFiles, &d.addedData, &d.addedDeletes}} {
		*side.data, *side.dels = make(map[deletionVectorBlobKey]mergeFileEntry), make(map[deletionVectorBlobKey]mergeFileEntry)
		for k, e := range side.src {
			if e.file.ContentType() == iceberg.EntryContentData {
				(*side.data)[k] = e
			} else {
				(*side.dels)[k] = e
			}
		}
	}

	return d, nil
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
	targetPaths := make(map[string]struct{}, len(targetDelta.addedData)+len(targetDelta.addedDeletes))
	for _, m := range []map[deletionVectorBlobKey]mergeFileEntry{targetDelta.addedData, targetDelta.addedDeletes} {
		for key := range m {
			targetPaths[key.path] = struct{}{}
		}
	}
	for _, m := range []map[deletionVectorBlobKey]mergeFileEntry{sourceDelta.addedData, sourceDelta.addedDeletes} {
		for _, key := range sortedDeltaKeys(m) {
			if _, dup := targetPaths[key.path]; dup {
				return fmt.Errorf("%w: file path %q was added by both %q and %q", ErrBranchMergeConflict, key.path, target, source)
			}
			if entry := m[key]; formatVersion >= 2 && entry.dataSequenceNumber <= lcaSeqNum {
				return fmt.Errorf("%w: %q added file %q with preserved sequence number %d <= common ancestor sequence %d", ErrBranchMergeConflict, source, entry.file.FilePath(), entry.dataSequenceNumber, lcaSeqNum)
			}
		}
	}
	if err := checkDeletesAgainstDelta(source, target, sourceDelta, targetDelta); err != nil {
		return err
	}
	if err := checkDeletesAgainstDelta(target, source, targetDelta, sourceDelta); err != nil {
		return err
	}
	for _, key := range sortedDeltaKeys(sourceDelta.addedDeletes) {
		if eq := sourceDelta.addedDeletes[key]; eq.file.ContentType() == iceberg.EntryContentEqDeletes && eq.dataSequenceNumber >= 0 {
			for _, dataKey := range sortedDeltaKeys(sourceDelta.addedData) {
				if df := sourceDelta.addedData[dataKey]; df.dataSequenceNumber >= 0 && df.dataSequenceNumber < eq.dataSequenceNumber {
					return fmt.Errorf("%w: %q added equality delete %q after data file %q; merging into a single snapshot cannot preserve delete sequence ordering", ErrBranchMergeConflict, source, eq.file.FilePath(), df.file.FilePath())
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
				return fmt.Errorf("%w: %q added equality delete %q while %q added or replaced data files", ErrBranchMergeConflict, delBranch, df.FilePath(), otherBranch)
			}

			continue
		}
		if df.ContentType() != iceberg.EntryContentPosDeletes || len(otherDelta.removedData) == 0 {
			continue
		}
		if ref := referencedDataFilePath(df); ref != "" {
			if _, removed := otherDelta.removedData[deletionVectorBlobKey{path: ref}]; removed {
				return fmt.Errorf("%w: %q added position delete %q referencing data file %q removed on %q", ErrBranchMergeConflict, delBranch, df.FilePath(), ref, otherBranch)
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

func sortedMergeFiles(m map[deletionVectorBlobKey]mergeFileEntry) []iceberg.DataFile {
	files := make([]iceberg.DataFile, 0, len(m))
	for _, k := range sortedDeltaKeys(m) {
		files = append(files, m[k].file)
	}

	return files
}
