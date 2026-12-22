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
	"maps"
	"slices"

	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/io"
)

// DeletionCandidates describes the snapshot IDs removed and the file paths that
// became unreferenced by any retained snapshot after a logical snapshot
// expiration commit.
//
// All slices are deduplicated and sorted in ascending order for deterministic
// output. Any file still referenced by any retained snapshot across all
// branches, tags, and surviving unreferenced snapshots is strictly excluded.
//
// When [WithMetadataOnly] is used on [Transaction.ExpireSnapshots] or
// [Transaction.ExpireSnapshotsWithContext], no physical file removals are
// issued for any of these paths (including pruned metadata files when
// write.metadata.delete-after-commit.enabled is true). Callers can pass these
// candidates to an external or reference-aware garbage collector.
type DeletionCandidates struct {
	// ExpiredSnapshotIDs lists the snapshot IDs removed by the committed
	// expiration, sorted ascending.
	ExpiredSnapshotIDs []int64

	// DataFiles lists candidate data file paths (EntryContentData) referenced
	// by expired snapshots and not live in any retained snapshot.
	DataFiles []string

	// DeleteFiles lists candidate delete file paths (position deletes,
	// equality deletes, and v3 deletion vectors) referenced by expired
	// snapshots and not live in any retained snapshot.
	DeleteFiles []string

	// ManifestFiles lists candidate manifest file paths (both data and delete
	// manifests) referenced by expired snapshots and not referenced by any
	// retained snapshot.
	ManifestFiles []string

	// ManifestListFiles lists candidate manifest list file paths belonging to
	// expired snapshots and not referenced by any retained snapshot.
	ManifestListFiles []string

	// StatisticsFiles lists candidate statistics and partition-statistics file
	// paths belonging to expired snapshots and not referenced by post-commit
	// table metadata.
	StatisticsFiles []string

	// MetadataFiles lists old table metadata file paths pruned from the
	// metadata log during the commit.
	MetadataFiles []string
}

// Empty reports whether no expired snapshots and no deletion candidate files
// were recorded.
func (c DeletionCandidates) Empty() bool {
	return len(c.ExpiredSnapshotIDs) == 0 &&
		len(c.DataFiles) == 0 &&
		len(c.DeleteFiles) == 0 &&
		len(c.ManifestFiles) == 0 &&
		len(c.ManifestListFiles) == 0 &&
		len(c.StatisticsFiles) == 0 &&
		len(c.MetadataFiles) == 0
}

// AllFiles returns a deduplicated, sorted slice containing all candidate file
// paths across DataFiles, DeleteFiles, ManifestFiles, ManifestListFiles,
// StatisticsFiles, and MetadataFiles.
func (c DeletionCandidates) AllFiles() []string {
	return mergeUniqueSortedStrings(
		c.DataFiles,
		c.DeleteFiles,
		c.ManifestFiles,
		c.ManifestListFiles,
		c.StatisticsFiles,
		c.MetadataFiles,
	)
}

func (c DeletionCandidates) snapshotFiles() []string {
	return mergeUniqueSortedStrings(
		c.DataFiles,
		c.DeleteFiles,
		c.ManifestFiles,
		c.ManifestListFiles,
		c.StatisticsFiles,
	)
}

func (c DeletionCandidates) clone() DeletionCandidates {
	return DeletionCandidates{
		ExpiredSnapshotIDs: slices.Clone(c.ExpiredSnapshotIDs),
		DataFiles:          slices.Clone(c.DataFiles),
		DeleteFiles:        slices.Clone(c.DeleteFiles),
		ManifestFiles:      slices.Clone(c.ManifestFiles),
		ManifestListFiles:  slices.Clone(c.ManifestListFiles),
		StatisticsFiles:    slices.Clone(c.StatisticsFiles),
		MetadataFiles:      slices.Clone(c.MetadataFiles),
	}
}

// WithMetadataOnly separates logical snapshot expiration from physical file
// removal. When set on [Transaction.ExpireSnapshots] or
// [Transaction.ExpireSnapshotsWithContext]:
//   - Logical snapshot and expired-ref removals commit normally via
//     RemoveSnapshots / RemoveSnapshotRef updates.
//   - Zero FileIO.Remove or BulkRemovableIO.DeleteFiles calls are issued for
//     data files, delete files, manifests, manifest lists, statistics files, or
//     pruned metadata files (even when write.metadata.delete-after-commit.enabled
//     is true).
//   - Expiration is permitted even when gc.enabled is false, because no
//     physical object deletion is performed.
//
// Pair with [WithDeletionCandidateConsumer] to receive the deduplicated,
// deterministic [DeletionCandidates] after [Transaction.Commit] succeeds.
// Combining WithMetadataOnly with an explicit WithPostCommit(true) returns an
// error matching [iceberg.ErrInvalidArgument].
func WithMetadataOnly() ExpireSnapshotsOpt {
	return func(cfg *expireSnapshotsCfg) {
		cfg.metadataOnly = true
		cfg.postCommit = false
		if cfg.postCommitExplicit && cfg.postCommitRequested && cfg.validationErr == nil {
			cfg.validationErr = fmt.Errorf("%w: cannot combine WithMetadataOnly with WithPostCommit(true)", iceberg.ErrInvalidArgument)
		}
	}
}

// WithDeletionCandidateConsumer registers a callback that receives the
// deduplicated, deterministic [DeletionCandidates] computed when
// [Transaction.Commit] completes.
//
// On a no-op expiration (including when a commit retry replans expiration into
// a no-op), the consumer is invoked with an empty [DeletionCandidates] and
// table metadata is not modified. If the commit fails or candidate collection
// returns an error, the consumer is not invoked.
//
// A nil consumer is ignored.
func WithDeletionCandidateConsumer(consumer func(DeletionCandidates)) ExpireSnapshotsOpt {
	if consumer == nil {
		return func(*expireSnapshotsCfg) {}
	}

	return func(cfg *expireSnapshotsCfg) {
		cfg.candidateConsumers = append(cfg.candidateConsumers, consumer)
	}
}

// postCommitRemoveSnapshots coordinates post-commit candidate collection,
// consumer delivery, and (when enabled) physical file deletion for all
// removeSnapshotsUpdate operations that landed in a commit.
func postCommitRemoveSnapshots(
	ctx context.Context,
	preTable, postTable *Table,
	prunedMetadata []string,
	consumers []func(DeletionCandidates),
	removals ...*removeSnapshotsUpdate,
) error {
	var cleanupRemovals []*removeSnapshotsUpdate
	var candidateRemovals []*removeSnapshotsUpdate

	for _, u := range removals {
		if u.postCommit && !u.metadataOnly {
			cleanupRemovals = append(cleanupRemovals, u)
		}
		if len(consumers) > 0 && (u.metadataOnly || u.collectCandidates) {
			candidateRemovals = append(candidateRemovals, u)
		}
	}

	wantCleanup := len(cleanupRemovals) > 0 && postTable != nil && IsGCEnabled(postTable.Properties())
	wantCandidates := len(consumers) > 0

	if !wantCleanup && !wantCandidates {
		return nil
	}

	// Fast path: no physical cleanup needed and no expired snapshot removals to
	// inspect (e.g. replay turned expiration into a no-op).
	if !wantCleanup && (len(candidateRemovals) == 0 || postTable == nil) {
		candidates := DeletionCandidates{
			MetadataFiles: dedupeAndSortStrings(prunedMetadata),
		}
		for _, consumer := range consumers {
			consumer(candidates.clone())
		}

		return nil
	}

	prefs, err := preTable.FS(ctx)
	if err != nil {
		return err
	}

	var (
		cleanupCandidates  DeletionCandidates
		reportedCandidates DeletionCandidates
	)

	if wantCleanup && wantCandidates && slices.Equal(cleanupRemovals, candidateRemovals) {
		reportedCandidates, err = collectDeletionCandidatesWithIO(ctx, prefs, preTable, postTable, prunedMetadata, candidateRemovals...)
		if err != nil {
			return err
		}
		cleanupCandidates = reportedCandidates
	} else {
		if wantCandidates {
			reportedCandidates, err = collectDeletionCandidatesWithIO(ctx, prefs, preTable, postTable, prunedMetadata, candidateRemovals...)
			if err != nil {
				return err
			}
		}
		if wantCleanup {
			cleanupCandidates, err = collectDeletionCandidatesWithIO(ctx, prefs, preTable, postTable, nil, cleanupRemovals...)
			if err != nil {
				return err
			}
		}
	}

	if wantCandidates {
		for _, consumer := range consumers {
			consumer(reportedCandidates.clone())
		}
	}

	if !wantCleanup {
		return nil
	}

	return deleteCandidateFiles(ctx, prefs, cleanupCandidates)
}

// collectDeletionCandidatesWithIO computes the deduplicated, deterministic
// DeletionCandidates across removals without performing any FileIO.Remove or
// BulkRemovableIO.DeleteFiles calls.
func collectDeletionCandidatesWithIO(
	ctx context.Context,
	prefs io.IO,
	preTable, postTable *Table,
	prunedMetadata []string,
	removals ...*removeSnapshotsUpdate,
) (DeletionCandidates, error) {
	var out DeletionCandidates
	if len(prunedMetadata) > 0 {
		out.MetadataFiles = dedupeAndSortStrings(prunedMetadata)
	}
	if postTable == nil || len(removals) == 0 {
		return out, nil
	}

	expiredIDSet := make(map[int64]struct{})
	manifestListSet := make(map[string]struct{})
	statisticsSet := make(map[string]struct{})

	var expired []*Snapshot
	for _, u := range removals {
		snaps, err := u.expiredSnapshotsStructured(preTable, postTable, expiredIDSet, manifestListSet, statisticsSet)
		if err != nil {
			return DeletionCandidates{}, err
		}
		expired = append(expired, snaps...)
	}

	if len(expired) == 0 {
		return out, nil
	}

	// Preload retained manifest lists once so the live-file pass below can walk
	// them without re-fetching. Retained snapshots cover every surviving
	// snapshot across main, non-main branches, tags, and unreferenced snapshots.
	retainedSnapshots := postTable.Metadata().Snapshots()
	retainedManifests := make(map[string]struct{})
	retainedSnapshotManifests := make([]iceberg.ManifestFile, 0, len(retainedSnapshots))
	for _, snap := range retainedSnapshots {
		if snap.ManifestList != "" {
			delete(manifestListSet, snap.ManifestList)
		}
		mans, err := snap.Manifests(ctx, prefs)
		if err != nil {
			return DeletionCandidates{}, err
		}
		for _, man := range mans {
			manPath := man.FilePath()
			if manPath == "" {
				continue
			}
			if _, ok := retainedManifests[manPath]; !ok {
				retainedManifests[manPath] = struct{}{}
				retainedSnapshotManifests = append(retainedSnapshotManifests, man)
			}
		}
	}

	// Open each orphaned manifest at most once: skip manifests that retained
	// snapshots still reference, and dedupe across expired snapshots that share
	// manifests by reference.
	manifestSet := make(map[string]struct{})
	dataFileSet := make(map[string]struct{})
	deleteFileSet := make(map[string]struct{})
	visitedManifests := make(map[string]struct{})

	for _, snap := range expired {
		mans, err := snap.Manifests(ctx, prefs)
		if err != nil {
			return DeletionCandidates{}, err
		}

		for _, man := range mans {
			manPath := man.FilePath()
			if manPath == "" {
				continue
			}
			if _, ok := retainedManifests[manPath]; ok {
				continue
			}
			if _, ok := visitedManifests[manPath]; ok {
				continue
			}
			visitedManifests[manPath] = struct{}{}
			manifestSet[manPath] = struct{}{}

			for entry, err := range man.Entries(ctx, prefs, false) {
				if err != nil {
					return DeletionCandidates{}, err
				}
				df := entry.DataFile()
				path := df.FilePath()
				if path == "" {
					continue
				}
				switch df.ContentType() {
				case iceberg.EntryContentData:
					dataFileSet[path] = struct{}{}
				default:
					// Position delete files (including v3 deletion vectors) and equality delete files.
					deleteFileSet[path] = struct{}{}
				}
			}
		}
	}

	// Strictly exclude files still referenced (non-DELETED) by any retained
	// manifest, including data files carried forward as EXISTING by manifest
	// merges and shared v3 deletion-vector Puffin files.
	if len(dataFileSet) > 0 || len(deleteFileSet) > 0 || len(statisticsSet) > 0 {
		for _, man := range retainedSnapshotManifests {
			for entry, err := range man.Entries(ctx, prefs, false) {
				if err != nil {
					return DeletionCandidates{}, err
				}
				if entry.Status() != iceberg.EntryStatusDELETED {
					path := entry.DataFile().FilePath()
					delete(dataFileSet, path)
					delete(deleteFileSet, path)
					delete(statisticsSet, path)
				}
			}
		}
	}

	for sf := range postTable.Metadata().Statistics() {
		delete(statisticsSet, sf.StatisticsPath)
		delete(dataFileSet, sf.StatisticsPath)
		delete(deleteFileSet, sf.StatisticsPath)
	}

	for psf := range postTable.Metadata().PartitionStatistics() {
		delete(statisticsSet, psf.StatisticsPath)
		delete(dataFileSet, psf.StatisticsPath)
		delete(deleteFileSet, psf.StatisticsPath)
	}

	out.ExpiredSnapshotIDs = sortedInt64Keys(expiredIDSet)
	out.DataFiles = sortedStringKeys(dataFileSet)
	out.DeleteFiles = sortedStringKeys(deleteFileSet)
	out.ManifestFiles = sortedStringKeys(manifestSet)
	out.ManifestListFiles = sortedStringKeys(manifestListSet)
	out.StatisticsFiles = sortedStringKeys(statisticsSet)

	return out, nil
}

func deleteCandidateFiles(ctx context.Context, prefs io.IO, candidates DeletionCandidates) error {
	paths := candidates.snapshotFiles()
	if len(paths) == 0 {
		return nil
	}

	// Try bulk delete first; on failure fall through to per-file delete.
	if bulk, ok := prefs.(io.BulkRemovableIO); ok {
		deleted, err := bulk.DeleteFiles(ctx, paths)
		if err == nil {
			return nil
		}

		// Remove successfully deleted files so the fallback loop
		// only retries what the bulk call missed.
		deletedSet := make(map[string]struct{}, len(deleted))
		for _, d := range deleted {
			deletedSet[d] = struct{}{}
		}

		paths = slices.DeleteFunc(paths, func(s string) bool {
			_, ok := deletedSet[s]

			return ok
		})
	}

	var res error
	for _, f := range paths {
		if err := prefs.Remove(ctx, f); err != nil {
			res = errors.Join(res, err)
		}
	}

	return res
}

// prunedMetadataFiles returns the deduplicated, sorted metadata file paths that
// were present in baseMeta's metadata log and removed from newMeta's metadata
// log (excluding newLoc itself).
func prunedMetadataFiles(baseMeta, newMeta Metadata, newLoc string) []string {
	if baseMeta == nil || newMeta == nil {
		return nil
	}

	live := make(map[string]struct{})
	if newLoc != "" {
		live[newLoc] = struct{}{}
	}
	for entry := range newMeta.PreviousFiles() {
		if entry.MetadataFile != "" {
			live[entry.MetadataFile] = struct{}{}
		}
	}

	seen := make(map[string]struct{})
	var pruned []string
	for entry := range baseMeta.PreviousFiles() {
		path := entry.MetadataFile
		if path == "" {
			continue
		}
		if _, ok := live[path]; ok {
			continue
		}
		if _, dup := seen[path]; dup {
			continue
		}
		seen[path] = struct{}{}
		pruned = append(pruned, path)
	}
	slices.Sort(pruned)

	return pruned
}

func sortedInt64Keys(m map[int64]struct{}) []int64 {
	if len(m) == 0 {
		return nil
	}

	return slices.Sorted(maps.Keys(m))
}

func sortedStringKeys(m map[string]struct{}) []string {
	if len(m) == 0 {
		return nil
	}

	return slices.Sorted(maps.Keys(m))
}

func dedupeAndSortStrings(in []string) []string {
	return mergeUniqueSortedStrings(in)
}

func mergeUniqueSortedStrings(groups ...[]string) []string {
	total := 0
	for _, g := range groups {
		total += len(g)
	}
	if total == 0 {
		return nil
	}

	seen := make(map[string]struct{}, total)
	out := make([]string, 0, total)
	for _, g := range groups {
		for _, path := range g {
			if path == "" {
				continue
			}
			if _, ok := seen[path]; ok {
				continue
			}
			seen[path] = struct{}{}
			out = append(out, path)
		}
	}
	if len(out) == 0 {
		return nil
	}
	slices.Sort(out)

	return out
}
