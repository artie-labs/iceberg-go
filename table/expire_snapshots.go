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

import "slices"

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
