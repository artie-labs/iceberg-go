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
	"slices"
	"time"
)

// A split shares the original batch's budget. Queue siblings before further
// splits so a repeatedly conflicting first half cannot starve the second.
type rewriteRetry struct {
	groups []CompactionTaskGroup
	cause  error
	replan bool
}

func failedRewrite(result *RewriteResult, groups []CompactionTaskGroup, cause error) {
	for _, group := range groups {
		result.FailedGroups = append(result.FailedGroups, CompactionGroupFailure{PartitionKey: group.PartitionKey, Err: cause})
	}
}

func reducedGroup(group CompactionTaskGroup, tasks []FileScanTask) CompactionTaskGroup {
	group.Tasks = tasks
	group.TotalSizeBytes = 0
	for _, task := range tasks {
		group.TotalSizeBytes += task.File.FileSizeBytes()
	}

	return group
}

func retryRewrite(result *RewriteResult, batch rewriteRetry, cause error, minimum int) []rewriteRetry {
	var conflict *ConflictingDeleteFilesError
	groups := batch.groups
	if !errors.As(cause, &conflict) {
		failedRewrite(result, groups, cause)

		return nil
	}
	if minimum == 0 {
		minimum = 2
	}
	if conflict.PartitionWide {
		if len(groups) > 1 {
			mid := len(groups) / 2

			return []rewriteRetry{{groups[:mid], cause, true}, {groups[mid:], cause, true}}
		}
		group := groups[0]
		mid := len(group.Tasks) / 2
		if mid < minimum {
			failedRewrite(result, groups, cause)

			return nil
		}

		return []rewriteRetry{
			{[]CompactionTaskGroup{reducedGroup(group, group.Tasks[:mid])}, cause, true},
			{[]CompactionTaskGroup{reducedGroup(group, group.Tasks[mid:])}, cause, true},
		}
	}

	var remaining []CompactionTaskGroup
	for _, group := range groups {
		cold := slices.DeleteFunc(slices.Clone(group.Tasks), func(task FileScanTask) bool {
			return slices.Contains(conflict.DataFilePaths, task.File.FilePath())
		})
		if len(cold) != len(group.Tasks) {
			failedRewrite(result, []CompactionTaskGroup{group}, cause)
			if len(cold) < minimum {
				continue
			}
			group = reducedGroup(group, cold)
		}
		remaining = append(remaining, group)
	}
	if len(remaining) == 0 {
		return nil
	}

	return []rewriteRetry{{remaining, cause, batch.replan}}
}

// A partition-scoped delete may affect either half. Re-read both halves
// against their actual parent, including deletes added since the old plan.
// Keep only requested paths and never relax a missing-source conflict.
func replanRewrite(ctx context.Context, current *Table, branch string, groups []CompactionTaskGroup) error {
	head := latestSnapshotForBranch(current.metadata, branch)
	if head == nil {
		return fmt.Errorf("%w: no head for partial rewrite retry", ErrCommitDiverged)
	}
	scan := current.Scan(WithSnapshotID(head.SnapshotID), WithScanPlanningMode(ScanPlanningLocal))
	defer scan.Close()
	tasks, err := scan.PlanFiles(ctx)
	if err != nil {
		return fmt.Errorf("replan partial rewrite: %w", err)
	}
	byPath := make(map[string]int, len(tasks))
	for i, task := range tasks {
		byPath[task.File.FilePath()] = i
	}
	for i, group := range groups {
		fresh := make([]FileScanTask, 0, len(group.Tasks))
		for _, old := range group.Tasks {
			path := old.File.FilePath()
			index, ok := byPath[path]
			if !ok {
				return fmt.Errorf("%w: source %q missing during partial rewrite retry", ErrCommitDiverged, path)
			}
			task := tasks[index]
			task.Start, task.Length = 0, task.File.FileSizeBytes()
			fresh = append(fresh, task)
		}
		groups[i] = reducedGroup(group, fresh)
	}

	return nil
}

// checkRewriteSubmission protects adaptive retries even when the catalog
// accepted a commit but returned a conflict. Check every submission before
// replay can replace its manifest list. A parented snapshot in v2+ consumes
// a unique sequence among parented snapshots, even across branches.
func (t Table) checkRewriteSubmission(ctx context.Context, updates []Update) error {
	// A peer may have advanced the branch again, hiding the snapshot
	// that consumed this sequence on a refs-only load. Request full
	// history when the catalog supports it, only on this local copy.
	t.snapshotHistoryFull = true
	if err := t.Refresh(ctx); err != nil {
		return fmt.Errorf("cannot verify partial rewrite submission: %w", err)
	}
	if landedSnapshots(t.metadata, updates) {
		return ErrCommitLanded
	}
	for _, update := range updates {
		added, ok := update.(*addSnapshotUpdate)
		if !ok {
			continue
		}
		s := added.Snapshot
		if s.SequenceNumber > t.metadata.LastSequenceNumber() {
			continue
		}
		if s.ParentSnapshotID != nil && t.metadata.FormatVersion() >= 2 && slices.ContainsFunc(t.metadata.Snapshots(), func(peer Snapshot) bool {
			return peer.SequenceNumber == s.SequenceNumber && peer.ParentSnapshotID != nil && peer.SnapshotID != s.SnapshotID
		}) {
			continue
		}

		return fmt.Errorf("unknown outcome of partial rewrite snapshot %d, retaining outputs", s.SnapshotID)
	}

	return nil
}

func waitRewriteRetry(ctx context.Context, attempt uint) error {
	timer := time.NewTimer(backoffDuration(attempt, 10, 100))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return ctx.Err()
	}
}

// A bare catalog rejection still needs classification when reducing or
// splitting could yield a qualifying group.
func (batch rewriteRetry) canRetry(cause error, minimum int) bool {
	var conflict *ConflictingDeleteFilesError
	if !errors.As(cause, &conflict) && errors.Is(cause, ErrConflictingDeleteFiles) {
		return false // equality conflict
	}
	if len(batch.groups) > 1 {
		return true
	}
	if minimum == 0 {
		minimum = 2
	}
	n := len(batch.groups[0].Tasks)
	if conflict == nil {
		return n > minimum
	}
	if conflict.PartitionWide {
		return n/2 >= minimum
	}

	return n-len(conflict.DataFilePaths) >= minimum
}
