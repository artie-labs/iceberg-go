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
	iofs "io/fs"
	"iter"
	"maps"
	"slices"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/artie-labs/iceberg-go"
	iceberginternal "github.com/artie-labs/iceberg-go/internal"
	iceio "github.com/artie-labs/iceberg-go/io"
	tblutils "github.com/artie-labs/iceberg-go/table/internal"
)

func compactionPlanningSnapshotID(groups []CompactionTaskGroup) (*int64, error) {
	var snapshots compactionPlanningSnapshots
	for _, group := range groups {
		for _, task := range group.Tasks {
			if err := snapshots.add(task.PlanningSnapshotID); err != nil {
				return nil, err
			}
		}
	}

	return snapshots.resolve(nil)
}

func compactionSourceFiles(groups []CompactionTaskGroup) ([]iceberg.DataFile, error) {
	var files []iceberg.DataFile
	for _, group := range groups {
		for _, task := range group.Tasks {
			if task.File == nil {
				return nil, fmt.Errorf("%w: compaction task has no data file", ErrInvalidOperation)
			}
			files = append(files, task.File)
		}
	}

	return files, nil
}

// rewriteConflictsSincePlanning records added deletes and removed data paths
// since planning. Each validation checks only the snapshots committed since
// the previous check, then applies accumulated changes to the current batch.
type rewriteConflictsSincePlanning struct {
	checkedSnapshotID *int64
	branch            string
	deletes           []addedDelete
	sourcePaths       map[string]struct{}
	removedPaths      map[string]int64
}

// Equality deletes above a non-nil eqDeleteFloor are allowed, as in
// [rewriteValidator].
func (d *rewriteConflictsSincePlanning) validate(ctx context.Context, current *Table, fs iceio.IO, groups []CompactionTaskGroup, eqDeleteFloor *int64, replanPositions bool) error {
	if err := d.advance(ctx, current, fs); err != nil {
		return err
	}
	if len(d.deletes) == 0 && len(d.removedPaths) == 0 {
		return nil
	}

	files, err := compactionSourceFiles(groups)
	if err != nil {
		return err
	}
	for _, file := range files {
		if snapshotID, ok := d.removedPaths[file.FilePath()]; ok {
			return rewriteSourceRemoved(snapshotID, file.FilePath())
		}
	}
	if len(d.deletes) == 0 {
		return nil
	}
	rewritten, err := newRewrittenFileSet(files)
	if err != nil {
		return err
	}
	rewritten.eqDeleteFloor = eqDeleteFloor
	for i, added := range d.deletes {
		// A split will reload all position deletes and DVs at this head.
		// It still writes at the original sequence number, so it must
		// preserve the original equality-delete and removal checks.
		if replanPositions && added.content == iceberg.EntryContentPosDeletes {
			continue
		}
		if err := rewritten.conflict(added); err != nil {
			var conflict *ConflictingDeleteFilesError
			if added.refPath != "" && errors.As(err, &conflict) {
				// Exclude all known file targets in one retry. Remaining
				// conflicts are still checked before that retry can write.
				delete(rewritten.paths, added.refPath)
				for _, other := range d.deletes[i+1:] {
					if _, hit := rewritten.paths[other.refPath]; hit && other.refPath != "" {
						conflict.DataFilePaths = append(conflict.DataFilePaths, other.refPath)
						delete(rewritten.paths, other.refPath)
					}
				}
			}

			return err
		}
	}

	return nil
}

// advance records changes up to the branch head before checking a batch.
func (d *rewriteConflictsSincePlanning) advance(ctx context.Context, current *Table, fs iceio.IO) error {
	// The rewrite validator binds no filters, so case sensitivity is moot.
	head := latestSnapshotForBranch(current.metadata, d.branch)
	cc, err := newConflictContextAt(ctx, current.metadata, d.branch, head, d.checkedSnapshotID, fs, true)
	if errors.Is(err, ErrCommitDiverged) && current.snapshotHistoryRefsOnly && head != nil {
		full, loadErr := current.loadFullSnapshotHistory(ctx, errSnapshotHistoryIncompleteForRewrite, ErrCommitFailed)
		if loadErr != nil {
			return loadErr
		}
		cc, err = newConflictContextAt(ctx, full.metadata, d.branch, head, d.checkedSnapshotID, fs, true)
	}
	if err != nil {
		return err
	}
	deletes := d.deletes
	err = cc.forEachAddedEntry(iceberg.ManifestContentDeletes, func(snap Snapshot, e iceberg.ManifestEntry) error {
		added, err := newAddedDelete(snap, e)
		if err != nil {
			return err
		}
		deletes = append(deletes, added)

		return nil
	})
	if err != nil {
		return err
	}
	if err := cc.forEachRemovedDataFile(func(snapshotID int64, path string) error {
		if _, ok := d.sourcePaths[path]; ok {
			if d.removedPaths == nil {
				d.removedPaths = make(map[string]int64)
			}
			d.removedPaths[path] = snapshotID
		}

		return nil
	}); err != nil {
		return err
	}
	d.checkedSnapshotID, d.deletes = &head.SnapshotID, deletes

	return nil
}

// RewriteResult summarizes a completed compaction.
type RewriteResult struct {
	// Table is the latest committed table when PartialProgress is enabled.
	// It is nil for an atomic rewrite until the caller commits the transaction.
	// On ErrCommitLanded, reload the table. The discovered commit is absent
	// from these results and must not be resubmitted.
	Table *Table

	// RewrittenGroups is the number of compaction groups committed.
	RewrittenGroups int

	// AddedDataFiles is the total number of new data files written.
	AddedDataFiles int

	// RemovedDataFiles is the total number of old data files replaced.
	RemovedDataFiles int

	// RemovedPositionDeleteFiles is the count of position delete files
	// removed because their referenced data file was rewritten or
	// because they were passed via
	// [RewriteDataFilesOptions.ExtraDeleteFilesToRemove].
	RemovedPositionDeleteFiles int

	// RemovedEqualityDeleteFiles is the count of equality delete files
	// removed via [RewriteDataFilesOptions.ExtraDeleteFilesToRemove].
	// The caller computes which eq-deletes are dead — typically via
	// [compaction.CollectDeadEqualityDeletesWithSpecs] — and passes the list in.
	RemovedEqualityDeleteFiles int

	// RemovedDeletionVectorFiles is the count of deletion vectors removed
	// because their referenced data file was rewritten.
	RemovedDeletionVectorFiles int

	// BytesBefore is the total size of input data files (from the compaction plan).
	BytesBefore int64

	// BytesAfter is the total size of output data files (measured from written files).
	BytesAfter int64

	// CompletedGroups contains the groups whose snapshots were committed in
	// partial-progress mode.
	CompletedGroups []CompactionGroupResult

	// FailedGroups contains groups whose batch failed with a commit conflict
	// or was rejected during validation against the planning snapshot.
	// A reduced group can appear in both lists: its conflict identifies
	// excluded files and its completed result lists the rewritten inputs.
	// A group can have multiple failures after repeated reductions or a
	// split. Partition keys are not unique group identifiers.
	FailedGroups []CompactionGroupFailure
}

// CompactionGroupFailure records a group that could not be committed during a
// partial-progress rewrite.
type CompactionGroupFailure struct {
	PartitionKey string
	Err          error
}

// RewriteDataFiles runs a compaction rewrite as a table-level action. Atomic
// rewrites are committed before this method returns. Partial-progress rewrites
// commit each group as they run and return the latest table through
// [RewriteResult.Table].
//
// Use [Transaction.RewriteDataFiles] when the rewrite must be staged alongside
// other updates in one transaction. Partial progress is terminal and should
// normally be invoked through this action so callers do not accidentally try
// to commit the parent transaction again.
func (t Table) RewriteDataFiles(ctx context.Context, groups []CompactionTaskGroup, opts RewriteDataFilesOptions) (*RewriteResult, error) {
	txn, err := t.NewTransactionOnBranch(MainBranch)
	if err != nil {
		return nil, err
	}

	result, err := txn.RewriteDataFiles(ctx, groups, opts)
	if err != nil || opts.PartialProgress {
		return result, err
	}

	committed, err := txn.Commit(ctx)
	if result != nil && err == nil {
		result.Table = committed
	}

	return result, err
}

// CompactionTaskGroup is a set of scan tasks in the same partition that
// should be compacted together. This bridges the compaction planner
// (table/compaction package) and the executor, avoiding a circular
// import between table and table/compaction.
//
// Use [compaction.Config.PlanCompaction] to produce groups, then convert
// [compaction.Group] → [CompactionTaskGroup] to call
// [Transaction.RewriteDataFiles] or [ExecuteCompactionGroup].
type CompactionTaskGroup struct {
	// PartitionKey is an opaque grouping key for display/logging.
	PartitionKey string

	// Tasks are the FileScanTasks to compact.
	Tasks []FileScanTask

	// TotalSizeBytes is the sum of data file sizes in this group.
	TotalSizeBytes int64
}

// CompactionGroupResult is the per-group output of a compaction
// worker: the new files written, the old files being replaced, and
// the position delete files safe to expunge in the rewrite snapshot.
//
// A distributed coordinator aggregates results from N workers and
// applies them to a [RewriteFiles] builder via [RewriteFiles.ApplyResult]
// to commit a single atomic snapshot. Each field is plain data.
// Callers serialize the
// contained DataFiles across process boundaries themselves; the
// typical pattern is to have the worker write a manifest containing
// the new files and ship the manifest path to the coordinator, which
// re-reads it.
type CompactionGroupResult struct {
	// PartitionKey mirrors [CompactionTaskGroup.PartitionKey] for
	// display/logging on the coordinator.
	PartitionKey string

	// PlanningSnapshotID records which snapshot supplied the worker's scan
	// tasks. Preserve it when transferring results to a coordinator.
	// Nil means the tasks did not carry a planning snapshot ID.
	PlanningSnapshotID *int64

	// OldDataFiles are the data files this group replaces.
	OldDataFiles []iceberg.DataFile

	// NewDataFiles are the consolidated outputs the worker wrote.
	NewDataFiles []iceberg.DataFile

	// SafePosDeletes are position-delete removal candidates from the group's
	// tasks. [RewriteFiles.Commit] checks them against surviving data files.
	SafePosDeletes []iceberg.DataFile

	// SafeDeletionVectors are deletion vectors attached to tasks in this
	// group, computed via [CollectSafeDeletionVectors]. [RewriteFiles.Commit]
	// checks that each reported vector targets a file in the rewrite.
	SafeDeletionVectors []iceberg.DataFile

	// BytesBefore is [CompactionTaskGroup.TotalSizeBytes] passed
	// through, recorded so the coordinator can roll up metrics
	// without re-reading the plan.
	BytesBefore int64

	// BytesAfter is the sum of [iceberg.DataFile.FileSizeBytes] across
	// NewDataFiles.
	BytesAfter int64

	// PreservedRowLineage reports that the worker handled v3 row lineage,
	// preserving existing values or allowing legacy rows to inherit new ones.
	// Preserve it when transferring results to a coordinator.
	PreservedRowLineage bool

	// SourceRowLineage records the effective lineage used to read each v3
	// source file, keyed by file path. Preserve it with the worker result.
	SourceRowLineage map[string]CompactionSourceRowLineage
}

// RewriteDataFilesOptions bundles the per-rewrite knobs for
// [Transaction.RewriteDataFiles].
type RewriteDataFilesOptions struct {
	// PartialProgress, when true, commits non-empty groups in durable catalog
	// batches. When false (the default), every group is staged in a single
	// atomic rewrite snapshot.
	//
	// Partial progress checks each batch for deletes committed since the
	// groups' planning snapshot, as recorded by [Scan.PlanFiles]. For manually
	// constructed tasks without a snapshot ID, plan from the transaction's
	// table so its starting snapshot is the correct validation boundary.
	// A batch with a file newer than that starting snapshot fails to stage.
	PartialProgress bool

	// MaxConflictRetries bounds extra attempts per original partial batch
	// across both halves of a split. Zero disables recovery. Ignored on v1,
	// which has no delete files. A partition overlap splits groups in half,
	// or a single group by file if both halves meet MinInputFilesOnRetry.
	// MaxCommits reserves a slot per later original batch, so a split may
	// leave one half unattempted. Each conflict counts toward MaxFailedCommits
	// even if recovered. A plain append conflict on a batch that cannot be
	// replayed does not qualify for a delete retry.
	// On refs-only catalogs without a full-history loader, a second peer
	// commit can hide the snapshot that took our sequence number. With retries
	// enabled, we deliberately stop on this conflict as an unknown outcome.
	// MaxConflictRetries and MinInputFilesOnRetry are ignored unless
	// PartialProgress is true.
	MaxConflictRetries int

	// MinInputFilesOnRetry is the minimum size for a reduced file group.
	// Zero defaults to two. Unchanged groups retain their original eligibility.
	MinInputFilesOnRetry int

	// MaxCommits bounds the number of catalog snapshots produced in
	// partial-progress mode. Groups are batched so all groups are processed
	// while staying within this bound. Zero uses the default of 10. It has no
	// effect for atomic rewrites.
	MaxCommits int

	// MaxFailedCommits bounds failed batches in partial-progress mode: catalog
	// commit failures, and batches rejected because a delete file for one of
	// their data files was committed after the groups were planned. Zero (the
	// default) and negative values allow unlimited failures. Failures within
	// the bound are returned in RewriteResult.FailedGroups without making the
	// operation return an error. Without adaptive recovery a refresh error
	// stops the rewrite. With recovery enabled, a failed planning refresh
	// or replan also counts. A commit failure and its failed refresh count
	// as one failed attempt. Uncertain commit outcomes always stop the rewrite.
	MaxFailedCommits int

	// SnapshotProps are added to the rewrite snapshot's summary.
	// In partial-progress mode the same properties land on every batch
	// snapshot rather than being summed or split.
	SnapshotProps iceberg.Properties

	// ExtraDeleteFilesToRemove are delete files that are dead after
	// the rewrite and that the caller wants expunged in the same
	// snapshot. Honored only when PartialProgress is false.
	//
	// Use [compaction.CollectDeadEqualityDeletesWithSpecs] and
	// [compaction.CollectDeadPositionDeletes] to compute this list
	// from the current snapshot. If an extra also appears as a worker
	// candidate, the automatic check decides whether it can be removed.
	// Each removed file is counted once.
	ExtraDeleteFilesToRemove []iceberg.DataFile

	// GroupOptions are forwarded to every [ExecuteCompactionGroup]
	// call to tune the per-group read+write pipeline (target file
	// size, scan concurrency). See the With* helpers returning
	// [CompactionGroupOption].
	GroupOptions []CompactionGroupOption

	// MaxConcurrentFileGroupRewrites is the number of groups rewritten at
	// the same time; results are still committed in input order. Zero means
	// 1 and negative values are rejected. Java defaults to 5; this stays at 1
	// because n concurrent groups use about n times the memory of one. In
	// partial-progress mode only the groups of one commit batch run together.
	MaxConcurrentFileGroupRewrites int
}

// CompactionGroupOption configures a single [ExecuteCompactionGroup]
// call. Use the With* helpers to construct values.
type CompactionGroupOption func(*compactionGroupConfig)

type compactionGroupConfig struct {
	targetFileSize        int64
	scanConcurrency       int
	arrowBatchSize        int
	recordBatchBufferSize int
	parquetRowGroupLimit  int
	sortOrder             *SortOrder
	sortRunBytes          int64
	hilbert               *hilbertSpec
}

// WithCompactionTargetFileSize sets the size target for output files
// written by [ExecuteCompactionGroup]. Forwarded to [WriteRecords] as
// [WithTargetFileSize]. A non-positive value (including the zero
// default) means inherit the table's `write.target-file-size-bytes`
// property.
func WithCompactionTargetFileSize(size int64) CompactionGroupOption {
	if size <= 0 {
		return func(*compactionGroupConfig) {}
	}

	return func(c *compactionGroupConfig) {
		c.targetFileSize = size
	}
}

// WithCompactionScanConcurrency sets the scan concurrency used when
// reading the group's tasks. Forwarded to [Table.Scan] as
// [WithMaxConcurrency]. Zero (the default) means runtime.GOMAXPROCS.
// The scan runs min(n, number of tasks) workers, and each worker holds
// the decoded batches of at most one task until the writer has taken
// them, so the worker count multiplies the read-side term of the
// memory bound stated on [WithCompactionArrowBatchSize].
func WithCompactionScanConcurrency(n int) CompactionGroupOption {
	return func(c *compactionGroupConfig) {
		c.scanConcurrency = n
	}
}

// WithCompactionArrowBatchSize caps the number of rows decoded per
// Arrow record batch while reading the group's tasks, forwarded to the
// scan as [WithArrowBatchSize]. The record pipeline holds at most
//
//	workers x (rows in the largest task + n) + (recordBatchBufferSize + 2) x n
//
// rows, where workers is the scan's worker count (see
// [WithCompactionScanConcurrency]) and recordBatchBufferSize is the
// [WithCompactionRecordBatchBufferSize] value. Each scan worker holds
// the batches of at most one task at a time, in its hands, in the
// records channel, in the reorder heap or in the sequenced channel,
// and does not start its next task until the last batch of the
// previous one has been consumed; a task's batches total at most its
// row count rounded up to a multiple of n. The clustered writer holds
// one batch while routing it, recordBatchBufferSize batches in its
// input channel and one batch while encoding. Not covered: the Parquet
// reader's own buffers, including the raw batch it last returned, and
// delete-side memory, since positional deletes and deletion-vector
// bitmaps for the group's tasks are materialized up front and sized by
// delete volume, not by these knobs. A non-positive value keeps the
// table's read.parquet.batch-size property.
func WithCompactionArrowBatchSize(n int) CompactionGroupOption {
	return func(c *compactionGroupConfig) {
		if n > 0 {
			c.arrowBatchSize = n
		}
	}
}

// WithCompactionRecordBatchBufferSize sets the capacity, in record
// batches, of the write pipeline's per-writer input buffer, forwarded
// to [WriteRecords] as [WithRecordBatchBufferSize]. The default is 64
// batches. A non-positive value is ignored.
func WithCompactionRecordBatchBufferSize(n int) CompactionGroupOption {
	return func(c *compactionGroupConfig) {
		if n > 0 {
			c.recordBatchBufferSize = n
		}
	}
}

// WithCompactionParquetRowGroupLimit caps the rows per Parquet row
// group in the compacted output files, forwarded to [WriteRecords] as
// [WithParquetRowGroupLimit]. A non-positive value keeps the table's
// write.parquet.row-group-limit property.
func WithCompactionParquetRowGroupLimit(n int) CompactionGroupOption {
	return func(c *compactionGroupConfig) {
		if n > 0 {
			c.parquetRowGroupLimit = n
		}
	}
}

// WithCompactionSortOrder switches the group rewrite from bin-pack to
// sort: every row of the group is sorted by order before being written,
// so each output file holds a sorted, non-overlapping range of the group
// instead of one sorted run per record batch. Rows are split by the
// table's current partition spec first and each partition is sorted on
// its own.
//
// Each field sorts by its first source column, so a field whose
// transform does not preserve order (bucket, void) or that has several
// source columns only clusters rows by that column. Output files record
// order's id as sort_order_id when order is one of the table's sort
// orders (for example [Table.SortOrder]), every field is single-source,
// every field but the last is identity and the last preserves order;
// otherwise they record none.
//
// When every file of the group records order's id as its sort_order_id,
// every field of order is identity, every file was written under the
// table's current partition spec and no partition has more files than
// the scan concurrency ([WithCompactionScanConcurrency], GOMAXPROCS by
// default), the files of each partition are read as concurrent streams
// and merged. Memory then holds up to about five batches per file being
// merged rather than the whole group. A file whose rows turn out not to
// be sorted fails the group. Otherwise the whole group is held in memory
// decoded until its files are written; with the batches queued for the
// writer, that can reach about twice the group's decoded size. Set
// [WithCompactionSortRunBytes] to hold less.
//
// Rows are ordered only within a group, so files of different groups
// overlap on the sort key. Plan groups with
// [compaction.Config.MaxGroupSizeBytes] large enough to cover a
// partition, and small enough to fit in memory when its files are not
// already sorted.
// [WithCompactionArrowBatchSize] sets the rows per batch read and handed
// to the writer. An unsorted order is rejected by [ExecuteCompactionGroup].
func WithCompactionSortOrder(order SortOrder) CompactionGroupOption {
	return func(c *compactionGroupConfig) {
		c.sortOrder = &order
	}
}

// WithCompactionSortRunBytes lowers the memory of a [WithCompactionSortOrder]
// rewrite whose files are not already sorted. The group is sorted n decoded
// bytes at a time into runs that are held compressed and then merged, so
// memory grows with the group's compressed size instead of its decoded size,
// at the cost of more CPU time. Rows are still sorted across the whole group,
// but its files are read in any order, so rows that tie on the sort key may
// be written in any order.
//
// 256 MiB is a reasonable n: a smaller one makes more runs, and the merge
// holds a few decoded MiB of each. A non-positive value is ignored, which
// sorts the group as a whole. Without a sort order this has no effect.
func WithCompactionSortRunBytes(n int64) CompactionGroupOption {
	return func(c *compactionGroupConfig) {
		if n > 0 {
			c.sortRunBytes = n
		}
	}
}

type hilbertSpec struct {
	column string
	opts   []HilbertOption
}

// WithCompactionGeometryHilbertOrder switches the group rewrite from
// bin-pack to spatial clustering: the rows of the group are ordered by
// the Hilbert curve index of a top-level geometry or geography column,
// so rows close in space tend to share the same file and row group.
//
// This is not the multi-column hilbert(c1, c2) sort order of Java's
// rewrite_data_files procedure, which encodes primitive columns and
// does not accept geometry; it orders one geometry column by location.
//
// Each geometry is represented by the center of its planar XY bounding
// box and snapped to a grid of 2^bits cells per axis ([WithHilbertBits])
// over the extent of the data ([WithHilbertBounds] fixes the extent).
// Geometries are decoded as the writer's statistics decode them: ISO
// WKB and EWKB (with or without an SRID) are accepted, nested geometry
// collections are walked, and empty members are ignored. Rows with a
// null or empty geometry, or one made only of empty members, have no
// location and go last. Geography is accepted but ordered on planar
// x/y, with no antimeridian wrapping.
//
// Rows are split by the table's current partition spec first and each
// partition is ordered on its own. The whole group is held in memory
// decoded until its files are written, so plan groups with
// [compaction.Config.MaxGroupSizeBytes] large enough to cover a
// partition and small enough to fit in memory. Rows are ordered only
// within a group.
//
// Hilbert order is not an Iceberg sort order: output files record no
// sort_order_id. The option cannot be combined with
// [WithCompactionSortOrder]; [ExecuteCompactionGroup] rejects that, and
// a column that is not a geometry or geography column.
func WithCompactionGeometryHilbertOrder(column string, opts ...HilbertOption) CompactionGroupOption {
	return func(c *compactionGroupConfig) {
		c.hilbert = &hilbertSpec{column: column, opts: opts}
	}
}

// rewriteStrategy decides how a compaction group's rows are arranged
// before they are written: which rows are read in what order, and what
// the writer may assume about that order.
type rewriteStrategy interface {
	// records reads tasks with scan, deletes applied, and returns the
	// rows in the order they are to be written.
	records(ctx context.Context, scan *Scan, tasks []FileScanTask) (*arrow.Schema, iter.Seq2[arrow.RecordBatch, error], error)
	// writeOptions are added to the options the group is written with.
	writeOptions() []WriteRecordOption
}

// rewriteStrategy returns the strategy the options select: sort when a
// sort order is set, hilbert when a hilbert column is set, bin-pack
// otherwise.
func (c compactionGroupConfig) rewriteStrategy(tbl *Table) (rewriteStrategy, error) {
	if c.sortOrder == nil && c.hilbert == nil {
		return binPackStrategy{}, nil
	}
	if c.sortOrder != nil && c.hilbert != nil {
		return nil, fmt.Errorf("%w: compaction cannot combine a sort order with hilbert order", ErrInvalidOperation)
	}

	batchRows := int64(c.arrowBatchSize)
	if batchRows <= 0 {
		batchRows = int64(tbl.Properties().GetInt(tblutils.ParquetBatchSizeKey, tblutils.ParquetBatchSizeDefault))
	}

	if c.hilbert != nil {
		return newHilbertStrategy(tbl, c.hilbert.column, c.hilbert.opts, max(batchRows, 1))
	}

	return newSortStrategy(tbl, *c.sortOrder, max(batchRows, 1), c.sortRunBytes)
}

// binPackStrategy writes the group's rows in the order they are read.
type binPackStrategy struct{}

func (binPackStrategy) records(ctx context.Context, scan *Scan, tasks []FileScanTask) (*arrow.Schema, iter.Seq2[arrow.RecordBatch, error], error) {
	return scan.ReadTasks(ctx, tasks)
}

func (binPackStrategy) writeOptions() []WriteRecordOption { return nil }

// RewriteDataFiles compacts the given groups by reading data with
// deletes applied, writing new consolidated files, and atomically
// replacing the old files. Position delete files that are fully
// applied (every referenced data file is in the rewrite set) are
// removed automatically.
//
// On format v2 and later, the new files keep the data sequence number of
// the snapshot the groups were read from, as Java's use-starting-sequence-number
// does, so an equality delete committed concurrently still applies to their
// rows and does not fail the commit. The atomic path does this only when the
// transaction has staged no snapshot before the rewrite.
//
// Cleanup beyond deletes attached to the rewrite tasks is the caller's
// responsibility: compute the dead sets with
// [compaction.CollectDeadEqualityDeletesWithSpecs] and
// [compaction.CollectDeadPositionDeletes] (against the same snapshot
// the rewrite is staged on) and pass them via
// [RewriteDataFilesOptions.ExtraDeleteFilesToRemove]. The executor
// only orchestrates the commit; it does not impose a cleanup policy.
// This split keeps the pure spec predicate in table/compaction and
// the unexported snapshot machinery in table.
//
// Use [compaction.Config.PlanCompaction] to produce the groups, then
// convert [compaction.Group] → [CompactionTaskGroup] and pass them
// here. Distributed coordinators stage worker results via
// [ExecuteCompactionGroup] and commit them via [Transaction.NewRewrite]
// + [RewriteFiles.ApplyResult] + [RewriteFiles.Commit] instead.
//
// Plan all groups from the same snapshot. Tasks from [Scan.PlanFiles] carry
// this ID so the rewrite can detect deletes committed before the transaction
// began. If supplying tasks without an ID, plan from the transaction's table.
func (t *Transaction) RewriteDataFiles(ctx context.Context, groups []CompactionTaskGroup, opts RewriteDataFilesOptions) (_ *RewriteResult, err error) {
	if opts.MaxConcurrentFileGroupRewrites < 0 {
		return nil, fmt.Errorf("%w: MaxConcurrentFileGroupRewrites must be non-negative", ErrInvalidOperation)
	}
	if opts.PartialProgress {
		return t.rewriteDataFilesPartial(ctx, groups, opts)
	}
	if len(groups) == 0 {
		if err := t.checkNotNil(); err != nil {
			return nil, err
		}
		t.mx.Lock()
		defer t.mx.Unlock()
		if _, err := t.txnMeta(); err != nil {
			return nil, err
		}

		return &RewriteResult{}, nil
	}

	_, planning, err := t.rewritePlanningTransaction()
	if err != nil {
		return nil, err
	}
	snapshotID, err := compactionPlanningSnapshotID(groups)
	if err != nil {
		return nil, err
	}
	snapshotID = planning.rewriteStartSnapshotID(snapshotID)
	checkedHead := planning.planningSnapshot(planning.meta)
	if snapshotID != nil {
		files, err := compactionSourceFiles(groups)
		if err != nil {
			return nil, err
		}
		if err := planning.validateRewriteFromSnapshot(ctx, checkedHead, snapshotID, files, nil); err != nil {
			return nil, fmt.Errorf("validate compaction from planning snapshot: %w", err)
		}
	}

	staged, err := planning.StagedTable()
	if err != nil {
		return nil, err
	}
	if err := validateCompactionPlanLineage(ctx, staged.Table, t.branch, groups); err != nil {
		return nil, err
	}

	result := &RewriteResult{}
	rewrite := t.NewRewrite(opts.SnapshotProps)
	if checkedHead != nil {
		rewrite.validatedPlanHeadID = &checkedHead.SnapshotID
	}
	stagedDeleteFiles := make(map[string]struct{})
	if start := startingSnapshot(planning.tbl.Metadata(), t.branch); start != nil {
		if head := latestSnapshotForBranch(staged.Metadata(), t.branch); head != nil && head.SnapshotID == start.SnapshotID {
			rewrite.DataSequenceNumber(start.SequenceNumber)
		}
	}
	var outputs []CompactionGroupResult
	defer func() {
		if err == nil || len(outputs) == 0 {
			return
		}
		fs, cleanupErr := staged.fsF(context.WithoutCancel(ctx))
		if cleanupErr == nil {
			cleanupErr = cleanupCompactionOutputs(fs, outputs)
		}
		if cleanupErr != nil {
			err = errors.Join(err, fmt.Errorf("clean up atomic rewrite outputs: %w", cleanupErr))
		}
	}()

	nonEmpty := make([]CompactionTaskGroup, 0, len(groups))
	for _, group := range groups {
		if len(group.Tasks) > 0 {
			nonEmpty = append(nonEmpty, group)
		}
	}

	results, err := executeCompactionGroups(ctx, staged.Table, t.branch, nonEmpty, opts.MaxConcurrentFileGroupRewrites, opts.GroupOptions)
	if err != nil {
		fs, fsErr := staged.fsF(context.WithoutCancel(ctx))
		if fsErr == nil {
			fsErr = cleanupCompactionOutputs(fs, results)
		}
		if fsErr != nil {
			return result, errors.Join(err, fmt.Errorf("clean up rewrite outputs: %w", fsErr))
		}

		return result, err
	}
	for _, gr := range results {
		if len(gr.NewDataFiles) > 0 {
			outputs = append(outputs, gr)
		}
	}

	for _, gr := range results {
		if len(gr.OldDataFiles) == 0 && len(gr.NewDataFiles) == 0 {
			continue
		}

		rewrite.ApplyResult(gr)
		accumulateGroupMetrics(result, gr)
		for _, df := range gr.SafePosDeletes {
			stagedDeleteFiles[df.FilePath()] = struct{}{}
		}
		for _, df := range gr.SafeDeletionVectors {
			stagedDeleteFiles[df.FilePath()] = struct{}{}
		}
	}

	if result.RewrittenGroups == 0 {
		return result, nil
	}

	// Extra delete files may overlap what the groups already staged
	// (e.g. [compaction.CollectDeadPositionDeletes] output includes
	// deletes attached to rewritten tasks); ReplaceFiles rejects
	// duplicate removals, so stage each file once.
	for _, df := range opts.ExtraDeleteFilesToRemove {
		if _, ok := stagedDeleteFiles[df.FilePath()]; ok {
			continue
		}
		stagedDeleteFiles[df.FilePath()] = struct{}{}
		rewrite.DeleteFile(df)
		switch {
		case df.ContentType() == iceberg.EntryContentEqDeletes:
			result.RemovedEqualityDeleteFiles++
		case IsDeletionVector(df):
			result.RemovedDeletionVectorFiles++
		default:
			result.RemovedPositionDeleteFiles++
		}
	}

	if err := rewrite.Commit(ctx); err != nil {
		return result, fmt.Errorf("commit compaction: %w", err)
	}

	// Count only automatic delete-file removals that the coordinator kept.
	for _, df := range rewrite.autoDeleteFilesToRemove {
		if IsDeletionVector(df) {
			result.RemovedDeletionVectorFiles++
		} else {
			result.RemovedPositionDeleteFiles++
		}
	}

	return result, nil
}

// ExecuteCompactionGroup reads a compaction group's tasks (with
// deletes applied), writes consolidated output files via
// [WriteRecords], and collects delete-file removal candidates for the
// rewrite snapshot. It does not commit — the caller
// hands the result to a coordinator that uses [Transaction.NewRewrite]
// + [RewriteFiles.ApplyResult] + [RewriteFiles.Commit] to stage the
// atomic commit.
//
// Empty groups return a zero [CompactionGroupResult] without doing
// any I/O.
//
// Every task must represent one complete physical data file with no residual
// row filter. Compaction applies the attached deletes, then replaces each
// source file in full; partial ranges or residual filters would otherwise
// silently discard rows when the original task is replaced.
//
// On a v3 table, each task must carry its inherited data sequence number.
// Once the table has assigned row IDs, standalone workers also require the
// inherited first row ID. Use a local scan plan where the catalog allows it
// and preserve [CompactionGroupResult.SourceRowLineage] in worker results.
//
// In-process callers should prefer [Transaction.RewriteDataFiles],
// which drives this and the commit step in one call.
//
// Tunables are exposed via [CompactionGroupOption]. Bin-pack groups from
// older specs use the fanout writer to split rows by the current spec.
func ExecuteCompactionGroup(ctx context.Context, tbl *Table, group CompactionTaskGroup, opts ...CompactionGroupOption) (CompactionGroupResult, error) {
	return executeCompactionGroup(ctx, tbl, "", group, opts...)
}

func executeCompactionGroup(ctx context.Context, tbl *Table, branch string, group CompactionTaskGroup, opts ...CompactionGroupOption) (CompactionGroupResult, error) {
	if len(group.Tasks) == 0 {
		return CompactionGroupResult{PartitionKey: group.PartitionKey}, nil
	}

	seenFiles := make(map[string]struct{}, len(group.Tasks))
	var planningSnapshots compactionPlanningSnapshots
	for _, task := range group.Tasks {
		if task.File == nil {
			return CompactionGroupResult{}, fmt.Errorf("%w: compaction task has no data file", ErrInvalidOperation)
		}
		path := task.File.FilePath()
		if _, ok := seenFiles[path]; ok {
			return CompactionGroupResult{}, fmt.Errorf("%w: compaction group contains duplicate data file %q", ErrInvalidOperation, path)
		}
		seenFiles[path] = struct{}{}

		fileSize := task.File.FileSizeBytes()
		if task.Start != 0 || task.Length < 0 || (task.Length > 0 && task.Length != fileSize) {
			return CompactionGroupResult{}, fmt.Errorf("%w: compaction task for %q must cover the whole data file", ErrInvalidOperation, path)
		}
		if task.Residual != nil && !task.Residual.Equals(iceberg.AlwaysTrue{}) {
			return CompactionGroupResult{}, fmt.Errorf("%w: compaction task for %q has a residual row filter", ErrInvalidOperation, path)
		}
		if err := planningSnapshots.add(task.PlanningSnapshotID); err != nil {
			return CompactionGroupResult{}, err
		}
	}
	snapshotID, err := planningSnapshots.resolve(nil)
	if err != nil {
		return CompactionGroupResult{}, err
	}

	cfg := compactionGroupConfig{}
	for _, opt := range opts {
		opt(&cfg)
	}

	strategy, err := cfg.rewriteStrategy(tbl)
	if err != nil {
		return CompactionGroupResult{}, fmt.Errorf("compaction group %q: %w", group.PartitionKey, err)
	}
	binPack, isBinPack := strategy.(binPackStrategy)
	if isBinPack {
		if err := binPack.validatePartition(group.Tasks); err != nil {
			return CompactionGroupResult{}, err
		}
	}

	scanOpts := []ScanOption{WithCompleteFieldIDs()}
	if cfg.scanConcurrency > 0 {
		scanOpts = append(scanOpts, WithMaxConcurrency(cfg.scanConcurrency))
	}
	if cfg.arrowBatchSize > 0 {
		scanOpts = append(scanOpts, WithArrowBatchSize(cfg.arrowBatchSize))
	}

	if err := validateCompactionRowLineage(tbl.metadata, branch, group.Tasks); err != nil {
		return CompactionGroupResult{}, err
	}
	isV3 := tbl.metadata.FormatVersion() >= 3
	// Before the first v3 snapshot on a branch, both lineage columns are
	// null. Omit them so rewritten legacy rows inherit the output file's
	// first row ID and sequence number. Validation above rejects mixed groups.
	preserveLineage := isV3 && group.Tasks[0].FirstRowID != nil
	if preserveLineage {
		scanOpts = append(scanOpts, WithRowLineage())
	}

	arrowSchema, records, err := strategy.records(ctx, tbl.Scan(scanOpts...), group.Tasks)
	if err != nil {
		return CompactionGroupResult{}, fmt.Errorf("read tasks for compaction group %q: %w", group.PartitionKey, err)
	}

	// A prior spec's partition can split into several current partitions.
	// Sort and Hilbert cluster by the current spec before writing.
	var writeOpts []WriteRecordOption
	currentSpec := tbl.Spec()
	if !isBinPack || int(group.Tasks[0].File.SpecID()) == currentSpec.ID() {
		writeOpts = append(writeOpts, WithClusteredWrite())
	}
	if cfg.targetFileSize > 0 {
		writeOpts = append(writeOpts, WithTargetFileSize(cfg.targetFileSize))
	}
	if cfg.recordBatchBufferSize > 0 {
		writeOpts = append(writeOpts, WithRecordBatchBufferSize(cfg.recordBatchBufferSize))
	}
	if cfg.parquetRowGroupLimit > 0 {
		writeOpts = append(writeOpts, WithParquetRowGroupLimit(cfg.parquetRowGroupLimit))
	}
	if preserveLineage {
		// Rebuild the arrow schema from the projected iceberg schema so the
		// reserved row-lineage field IDs (_row_id, _last_updated_sequence_number)
		// are attached as Arrow field metadata. ArrowSchemaToIceberg prefers
		// embedded field IDs when present and otherwise falls back to the
		// table's name mapping — which doesn't (and cannot) contain the
		// reserved metadata column names, so the fallback path panics.
		projectedSchema := iceberg.SchemaWithRowLineage(tbl.Schema())
		arrowSchema, err = SchemaToArrowSchemaWithOptions(projectedSchema, ArrowSchemaOptions{
			IncludeFieldIDs: true,
			TableProperties: tbl.Metadata().Properties(),
		})
		if err != nil {
			return CompactionGroupResult{}, fmt.Errorf("build arrow schema for lineage write in group %q: %w", group.PartitionKey, err)
		}
		writeOpts = append(writeOpts, WithPreserveRowLineage(projectedSchema))
	}
	writeOpts = append(writeOpts, strategy.writeOptions()...)

	var (
		newFiles   []iceberg.DataFile
		bytesAfter int64
	)
	for df, err := range WriteRecords(ctx, tbl, arrowSchema, records, writeOpts...) {
		if err != nil {
			return CompactionGroupResult{
				PartitionKey: group.PartitionKey,
				NewDataFiles: newFiles,
				BytesAfter:   bytesAfter,
			}, fmt.Errorf("write compacted files for group %q: %w", group.PartitionKey, err)
		}
		newFiles = append(newFiles, df)
		bytesAfter += df.FileSizeBytes()
	}

	oldFiles := make([]iceberg.DataFile, 0, len(group.Tasks))
	var sourceLineage map[string]CompactionSourceRowLineage
	if isV3 {
		sourceLineage = make(map[string]CompactionSourceRowLineage, len(group.Tasks))
	}
	for _, task := range group.Tasks {
		oldFiles = append(oldFiles, task.File)
		if isV3 {
			lineage := CompactionSourceRowLineage{DataSequenceNumber: *task.DataSequenceNumber}
			if task.FirstRowID != nil {
				lineage.FirstRowID = new(*task.FirstRowID)
			}
			sourceLineage[task.File.FilePath()] = lineage
		}
	}

	return CompactionGroupResult{
		PartitionKey:        group.PartitionKey,
		PlanningSnapshotID:  snapshotID,
		OldDataFiles:        oldFiles,
		NewDataFiles:        newFiles,
		SafePosDeletes:      CollectSafePositionDeletes(group.Tasks),
		SafeDeletionVectors: CollectSafeDeletionVectors(group.Tasks),
		BytesBefore:         group.TotalSizeBytes,
		BytesAfter:          bytesAfter,
		PreservedRowLineage: isV3,
		SourceRowLineage:    sourceLineage,
	}, nil
}

// executeCompactionGroups runs executeCompactionGroup for each group, at most
// n at a time, and returns the results in input order. On error it still
// returns every slot, so the caller can remove the files the groups wrote.
func executeCompactionGroups(ctx context.Context, tbl *Table, branch string, groups []CompactionTaskGroup, n int, opts []CompactionGroupOption) ([]CompactionGroupResult, error) {
	results := make([]CompactionGroupResult, len(groups))
	err := runBounded(ctx, max(n, 1), len(groups), func(ctx context.Context, i int) error {
		var err error
		results[i], err = executeCompactionGroup(ctx, tbl, branch, groups[i], opts...)

		return err
	})

	return results, err
}

// rewriteDataFilesPartial executes groups and commits them in durable batches.
// A batch is the atomic unit for both the MaxCommits bound and delete cleanup:
// classic position deletes are rechecked against the union of every old data
// file in the batch before they are removed. A later batch can fail without
// rolling back snapshots already committed for earlier batches. Each batch is
// also checked against every delete committed since the groups were planned,
// since an earlier batch's retry or post-conflict refresh can make those
// snapshots part of its base.
func (t *Transaction) rewriteDataFilesPartial(ctx context.Context, groups []CompactionTaskGroup, opts RewriteDataFilesOptions) (*RewriteResult, error) {
	if err := t.checkNotNil(); err != nil {
		return nil, err
	}
	t.mx.Lock()
	defer t.mx.Unlock()

	meta, err := t.txnMeta()
	if err != nil {
		return nil, err
	}
	if err := t.checkUsable(); err != nil {
		return nil, err
	}
	result := &RewriteResult{Table: t.tbl}
	if len(meta.updates) > 0 || len(t.reqs) > 0 || len(t.validators) > 0 {
		return nil, fmt.Errorf("%w: partial progress requires a fresh transaction",
			ErrInvalidOperation)
	}
	maxCommits := opts.MaxCommits
	if maxCommits == 0 {
		maxCommits = 10
	}
	if maxCommits < 0 {
		return nil, fmt.Errorf("%w: MaxCommits must be non-negative", ErrInvalidOperation)
	}
	if opts.MaxConflictRetries < 0 || opts.MinInputFilesOnRetry < 0 {
		return nil, fmt.Errorf("%w: conflict retries and minimum input count must be non-negative", ErrInvalidOperation)
	}
	adaptive := opts.MaxConflictRetries > 0 && t.tbl.metadata.FormatVersion() >= 2
	maxFailedCommits := opts.MaxFailedCommits
	if len(groups) == 0 {
		return result, nil
	}

	pendingGroups := make([]CompactionTaskGroup, 0, len(groups))
	for _, group := range groups {
		if len(group.Tasks) > 0 {
			pendingGroups = append(pendingGroups, group)
		}
	}
	if len(pendingGroups) == 0 {
		return result, nil
	}

	// Match Iceberg's action semantics: MaxCommits is a bound on snapshots,
	// not on the number of groups processed. Distribute all groups across at
	// most MaxCommits batches.
	groupsPerCommit := (len(pendingGroups)-1)/maxCommits + 1
	props := maps.Clone(opts.SnapshotProps)
	current := t.tbl
	start := startingSnapshot(t.tbl.Metadata(), t.branch)
	replaceOpts := []WriteOption{withRewriteSemantics()}
	if start != nil {
		replaceOpts = append(replaceOpts, withDataSequenceNumber(start.SequenceNumber))
	}
	snapshotID, err := compactionPlanningSnapshotID(pendingGroups)
	if err != nil {
		return result, err
	}
	snapshotID = t.rewriteStartSnapshotID(snapshotID)
	sources, err := compactionSourceFiles(pendingGroups)
	if err != nil {
		return result, err
	}
	sincePlanning := rewriteConflictsSincePlanning{
		checkedSnapshotID: snapshotID,
		branch:            t.branch,
		sourcePaths:       rewriteSourcePaths(sources),
	}
	failedCommits := 0
	var assignedLineage map[string]CompactionSourceRowLineage
	// The first v3 snapshot gives the remaining source files their row IDs.
	readAssignedLineage := func(fs iceio.IO, previousParent *Snapshot, next *Table, remaining []CompactionTaskGroup) error {
		if len(remaining) == 0 || previousParent == nil || previousParent.FirstRowID != nil {
			return nil
		}
		newHead := latestSnapshotForBranch(next.metadata, t.branch)
		if newHead == nil || newHead.FirstRowID == nil {
			return nil
		}
		paths := make(map[string]struct{})
		for _, group := range remaining {
			for _, task := range group.Tasks {
				if task.File != nil && task.FirstRowID == nil {
					paths[task.File.FilePath()] = struct{}{}
				}
			}
		}
		var err error
		assignedLineage, err = readCompactionSourceLineage(ctx, fs, newHead, paths)
		if err != nil {
			return fmt.Errorf("read first row IDs of the remaining compaction sources: %w", err)
		}

		return nil
	}
	refreshAfterFailure := func(fs iceio.IO, batchNum int, remaining []CompactionTaskGroup) error {
		if len(remaining) == 0 {
			return nil
		}
		refreshed := *current
		if err := refreshed.Refresh(ctx); err != nil {
			return fmt.Errorf("refresh table after failed partial rewrite batch %d: %w", batchNum, err)
		}
		previousParent := latestSnapshotForBranch(current.metadata, t.branch)
		if err := readAssignedLineage(fs, previousParent, &refreshed, remaining); err != nil {
			return err
		}
		current = &refreshed

		return nil
	}

	var refreshPending bool
	var retries []rewriteRetry
	var preparing rewriteRetry
	defer func() {
		// Preserve the original rejection if a retry fails to replan,
		// read, or stage. Once submitted, its outcome may be unknown.
		if preparing.cause != nil {
			failedRewrite(result, preparing.groups, preparing.cause)
		}

		// On early exit, report siblings of a failed batch which never
		// got their retry, including when the failure limit was reached.
		for _, queued := range retries {
			failedRewrite(result, queued.groups, queued.cause)
		}
	}()
	var batchEnd, batchNum, remainingRetries, commits int
	for batchEnd < len(pendingGroups) || len(retries) != 0 {
		if err := ctx.Err(); err != nil {
			return result, err
		}

		var batch rewriteRetry
		if len(retries) == 0 {
			batchNum++
			startIndex := batchEnd
			batchEnd = min(batchEnd+groupsPerCommit, len(pendingGroups))
			batch.groups = pendingGroups[startIndex:batchEnd]
			if adaptive {
				remainingRetries = opts.MaxConflictRetries
			}
		} else {
			batch, retries = retries[0], retries[1:]
			// Leave one snapshot for every unattempted original batch.
			reserved := (len(pendingGroups) - batchEnd + groupsPerCommit - 1) / groupsPerCommit
			if remainingRetries == 0 || commits+reserved >= maxCommits {
				failedRewrite(result, batch.groups, batch.cause)

				continue
			}
			preparing = batch
			if err := waitRewriteRetry(ctx, uint(opts.MaxConflictRetries-remainingRetries)); err != nil {
				return result, err
			}
			remainingRetries--
		}
		batchGroups := batch.groups
		reject := func(cause error) {
			preparing = rewriteRetry{}
			if remainingRetries == 0 || (maxFailedCommits > 0 && failedCommits > maxFailedCommits) {
				failedRewrite(result, batchGroups, cause)

				return
			}
			retries = append(retries, retryRewrite(result, batch, cause, opts.MinInputFilesOnRetry)...)
		}
		batchResults := make([]CompactionGroupResult, 0, len(batchGroups))
		rewrittenPaths := make(map[string]struct{})
		rewrittenFiles := make([]iceberg.DataFile, 0)
		fs, err := current.fsF(ctx)
		if err != nil {
			return result, fmt.Errorf("open table IO for partial rewrite batch: %w", err)
		}

		// At preflight or after a confirmed rejection, a planning
		// refresh failure should affect only the active batch.
		refreshNext := func(cause error, canRetry bool) error {
			remaining := pendingGroups[batchEnd:]
			if canRetry || (remainingRetries > 0 && len(retries) > 0) {
				remaining = pendingGroups
			}
			if refreshErr := refreshAfterFailure(fs, batchNum, remaining); refreshErr != nil {
				preparing = rewriteRetry{}
				if !adaptive {
					failedRewrite(result, batchGroups, cause)

					return refreshErr
				}
				failedRewrite(result, batchGroups, errors.Join(cause, refreshErr))
				refreshPending = true

				return ctx.Err()
			}

			return nil
		}

		// A new attempt that cannot obtain its parent or replan is a
		// separate failed batch. refreshNext handles an already counted one.
		failPlanning := func(err error) error {
			preparing = rewriteRetry{}
			cause := errors.Join(batch.cause, err)
			failedRewrite(result, batchGroups, cause)
			failedCommits++
			if maxFailedCommits > 0 && failedCommits > maxFailedCommits {
				return fmt.Errorf("plan partial rewrite batch %d: %w (maximum failed commits reached)", batchNum, cause)
			}

			return ctx.Err()
		}

		// A failed refresh leaves current unchanged. Obtain a fresh parent
		// before executing any later work, including queued siblings.
		if refreshPending {
			if err := refreshAfterFailure(fs, batchNum, pendingGroups); err != nil {
				if err := failPlanning(err); err != nil {
					return result, err
				}

				continue
			}
			refreshPending = false
			fs, err = current.fsF(ctx)
			if err != nil {
				return result, err
			}
		}

		// The batch's commit validator starts at the transaction base. Check
		// history before that point as well, including changes absorbed by an
		// earlier batch's retry.
		var eqDeleteFloor *int64
		if spec := current.Spec(); start != nil && groupsInSpec(batchGroups, spec.ID()) {
			eqDeleteFloor = &start.SequenceNumber
		}
		if err := sincePlanning.validate(ctx, current, fs, batchGroups, eqDeleteFloor, batch.replan); err != nil {
			if !errors.Is(err, ErrCommitFailed) {
				return result, fmt.Errorf("validate partial rewrite batch %d against its planning snapshot: %w", batchNum, err)
			}

			failedCommits++
			if maxFailedCommits > 0 && failedCommits > maxFailedCommits {
				reject(err)

				return result, fmt.Errorf("reject partial rewrite batch %d: %w (maximum failed commits reached)",
					batchNum, err)
			}
			// The full history could not be loaded for a stale metadata revision.
			if current.snapshotHistoryRefsOnly {
				canRetry := remainingRetries > 0 && batch.canRetry(err, opts.MinInputFilesOnRetry)
				if refreshErr := refreshNext(err, canRetry); refreshErr != nil {
					return result, refreshErr
				}
				if refreshPending {
					continue
				}
			}
			reject(err)

			continue
		}

		if batch.replan {
			if err := replanRewrite(ctx, current, t.branch, batchGroups); err != nil {
				if err := failPlanning(err); err != nil {
					return result, err
				}

				continue
			}
		}

		cleanupBatch := func(cause error, extras ...CompactionGroupResult) error {
			results := batchResults
			if len(extras) > 0 {
				results = make([]CompactionGroupResult, 0, len(batchResults)+len(extras))
				results = append(results, batchResults...)
				results = append(results, extras...)
			}
			if cleanupErr := cleanupCompactionOutputs(fs, results); cleanupErr != nil {
				return errors.Join(cause, fmt.Errorf("clean up partial rewrite batch outputs: %w", cleanupErr))
			}

			return cause
		}

		if assignedLineage != nil {
			for i, group := range batchGroups {
				batchGroups[i], err = refreshCompactionRowIDs(group, assignedLineage)
				if err != nil {
					return result, cleanupBatch(err)
				}
			}
		}
		results, err := executeCompactionGroups(ctx, current, t.branch, batchGroups, opts.MaxConcurrentFileGroupRewrites, opts.GroupOptions)
		if err != nil {
			return result, cleanupBatch(err, results...)
		}

		for _, gr := range results {
			if len(gr.OldDataFiles) == 0 && len(gr.NewDataFiles) == 0 {
				continue
			}
			batchResults = append(batchResults, gr)
			for _, df := range gr.OldDataFiles {
				if _, ok := rewrittenPaths[df.FilePath()]; ok {
					continue
				}
				rewrittenPaths[df.FilePath()] = struct{}{}
				rewrittenFiles = append(rewrittenFiles, df)
			}
		}

		if len(batchResults) == 0 {
			preparing = rewriteRetry{}

			continue
		}

		deadPositionDeletes, err := CollectDeadPositionDeletes(
			ctx, fs, latestSnapshotForBranch(current.Metadata(), t.branch), rewrittenPaths)
		if err != nil {
			return result, cleanupBatch(fmt.Errorf("collect dead position deletes for partial rewrite batch: %w", err))
		}

		// Deletion vectors are one-to-one with their referenced data file, so
		// task-level results are sufficient. Deduplicate by reference because
		// ReplaceFiles rejects multiple DVs for one data file.
		safeDVs := make([]iceberg.DataFile, 0)
		seenDVRefs := make(map[string]struct{})
		for _, gr := range batchResults {
			for _, dv := range gr.SafeDeletionVectors {
				ref := dv.ReferencedDataFile()
				if ref == nil {
					continue
				}
				if _, ok := seenDVRefs[*ref]; ok {
					continue
				}
				seenDVRefs[*ref] = struct{}{}
				safeDVs = append(safeDVs, dv)
			}
		}
		deletesToRemove := append(deadPositionDeletes, safeDVs...)

		groupTxn, err := current.NewTransactionOnBranch(t.branch)
		if err != nil {
			return result, cleanupBatch(fmt.Errorf("create transaction for partial rewrite batch: %w", err))
		}
		newDataFiles := make([]iceberg.DataFile, 0)
		oldDataFiles := make([]iceberg.DataFile, 0, len(rewrittenFiles))
		sourceLineage := make(map[string]CompactionSourceRowLineage)
		for _, gr := range batchResults {
			oldDataFiles = append(oldDataFiles, gr.OldDataFiles...)
			newDataFiles = append(newDataFiles, gr.NewDataFiles...)
			maps.Copy(sourceLineage, gr.SourceRowLineage)
		}
		if err := groupTxn.ReplaceFiles(ctx, oldDataFiles, newDataFiles, deletesToRemove,
			props, append(slices.Clone(replaceOpts), withCompactionSourceRowLineage(sourceLineage))...); err != nil {
			// No catalog submission was made. A failed manifest-list write
			// can still leave completed manifests on the child transaction.
			return result, cleanupBatch(errors.Join(fmt.Errorf("stage partial rewrite batch: %w", err),
				groupTxn.CleanupStagedFiles(context.WithoutCancel(ctx))))
		}

		preparing = rewriteRetry{}
		next, err := groupTxn.commit(ctx, adaptive)
		if err != nil {
			if next != nil {
				// A non-nil table means the catalog commit succeeded even if a
				// post-commit hook returned an error. Keep the committed state and
				// stop before planning another batch from an error-bearing result.
				recordCommittedRewriteBatch(result, next, batchResults, deadPositionDeletes, safeDVs, &current, t)

				return result, err
			}

			// Only a conflict lets the loop move on to the next batch, since each
			// batch commits through its own transaction built on the current
			// table. Any other failure stops the rewrite. It may be of unknown
			// commit state, so continuing could apply later batches on stale state.
			var unknown *commitStateUnknownError
			if errors.As(err, &unknown) || errors.Is(err, ErrCommitThrottled) || errors.Is(err, ErrCommitLanded) {
				t.committed = true

				return result, err
			}
			if !errors.Is(err, ErrCommitFailed) {
				t.committed = true
				if adaptive {
					if batch.cause != nil {
						failedRewrite(result, batchGroups, errors.Join(batch.cause, err))
					}

					return result, cleanupBatch(errors.Join(err, groupTxn.CleanupStagedFiles(context.WithoutCancel(ctx))))
				}

				return result, err
			}

			failedCommits++
			cleanupErr := cleanupCompactionOutputs(fs, batchResults)
			if adaptive {
				cleanupErr = errors.Join(cleanupErr, groupTxn.CleanupStagedFiles(context.WithoutCancel(ctx)))
			}
			if cleanupErr != nil {
				failedRewrite(result, batchGroups, err)

				return result, errors.Join(err, fmt.Errorf("clean up failed partial rewrite batch outputs: %w", cleanupErr))
			}
			if maxFailedCommits > 0 && failedCommits > maxFailedCommits {
				failedRewrite(result, batchGroups, err)

				return result, fmt.Errorf("commit partial rewrite batch %d: %w (maximum failed commits reached)",
					batchNum, err)
			}

			canRetry := remainingRetries > 0 && batch.canRetry(err, opts.MinInputFilesOnRetry)
			if refreshErr := refreshNext(err, canRetry); refreshErr != nil {
				return result, refreshErr
			}
			if refreshPending {
				continue
			}
			// Classify a bare CAS failure (e.g. when replay is disabled)
			// and collect any additional file-scoped targets at the new head.
			if canRetry {
				validation := rewriteConflictsSincePlanning{
					checkedSnapshotID: snapshotID, branch: t.branch, sourcePaths: sincePlanning.sourcePaths,
				}
				if batch.replan {
					validation.checkedSnapshotID = batchGroups[0].Tasks[0].PlanningSnapshotID
				}
				if conflict := validation.validate(ctx, current, fs, batchGroups, eqDeleteFloor, false); errors.Is(conflict, ErrConflictingDeleteFiles) {
					err = conflict
				} else if conflict != nil {
					// Keep the original conflict for retry selection. Preflight
					// validates the remaining files again before writing.
					err = errors.Join(err, fmt.Errorf("check partial rewrite conflict: %w", conflict))
					if ctx.Err() != nil {
						failedRewrite(result, batchGroups, err)

						return result, ctx.Err()
					}
				}
			}
			reject(err)

			continue
		}

		commits++
		previousParent := latestSnapshotForBranch(current.metadata, t.branch)
		recordCommittedRewriteBatch(result, next, batchResults, deadPositionDeletes, safeDVs, &current, t)
		if err := readAssignedLineage(fs, previousParent, next, pendingGroups[batchEnd:]); err != nil {
			return result, err
		}
	}

	return result, nil
}

func recordCommittedRewriteBatch(
	result *RewriteResult,
	next *Table,
	batchResults []CompactionGroupResult,
	deadPositionDeletes []iceberg.DataFile,
	safeDVs []iceberg.DataFile,
	current **Table,
	txn *Transaction,
) {
	*current = next
	txn.tbl = next
	txn.committed = true
	for _, gr := range batchResults {
		accumulateGroupMetrics(result, gr)
		result.CompletedGroups = append(result.CompletedGroups, gr)
	}
	result.RemovedPositionDeleteFiles += len(deadPositionDeletes)
	result.RemovedDeletionVectorFiles += len(safeDVs)
	result.Table = next
}

func cleanupCompactionOutputs(fs iceio.IO, batchResults []CompactionGroupResult) error {
	paths := make(map[string]struct{})
	for _, result := range batchResults {
		for _, file := range result.NewDataFiles {
			paths[file.FilePath()] = struct{}{}
		}
	}

	var cleanupErr error
	for path := range paths {
		if err := fs.Remove(context.Background(), path); err != nil && !errors.Is(err, iofs.ErrNotExist) {
			cleanupErr = errors.Join(cleanupErr, fmt.Errorf("remove %s: %w", path, err))
		}
	}

	return cleanupErr
}

func accumulateGroupMetrics(r *RewriteResult, gr CompactionGroupResult) {
	r.RewrittenGroups++
	r.AddedDataFiles += len(gr.NewDataFiles)
	r.RemovedDataFiles += len(gr.OldDataFiles)
	r.BytesBefore += gr.BytesBefore
	r.BytesAfter += gr.BytesAfter
}

// rewriteValidator builds a conflictValidatorFunc that rejects the
// commit if a concurrent snapshot added delete files targeting any of
// the rewritten data files — by referenced-data-file path, by
// file_path bounds, by partition overlap for partition-scoped
// pos-deletes, or any eq-delete whose data sequence number is not above
// eqDeleteFloor (every eq-delete when eqDeleteFloor is nil).
// Always runs — no isolation gating, because rewrite is a structural
// operation, not a user-facing isolation choice.
func rewriteValidator(rewrittenFiles []iceberg.DataFile, eqDeleteFloor *int64) conflictValidatorFunc {
	return rewriteValidatorWithReferencedDataFiles(rewrittenFiles, nil, eqDeleteFloor)
}

// rewriteValidatorWithReferencedDataFiles extends rewrite validation to data
// files targeted by deletion vectors added by the rewrite. Existing targets
// must remain live, and no concurrent delete may be added for them before the
// rewrite commits; otherwise the rewrite could create a duplicate DV or leave
// a position delete surviving beside the new DV.
func rewriteValidatorWithReferencedDataFiles(
	rewrittenFiles []iceberg.DataFile,
	referencedDataFilePaths []string,
	eqDeleteFloor *int64,
) conflictValidatorFunc {
	return func(cc *conflictContext) error {
		if cc == nil {
			return nil
		}
		if err := validateDataFilesExist(cc, referencedDataFilePaths, nil); err != nil {
			return err
		}

		return validateRewriteConflicts(cc, rewrittenFiles, eqDeleteFloor)
	}
}

// startingSnapshot returns the branch head in meta, whose sequence number
// compaction output keeps. It returns nil on format v1, which has no
// sequence numbers.
func startingSnapshot(meta Metadata, branch string) *Snapshot {
	if meta.FormatVersion() < 2 {
		return nil
	}

	return latestSnapshotForBranch(meta, branch)
}

// groupsInSpec reports whether every task file in groups has the given spec.
func groupsInSpec(groups []CompactionTaskGroup, specID int) bool {
	for _, group := range groups {
		for _, task := range group.Tasks {
			if int(task.File.SpecID()) != specID {
				return false
			}
		}
	}

	return true
}

// CollectSafePositionDeletes returns position delete files from the
// tasks as removal candidates. A delete may still apply to other data files.
// [RewriteFiles.Commit] checks those candidates against the full rewrite set
// and the staged snapshot. Coordinators using a different commit path can call
// [compaction.CollectDeadPositionDeletes] against the same snapshot and the
// complete set of rewritten data files.
func CollectSafePositionDeletes(tasks []FileScanTask) []iceberg.DataFile {
	seen := make(map[string]bool)
	var safe []iceberg.DataFile

	for _, task := range tasks {
		for _, df := range task.DeleteFiles {
			if df.ContentType() != iceberg.EntryContentPosDeletes || IsDeletionVector(df) {
				continue
			}

			path := df.FilePath()
			if seen[path] {
				continue
			}
			seen[path] = true
			safe = append(safe, df)
		}
	}

	return safe
}

// CollectSafeDeletionVectors returns the vectors that reference their task's
// data file, deduplicated by the referenced path.
func CollectSafeDeletionVectors(tasks []FileScanTask) []iceberg.DataFile {
	seen := make(map[string]struct{})
	var safe []iceberg.DataFile

	for _, task := range tasks {
		if task.File == nil {
			continue
		}
		path := task.File.FilePath()
		for _, dv := range task.DeletionVectorFiles {
			if dv == nil || !IsDeletionVector(dv) {
				continue
			}
			ref := iceberginternal.BorrowedDataFileReferencedDataFile(dv)
			if ref == nil || *ref != path {
				continue
			}
			if _, ok := seen[*ref]; ok {
				continue
			}
			seen[*ref] = struct{}{}
			safe = append(safe, dv)
		}
	}

	return safe
}
