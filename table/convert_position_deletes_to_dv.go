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
	"fmt"
	"maps"
	"slices"

	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/internal/uuid"
	"github.com/artie-labs/iceberg-go/table/dv"
	tblutils "github.com/artie-labs/iceberg-go/table/internal"
)

// PositionDeleteToDVResult summarizes a position-delete conversion.
type PositionDeleteToDVResult struct {
	// Table is the table returned by the table-level action. It is nil for
	// transaction callers, including after the transaction commits.
	Table *Table

	// RemovedPositionDeleteFiles is the number of live position delete files,
	// not counting deletion vectors, removed by the rewrite.
	RemovedPositionDeleteFiles int
	// AddedDeletionVectors is the number of deletion vectors added.
	AddedDeletionVectors int
}

// ConvertPositionDeletesToDeletionVectors replaces the position delete files
// on the main branch of a v3 table with deletion vectors in one replace
// snapshot. See [Transaction.ConvertPositionDeletesToDeletionVectors] for its
// limitations.
func (t Table) ConvertPositionDeletesToDeletionVectors(ctx context.Context) (*PositionDeleteToDVResult, error) {
	txn, err := t.NewTransactionOnBranch(MainBranch)
	if err != nil {
		return nil, err
	}

	result, err := txn.ConvertPositionDeletesToDeletionVectors(ctx)
	if err != nil {
		return result, err
	}
	if result.RemovedPositionDeleteFiles == 0 {
		result.Table = &t

		return result, nil
	}

	committed, err := txn.Commit(ctx)
	if err == nil {
		result.Table = committed
	}

	return result, err
}

// ConvertPositionDeletesToDeletionVectors stages a rewrite on the
// transaction's branch that replaces every live position delete file that is
// not a deletion vector with one deletion vector per affected data file.
// Commit the transaction to publish the replace snapshot. The rewrite does not
// set the default name mapping property.
//
// Only v3 tables are supported. Data files that already have a deletion vector
// keep it: readers already ignore their position delete files, so those files
// are only removed. All vectors stay in memory until one Puffin file is
// written. A concurrent commit is not replayed against a refreshed plan and
// may make Commit return [ErrCommitFailed]. If the transaction is abandoned
// or its Commit fails, the Puffin file may remain for orphan cleanup. Equality
// deletes are not changed; see
// [Transaction.ConvertEqualityDeletesToDeletionVectors].
func (t *Transaction) ConvertPositionDeletesToDeletionVectors(ctx context.Context) (*PositionDeleteToDVResult, error) {
	meta, err := t.txnMeta()
	if err != nil {
		return nil, err
	}
	if meta.formatVersion != 3 {
		return nil, fmt.Errorf("%w: position-delete to deletion-vector conversion requires a v3 table, got v%d",
			iceberg.ErrNotImplemented, meta.formatVersion)
	}
	parquetCfg, err := tblutils.ParseParquetReadConfig(meta.props)
	if err != nil {
		return nil, err
	}
	ctx = tblutils.WithParquetReadConfig(ctx, parquetCfg)

	snapshot := t.planningSnapshot(meta)
	if snapshot == nil {
		return &PositionDeleteToDVResult{}, nil
	}

	fs, err := t.tbl.FS(ctx)
	if err != nil {
		return nil, err
	}
	manifests, err := snapshot.Manifests(ctx, fs)
	if err != nil {
		return nil, err
	}
	positionDeleteFiles := make(map[string]iceberg.DataFile)
	seqByPath := make(map[string]int64)
	for _, manifest := range manifests {
		if manifest.ManifestContent() != iceberg.ManifestContentDeletes {
			continue
		}
		for entry, err := range manifest.Entries(ctx, fs, true) {
			if err != nil {
				return nil, err
			}
			file := entry.DataFile()
			if file.ContentType() != iceberg.EntryContentPosDeletes || IsDeletionVector(file) {
				continue
			}
			if _, exists := positionDeleteFiles[file.FilePath()]; exists {
				return nil, fmt.Errorf("%w: duplicate live position delete file %s",
					ErrInvalidMetadata, file.FilePath())
			}
			if entry.DataSequenceNumber() < 0 {
				return nil, fmt.Errorf("%w: position delete file %s has no data sequence number",
					ErrInvalidMetadata, file.FilePath())
			}
			positionDeleteFiles[file.FilePath()] = file
			seqByPath[file.FilePath()] = entry.DataSequenceNumber()
		}
	}
	if len(positionDeleteFiles) == 0 {
		return &PositionDeleteToDVResult{}, nil
	}
	writeFS, err := requireWriteFileIO(fs)
	if err != nil {
		return nil, err
	}

	scan, err := t.Scan()
	if err != nil {
		return nil, err
	}
	if t.branch != "" && t.branch != MainBranch && scan.metadata.SnapshotByName(t.branch) != nil {
		branchScan, err := scan.UseRef(t.branch)
		_ = scan.Close()
		if err != nil {
			return nil, err
		}
		scan = branchScan
	}
	defer scan.Close()

	tasks, err := scan.PlanFiles(ctx)
	if err != nil {
		return nil, err
	}
	metadata, err := meta.Build()
	if err != nil {
		return nil, err
	}
	positionDeleteLoader := newLazyPositionDeleteLoader(fs, tasks)
	defer positionDeleteLoader.release()

	var writer *dv.DVWriter
	seqByDataPath := make(map[string]int64)
	seenDataPaths := make(map[string]struct{}, len(tasks))
	for i, task := range tasks {
		if len(task.DeleteFiles) == 0 {
			continue
		}
		if task.File == nil {
			return nil, fmt.Errorf("%w: scan task with position deletes has no data file", ErrInvalidMetadata)
		}
		if len(task.DeletionVectorFiles) > 0 {
			continue
		}
		path := task.File.FilePath()
		if _, seen := seenDataPaths[path]; seen {
			continue
		}
		seenDataPaths[path] = struct{}{}

		bitmap, err := positionDeleteLoader.load(ctx, i, path)
		if err != nil {
			return nil, fmt.Errorf("read position deletes for %s: %w", path, err)
		}
		if bitmap == nil || bitmap.IsEmpty() {
			continue
		}
		if writer == nil {
			writer = dv.NewDVWriter(writeFS, func(id int32) *iceberg.PartitionSpec {
				return metadata.PartitionSpecByID(int(id))
			})
		}
		writer.Load(path, bitmap, task.File.SpecID(), dataFilePartition(task.File))
		for _, file := range task.DeleteFiles {
			if seq, ok := seqByPath[file.FilePath()]; ok {
				seqByDataPath[path] = max(seqByDataPath[path], seq)
			}
		}
	}

	var outputPath string
	staged := false
	defer func() {
		if !staged && outputPath != "" {
			_ = writeFS.Remove(context.WithoutCancel(ctx), outputPath)
		}
	}()
	var additions []rewriteDeleteFileAddition
	if writer != nil {
		locationProvider, err := LoadLocationProvider(meta.loc, meta.props)
		if err != nil {
			return nil, fmt.Errorf("resolve deletion vector location: %w", err)
		}
		outputPath = locationProvider.NewDataLocation(
			"00000-0-"+uuid.New().String()+"-position-delete-conversion.puffin", "")
		deletionVectors, err := writer.Flush(ctx, outputPath)
		if err != nil {
			return nil, err
		}
		for _, file := range deletionVectors {
			seq := seqByDataPath[*file.ReferencedDataFile()]
			additions = append(additions, rewriteDeleteFileAddition{file: file, dataSequenceNumber: &seq})
		}
	}

	if err := t.AssertRefSnapshotID(""); err != nil {
		return nil, err
	}
	paths := slices.Sorted(maps.Keys(positionDeleteFiles))
	removals := make([]iceberg.DataFile, len(paths))
	for i, path := range paths {
		removals[i] = positionDeleteFiles[path]
	}
	if err := t.replaceFiles(ctx, nil, nil, nil, removals, nil, additions, nil,
		withRewriteSemantics(), WithoutAutoNameMapping()); err != nil {
		return nil, err
	}
	staged = true

	return &PositionDeleteToDVResult{
		RemovedPositionDeleteFiles: len(positionDeleteFiles),
		AddedDeletionVectors:       len(additions),
	}, nil
}
