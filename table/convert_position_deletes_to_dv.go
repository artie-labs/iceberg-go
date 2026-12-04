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
	"slices"

	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/table/dv"
	tblutils "github.com/artie-labs/iceberg-go/table/internal"
	"github.com/google/uuid"
)

// PositionDeleteToDVResult summarizes a position-delete conversion.
type PositionDeleteToDVResult struct {
	// Table is the table returned by the table-level action. It is nil for
	// transaction callers, including after the transaction commits.
	Table *Table

	// RemovedPositionDeleteFiles is the number of live Parquet position delete
	// files removed by the rewrite.
	RemovedPositionDeleteFiles int
	// AddedDeletionVectors is the number of deletion vectors added.
	AddedDeletionVectors int
}

// ConvertPositionDeletesToDeletionVectors replaces the Parquet position deletes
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
// transaction's branch that replaces every live Parquet position delete file
// with one deletion vector per affected data file. Commit the transaction to
// publish the replace snapshot.
//
// Only v3 tables are supported. Data files that already have a deletion vector
// keep it: readers already ignore their Parquet position deletes, so those
// files are only removed. All vectors stay in memory until one Puffin file is
// written. A concurrent commit is not replayed against a refreshed plan and
// may make Commit return [ErrCommitFailed]. If a transaction is abandoned
// after staging, its Puffin file may remain for orphan cleanup. Equality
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
	if err := tblutils.ValidateParquetReadProperties(meta.props); err != nil {
		return nil, err
	}
	ctx = tblutils.WithTableProperties(ctx, meta.props)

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
		if len(task.DeleteFiles) == 0 || len(task.DeletionVectorFiles) > 0 || task.File == nil {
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
	var deletionVectors []iceberg.DataFile
	if writer != nil {
		locationProvider, err := LoadLocationProvider(meta.loc, meta.props)
		if err != nil {
			return nil, fmt.Errorf("resolve deletion vector location: %w", err)
		}
		outputPath = locationProvider.NewDataLocation(
			"00000-0-"+uuid.New().String()+"-position-delete-conversion.puffin", "")
		if deletionVectors, err = writer.Flush(ctx, outputPath); err != nil {
			return nil, err
		}
	}

	if err := t.AssertRefSnapshotID(""); err != nil {
		return nil, err
	}
	rewrite := t.NewRewrite(nil)
	paths := make([]string, 0, len(positionDeleteFiles))
	for path := range positionDeleteFiles {
		paths = append(paths, path)
	}
	slices.Sort(paths)
	for _, path := range paths {
		rewrite.DeleteFile(positionDeleteFiles[path])
	}
	for _, file := range deletionVectors {
		rewrite.AddDeleteFileWithDataSequenceNumber(file, seqByDataPath[*file.ReferencedDataFile()])
	}
	if err := rewrite.Commit(ctx); err != nil {
		return nil, err
	}
	staged = true

	return &PositionDeleteToDVResult{
		RemovedPositionDeleteFiles: len(positionDeleteFiles),
		AddedDeletionVectors:       len(deletionVectors),
	}, nil
}
