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

package compaction_test

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/artie-labs/iceberg-go/table/compaction"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// analyzeCatalog is a minimal catalog for local e2e tests.
type analyzeCatalog struct {
	metadata table.Metadata
}

func (m *analyzeCatalog) LoadTable(ctx context.Context, ident table.Identifier) (*table.Table, error) {
	return nil, nil
}

func (m *analyzeCatalog) CommitTable(ctx context.Context, ident table.Identifier, reqs []table.Requirement, updates []table.Update) (table.Metadata, string, error) {
	meta, err := table.UpdateTableMetadata(m.metadata, updates, "")
	if err != nil {
		return nil, "", err
	}

	m.metadata = meta

	return meta, "", nil
}

func newAnalyzeTestTable(t *testing.T) *table.Table {
	t.Helper()

	location := filepath.ToSlash(t.TempDir())

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String, Required: false},
	)

	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec,
		table.UnsortedSortOrder, location,
		iceberg.Properties{table.PropertyFormatVersion: "2"})
	require.NoError(t, err)

	return table.New(
		table.Identifier{"db", "analyze_test"},
		meta, location+"/metadata/v1.metadata.json",
		func(ctx context.Context) (iceio.IO, error) {
			return iceio.LocalFS{}, nil
		},
		&analyzeCatalog{metadata: meta},
	)
}

func writeTestParquetFile(t testing.TB, path string, sc *arrow.Schema, jsonData string) {
	t.Helper()

	rec, _, err := array.RecordFromJSON(memory.DefaultAllocator, sc, strings.NewReader(jsonData))
	require.NoError(t, err)
	defer rec.Release()

	fs := iceio.LocalFS{}
	fw, err := fs.Create(context.Background(), path)
	require.NoError(t, err)

	tbl := array.NewTableFromRecords(sc, []arrow.RecordBatch{rec})
	defer tbl.Release()

	require.NoError(t, pqarrow.WriteTable(tbl, fw, rec.NumRows(),
		parquet.NewWriterProperties(parquet.WithStats(true)),
		pqarrow.DefaultWriterProps()))
}

func TestAnalyze_SmallFiles(t *testing.T) {
	tbl := newAnalyzeTestTable(t)

	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	for i := range 5 {
		dataPath := tbl.Location() + fmt.Sprintf("/data/file-%d.parquet", i)
		writeTestParquetFile(t, dataPath, arrowSc,
			fmt.Sprintf(`[{"id": %d, "data": "row-%d"}]`, i+1, i+1))

		tx := tbl.NewTransaction()
		require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)
	}

	cfg := compaction.Config{
		TargetFileSizeBytes: 10 * 1024 * 1024,
		MinFileSizeBytes:    5 * 1024 * 1024,
		MaxFileSizeBytes:    20 * 1024 * 1024,
		MinInputFiles:       2,
		DeleteFileThreshold: 5,
		PackingLookback:     compaction.DefaultPackingLookback,
	}

	plan, err := compaction.Analyze(t.Context(), tbl, cfg)
	require.NoError(t, err)

	assert.Equal(t, 5, plan.TotalInputFiles)
	assert.Greater(t, plan.TotalInputBytes, int64(0))
	require.NotEmpty(t, plan.Groups)
	assert.Equal(t, 0, plan.SkippedFiles)
	assert.Greater(t, plan.EstOutputFiles, 0)
}

func TestAnalyze_AllOptimal(t *testing.T) {
	tbl := newAnalyzeTestTable(t)

	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	dataPath := tbl.Location() + "/data/file-0.parquet"
	writeTestParquetFile(t, dataPath, arrowSc, `[{"id": 1, "data": "hello"}]`)

	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)

	cfg := compaction.Config{
		TargetFileSizeBytes: 100,
		MinFileSizeBytes:    1,
		MaxFileSizeBytes:    1024 * 1024 * 1024,
		MinInputFiles:       5,
		DeleteFileThreshold: 5,
		PackingLookback:     compaction.DefaultPackingLookback,
	}

	plan, err := compaction.Analyze(t.Context(), tbl, cfg)
	require.NoError(t, err)

	assert.Equal(t, 1, plan.TotalInputFiles)
	assert.Empty(t, plan.Groups)
}

func TestAnalyze_EmptyTable(t *testing.T) {
	tbl := newAnalyzeTestTable(t)

	cfg := compaction.DefaultConfig()
	plan, err := compaction.Analyze(t.Context(), tbl, cfg)
	require.NoError(t, err)

	assert.Equal(t, 0, plan.TotalInputFiles)
	assert.Empty(t, plan.Groups)
}

func TestAnalyze_InvalidConfig(t *testing.T) {
	tbl := newAnalyzeTestTable(t)

	cfg := compaction.Config{TargetFileSizeBytes: 0}
	_, err := compaction.Analyze(t.Context(), tbl, cfg)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "target file size must be positive")
}

// remotePlanCatalog plans every scan remotely and returns a plan-scoped IO, as
// a REST catalog does when it vends storage credentials for a plan.
type remotePlanCatalog struct {
	analyzeCatalog
	planIO *recordingPlanIO
}

func (c *remotePlanCatalog) SupportsRemoteScanPlanning() bool { return true }

func (c *remotePlanCatalog) PlanFiles(context.Context, table.ScanPlanningRequest) (table.ScanPlanningResult, error) {
	return table.ScanPlanningResult{IO: c.planIO}, nil
}

type recordingPlanIO struct {
	closed int
}

func (p *recordingPlanIO) Load(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }

func (p *recordingPlanIO) Close() error {
	p.closed++

	return nil
}

// A REST catalog keeps a plan with vended credentials alive until its IO is
// closed, so Analyze must close the scan it plans with.
func TestAnalyze_ClosesRemotePlan(t *testing.T) {
	base := newAnalyzeTestTable(t)
	const snapshotID = 1
	meta, err := table.UpdateTableMetadata(base.Metadata(), []table.Update{
		table.NewAddSnapshotUpdate(&table.Snapshot{SnapshotID: snapshotID, SequenceNumber: 1, TimestampMs: time.Now().UnixMilli(), ManifestList: "memory://snapshot-1.avro"}),
		table.NewSetSnapshotRefUpdate(table.MainBranch, snapshotID, table.BranchRef, 0, 0, 0),
	}, "")
	require.NoError(t, err)
	planIO := &recordingPlanIO{}
	cat := &remotePlanCatalog{analyzeCatalog: analyzeCatalog{metadata: meta}, planIO: planIO}
	tbl := table.New(base.Identifier(), meta, base.MetadataLocation(),
		func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil },
		cat, table.WithScanPlanningDirective(string(table.ScanPlanningDirectiveServer), true))

	_, err = compaction.Analyze(t.Context(), tbl, compaction.DefaultConfig())
	require.NoError(t, err)

	assert.Equal(t, 1, planIO.closed)
}

func TestAnalyzeCooldown(t *testing.T) {
	tbl := newAnalyzeTestTable(t)
	sc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)
	for i := range 3 {
		path := fmt.Sprintf("%s/data/%d.parquet", tbl.Location(), i)
		writeTestParquetFile(t, path, sc, fmt.Sprintf(`[{"id":%d}]`, i))
		tx := tbl.NewTransaction()
		require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{path}, nil, false))
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)
	}
	cfg := compaction.DefaultConfig()
	cfg.MinInputFiles = 2
	cfg.MinFileAge = time.Minute
	plan, err := compaction.Analyze(t.Context(), tbl, cfg)
	require.NoError(t, err)
	require.Empty(t, plan.Groups)
	require.Equal(t, 3, plan.SkippedHotFiles)

	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	now := time.Unix(1000, 0)
	snapshots := tbl.Metadata().Snapshots()
	for i := range snapshots {
		snapshots[i].TimestampMs = now.Add(-cfg.MinFileAge).UnixMilli()
	}
	snapshots[2].TimestampMs++
	plan, err = cfg.PlanCompactionWithSnapshots(tasks, snapshots, now)
	require.NoError(t, err)
	require.Equal(t, 1, plan.SkippedHotFiles)
	require.Len(t, plan.Groups, 1)
	require.Len(t, plan.Groups[0].Tasks, 2)
	for _, task := range plan.Groups[0].Tasks {
		require.NotContains(t, task.File.FilePath(), "/data/2.parquet")
	}

	// All three entries are now EXISTING in one recent manifest. Their
	// adding snapshots still decide which file to exclude.
	tx := tbl.NewTransaction()
	rewrite, err := tx.RewriteManifests(t.Context())
	require.NoError(t, err)
	require.Len(t, rewrite.AddedManifests, 1)
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)
	tasks, err = tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	snapshots = append(snapshots, *tbl.CurrentSnapshot())
	plan, err = cfg.PlanCompactionWithSnapshots(tasks, snapshots, now)
	require.NoError(t, err)
	require.Equal(t, 1, plan.SkippedHotFiles)
	require.Len(t, plan.Groups, 1)
	require.Len(t, plan.Groups[0].Tasks, 2)
	for _, task := range plan.Groups[0].Tasks {
		require.NotContains(t, task.File.FilePath(), "/data/2.parquet")
	}
}

type datedFile struct {
	*testDataFile
	snapshot int64
}

func (f datedFile) AddedSnapshotID() (int64, bool) { return f.snapshot, true }

func TestCooldownBeforePacking(t *testing.T) {
	now := time.Unix(1000, 0)
	history := []table.Snapshot{
		{SnapshotID: 1, TimestampMs: now.Add(-time.Hour).UnixMilli()},
		{SnapshotID: 2, TimestampMs: now.Add(-time.Second).UnixMilli()},
	}
	task := func(path string, partition int32, size, snapshot int64) table.FileScanTask {
		return table.FileScanTask{File: datedFile{newPartitionedDataFile(path, size, map[int]any{1000: partition}), snapshot}}
	}
	cold := task("cold", 1, 1, 1)
	other := task("other", 2, 1, 1)
	mutated := task("mutated", 1, 1, 1)
	recent := datedFile{newScopedDeleteFile("delete", "mutated", 50), 2}
	cfg := compaction.DefaultConfig()
	cfg.MinInputFiles = 2
	cfg.DeleteFileThreshold = 1
	for _, kind := range []string{"position", "equality", "vector"} {
		t.Run(kind, func(t *testing.T) {
			m := mutated
			switch kind {
			case "position":
				m.DeleteFiles = []iceberg.DataFile{recent}
			case "equality":
				m.EqualityDeleteFiles = []iceberg.DataFile{recent}
			case "vector":
				m.DeletionVectorFiles = []iceberg.DataFile{recent}
			}
			input := []table.FileScanTask{cold, m, m}
			opts := cfg
			plan, err := opts.PlanCompaction(input)
			require.NoError(t, err)
			require.Len(t, plan.Groups, 1)
			opts.MinFileAge = time.Minute
			plan, err = opts.PlanCompactionWithSnapshots(input, history, now)
			require.NoError(t, err)
			require.Empty(t, plan.Groups)
			require.Equal(t, 2, plan.SkippedFiles)
			require.Equal(t, 1, plan.SkippedHotFiles)
			opts.MinPartitionIdleAge = time.Minute
			plan, err = opts.PlanCompactionWithSnapshots(input, history, now)
			require.NoError(t, err)
			require.Equal(t, 2, plan.SkippedHotFiles)
			require.Equal(t, 1, plan.SkippedHotPartitions)

			opts.MinPartitionIdleAge = 0
			plan, err = opts.PlanCompactionWithSnapshots([]table.FileScanTask{m}, history[:1], now)
			require.NoError(t, err)
			require.Len(t, plan.Groups, 1, "expired adding snapshot still permits a delete-triggered rewrite")
		})
	}

	cfg.MinInputFiles = 1
	cfg.MinPartitionIdleAge = time.Minute
	plan, err := cfg.PlanCompactionWithSnapshots([]table.FileScanTask{cold, other, task("optimal", 1, 512, 2)}, history, now)
	require.NoError(t, err)
	require.Equal(t, 2, plan.SkippedHotFiles)
	require.Equal(t, 1, plan.SkippedHotPartitions)
	require.Len(t, plan.Groups, 1)
	require.Equal(t, "other", plan.Groups[0].Tasks[0].File.FilePath())

	_, err = cfg.PlanCompaction([]table.FileScanTask{cold})
	require.ErrorIs(t, err, table.ErrInvalidOperation)
	_, err = cfg.PlanCompactionWithSnapshots([]table.FileScanTask{{File: newDataFile("unknown", 1)}}, history, now)
	require.ErrorIs(t, err, table.ErrInvalidOperation)
	_, err = cfg.PlanCompactionWithSnapshots([]table.FileScanTask{task("unknown-v1", 1, 1, -1)}, history, now)
	require.ErrorIs(t, err, table.ErrInvalidOperation)
	cfg.MinPartitionIdleAge = -1
	require.Error(t, cfg.Validate())
	cfg.MinPartitionIdleAge = 0
	cfg.MinFileAge = -1
	require.Error(t, cfg.Validate())
}

func TestCooldownUsesDeleteManifestSnapshot(t *testing.T) {
	for _, version := range []string{"2", "3"} {
		t.Run(version, func(t *testing.T) {
			base := newAnalyzeTestTable(t)
			meta, err := table.NewMetadata(base.Schema(), iceberg.UnpartitionedSpec, table.UnsortedSortOrder, base.Location(),
				iceberg.Properties{table.PropertyFormatVersion: version, table.WriteDeleteModeKey: table.WriteModeMergeOnRead})
			require.NoError(t, err)
			tbl := table.New(base.Identifier(), meta, base.MetadataLocation(), base.FS, &analyzeCatalog{metadata: meta})
			sc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
			require.NoError(t, err)
			path := tbl.Location() + "/data/a.parquet"
			writeTestParquetFile(t, path, sc, `[{"id":1},{"id":2}]`)
			tx := tbl.NewTransaction()
			require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{path}, nil, false))
			tbl, err = tx.Commit(t.Context())
			require.NoError(t, err)
			tx = tbl.NewTransaction()
			require.NoError(t, tx.Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("id"), int64(1)), nil))
			tbl, err = tx.Commit(t.Context())
			require.NoError(t, err)
			tasks, err := tbl.Scan().PlanFiles(t.Context())
			require.NoError(t, err)
			require.Len(t, tasks, 1)
			require.Equal(t, path, tasks[0].File.FilePath())
			if version == "2" {
				require.Len(t, tasks[0].DeleteFiles, 1)
			} else {
				require.Len(t, tasks[0].DeletionVectorFiles, 1)
			}
			now := time.Unix(1000, 0)
			history := tbl.Metadata().Snapshots()
			history[0].TimestampMs = now.Add(-time.Hour).UnixMilli()
			history[1].TimestampMs = now.UnixMilli()
			cfg := compaction.DefaultConfig()
			cfg.MinFileAge = time.Minute
			cfg.RewriteAll = true
			plan, err := cfg.PlanCompactionWithSnapshots(tasks, history, now)
			require.NoError(t, err)
			require.Equal(t, 1, plan.SkippedHotFiles)
			require.Empty(t, plan.Groups)
		})
	}
}

func TestAnalyzeCooldownRequiresFullHistory(t *testing.T) {
	base := newAnalyzeTestTable(t)
	tbl := table.New(base.Identifier(), base.Metadata(), base.MetadataLocation(), base.FS,
		&analyzeCatalog{metadata: base.Metadata()}, table.WithSnapshotHistoryLimitedToRefs(true))
	cfg := compaction.DefaultConfig()
	_, err := compaction.Analyze(t.Context(), tbl, cfg)
	require.NoError(t, err)
	cfg.MinPartitionIdleAge = time.Minute
	_, err = compaction.Analyze(t.Context(), tbl, cfg)
	require.ErrorIs(t, err, table.ErrInvalidOperation)
	require.ErrorContains(t, err, "full snapshot history")
}

func TestCooldownUsesEqualityDeleteSnapshot(t *testing.T) {
	tbl := newAnalyzeTestTable(t)
	sc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)
	path := tbl.Location() + "/data/a.parquet"
	writeTestParquetFile(t, path, sc, `[{"id":1},{"id":2}]`)
	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{path}, nil, false))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)

	field, ok := tbl.Schema().FindFieldByID(1)
	require.True(t, ok)
	eq, err := table.SchemaToArrowSchema(iceberg.NewSchema(0, field), nil, true, false)
	require.NoError(t, err)
	rec, _, err := array.RecordFromJSON(memory.DefaultAllocator, eq, strings.NewReader(`[{"id":1}]`))
	require.NoError(t, err)
	defer rec.Release()
	tx = tbl.NewTransaction()
	files, err := tx.WriteEqualityDeletes(t.Context(), []int{1}, func(yield func(arrow.RecordBatch, error) bool) {
		yield(rec, nil)
	})
	require.NoError(t, err)
	require.NoError(t, tx.NewRowDelta(nil).AddDeletes(files...).Commit(t.Context()))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)
	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	require.Len(t, tasks[0].EqualityDeleteFiles, 1)

	now := time.Unix(1000, 0)
	history := tbl.Metadata().Snapshots()
	history[0].TimestampMs = now.Add(-time.Hour).UnixMilli()
	history[1].TimestampMs = now.UnixMilli()
	cfg := compaction.DefaultConfig()
	cfg.MinFileAge = time.Minute
	cfg.DeleteFileThreshold = 1
	plan, err := cfg.PlanCompactionWithSnapshots(tasks, history, now)
	require.NoError(t, err)
	require.Equal(t, 1, plan.SkippedHotFiles)
	require.Empty(t, plan.Groups)
}
