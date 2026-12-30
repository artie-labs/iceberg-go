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
	"io"
	"iter"
	"maps"
	"math"
	"math/bits"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/compute/exprs"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/artie-labs/iceberg-go"
	iceinternal "github.com/artie-labs/iceberg-go/internal"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/artie-labs/iceberg-go/table/dv"
	tblutils "github.com/artie-labs/iceberg-go/table/internal"
	"github.com/artie-labs/iceberg-go/table/internal/substrait"
	"github.com/substrait-io/substrait-go/v8/expr"
	"golang.org/x/sync/errgroup"
)

const (
	ScanOptionArrowUseLargeTypes = "arrow.use_large_types"
	ScanOptionRowLineageEnabled  = "row_lineage.enabled"
	// Rows between context cancellation checks in position delete loops.
	positionalDeleteCancellationCheckInterval = 16 * 1024
)

// rowLineageEnabledOption reports whether ScanOptionRowLineageEnabled leaves
// row lineage on. A missing or unparseable value counts as enabled.
func rowLineageEnabledOption(options iceberg.Properties) bool {
	enabled, err := strconv.ParseBool(options.Get(ScanOptionRowLineageEnabled, "true"))

	return err != nil || enabled
}

var PositionalDeleteArrowSchema, _ = SchemaToArrowSchema(iceberg.PositionalDeleteSchema, nil, true, false)

type (
	positionDeletes      = []*arrow.Chunked
	perFilePosDeletes    = map[string]positionDeletes
	perDeleteFileTargets = map[string]map[string]struct{}
)

// releasePerFilePosDeletes releases every Arrow chunk in a positional-delete
// map. Required on every error return between readAllDeleteFiles and the
// iterator returned by createIterator — Arrow allocations are not freed by
// GC, so dropping the map on the floor leaks the chunks. Safe to call on a
// nil map; the nil-chunk guard is defensive — position-delete readers never insert a
// nil *arrow.Chunked, but the guard keeps callers safe if that invariant
// ever changes.
func releasePerFilePosDeletes(deletesPerFile perFilePosDeletes) {
	for _, chunks := range deletesPerFile {
		for _, chunk := range chunks {
			if chunk != nil {
				chunk.Release()
			}
		}
	}
}

// collectPositionDeleteFilesAndTargets indexes each positional-delete file and
// the data-file paths of tasks that reference it. A nil target set preserves
// the whole-file fallback when any referencing task lacks a usable data path.
func collectPositionDeleteFilesAndTargets(tasks []FileScanTask) (map[string]iceberg.DataFile, perDeleteFileTargets) {
	uniqueDeletes := make(map[string]iceberg.DataFile)
	targetsByDelete := make(perDeleteFileTargets)

	for _, task := range tasks {
		for _, deleteFile := range task.DeleteFiles {
			if deleteFile.ContentType() != iceberg.EntryContentPosDeletes {
				continue
			}

			deletePath := deleteFile.FilePath()
			if _, ok := uniqueDeletes[deletePath]; !ok {
				uniqueDeletes[deletePath] = deleteFile
			}

			targets, ok := targetsByDelete[deletePath]
			if !ok {
				targets = make(map[string]struct{})
				targetsByDelete[deletePath] = targets
			}
			if targets == nil {
				continue
			}
			if task.File == nil || task.File.FilePath() == "" {
				targetsByDelete[deletePath] = nil

				continue
			}
			targets[task.File.FilePath()] = struct{}{}
		}
	}

	return uniqueDeletes, targetsByDelete
}

// readAllDeleteFiles reads every referenced positional-delete file up front. It
// remains the path used by Transaction.makePositionDeleteRecordsForFilter and by
// the eager-vs-lazy benchmark; arrowScan.GetRecords uses lazyPositionDeleteLoader.
func readAllDeleteFiles(ctx context.Context, fs iceio.IO, tasks []FileScanTask, concurrency int) (perFilePosDeletes, error) {
	deletesPerFile := make(perFilePosDeletes)
	uniqueDeletes, targetsByDelete := collectPositionDeleteFilesAndTargets(tasks)

	if len(uniqueDeletes) == 0 {
		return deletesPerFile, nil
	}

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(concurrency)

	perFileChan := make(chan map[string]*arrow.Chunked, concurrency)
	go func() {
		// Inner g.Wait() gates the deferred channel close so a late worker
		// can't send on a closed channel. Outer g.Wait() below collects the
		// error — no cross-goroutine shared err variable.
		defer close(perFileChan)
		for _, v := range uniqueDeletes {
			g.Go(func() error {
				deletes, err := readDeletesForPaths(gctx, fs, v, targetsByDelete[v.FilePath()])
				if err != nil {
					return fmt.Errorf("read position deletes from %s: %w", v.FilePath(), err)
				}
				if deletes == nil {
					return nil
				}
				// Safe even after gctx cancellation: the channel buffer equals
				// g's concurrency limit, so every in-flight worker can send
				// without blocking while the for-range below drains to close.
				perFileChan <- deletes

				return nil
			})
		}
		_ = g.Wait()
	}()

	for deletes := range perFileChan {
		for file, arr := range deletes {
			deletesPerFile[file] = append(deletesPerFile[file], arr)
		}
	}

	if err := g.Wait(); err != nil {
		return deletesPerFile, err
	}

	return deletesPerFile, nil
}

// lazyPositionDeleteLoader indexes positional-delete metadata for a scan, but
// waits to open each delete file until a worker reaches a task that references
// it. Delete-file reads are cached by delete path, while the merged position
// bitmap is cached by target data file plus its delete-file set. Split tasks
// therefore share one immutable bitmap instead of rebuilding a hash set per
// task. Unions of multiple non-empty inputs are retained alongside the
// per-file bitmaps until release.
//
// The loader has the lifetime of exactly one scan. Each delete file and merged
// bitmap locks in its first result, including context errors, for every caller;
// a loader must not be reused for a retry with a different context.
type lazyPositionDeleteLoader struct {
	fs      iceio.IO
	cache   *DeleteBitmapCache
	files   map[string]*lazyPositionDeleteFile
	indexes []positionDeleteTaskIndex

	releaseOnce sync.Once
	released    atomic.Bool
}

var errPositionDeleteLoaderReleased = errors.New("position delete loader already released")

type lazyPositionDeleteFile struct {
	dataFile iceberg.DataFile
	targets  map[string]struct{}

	once    sync.Once
	loaded  atomic.Bool
	bitmaps map[string]*dv.RoaringPositionBitmap
	err     error
}

type lazyPositionDeleteIndex struct {
	targetPath  string
	deletePaths []string

	once   sync.Once
	bitmap *dv.RoaringPositionBitmap
	err    error
}

type positionDeleteTaskIndex struct {
	targetPath string
	index      *lazyPositionDeleteIndex
}

func positionDeleteIndexKey(task FileScanTask) (key, targetPath string, deletePaths []string) {
	if task.File == nil {
		return "", "", nil
	}
	targetPath = task.File.FilePath()
	if targetPath == "" {
		return "", "", nil
	}
	// An applicable DV contains all earlier position deletes for this file.
	// Skip superseded files before loading or validating their contents.
	if len(task.DeletionVectorFiles) > 0 {
		return "", targetPath, nil
	}

	for _, deleteFile := range task.DeleteFiles {
		if deleteFile.ContentType() == iceberg.EntryContentPosDeletes {
			deletePaths = append(deletePaths, deleteFile.FilePath())
		}
	}
	if len(deletePaths) == 0 {
		return "", targetPath, nil
	}
	slices.Sort(deletePaths)
	deletePaths = slices.Compact(deletePaths)

	var builder strings.Builder
	writePart := func(part string) {
		builder.WriteString(strconv.Itoa(len(part)))
		builder.WriteByte(':')
		builder.WriteString(part)
	}
	writePart(targetPath)
	for _, path := range deletePaths {
		builder.WriteByte('|')
		writePart(path)
	}

	return builder.String(), targetPath, deletePaths
}

// sameOrderedPositionDeleteFiles compares only the references used to build a
// positional-delete index. Other delete types do not affect the index key.
func sameOrderedPositionDeleteFiles(left, right []iceberg.DataFile) bool {
	if len(left) != len(right) {
		return false
	}

	for i, file := range left {
		leftPosDelete := file.ContentType() == iceberg.EntryContentPosDeletes
		rightPosDelete := right[i].ContentType() == iceberg.EntryContentPosDeletes
		if leftPosDelete != rightPosDelete ||
			(leftPosDelete && file.FilePath() != right[i].FilePath()) {
			return false
		}
	}

	return true
}

func newLazyPositionDeleteLoader(fs iceio.IO, tasks []FileScanTask) *lazyPositionDeleteLoader {
	uniqueDeletes, targetsByDelete := collectPositionDeleteFilesAndTargets(tasks)
	if len(uniqueDeletes) == 0 {
		return nil
	}
	loader := &lazyPositionDeleteLoader{
		fs:      fs,
		files:   make(map[string]*lazyPositionDeleteFile, len(uniqueDeletes)),
		indexes: make([]positionDeleteTaskIndex, len(tasks)),
	}

	for path, deleteFile := range uniqueDeletes {
		loader.files[path] = &lazyPositionDeleteFile{
			dataFile: deleteFile,
			targets:  targetsByDelete[path],
		}
	}
	indexesByKey := make(map[string]*lazyPositionDeleteIndex)
	var previousIndex *lazyPositionDeleteIndex
	var previousTargetPath string
	for i, task := range tasks {
		// Consecutive splits of a data file usually share its delete set.
		// Avoid rebuilding and sorting the same long path key for each split.
		if i > 0 && previousIndex != nil && task.File != nil &&
			len(task.DeletionVectorFiles) == 0 &&
			task.File.FilePath() == previousTargetPath &&
			sameOrderedPositionDeleteFiles(task.DeleteFiles, tasks[i-1].DeleteFiles) {
			loader.indexes[i] = positionDeleteTaskIndex{
				targetPath: previousTargetPath,
				index:      previousIndex,
			}

			continue
		}

		key, targetPath, deletePaths := positionDeleteIndexKey(task)
		loader.indexes[i].targetPath = targetPath
		previousTargetPath = targetPath
		if key == "" {
			previousIndex = nil

			continue
		}
		index := indexesByKey[key]
		if index == nil {
			index = &lazyPositionDeleteIndex{
				targetPath:  targetPath,
				deletePaths: deletePaths,
			}
			indexesByKey[key] = index
		}
		loader.indexes[i].index = index
		previousIndex = index
	}

	return loader
}

func (l *lazyPositionDeleteLoader) loadDeleteFile(
	ctx context.Context, path string,
) (*lazyPositionDeleteFile, error) {
	cached, ok := l.files[path]
	if !ok {
		return nil, nil
	}

	cached.once.Do(func() {
		defer cached.loaded.Store(true)
		if bitmaps, ok := l.cache.get(cached.dataFile, cached.targets); ok {
			cached.bitmaps = bitmaps

			return
		}
		cached.bitmaps, cached.err = readPositionDeleteBitmapsForPaths(
			ctx, l.fs, cached.dataFile, cached.targets)
		if cached.err != nil {
			cached.bitmaps = nil
			cached.err = fmt.Errorf("read position deletes from %s: %w",
				cached.dataFile.FilePath(), cached.err)
		} else {
			l.cache.put(cached.dataFile, cached.targets, cached.bitmaps)
		}
	})
	if cached.err != nil {
		return nil, cached.err
	}

	return cached, nil
}

// maxConcurrentDeleteFileLoads bounds how many delete files of one task are
// read at the same time. Scan workers already run in parallel, so keep it small.
const maxConcurrentDeleteFileLoads = 4

// loadDeleteFilesConcurrently runs the loads of not-yet-loaded delete files and
// waits for all of them. Each load caches its result and error behind its own
// sync.Once, so callers then walk the files in order to merge and to return the
// first error. The caller's context is used as is: a shared cancel would cache
// context.Canceled in sibling files and hide the real error.
func loadDeleteFilesConcurrently(loads []func()) {
	if len(loads) < 2 {
		return
	}

	var g errgroup.Group
	g.SetLimit(maxConcurrentDeleteFileLoads)
	for _, load := range loads {
		g.Go(func() error {
			load()

			return nil
		})
	}
	_ = g.Wait()
}

func (l *lazyPositionDeleteLoader) buildIndex(
	ctx context.Context, targetPath string, deletePaths []string,
) (*dv.RoaringPositionBitmap, error) {
	var pending []func()
	for _, path := range deletePaths {
		if cached := l.files[path]; cached != nil && !cached.loaded.Load() {
			pending = append(pending, func() { _, _ = l.loadDeleteFile(ctx, path) })
		}
	}
	loadDeleteFilesConcurrently(pending)

	var bitmap *dv.RoaringPositionBitmap
	owned := false
	for _, path := range deletePaths {
		cached, err := l.loadDeleteFile(ctx, path)
		if err != nil {
			return nil, err
		}
		if cached == nil {
			continue
		}

		deleteBitmap := cached.bitmaps[targetPath]
		if deleteBitmap == nil || deleteBitmap.IsEmpty() {
			continue
		}
		if bitmap == nil {
			bitmap = deleteBitmap

			continue
		}

		// Detach from the first cached bitmap once, then accumulate into the
		// private union. Cached inputs stay immutable for other split tasks.
		if !owned {
			merged := dv.NewRoaringPositionBitmap()
			merged.Or(bitmap)
			bitmap = merged
			owned = true
		}
		bitmap.Or(deleteBitmap)
	}

	return bitmap, nil
}

// load uses the ordinal in the task slice passed to newLazyPositionDeleteLoader.
// Workers preserve that ordinal even when they finish out of order, so this
// lookup does not rebuild or hash a key for every split. The target path rejects
// ordinals paired with another data file after reordering or filtering tasks,
// including ordinals that originally had no position deletes.
//
// The returned bitmap is shared and read-only. Callers must not mutate it with
// Set, Or, or RunLengthEncode; other split tasks may be reading the same bitmap.
func (l *lazyPositionDeleteLoader) load(ctx context.Context, taskIndex int, targetPath string) (*dv.RoaringPositionBitmap, error) {
	if l.released.Load() {
		return nil, errPositionDeleteLoaderReleased
	}
	if taskIndex < 0 || taskIndex >= len(l.indexes) {
		return nil, fmt.Errorf("%w: position delete task index %d out of range [0, %d)",
			iceberg.ErrInvalidArgument, taskIndex, len(l.indexes))
	}

	task := l.indexes[taskIndex]
	if task.targetPath != targetPath {
		return nil, fmt.Errorf("%w: position delete task index %d targets %q, got %q",
			iceberg.ErrInvalidArgument, taskIndex, task.targetPath, targetPath)
	}
	index := task.index
	if index == nil {
		return nil, nil
	}

	index.once.Do(func() {
		index.bitmap, index.err = l.buildIndex(ctx, index.targetPath, index.deletePaths)
	})
	if index.err != nil {
		return nil, index.err
	}

	return index.bitmap, nil
}

func (l *lazyPositionDeleteLoader) release() {
	if l == nil {
		return
	}

	l.releaseOnce.Do(func() {
		l.released.Store(true)
		for _, cached := range l.files {
			cached.bitmaps = nil
		}
		for _, task := range l.indexes {
			if task.index != nil {
				task.index.bitmap = nil
			}
		}
	})
}

// perFileDVBitmaps maps each data-file path to the deletion-vector bitmap
// that applies to it. Kept separate from perFilePosDeletes so the row-filter
// pipeline can use compute.Filter on a Boolean mask built from Contains()
// directly, instead of materializing positions into a position map + Take.
type perFileDVBitmaps = map[string]*dv.RoaringPositionBitmap

// lazyDeletionVectorLoader indexes deletion-vector metadata for a scan, but
// waits to read a Puffin file until a task for one of its data files is
// processed. Each Puffin group is loaded once and all of its bitmaps are kept
// in the scan-scoped cache so tasks sharing a file do not repeat the read.
type lazyDeletionVectorLoader struct {
	fs iceio.IO
	// directRead skips the Puffin footer checks (dv.ReadDVsDirect). Set it
	// only for reads whose result is not written back to the table.
	directRead bool

	byDataFile map[string]*lazyDeletionVectorGroup
}

type lazyDeletionVectorGroup struct {
	puffinPath          string
	referencedDataFiles []string
	files               []iceberg.DataFile

	once    sync.Once
	bitmaps perFileDVBitmaps
	err     error
}

func newLazyDeletionVectorLoader(fs iceio.IO, tasks []FileScanTask) (*lazyDeletionVectorLoader, error) {
	uniqueDVs, err := collectUniqueDeletionVectors(tasks)
	if err != nil {
		return nil, err
	}

	groups := groupDeletionVectors(uniqueDVs)
	loader := &lazyDeletionVectorLoader{
		fs:         fs,
		byDataFile: make(map[string]*lazyDeletionVectorGroup, len(uniqueDVs)),
	}
	for _, group := range groups {
		for _, ref := range group.referencedDataFiles {
			loader.byDataFile[ref] = group
		}
	}

	return loader, nil
}

func (l *lazyDeletionVectorLoader) load(ctx context.Context, dataFilePath string) (*dv.RoaringPositionBitmap, error) {
	if l == nil {
		return nil, nil
	}

	group := l.byDataFile[dataFilePath]
	if group == nil {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	group.once.Do(func() {
		read := dv.ReadDVs
		if l.directRead {
			read = dv.ReadDVsDirect
		}
		bitmaps, err := read(ctx, l.fs, group.files)
		if err != nil {
			group.err = fmt.Errorf("read deletion vectors from %s: %w", group.puffinPath, err)

			return
		}
		group.bitmaps = make(perFileDVBitmaps, len(bitmaps))
		for i, ref := range group.referencedDataFiles {
			group.bitmaps[ref] = bitmaps[i]
		}
	})

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if group.err != nil {
		return nil, group.err
	}

	return group.bitmaps[dataFilePath], nil
}

func collectUniqueDeletionVectors(tasks []FileScanTask) (map[string]iceberg.DataFile, error) {
	uniqueDVs := make(map[string]iceberg.DataFile)

	for _, t := range tasks {
		for _, d := range t.DeletionVectorFiles {
			_, _, ref, contentOffset, contentSize := iceinternal.BorrowedDataFilePointers(d)
			if ref == nil {
				return nil, fmt.Errorf("%w: deletion vector %s missing referenced_data_file",
					dv.ErrInvalidDeletionVector, d.FilePath())
			}
			if *ref == "" {
				return nil, fmt.Errorf("%w: deletion vector %s missing or empty referenced_data_file",
					dv.ErrInvalidDeletionVector, d.FilePath())
			}
			if contentOffset == nil || contentSize == nil {
				// Spec §Manifest Files: content_offset and content_size_in_
				// bytes are required for DV entries. Surface the missing-
				// field cause directly here — otherwise the dedup check
				// below would produce the misleading "multiple deletion
				// vectors" error when two equally-broken entries collide.
				return nil, fmt.Errorf("%w: deletion vector %s missing content_offset/content_size_in_bytes",
					dv.ErrInvalidDeletionVector, d.FilePath())
			}
			if existing, seen := uniqueDVs[*ref]; seen {
				if !sameDVBlob(existing, d) {
					return nil, fmt.Errorf(
						"multiple deletion vectors for data file %s: %s and %s",
						*ref, existing.FilePath(), d.FilePath())
				}

				continue
			}
			uniqueDVs[*ref] = d
		}
	}

	return uniqueDVs, nil
}

func groupDeletionVectors(uniqueDVs map[string]iceberg.DataFile) map[string]*lazyDeletionVectorGroup {
	groups := make(map[string]*lazyDeletionVectorGroup)
	for ref, dvFile := range uniqueDVs {
		group := groups[dvFile.FilePath()]
		if group == nil {
			group = &lazyDeletionVectorGroup{puffinPath: dvFile.FilePath()}
			groups[dvFile.FilePath()] = group
		}

		group.referencedDataFiles = append(group.referencedDataFiles, ref)
		group.files = append(group.files, dvFile)
	}

	return groups
}

// sameDVBlob reports whether two DV manifest entries point at the same puffin
// blob — identical puffin file path and content offset. Different of either
// means two distinct DVs for the same data file, the over-deletion case
// collectUniqueDeletionVectors rejects.
//
// Java's DeleteFileIndex is stricter: any second DV for the same data file is
// rejected with ValidationException("Can't index multiple DVs for %s"), even
// when both entries reference the same underlying blob. Same-blob dedup here
// is a deliberate divergence — reading the same blob twice is wasteful, not
// incorrect. ContentOffset is required to be non-nil by the spec and by the
// pre-pass in collectUniqueDeletionVectors, so the comparison below assumes
// both.
func sameDVBlob(a, b iceberg.DataFile) bool {
	if a.FilePath() != b.FilePath() {
		return false
	}

	_, _, _, aOffset, _ := iceinternal.BorrowedDataFilePointers(a)
	_, _, _, bOffset, _ := iceinternal.BorrowedDataFilePointers(b)

	return *aOffset == *bOffset
}

func filePathValueType(dt arrow.DataType) arrow.DataType {
	if dictType, ok := dt.(*arrow.DictionaryType); ok {
		return dictType.ValueType
	}

	return dt
}

type posDeleteCursor struct {
	chunks     []*array.Int64
	chunkIndex int
	offset     int
}

func newPosDeleteCursor(posCol *arrow.Chunked) (posDeleteCursor, error) {
	chunks := posCol.Chunks()
	arrays := make([]*array.Int64, len(chunks))
	for i, chunk := range chunks {
		posArr, ok := chunk.(*array.Int64)
		if !ok {
			return posDeleteCursor{}, fmt.Errorf("%w: unsupported pos chunk array type %T in position delete file",
				iceberg.ErrInvalidSchema, chunk)
		}
		arrays[i] = posArr
	}

	return posDeleteCursor{chunks: arrays}, nil
}

// appendTo validates the next n positions and appends them to builder. A nil
// builder only validates.
func (c *posDeleteCursor) appendTo(builder *array.Int64Builder, n int) error {
	for n > 0 {
		for c.chunkIndex < len(c.chunks) && c.offset == c.chunks[c.chunkIndex].Len() {
			c.chunkIndex++
			c.offset = 0
		}
		if c.chunkIndex == len(c.chunks) {
			return fmt.Errorf("%w: position delete columns ended before file_path column",
				iceberg.ErrInvalidSchema)
		}

		positions := c.chunks[c.chunkIndex].Int64Values()[c.offset:]
		positions = positions[:min(n, len(positions))]
		for _, pos := range positions {
			if pos < 0 {
				return fmt.Errorf("%w: negative pos %d in position delete file",
					iceberg.ErrInvalidSchema, pos)
			}
		}
		switch {
		case builder == nil:
		case len(positions) == 1:
			builder.Append(positions[0])
		default:
			builder.AppendValues(positions, nil)
		}
		c.offset += len(positions)
		n -= len(positions)
	}

	return nil
}

type posDeleteAccumulator struct {
	mem      memory.Allocator
	targets  map[string]struct{}
	builders map[string]*array.Int64Builder
}

func newPosDeleteAccumulator(ctx context.Context, targets map[string]struct{}) *posDeleteAccumulator {
	return &posDeleteAccumulator{
		mem:      compute.GetAllocator(ctx),
		targets:  targets,
		builders: make(map[string]*array.Int64Builder),
	}
}

func (a *posDeleteAccumulator) release() {
	for _, builder := range a.builders {
		builder.Release()
	}
	a.builders = nil
}

func (a *posDeleteAccumulator) finish() map[string]*arrow.Chunked {
	if a.builders == nil {
		panic("position delete accumulator is already finished or released")
	}

	results := make(map[string]*arrow.Chunked, len(a.builders))
	for path, builder := range a.builders {
		positions := builder.NewInt64Array()
		builder.Release()

		results[path] = arrow.NewChunked(arrow.PrimitiveTypes.Int64, []arrow.Array{positions})
		positions.Release()
	}
	a.builders = nil

	return results
}

func validatePosDeleteColumns(filePathType arrow.DataType, filePathNulls int,
	posType arrow.DataType, posNulls int,
) error {
	if filePathNulls > 0 {
		return fmt.Errorf("%w: null file_path in position delete file", iceberg.ErrInvalidSchema)
	}
	if filePathValueType(filePathType).ID() == arrow.STRING_VIEW {
		return fmt.Errorf("%w: unsupported file_path column type %s in position delete file",
			iceberg.ErrInvalidSchema, filePathType)
	}
	if posNulls > 0 {
		return fmt.Errorf("%w: null pos in position delete file", iceberg.ErrInvalidSchema)
	}
	if posType.ID() != arrow.INT64 {
		return fmt.Errorf("%w: unsupported pos column type %s in position delete file",
			iceberg.ErrInvalidSchema, posType)
	}

	return nil
}

func validatePosDeleteColumnLengths(filePathLen, posLen int) error {
	if filePathLen != posLen {
		return fmt.Errorf("%w: file_path and pos columns have different lengths: %d and %d",
			iceberg.ErrInvalidSchema, filePathLen, posLen)
	}

	return nil
}

// A position delete file usually references few data files. Do not reserve
// memory proportional to an unusually large Arrow dictionary.
const maxPositionDeleteDictionaryCacheEntries = 4096

func (a *posDeleteAccumulator) appendFilePathChunk(ctx context.Context, filePathChunk arrow.Array,
	posCursor *posDeleteCursor,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	paths, err := tblutils.FilePathValues(filePathChunk)
	if err != nil {
		return err
	}

	var indices *array.Dictionary
	var cachedBuilders []*array.Int64Builder
	var cachedSeen []bool
	checkRows := false
	if dict, ok := filePathChunk.(*array.Dictionary); ok {
		indices = dict
		checkRows = dict.NullN() > 0 || dict.Dictionary().NullN() > 0
		if size := dict.Dictionary().Len(); size > 0 && size <= maxPositionDeleteDictionaryCacheEntries {
			cachedBuilders = make([]*array.Int64Builder, size)
			cachedSeen = make([]bool, size)
		}
	}

	// Position delete files are sorted by file_path, so rows arrive in runs
	// that share one path. Resolve the builder once per run and append the
	// run at once. The key of the row after a run is kept for the next run.
	length := filePathChunk.Len()
	var path string
	var index int
	if length > 0 {
		if indices != nil {
			index = indices.GetValueIndex(0)
		} else {
			path = paths.Value(0)
		}
	}

	nextCancelCheck := 0
	for start, end := 0, 0; start < length; start = end {
		if start >= nextCancelCheck {
			if err := ctx.Err(); err != nil {
				return err
			}
			nextCancelCheck = start + positionalDeleteCancellationCheckInterval
		}

		if checkRows {
			if err := validateFilePathRow(indices, start); err != nil {
				// A bad pos on the same row is reported first.
				if posErr := posCursor.appendTo(nil, 1); posErr != nil {
					return posErr
				}

				return err
			}
		}

		var builder *array.Int64Builder
		if indices != nil {
			runIndex := index
			for end = start + 1; end < length && !indices.IsNull(end); end++ {
				if index = indices.GetValueIndex(end); index != runIndex {
					break
				}
			}
			switch {
			case cachedSeen == nil:
				builder = a.builderFor(paths.Value(start))
			case !cachedSeen[runIndex]:
				cachedSeen[runIndex] = true
				cachedBuilders[runIndex] = a.builderFor(paths.Value(start))
				builder = cachedBuilders[runIndex]
			default:
				builder = cachedBuilders[runIndex]
			}
		} else {
			runPath := path
			for end = start + 1; end < length; end++ {
				if path = paths.Value(end); path != runPath {
					break
				}
			}
			builder = a.builderFor(runPath)
		}

		if err := posCursor.appendTo(builder, end-start); err != nil {
			return err
		}
	}

	return nil
}

func validateFilePathRow(indices *array.Dictionary, row int) error {
	if indices.IsNull(row) {
		return fmt.Errorf("%w: null file_path dictionary index in position delete file",
			iceberg.ErrInvalidSchema)
	}
	if indices.Dictionary().IsNull(indices.GetValueIndex(row)) {
		return fmt.Errorf("%w: null file_path dictionary value in position delete file",
			iceberg.ErrInvalidSchema)
	}

	return nil
}

// builderFor returns nil when path is not a target.
func (a *posDeleteAccumulator) builderFor(path string) *array.Int64Builder {
	if len(a.targets) > 0 {
		if _, ok := a.targets[path]; !ok {
			return nil
		}
	}

	builder, ok := a.builders[path]
	if !ok {
		builder = array.NewInt64Builder(a.mem)
		a.builders[strings.Clone(path)] = builder
	}

	return builder
}

func (a *posDeleteAccumulator) appendChunked(ctx context.Context, filePathCol, posCol *arrow.Chunked) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validatePosDeleteColumns(filePathCol.DataType(), filePathCol.NullN(),
		posCol.DataType(), posCol.NullN()); err != nil {
		return err
	}
	if err := validatePosDeleteColumnLengths(filePathCol.Len(), posCol.Len()); err != nil {
		return err
	}

	posCursor, err := newPosDeleteCursor(posCol)
	if err != nil {
		return err
	}

	for _, filePathChunk := range filePathCol.Chunks() {
		if err := a.appendFilePathChunk(ctx, filePathChunk, &posCursor); err != nil {
			return err
		}
	}

	return ctx.Err()
}

// appendRecord requires columns projected in file_path, pos order.
func (a *posDeleteAccumulator) appendRecord(ctx context.Context, record arrow.RecordBatch) error {
	if record.NumCols() != 2 {
		return fmt.Errorf("%w: projected position delete record has %d columns, expected 2",
			iceberg.ErrInvalidSchema, record.NumCols())
	}

	filePathCol := record.Column(0)
	posCol := record.Column(1)
	if err := validatePosDeleteColumns(filePathCol.DataType(), filePathCol.NullN(),
		posCol.DataType(), posCol.NullN()); err != nil {
		return err
	}
	if err := validatePosDeleteColumnLengths(filePathCol.Len(), posCol.Len()); err != nil {
		return err
	}

	posArr, ok := posCol.(*array.Int64)
	if !ok {
		return fmt.Errorf("%w: unsupported pos record array type %T in position delete file",
			iceberg.ErrInvalidSchema, posCol)
	}
	posCursor := posDeleteCursor{chunks: []*array.Int64{posArr}}
	if err := a.appendFilePathChunk(ctx, filePathCol, &posCursor); err != nil {
		return err
	}

	return ctx.Err()
}

func groupPosDeletesByFilePath(ctx context.Context, filePathCol, posCol *arrow.Chunked) (results map[string]*arrow.Chunked, err error) {
	acc := newPosDeleteAccumulator(ctx, nil)
	defer func() {
		if err != nil {
			acc.release()
		}
	}()

	if err := acc.appendChunked(ctx, filePathCol, posCol); err != nil {
		return nil, err
	}

	return acc.finish(), nil
}

func releasePosDeletes(deletes map[string]*arrow.Chunked) {
	for _, chunk := range deletes {
		if chunk != nil {
			chunk.Release()
		}
	}
}

func collectPosDeleteBitmap(positionalDeletes positionDeletes) (*dv.RoaringPositionBitmap, error) {
	bitmap := dv.NewRoaringPositionBitmap()
	for _, chunk := range positionalDeletes {
		if chunk == nil {
			return nil, fmt.Errorf("%w: nil pos column chunk in position delete file",
				iceberg.ErrInvalidSchema)
		}
		if chunk.DataType().ID() != arrow.INT64 {
			return nil, fmt.Errorf("%w: unsupported pos column type %s in position delete file",
				iceberg.ErrInvalidSchema, chunk.DataType())
		}
		for _, arr := range chunk.Chunks() {
			posArr, ok := arr.(*array.Int64)
			if !ok {
				return nil, fmt.Errorf("%w: unsupported pos chunk array type %T in position delete file",
					iceberg.ErrInvalidSchema, arr)
			}
			if posArr.NullN() > 0 {
				return nil, fmt.Errorf("%w: null pos in position delete file",
					iceberg.ErrInvalidSchema)
			}
			if err := bitmap.SetInt64s(posArr.Int64Values()); err != nil {
				return nil, fmt.Errorf("%w: %v in position delete file", iceberg.ErrInvalidSchema, err)
			}
		}
	}

	return bitmap, nil
}

func readPositionDeleteBitmapsForPaths(
	ctx context.Context,
	fs iceio.IO,
	dataFile iceberg.DataFile,
	targets map[string]struct{},
) (map[string]*dv.RoaringPositionBitmap, error) {
	deletes, err := readDeletesForPaths(ctx, fs, dataFile, targets)
	if err != nil {
		return nil, err
	}
	defer releasePosDeletes(deletes)

	bitmaps := make(map[string]*dv.RoaringPositionBitmap, len(deletes))
	for path, positions := range deletes {
		bitmap, err := collectPosDeleteBitmap(positionDeletes{positions})
		if err != nil {
			return nil, err
		}
		bitmaps[path] = bitmap
	}

	return bitmaps, nil
}

func readDeletesForPaths(ctx context.Context, fs iceio.IO, dataFile iceberg.DataFile,
	targets map[string]struct{},
) (_ map[string]*arrow.Chunked, err error) {
	src, err := tblutils.GetFile(ctx, fs, dataFile, true)
	if err != nil {
		return nil, err
	}

	rdr, err := src.GetReader(ctx)
	if err != nil {
		return nil, err
	}
	defer iceinternal.CheckedClose(rdr, &err)

	schema, err := rdr.Schema()
	if err != nil {
		return nil, err
	}

	columns, err := positionDeleteProjectionIndices(schema, rdr)
	if err != nil {
		return nil, err
	}

	tester, err := newPositionDeleteRowGroupTester(schema, targets)
	if err != nil {
		return nil, err
	}

	records, err := rdr.GetRecords(ctx, columns, tester)
	if err != nil {
		return nil, err
	}
	// Do not unify dictionaries here: appendFilePathChunk decodes each batch to
	// string values, so independent dictionaries across batches are safe.
	defer records.Release()

	acc := newPosDeleteAccumulator(ctx, targets)
	defer func() {
		// Returning an error assigns the named return value before deferred
		// functions run, which releases builders on every error path.
		if err != nil {
			acc.release()
		}
	}()

	for records.Next() {
		if err := acc.appendRecord(ctx, records.RecordBatch()); err != nil {
			return nil, err
		}
	}
	if err := records.Err(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	return acc.finish(), nil
}

func newPositionDeleteRowGroupTester(schema *arrow.Schema, targets map[string]struct{}) (*tblutils.ParquetRowGroupTester, error) {
	if len(targets) == 0 || len(targets) > inPredicateLimit {
		return nil, nil
	}
	pruningEnabled, err := positionDeletePruningEnabled(schema)
	if err != nil {
		return nil, err
	}
	if !pruningEnabled {
		return nil, nil
	}

	paths := make([]string, 0, len(targets))
	for path := range targets {
		paths = append(paths, path)
	}

	var filter iceberg.BooleanExpression
	if len(paths) == 1 {
		// A single target is the common case. EqualTo avoids building the
		// set literal used by IsIn and gives the stats/bloom planners the
		// simpler predicate directly.
		filter = iceberg.EqualTo(iceberg.Reference("file_path"), paths[0])
	} else {
		slices.Sort(paths)
		filter = iceberg.IsIn(iceberg.Reference("file_path"), paths...)
	}
	filter, err = iceberg.BindExpr(iceberg.PositionalDeleteSchema, filter, true)
	if err != nil {
		return nil, err
	}
	statsFieldIDs, err := iceberg.ExtractFieldIDs(filter)
	if err != nil {
		return nil, err
	}

	statsFn, err := newParquetRowGroupStatsEvaluator(iceberg.PositionalDeleteSchema, filter, false)
	if err != nil {
		return nil, err
	}
	bloomPreds, err := newBloomFilterPredicates(filter)
	if err != nil {
		return nil, err
	}

	return &tblutils.ParquetRowGroupTester{
		StatsFn:       statsFn,
		StatsFieldIDs: statsFieldIDs,
		BloomPreds:    bloomPreds,
	}, nil
}

func positionDeletePruningEnabled(schema *arrow.Schema) (bool, error) {
	// Row-group stats and Bloom predicates are keyed by Parquet physical field
	// IDs, while projection resolves these columns by their spec-defined names.
	// pqarrow carries the Parquet IDs into Arrow metadata, so only enable
	// pushdown when those two views agree for the reserved delete columns.
	physicalIDs := make(map[int]int)
	var collectIDs func([]arrow.Field)
	collectIDs = func(fields []arrow.Field) {
		for _, field := range fields {
			if id := getFieldID(field); id != nil {
				physicalIDs[*id]++
			}
			if nested, ok := field.Type.(arrow.NestedType); ok {
				collectIDs(nested.Fields())
			}
		}
	}
	collectIDs(schema.Fields())
	if len(physicalIDs) == 0 {
		// External position-delete files are allowed to omit Iceberg field IDs.
		// The name-based projection and row-level target filter remain safe, but
		// stats and Bloom pruning cannot be trusted without the IDs.
		return false, nil
	}

	deleteFields := iceberg.PositionalDeleteSchema.Fields()
	for _, field := range deleteFields {
		if physicalIDs[field.ID] > 1 {
			return false, fmt.Errorf("%w: position delete field ID %d is not unique",
				iceberg.ErrInvalidSchema, field.ID)
		}
	}

	pruningEnabled := true
	for _, want := range deleteFields {
		indices := schema.FieldIndices(want.Name)
		if len(indices) != 1 {
			return false, fmt.Errorf("%w: position delete file must contain exactly one %q column, found %d",
				iceberg.ErrInvalidSchema, want.Name, len(indices))
		}

		fieldID := getFieldID(schema.Field(indices[0]))
		if fieldID == nil {
			if physicalIDs[want.ID] != 0 {
				return false, fmt.Errorf("%w: position delete field ID %d is assigned to another column instead of %q",
					iceberg.ErrInvalidSchema, want.ID, want.Name)
			}
			// Missing IDs only disable pruning. Keep checking the remaining
			// columns so this fallback cannot hide an invalid ID mapping.
			pruningEnabled = false

			continue
		}
		if *fieldID != want.ID {
			if physicalIDs[want.ID] != 0 {
				return false, fmt.Errorf("%w: position delete column %q has field ID %d, want %d; field ID %d is assigned to another column",
					iceberg.ErrInvalidSchema, want.Name, *fieldID, want.ID, want.ID)
			}
			// A non-canonical ID is safe for name-based reading, but not for
			// stats or Bloom pruning. Keep the pre-pruning read compatible with
			// external writers that renumber fields.
			pruningEnabled = false
		}
	}

	return pruningEnabled, nil
}

func positionDeleteProjectionIndices(schema *arrow.Schema, reader tblutils.FileReader) ([]int, error) {
	filePathIndex, posIndex, err := tblutils.PositionDeleteColumnIndices(schema)
	if err != nil {
		return nil, err
	}
	fileMetadata, ok := reader.Metadata().(*metadata.FileMetaData)
	if !ok {
		return nil, fmt.Errorf("%w: position delete reader does not expose Parquet metadata", iceberg.ErrInvalidSchema)
	}

	// Parquet projection uses leaf indices. A nested row column can shift
	// those indices relative to the top-level Arrow fields.
	columns := make([]int, 2)
	for i, fieldIndex := range []int{filePathIndex, posIndex} {
		name := schema.Field(fieldIndex).Name
		columns[i] = fileMetadata.Schema.ColumnIndexByName(name)
		if columns[i] < 0 {
			return nil, fmt.Errorf("%w: position delete column %q must be a primitive column", iceberg.ErrInvalidSchema, name)
		}
	}

	return columns, nil
}

type set[T comparable] map[T]struct{}

type recProcessFn func(arrow.RecordBatch) (arrow.RecordBatch, error)

// denseDeleteSurvivorRatio picks the survivor-index path when at most
// nrows/denseDeleteSurvivorRatio rows of a batch survive. Past that, a
// keep-mask filter is cheaper.
const denseDeleteSurvivorRatio = 2048

func processPositionalDeleteBitmap(
	ctx context.Context,
	deletes *dv.RoaringPositionBitmap,
	cursor *rowPositionCursor,
) recProcessFn {
	mem := compute.GetAllocator(ctx)

	return func(r arrow.RecordBatch) (arrow.RecordBatch, error) {
		defer r.Release()

		nrows := r.NumRows()
		var keepBits []byte
		// Unpruned batches occupy one contiguous file range, so the bitmap is
		// queried once per batch. Pruned batches go one contiguous run at a time.
		if !cursor.src.pruned() && cursor.consumed >= 0 && nrows <= math.MaxInt64-cursor.consumed {
			start, end := uint64(cursor.consumed), uint64(cursor.consumed+nrows)
			cursor.consumed += nrows
			deleted := deletes.CardinalityInRange(start, end)
			switch kept := nrows - int64(deleted); {
			case deleted == 0:
			case kept <= nrows/denseDeleteSurvivorRatio:
				return takeSurvivors(ctx, mem, r, deletes, start, end, kept)
			default:
				keepBits = deletes.KeepMaskForRange(start, end)
			}
		} else {
			keepBits = cursor.keepMask(deletes, nrows, math.MaxInt64)
		}

		return filterByKeepBits(ctx, r, keepBits)
	}
}

// filterByKeepBits keeps the rows of r whose bit is set in keepBits. A nil
// keepBits keeps every row. The caller still owns r.
func filterByKeepBits(ctx context.Context, r arrow.RecordBatch, keepBits []byte) (arrow.RecordBatch, error) {
	if keepBits == nil {
		r.Retain()

		return r, nil
	}
	mask := array.NewBoolean(int(r.NumRows()), memory.NewBufferBytes(keepBits), nil, 0)
	defer mask.Release()

	return compute.FilterRecordBatch(ctx, r, mask, compute.DefaultFilterOptions())
}

// takeSurvivors selects the few rows of r in [start, end) that are not
// deleted, without building a mask for the whole batch.
func takeSurvivors(ctx context.Context, mem memory.Allocator, r arrow.RecordBatch, deletes *dv.RoaringPositionBitmap, start, end uint64, kept int64) (arrow.RecordBatch, error) {
	if kept == 0 {
		return r.NewSlice(0, 0), nil
	}
	bldr := array.NewInt64Builder(mem)
	defer bldr.Release()
	bldr.Resize(int(kept))
	deletes.ForEachUnsetInRange(start, end, func(offset uint64) {
		bldr.UnsafeAppend(int64(offset))
	})
	indices := bldr.NewArray()
	defer indices.Release()

	out, err := compute.Take(ctx, *compute.DefaultTakeOptions(),
		compute.NewDatumWithoutOwning(r), compute.NewDatumWithoutOwning(indices))
	if err != nil {
		return nil, err
	}

	return out.(*compute.RecordDatum).Value, nil
}

func deletionVectorKeepsRow(bitmap *dv.RoaringPositionBitmap, rowCount, pos int64) bool {
	return pos >= rowCount || pos < 0 || !bitmap.Contains(uint64(pos))
}

// filterByDeletionVector drops deleted rows without materializing a keep-mask
// for the whole file. Contiguous batches use a bit-packed mask for only their
// affected positions; clean batches are returned unchanged. Pruned row groups
// build the mask one contiguous run of the position cursor at a time.
// Positions beyond a stale manifest row count are retained.
func filterByDeletionVector(ctx context.Context, bitmap *dv.RoaringPositionBitmap, rowCount int64, cursor *rowPositionCursor) recProcessFn {
	nextIdx := int64(0)
	mem := compute.GetAllocator(ctx)

	return func(r arrow.RecordBatch) (arrow.RecordBatch, error) {
		defer r.Release()

		nrows := r.NumRows()
		if !cursor.src.pruned() {
			currentIdx := nextIdx
			nextIdx += nrows

			if currentIdx >= rowCount {
				r.Retain()

				return r, nil
			}

			maskEnd := min(nextIdx, rowCount)
			keepBits := bitmap.KeepMaskForRange(uint64(currentIdx), uint64(maskEnd))
			if keepBits == nil || nextIdx <= rowCount {
				return filterByKeepBits(ctx, r, keepBits)
			}

			// A stale row count can end inside this batch. Leave the
			// out-of-range suffix untouched rather than slicing past it.
			bldr := array.NewBooleanBuilder(mem)
			defer bldr.Release()
			bldr.Reserve(int(nrows))
			for pos := currentIdx; pos < nextIdx; pos++ {
				bldr.Append(deletionVectorKeepsRow(bitmap, rowCount, pos))
			}
			mask := bldr.NewBooleanArray()
			defer mask.Release()

			return compute.FilterRecordBatch(ctx, r, mask, compute.DefaultFilterOptions())
		}

		return filterByKeepBits(ctx, r, cursor.keepMask(bitmap, nrows, rowCount))
	}
}

// appendPositionColumn appends each row's original file position as the last column, so the steps that drop rows keep it.
func appendPositionColumn(ctx context.Context, cursor *rowPositionCursor) recProcessFn {
	mem := compute.GetAllocator(ctx)

	return func(r arrow.RecordBatch) (arrow.RecordBatch, error) {
		defer r.Release()

		bldr := array.NewInt64Builder(mem)
		defer bldr.Release()
		bldr.Reserve(int(r.NumRows()))
		for range r.NumRows() {
			bldr.UnsafeAppend(cursor.next())
		}
		positions := bldr.NewArray()
		defer positions.Release()

		return appendColumn(r, PositionalDeleteArrowSchema.Field(1), positions)
	}
}

// appendFilePathColumn appends path as the last column of every row.
func appendFilePathColumn(mem memory.Allocator, path string) recProcessFn {
	return func(r arrow.RecordBatch) (arrow.RecordBatch, error) {
		defer r.Release()

		rows := int(r.NumRows())
		bldr := array.NewStringBuilder(mem)
		defer bldr.Release()
		bldr.Reserve(rows)
		bldr.ReserveData(rows * len(path))
		for range rows {
			bldr.Append(path)
		}
		paths := bldr.NewArray()
		defer paths.Release()

		return appendColumn(r, PositionalDeleteArrowSchema.Field(0), paths)
	}
}

// appendColumn returns r with column appended. The caller still owns both.
func appendColumn(r arrow.RecordBatch, field arrow.Field, column arrow.Array) (arrow.RecordBatch, error) {
	schema, err := r.Schema().AddField(r.Schema().NumFields(), field)
	if err != nil {
		return nil, err
	}

	return array.NewRecordBatch(schema, append(slices.Clone(r.Columns()), column), r.NumRows()), nil
}

func filterRecords(ctx context.Context, recordFilter expr.Expression) recProcessFn {
	return func(rec arrow.RecordBatch) (arrow.RecordBatch, error) {
		defer rec.Release()

		input := compute.NewDatumWithoutOwning(rec)
		mask, err := exprs.ExecuteScalarExpression(ctx, rec.Schema(), recordFilter, input)
		if err != nil {
			return nil, err
		}
		defer mask.Release()

		if allPassRecordMask(mask, rec.NumRows()) {
			rec.Retain()

			return rec, nil
		}

		result, err := compute.Filter(ctx, input, mask, *compute.DefaultFilterOptions())
		if err != nil {
			return nil, err
		}

		return result.(*compute.RecordDatum).Value, nil
	}
}

// allPassRecordMask reports whether mask is a null-free boolean array that
// selects every row, so the batch can pass through without compute.Filter.
func allPassRecordMask(mask compute.Datum, rows int64) bool {
	arrayMask, ok := mask.(*compute.ArrayDatum)
	if !ok || rows <= 0 || arrayMask.Len() != rows || arrayMask.Type().ID() != arrow.BOOL {
		return false
	}
	data := arrayMask.Value
	if data.NullN() > 0 {
		return false
	}
	validity, values := data.Buffers()[0], data.Buffers()[1]
	if values == nil || !bitutil.BitmapAllSet(values.Bytes(), data.Offset(), data.Len()) {
		return false
	}

	// Arrow slices can report an unknown null count even when every row is valid.
	return data.NullN() == 0 || validity == nil || bitutil.BitmapAllSet(validity.Bytes(), data.Offset(), data.Len())
}

// matchedBatches lets the record filter pass through read batches that lie
// inside row groups whose statistics prove that every row matches the filter.
type matchedBatches struct {
	plan  *compiledFileFilterPlan
	spans []tblutils.RowGroupSpan
	next  int64
	skip  bool
	// ran is set once the filter has run cleanly on a batch of the task.
	// Until then a type mismatch the filter would reject could make the
	// statistics prove rows it cannot evaluate.
	ran bool
}

// advance moves to the next read batch, of n rows.
func (m *matchedBatches) advance(n int64) {
	start := m.next
	m.next += n
	m.skip = false
	for _, s := range m.spans {
		if start >= s.FirstRowPos && m.next <= s.FirstRowPos+s.NumRows {
			m.skip = true

			return
		}
	}
}

func (m *matchedBatches) filter(f recProcessFn) recProcessFn {
	return func(rec arrow.RecordBatch) (arrow.RecordBatch, error) {
		if m.skip && m.ran {
			return rec, nil
		}
		out, err := f(rec)
		m.ran = err == nil

		return out, err
	}
}

type arrowScan struct {
	fs              iceio.IO
	metadata        Metadata
	scanSchema      *iceberg.Schema
	projectedSchema *iceberg.Schema
	boundRowFilter  iceberg.BooleanExpression
	// rowGroupFilter is used only for Parquet statistics and bloom-filter
	// pruning. It lets callers keep boundRowFilter as AlwaysTrue while they
	// must evaluate the real row filter after position-dependent enrichment.
	rowGroupFilter    iceberg.BooleanExpression
	filterSchema      *iceberg.Schema
	caseSensitive     bool
	rowLimit          int64
	options           iceberg.Properties
	filterPlanCache   compiledFileFilterPlanCache
	fileReadPlanCache preparedFileReadPlanCache
	cacheFileReadPlan bool
	// taskResidualsBound means every non-nil residual passed to GetRecords was
	// bound and validated against filterSchema, so rowFilterForTask can skip binding.
	taskResidualsBound bool

	useLargeTypes bool
	concurrency   int
	unordered     bool
	// keepEqualityDeleteSets keeps equality delete sets until the scan ends.
	// Only the memory benchmark sets it, as a baseline.
	keepEqualityDeleteSets bool

	// deleteMatcher, when set, narrows the rows a merge-on-read delete scan reports; see WithDeleteRowMatcher.
	deleteMatcher *deleteRowMatcher
	// existingDeleteBitmaps, when set, holds per-file already-deleted row positions (v3 DVs and legacy deletes)
	// skipped before delete filters and deleteMatcher run.
	existingDeleteBitmaps map[string]*dv.RoaringPositionBitmap
	// filePathAllocator allocates the file_path column of generated position deletes when the context's allocator reuses
	// memory: writers keep the paths after the batch is released. Nil uses the context's allocator.
	filePathAllocator memory.Allocator

	// arrowBatchSize, when positive, overrides the table's
	// read.parquet.batch-size property for this scan's reads.
	arrowBatchSize int
	// deleteBitmapCache, when set, keeps position-delete bitmaps across scans.
	deleteBitmapCache *DeleteBitmapCache
	// limitedReadConfig, when set, is the Parquet read config for data-file
	// reads with the batch size shrunk to fit a small row limit.
	limitedReadConfig *tblutils.ParquetReadConfig

	dictionaryFieldIDs set[int]

	// completeFieldIDs, when set, fails the read of a data file in which only some fields have a field ID.
	completeFieldIDs bool

	// added is nil for a normal scan. A changelog deleted-row read sets it so
	// rows matched by that snapshot's new deletes are kept.
	added *addedDeleteState
}

func (as *arrowScan) logicalFilterSchema(fallback *iceberg.Schema) *iceberg.Schema {
	if as.filterSchema != nil {
		return as.filterSchema
	}
	if as.scanSchema != nil {
		return as.scanSchema
	}

	return fallback
}

// preparedFileRead contains the physical schema projection shared by tasks
// reading the same data file with the same equality-delete field IDs. The
// actual FileReader is intentionally not shared: split tasks may run
// concurrently and each reader owns its column readers and input handle.
type preparedFileRead struct {
	schema     *iceberg.Schema
	colIndices []int
}

type preparedFileReadEntry struct {
	once sync.Once
	plan *preparedFileRead
	err  error
}

type preparedFileReadPlanKey struct {
	path             string
	equalityFieldIDs string
}

type preparedFileReadPlanCache struct {
	mu      sync.Mutex
	entries map[preparedFileReadPlanKey]*preparedFileReadEntry
}

// equalityDeleteProjectionFieldsKey returns a stable key for the union of
// equality fields that can expand a file's physical projection.
func equalityDeleteProjectionFieldsKey(deleteSets []*equalityDeleteSet) string {
	var fieldIDs []int
	for _, deleteSet := range deleteSets {
		if deleteSet != nil {
			fieldIDs = append(fieldIDs, deleteSet.fieldIDs...)
		}
	}
	if len(fieldIDs) == 0 {
		return ""
	}

	slices.Sort(fieldIDs)
	fieldIDs = slices.Compact(fieldIDs)

	var key strings.Builder
	for _, fieldID := range fieldIDs {
		key.WriteString(strconv.Itoa(fieldID))
		key.WriteByte(',')
	}

	return key.String()
}

func (c *preparedFileReadPlanCache) entry(path, equalityFieldIDs string) *preparedFileReadEntry {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.entries == nil {
		c.entries = make(map[preparedFileReadPlanKey]*preparedFileReadEntry)
	}
	key := preparedFileReadPlanKey{path: path, equalityFieldIDs: equalityFieldIDs}
	if entry, ok := c.entries[key]; ok {
		return entry
	}

	entry := &preparedFileReadEntry{}
	c.entries[key] = entry

	return entry
}

// arrowScanInvariants holds metadata-derived values that cannot change during
// a scan. The snapshots returned by Metadata are owned by the scan and are
// safe to share read-only across file workers.
type arrowScanInvariants struct {
	tableSchema       *iceberg.Schema
	tableProperties   iceberg.Properties
	projectedIDs      set[int]
	nameMapping       iceberg.NameMapping
	outputArrowSchema *arrow.Schema
	// projectedStructIDs are the IDs of every projected struct, at any depth.
	projectedStructIDs []int
	// metadataColumns are the IDs of the projected metadata columns.
	metadataColumns set[int]
}

func (inv *arrowScanInvariants) arrowToIcebergOptions() ArrowToIcebergOptions {
	return ArrowToIcebergOptions{
		NameMapping:     inv.nameMapping,
		TableSchema:     inv.tableSchema,
		TableProperties: inv.tableProperties,
	}
}

// collectLeafIDs recursively collects leaf field IDs from a type
func collectLeafIDs(typ iceberg.Type, fieldID int, idset set[int]) {
	switch t := typ.(type) {
	case iceberg.MapType:
		// For maps, collect leaf IDs from both key and value
		collectLeafIDs(t.KeyType(), t.KeyID(), idset)
		collectLeafIDs(t.ValueType(), t.ValueID(), idset)
	case iceberg.ListType:
		// For lists, collect leaf IDs from the element
		collectLeafIDs(t.Element(), t.ElementID(), idset)
	case iceberg.StructType:
		// For structs, collect leaf IDs from all fields
		for _, field := range t.Fields() {
			collectLeafIDs(field.Type, field.ID, idset)
		}
	default:
		// Primitive type - this is a leaf
		idset[fieldID] = struct{}{}
	}
}

// fieldIDCollector adds the field IDs of a bound expression straight into a
// set, so a residual per task does not build a map per leaf.
type fieldIDCollector set[int]

func (fieldIDCollector) VisitTrue() struct{}             { return struct{}{} }
func (fieldIDCollector) VisitFalse() struct{}            { return struct{}{} }
func (fieldIDCollector) VisitNot(struct{}) struct{}      { return struct{}{} }
func (fieldIDCollector) VisitAnd(_, _ struct{}) struct{} { return struct{}{} }
func (fieldIDCollector) VisitOr(_, _ struct{}) struct{}  { return struct{}{} }

func (fieldIDCollector) VisitUnbound(iceberg.UnboundPredicate) struct{} {
	panic("expression field IDs only works for bound expressions")
}

func (c fieldIDCollector) VisitBound(pred iceberg.BoundPredicate) struct{} {
	c[pred.Ref().Field().ID] = struct{}{}

	return struct{}{}
}

func addFilterFieldIDs(idset set[int], rowFilter iceberg.BooleanExpression) error {
	if rowFilter == nil {
		return nil
	}

	_, err := iceberg.VisitExpr(rowFilter, fieldIDCollector(idset))

	return err
}

func (as *arrowScan) projectedFieldIDs(rowFilter iceberg.BooleanExpression, equalityDeletes []*equalityDeleteSet) (set[int], error) {
	idset := set[int]{}
	// Collect leaf field IDs for column pruning.
	// For nested types (map, list, struct), we recursively descend to find
	// the actual leaf primitive fields, not the intermediate container nodes.
	for _, field := range as.projectedSchema.Fields() {
		collectLeafIDs(field.Type, field.ID, idset)
	}

	if err := addFilterFieldIDs(idset, rowFilter); err != nil {
		return nil, err
	}
	for _, deletes := range equalityDeletes {
		for _, id := range deletes.fieldIDs {
			idset[id] = struct{}{}
		}
	}

	return idset, nil
}

func (as *arrowScan) scanInvariants(tableProperties iceberg.Properties) (*arrowScanInvariants, error) {
	// Filter columns are added per task below. A local task may have a
	// partition-elided residual that no longer references the original filter
	// fields.
	projectedIDs, err := as.projectedFieldIDs(nil, nil)
	if err != nil {
		return nil, err
	}
	nameMapping := as.metadata.NameMapping()
	if err := validateNameMappingProperty(tableProperties, nameMapping); err != nil {
		return nil, err
	}

	var structIDs []int
	var metadataColumns set[int]
	nested := false
	for _, field := range as.projectedSchema.All() {
		if _, ok := field.Type.(iceberg.NestedType); ok {
			nested = true
		}
		if iceberg.IsReservedFieldID(field.ID) {
			if metadataColumns == nil {
				metadataColumns = set[int]{}
			}
			metadataColumns[field.ID] = struct{}{}
		}
	}
	if nested {
		fields, err := as.projectedSchema.FlatFields()
		if err != nil {
			return nil, err
		}
		for field := range fields {
			if _, ok := field.Type.(iceberg.StructType); ok {
				structIDs = append(structIDs, field.ID)
			}
		}
	}

	return &arrowScanInvariants{
		projectedStructIDs: structIDs,
		metadataColumns:    metadataColumns,
		tableSchema:        as.metadata.CurrentSchema(),
		tableProperties:    tableProperties,
		projectedIDs:       projectedIDs,
		nameMapping:        nameMapping,
	}, nil
}

func (as *arrowScan) addTaskProjectedFieldIDs(invariants *arrowScanInvariants, tasks []FileScanTask) error {
	// Tasks without a residual still use the scan's original filter. Add those
	// fields once, then add only the actual residual fields for other tasks.
	for _, task := range tasks {
		if task.Residual == nil {
			if err := addFilterFieldIDs(invariants.projectedIDs, as.boundRowFilter); err != nil {
				return err
			}

			break
		}
	}

	for _, task := range tasks {
		if task.Residual == nil {
			continue
		}

		rowFilter, err := as.rowFilterForTask(task)
		if err != nil {
			return err
		}

		if err := addFilterFieldIDs(invariants.projectedIDs, rowFilter); err != nil {
			return err
		}
	}

	return nil
}

// maxInFlightTasksPerWorker bounds how many tasks per worker may have records
// in the reorder heap.
const maxInFlightTasksPerWorker = 1

// taskWindow gates decoding in an ordered scan: task i may send records once
// i < consumed + size, where consumed counts tasks whose last record the
// consumer has taken. Workers may open the next file before their turn, but
// the task the consumer needs next never waits.
type taskWindow struct {
	mu       sync.Mutex
	size     int
	consumed int
	moved    chan struct{}
}

func newTaskWindow(numWorkers int) *taskWindow {
	return &taskWindow{size: numWorkers * maxInFlightTasksPerWorker, moved: make(chan struct{})}
}

func (w *taskWindow) acquire(ctx context.Context, index int) error {
	for {
		w.mu.Lock()
		open, moved := index < w.consumed+w.size, w.moved
		w.mu.Unlock()
		if open {
			return nil
		}
		select {
		case <-moved:
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}
}

func (w *taskWindow) release() {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.consumed++
	close(w.moved)
	w.moved = make(chan struct{})
}

type enumeratedRecord struct {
	Record  tblutils.Enumerated[arrow.RecordBatch]
	Task    tblutils.Enumerated[FileScanTask]
	Err     error
	credits *taskWindow
}

type recordSink struct {
	out       chan<- enumeratedRecord
	window    *taskWindow
	held      bool
	done      int // tasks below this index have handed off their credit
	readAhead bool
}

// newRecordSink returns a sink for one worker. A nil window sends without
// waiting, for unordered scans.
func newRecordSink(out chan<- enumeratedRecord, window *taskWindow) *recordSink {
	return &recordSink{out: out, window: window}
}

func (s *recordSink) reserve(ctx context.Context, index int) error {
	if s.window == nil || s.held {
		return nil
	}
	if err := s.window.acquire(ctx, index); err != nil {
		return err
	}
	s.held = true

	return nil
}

func (s *recordSink) send(rec enumeratedRecord) {
	if rec.Record.Last {
		rec.credits = s.handOff(rec.Task.Index)
	}
	s.out <- rec
}

// fail waits for the task's turn before it sends err, so an error from a
// file opened early is not reported if the scan stops before that task.
func (s *recordSink) fail(ctx context.Context, task tblutils.Enumerated[FileScanTask], err error) {
	if task.Index >= s.done && s.reserve(ctx, task.Index) != nil {
		return
	}
	s.out <- enumeratedRecord{Task: task, Err: err, credits: s.handOff(task.Index)}
}

func (s *recordSink) handOff(index int) *taskWindow {
	if !s.held {
		return nil
	}
	s.held = false
	s.done = index + 1

	return s.window
}

func (as *arrowScan) emptyBatchSchema() (*arrow.Schema, error) {
	return SchemaToArrowSchemaWithOptions(as.projectedSchema, ArrowSchemaOptions{
		UseLargeTypes:      as.useLargeTypes,
		dictionaryFieldIDs: as.dictionaryFieldIDs,
	})
}

// fullPhysicalReadSchema is a conservative fallback for nested initial-default
// filters. A pruned projection might omit every old child of the containing
// struct, losing the parent's null bitmap. Reading the complete physical
// schema preserves that validity so logical defaults can be applied correctly.
// This path reads every column of the file and skips cached Parquet filter plans,
// including row-group statistics, bloom-filter, and dictionary pruning. Wide
// files therefore read more column data and scan more row groups.
func fullPhysicalReadSchema(rdr tblutils.FileReader, invariants *arrowScanInvariants) (*iceberg.Schema, error) {
	physical, err := rdr.Schema()
	if err != nil {
		return nil, err
	}

	return dataFileSchemaToIceberg(physical, invariants.arrowToIcebergOptions())
}

// readBatchMatchesFileFields checks field positions, including nested structs
// and collections. The file schema has already discarded unmapped physical
// fields; full-file readers may still return those fields in record batches.
func readBatchMatchesFileFields(actual []arrow.Field, expected []iceberg.NestedField) bool {
	if len(actual) != len(expected) {
		return false
	}
	for i, field := range expected {
		if actual[i].Name != field.Name || !readBatchMatchesFileType(actual[i].Type, field.Type) {
			return false
		}
	}

	return true
}

func readBatchMatchesFileType(actual arrow.DataType, expected iceberg.Type) bool {
	switch expected := expected.(type) {
	case iceberg.StructType:
		st, ok := actual.(*arrow.StructType)

		return ok && readBatchMatchesFileFields(st.Fields(), expected.Fields())
	case iceberg.ListType:
		list, ok := actual.(arrow.ListLikeType)

		return ok && readBatchMatchesFileType(list.Elem(), expected.Element())
	case iceberg.MapType:
		m, ok := actual.(*arrow.MapType)

		return ok && readBatchMatchesFileType(m.KeyType(), expected.KeyType()) &&
			readBatchMatchesFileType(m.ItemType(), expected.ValueType())
	default:
		// Only positions and nested field names matter here. Primitive type
		// validation and casting belong to the later requested projection.
		return true
	}
}

// normalizePhysicalReadBatch removes unrecognized physical columns before
// filters, equality deletes or positional projections index batch columns.
// Pruned Parquet batches that already match the resolved file schema pass
// through without copying or rebuilding arrays.
func normalizePhysicalReadBatch(
	ctx context.Context, fileSchema *iceberg.Schema, props iceberg.Properties, useLargeTypes bool,
) recProcessFn {
	var lastSchema *arrow.Schema
	var needsProjection bool

	return func(batch arrow.RecordBatch) (arrow.RecordBatch, error) {
		if batch.Schema() != lastSchema {
			lastSchema = batch.Schema()
			// With no resolved file fields, the original batch acts only as a
			// row-count carrier; no physical field can be accessed by ID.
			needsProjection = fileSchema.NumFields() > 0 &&
				!readBatchMatchesFileFields(lastSchema.Fields(), fileSchema.Fields())
		}
		if !needsProjection {
			return batch, nil
		}
		defer batch.Release()

		return projectToRequestedSchema(ctx, fileSchema, fileSchema, batch, SchemaOptions{
			IncludeFieldIDs: true,
			UseLargeTypes:   useLargeTypes,
			TableProperties: props,
		}, nil, nil)
	}
}

func (as *arrowScan) prepareToRead(
	ctx context.Context,
	file iceberg.DataFile,
	invariants *arrowScanInvariants,
	deleteSets []*equalityDeleteSet,
) (iceSchema *iceberg.Schema, colIndices []int, rdr tblutils.FileReader, err error) {
	src, err := tblutils.GetFile(ctx, as.fs, file, false)
	if err != nil {
		return nil, nil, nil, err
	}

	readCtx := ctx
	if as.limitedReadConfig != nil {
		readCtx = tblutils.WithParquetReadConfig(ctx, *as.limitedReadConfig)
	}
	rdr, err = src.GetReader(readCtx)
	if err != nil {
		return nil, nil, nil, err
	}
	keepReader := false
	defer func(reader tblutils.FileReader) {
		if !keepReader {
			_ = reader.Close()
		}
	}(rdr)

	if as.completeFieldIDs {
		fileSchema, err := rdr.Schema()
		if err != nil {
			return nil, nil, nil, err
		}
		if tblutils.HasPartialFieldIDs(fileSchema) {
			return nil, nil, nil, fmt.Errorf("%w: cannot rewrite %s: only some of its fields have a field ID, and the others would be written as null",
				iceberg.ErrInvalidSchema, file.FilePath())
		}
	}

	// Each reader needs this, including those that reuse a cached plan.
	// Readers without dictionary support fall back to the projection's encode.
	if dr, ok := rdr.(tblutils.DictionaryReader); ok && len(as.dictionaryFieldIDs) > 0 {
		if err = dr.ReadDictionaries(as.dictionaryFieldIDs, invariants.nameMapping); err != nil {
			return nil, nil, nil, err
		}
	}

	readPrunedSchemaForIDs := func(projectedIDs map[int]struct{}) (*iceberg.Schema, []int, error) {
		fileSchema, colIndices, err := rdr.PrunedSchema(projectedIDs, invariants.nameMapping)
		if err != nil {
			return nil, nil, err
		}

		// A projection containing only missing fields has no physical leaves.
		// Read narrow carrier columns to retain row counts and nested validity;
		// final logical projection removes them again.
		if colIndices != nil && len(colIndices) == 0 {
			return carrierProjection(rdr, invariants, as.projectedSchema)
		}

		iceSchema, err := dataFileSchemaToIceberg(fileSchema, invariants.arrowToIcebergOptions())
		if err != nil {
			return nil, nil, err
		}
		if colIndices == nil {
			return iceSchema, nil, nil
		}

		return addMissingStructs(rdr, invariants, projectedIDs, iceSchema, colIndices)
	}

	readPrunedSchema := func() (*iceberg.Schema, []int, error) {
		iceSchema, colIndices, err := readPrunedSchemaForIDs(invariants.projectedIDs)
		if err != nil {
			return nil, nil, err
		}
		if len(deleteSets) == 0 {
			return iceSchema, colIndices, nil
		}

		expandedIDs, err := as.projectEqualityDeleteFields(rdr, iceSchema, invariants, deleteSets)
		if err != nil {
			return nil, nil, err
		}
		if maps.Equal(invariants.projectedIDs, expandedIDs) {
			return iceSchema, colIndices, nil
		}

		return readPrunedSchemaForIDs(expandedIDs)
	}
	if !as.cacheFileReadPlan {
		iceSchema, colIndices, err = readPrunedSchema()
		if err != nil {
			return nil, nil, nil, err
		}

		keepReader = true

		return iceSchema, colIndices, rdr, nil
	}

	entry := as.fileReadPlanCache.entry(file.FilePath(), equalityDeleteProjectionFieldsKey(deleteSets))
	entry.once.Do(func() {
		var iceSchema *iceberg.Schema
		var colIndices []int
		iceSchema, colIndices, entry.err = readPrunedSchema()
		if entry.err == nil {
			entry.plan = &preparedFileRead{
				schema:     iceSchema,
				colIndices: colIndices,
			}
		}
	})
	if entry.err != nil {
		return nil, nil, nil, entry.err
	}

	keepReader = true

	return entry.plan.schema, entry.plan.colIndices, rdr, nil
}

func (as *arrowScan) projectEqualityDeleteFields(
	rdr tblutils.FileReader,
	fileSchema *iceberg.Schema,
	invariants *arrowScanInvariants,
	deleteSets []*equalityDeleteSet,
) (map[int]struct{}, error) {
	missingFields, err := missingEqualityProjectionFields(
		fileSchema, invariants.tableSchema, as.metadata.Schemas(), deleteSets)
	if err != nil {
		return nil, err
	}

	projectedIDs := maps.Clone(invariants.projectedIDs)
	var physicalSchema *iceberg.Schema

	for _, projectedField := range missingFields {
		projectedIDs[projectedField.ID] = struct{}{}
		if _, isStruct := projectedField.Type.(iceberg.StructType); !isStruct {
			continue
		}

		if physicalSchema == nil {
			physicalSchema, err = fullPhysicalReadSchema(rdr, invariants)
			if err != nil {
				return nil, err
			}
		}

		// Keep the existing physical children of an optional parent
		// struct so its null state remains visible when the equality
		// field itself is new.
		if physicalField, found := physicalSchema.FindFieldByID(projectedField.ID); found {
			collectLeafIDs(physicalField.Type, physicalField.ID, projectedIDs)
		}
	}

	return projectedIDs, nil
}

// carrierProjection picks one small leaf under each requested nested field
// that exists in the file, so its validity survives, or one small leaf for
// the whole file when no requested field exists.
func carrierProjection(rdr tblutils.FileReader, invariants *arrowScanInvariants, projected *iceberg.Schema) (*iceberg.Schema, []int, error) {
	physical, err := fullPhysicalReadSchema(rdr, invariants)
	if err != nil || physical.NumFields() == 0 {
		return physical, nil, err
	}
	projectedFields, err := projected.FlatFields()
	if err != nil {
		return nil, nil, err
	}
	for field := range projectedFields {
		if physicalField, found := physical.FindFieldByID(field.ID); found {
			// A stored struct whose children all lack IDs has no leaf to
			// select, so read the whole file to keep its validity.
			if st, ok := physicalField.Type.(iceberg.StructType); ok && st.NumFields() == 0 {
				return physical, nil, nil
			}
		}
	}

	ids := set[int]{}
	for _, field := range projected.Fields() {
		if physicalField, found := physical.FindFieldByID(field.ID); found {
			addCarrierLeafIDs(field, physicalField, ids)
		}
	}
	if len(ids) == 0 {
		return positionDeleteFallbackProjection(rdr, invariants)
	}

	pruned, indices, err := rdr.PrunedSchema(ids, invariants.nameMapping)
	if err != nil {
		return nil, nil, err
	}
	schema, err := dataFileSchemaToIceberg(pruned, invariants.arrowToIcebergOptions())

	return schema, indices, err
}

// addMissingStructs widens a pruned projection that lost every leaf of a
// requested struct the file does store. One leaf of the struct is enough to
// tell a present struct with missing children from a null one.
func addMissingStructs(
	rdr tblutils.FileReader, invariants *arrowScanInvariants, projectedIDs set[int], pruned *iceberg.Schema, indices []int,
) (*iceberg.Schema, []int, error) {
	var full *iceberg.Schema
	var ids set[int]
	for _, id := range invariants.projectedStructIDs {
		if _, ok := pruned.FindFieldByID(id); ok {
			continue
		}
		if full == nil {
			var err error
			if full, err = fullPhysicalReadSchema(rdr, invariants); err != nil {
				return nil, nil, err
			}
		}
		field, ok := full.FindFieldByID(id)
		if !ok {
			continue
		}
		physical, ok := field.Type.(iceberg.StructType)
		if !ok {
			continue
		}
		if physical.NumFields() == 0 {
			// No child has an ID to select, so read the whole file.
			return full, nil, nil
		}
		if ids == nil {
			ids = maps.Clone(projectedIDs)
		}
		fallbackLeafIDs(physical.Fields(), ids)
	}
	if ids == nil {
		return pruned, indices, nil
	}

	fileSchema, indices, err := rdr.PrunedSchema(ids, invariants.nameMapping)
	if err != nil {
		return nil, nil, err
	}
	schema, err := dataFileSchemaToIceberg(fileSchema, invariants.arrowToIcebergOptions())

	return schema, indices, err
}

func addCarrierLeafIDs(requested, physical iceberg.NestedField, ids set[int]) {
	switch typ := physical.Type.(type) {
	case iceberg.StructType:
		if req, ok := requested.Type.(iceberg.StructType); ok {
			matched := false
			physicalChildren := typ.Fields()
			for _, child := range req.Fields() {
				for _, physicalChild := range physicalChildren {
					if child.ID == physicalChild.ID {
						addCarrierLeafIDs(child, physicalChild, ids)
						matched = true
					}
				}
			}
			if matched {
				return
			}
		}
		if typ.NumFields() > 0 {
			fallbackLeafIDs(typ.Fields(), ids)
		}
	case iceberg.ListType:
		if req, ok := requested.Type.(iceberg.ListType); ok {
			addCarrierLeafIDs(req.ElementField(), typ.ElementField(), ids)

			return
		}
		collectLeafIDs(typ, physical.ID, ids)
	case iceberg.MapType:
		if req, ok := requested.Type.(iceberg.MapType); ok {
			addCarrierLeafIDs(req.ValueField(), typ.ValueField(), ids)

			return
		}
		collectLeafIDs(typ, physical.ID, ids)
	default:
		ids[physical.ID] = struct{}{}
	}
}

// positionDeleteFallbackProjection preserves physical row counts when none of
// the predicate's fields exist in a Parquet file. Prefer retained table fields
// so schema evolution cannot cause a dropped payload column to be read again.
func positionDeleteFallbackProjection(rdr tblutils.FileReader, invariants *arrowScanInvariants) (*iceberg.Schema, []int, error) {
	retainedIDs := set[int]{}
	for _, field := range invariants.tableSchema.Fields() {
		collectLeafIDs(field.Type, field.ID, retainedIDs)
	}
	physical, indices, err := rdr.PrunedSchema(retainedIDs, invariants.nameMapping)
	if err != nil {
		return nil, nil, err
	}
	if len(indices) == 0 {
		physical, err = rdr.Schema()
		if err != nil {
			return nil, nil, err
		}
	}
	opts := invariants.arrowToIcebergOptions()
	physicalSchema, err := dataFileSchemaToIceberg(physical, opts)
	if err != nil {
		return nil, nil, err
	}
	if physicalSchema.NumFields() == 0 {
		return nil, nil, fmt.Errorf("%w: cannot read row positions from a parquet file without physical fields", iceberg.ErrInvalidSchema)
	}
	fallbackIDs := set[int]{}
	fallbackLeafIDs(physicalSchema.Fields(), fallbackIDs)
	physical, indices, err = rdr.PrunedSchema(fallbackIDs, invariants.nameMapping)
	if err != nil {
		return nil, nil, err
	}
	schema, err := dataFileSchemaToIceberg(physical, opts)

	return schema, indices, err
}

func fallbackLeafIDs(fields []iceberg.NestedField, ids set[int]) {
	field, found := positionDeleteFallbackNumericField(fields)
	if !found {
		field = fields[0]
	}
	collectLeafIDs(field.Type, field.ID, ids)
}

// Prefer a small primitive field, including one inside a struct. A single
// leaf preserves row counts without reading its unselected siblings.
func positionDeleteFallbackNumericField(fields []iceberg.NestedField) (iceberg.NestedField, bool) {
	for _, field := range fields {
		switch typ := field.Type.(type) {
		case iceberg.BooleanType, iceberg.Int32Type, iceberg.Int64Type, iceberg.Float32Type, iceberg.Float64Type:
			return field, true
		case iceberg.StructType:
			if nested, found := positionDeleteFallbackNumericField(typ.Fields()); found {
				return nested, true
			}
		}
	}

	return iceberg.NestedField{}, false
}

func (as *arrowScan) getRecordFilter(ctx context.Context, fileSchema *iceberg.Schema, rowFilter iceberg.BooleanExpression) (recProcessFn, bool, error) {
	plan, err := as.compileRecordPlan(fileSchema, rowFilter)
	if err != nil {
		return nil, false, err
	}

	return as.getRecordFilterFromPlan(ctx, plan)
}

func (as *arrowScan) compileRecordPlan(fileSchema *iceberg.Schema, rowFilter iceberg.BooleanExpression) (*compiledFileFilterPlan, error) {
	if rowFilter == nil || rowFilter.Equals(iceberg.AlwaysTrue{}) {
		return nil, nil
	}

	return compileFileFilterPlan(fileSchema, rowFilter, as.caseSensitive, true, false)
}

// recordProcessorWithExtracts returns the plan's record filter, wrapped with the
// per-batch variant extract residual when the plan carries extract terms.
func (as *arrowScan) recordProcessorWithExtracts(ctx context.Context, plan *compiledFileFilterPlan) recProcessFn {
	base := plan.recordProcessor(ctx)
	if base == nil {
		// No record filter (nil plan or filter folded to AlwaysTrue): keep every row, no residual.
		return nil
	}
	if len(plan.extracts) == 0 {
		return base
	}

	return as.extractResidualFilter(ctx, plan.extracts, base)
}

func (as *arrowScan) getRecordFilterFromPlan(ctx context.Context, plan *compiledFileFilterPlan) (recProcessFn, bool, error) {
	if plan == nil {
		return nil, false, nil
	}

	return as.recordProcessorWithExtracts(ctx, plan), plan.dropFile, nil
}

type filterBindingState struct {
	hasBound   bool
	hasUnbound bool
}

type filterBindingVisitor struct{}

func (filterBindingVisitor) VisitTrue() filterBindingState  { return filterBindingState{} }
func (filterBindingVisitor) VisitFalse() filterBindingState { return filterBindingState{} }
func (filterBindingVisitor) VisitNot(child filterBindingState) filterBindingState {
	return child
}

func (filterBindingVisitor) VisitAnd(left, right filterBindingState) filterBindingState {
	return filterBindingState{
		hasBound:   left.hasBound || right.hasBound,
		hasUnbound: left.hasUnbound || right.hasUnbound,
	}
}

func (filterBindingVisitor) VisitOr(left, right filterBindingState) filterBindingState {
	return filterBindingVisitor{}.VisitAnd(left, right)
}

func (filterBindingVisitor) VisitUnbound(iceberg.UnboundPredicate) filterBindingState {
	return filterBindingState{hasUnbound: true}
}

func (filterBindingVisitor) VisitBound(iceberg.BoundPredicate) filterBindingState {
	return filterBindingState{hasBound: true}
}

// boundFilterSchemaVisitor remembers the bound references it has validated,
// so residuals that share leaves are checked once per schema.
type boundFilterSchemaVisitor struct {
	schema    *iceberg.Schema
	validated map[iceberg.BoundReference]struct{}
}

func (boundFilterSchemaVisitor) VisitTrue() error  { return nil }
func (boundFilterSchemaVisitor) VisitFalse() error { return nil }
func (boundFilterSchemaVisitor) VisitNot(child error) error {
	return child
}

func firstFilterValidationError(left, right error) error {
	if left != nil {
		return left
	}

	return right
}

func (boundFilterSchemaVisitor) VisitAnd(left, right error) error {
	return firstFilterValidationError(left, right)
}

func (boundFilterSchemaVisitor) VisitOr(left, right error) error {
	return firstFilterValidationError(left, right)
}

func (boundFilterSchemaVisitor) VisitUnbound(iceberg.UnboundPredicate) error {
	return fmt.Errorf("%w: expected a fully bound scan task residual", iceberg.ErrInvalidArgument)
}

func (v *boundFilterSchemaVisitor) VisitBound(pred iceberg.BoundPredicate) error {
	boundRef := pred.Ref()
	if _, ok := v.validated[boundRef]; ok {
		return nil
	}
	boundField := boundRef.Field()
	effectiveField, ok := v.schema.FindFieldByID(boundField.ID)
	if !ok {
		return fmt.Errorf("%w: bound residual references field ID %d, which is not present in the scan schema",
			iceberg.ErrInvalidArgument, boundField.ID)
	}
	if !effectiveField.Type.Equals(boundField.Type) {
		return fmt.Errorf("%w: bound residual field ID %d has type %s, but the scan schema has type %s",
			iceberg.ErrInvalidArgument, boundField.ID, boundField.Type, effectiveField.Type)
	}

	columnName, ok := v.schema.FindColumnName(boundField.ID)
	if !ok {
		return fmt.Errorf("%w: scan schema has no name for field ID %d",
			iceberg.ErrInvalidArgument, boundField.ID)
	}
	rebound, err := iceberg.Reference(columnName).Bind(v.schema, true)
	if err != nil {
		return fmt.Errorf("%w: cannot validate field ID %d against the scan schema: %v",
			iceberg.ErrInvalidArgument, boundField.ID, err)
	}
	if !slices.Equal(boundRef.PosPath(), rebound.Ref().PosPath()) {
		return fmt.Errorf("%w: bound residual field ID %d has accessor path %v, but the scan schema uses %v",
			iceberg.ErrInvalidArgument, boundField.ID, boundRef.PosPath(), rebound.Ref().PosPath())
	}

	if v.validated == nil {
		v.validated = make(map[iceberg.BoundReference]struct{})
	}
	v.validated[boundRef] = struct{}{}

	return nil
}

func (v *boundFilterSchemaVisitor) validate(filter iceberg.BooleanExpression) error {
	if v.schema == nil {
		return fmt.Errorf("%w: cannot validate a bound scan task residual against a nil schema",
			iceberg.ErrInvalidArgument)
	}

	validationErr, visitErr := iceberg.VisitExpr(filter, v)
	if visitErr != nil {
		return visitErr
	}

	return validationErr
}

// bindTaskFilter returns changed=true only when binding an unbound residual
// produces a new expression. When changed is false, the returned expression is
// the exact input value, after validating any already-bound predicates.
func bindTaskFilter(schema *iceberg.Schema, filter iceberg.BooleanExpression, caseSensitive bool) (iceberg.BooleanExpression, bool, error) {
	return bindTaskFilterWith(&boundFilterSchemaVisitor{schema: schema}, filter, caseSensitive)
}

// bindTaskFilterWith is bindTaskFilter with a validator that callers can reuse
// across residuals bound against the same schema.
func bindTaskFilterWith(v *boundFilterSchemaVisitor, filter iceberg.BooleanExpression, caseSensitive bool) (iceberg.BooleanExpression, bool, error) {
	if filter == nil {
		return nil, false, nil
	}

	state, err := iceberg.VisitExpr(filter, filterBindingVisitor{})
	if err != nil {
		return nil, false, err
	}
	if state.hasBound && state.hasUnbound {
		return nil, false, fmt.Errorf("%w: scan task residual mixes bound and unbound predicates", iceberg.ErrInvalidArgument)
	}
	if !state.hasUnbound {
		if state.hasBound {
			if err := v.validate(filter); err != nil {
				return nil, false, err
			}
		}

		return filter, false, nil
	}

	bound, err := iceberg.BindExpr(v.schema, filter, caseSensitive)
	if err != nil {
		return nil, false, err
	}

	return bound, true, nil
}

func (as *arrowScan) rowFilterForTask(task FileScanTask) (iceberg.BooleanExpression, error) {
	if task.Residual == nil {
		return as.boundRowFilter, nil
	}
	if as.taskResidualsBound {
		return task.Residual, nil
	}

	filterSchema := as.scanSchema
	if as.filterSchema != nil {
		filterSchema = as.filterSchema
	}

	bound, _, err := bindTaskFilter(filterSchema, task.Residual, as.caseSensitive)

	return bound, err
}

// fieldIndexByID returns the index of the field carrying fieldID in its Arrow
// metadata, or -1. Resolving by reserved id (not name) matches how
// SchemaWithRowLineageColumns and projection identify lineage columns.
func fieldIndexByID(schema *arrow.Schema, fieldID int) int {
	for i, f := range schema.Fields() {
		if v, ok := f.Metadata.GetValue(ArrowParquetFieldIDKey); ok {
			if id, err := strconv.Atoi(v); err == nil && id == fieldID {
				return i
			}
		}
	}

	return -1
}

// rowPositionSource holds the spans of rows read for a single file read.
// processRecords populates spans (via the row-group tester) before any record is
// read, then every position-keyed pipeline step takes its own cursor over the
// shared, immutable spans. One source, many cursors: each step advances
// independently but resolves the same original file positions.
//
// With no spans recorded (non-Parquet files, or a read with no pruning pass) the
// cursors fall back to a contiguous counter from zero.
type rowPositionSource struct {
	spans []tblutils.RowGroupSpan
}

func (s *rowPositionSource) cursor() *rowPositionCursor {
	return &rowPositionCursor{src: s}
}

// pruned reports whether any row was skipped, i.e. whether emitted rows
// are non-contiguous. Read only after spans are populated.
func (s *rowPositionSource) pruned() bool {
	return len(s.spans) > 0
}

// rowPositionCursor maps each emitted row back to its original position in the
// data file. Spans are visited in file order, so positions jump across the
// gaps left by skipped rows, keeping _row_id = first_row_id +
// original position correct even while row-group pruning is active.
type rowPositionCursor struct {
	src      *rowPositionSource
	spanIdx  int
	consumed int64
}

// next returns the original file position of the next row. It is meant to be
// called once per physical row read, in order. spanIdx is bounded to the last
// span, so reading past the total row count degrades to positions beyond the
// final span rather than panicking here. Callers that index a buffer sized to
// the file's row count (e.g. filterByDeletionVector's keep-mask) must still
// guard against the returned position exceeding that count.
func (c *rowPositionCursor) next() int64 {
	spans := c.src.spans
	if len(spans) == 0 {
		pos := c.consumed
		c.consumed++

		return pos
	}

	for c.spanIdx < len(spans)-1 && c.consumed >= spans[c.spanIdx].NumRows {
		c.spanIdx++
		c.consumed = 0
	}

	span := spans[c.spanIdx]
	pos := span.FirstRowPos + c.consumed
	c.consumed++

	return pos
}

// nextRun consumes up to limit rows that are contiguous in the file and returns
// the position of the first and how many were consumed. It follows next: the
// last span is unbounded and a span boundary is crossed on the next read.
func (c *rowPositionCursor) nextRun(limit int64) (pos, n int64) {
	spans := c.src.spans
	if len(spans) == 0 {
		pos = c.consumed
		c.consumed += limit

		return pos, limit
	}

	for c.spanIdx < len(spans)-1 && c.consumed >= spans[c.spanIdx].NumRows {
		c.spanIdx++
		c.consumed = 0
	}

	span := spans[c.spanIdx]
	n = limit
	if c.spanIdx < len(spans)-1 {
		n = min(n, span.NumRows-c.consumed)
	}
	pos = span.FirstRowPos + c.consumed
	c.consumed += n

	return pos, n
}

// keepMask consumes n rows and returns their bit-packed keep-mask, querying
// deletes once per contiguous run. Positions at or past limit are kept. A nil
// result means no row is deleted.
func (c *rowPositionCursor) keepMask(deletes *dv.RoaringPositionBitmap, n, limit int64) []byte {
	var out []byte
	for off := int64(0); off < n; {
		start, run := c.nextRun(n - off)
		if end := min(start+run, limit); start < end {
			if m := deletes.KeepMaskForRange(uint64(start), uint64(end)); m != nil {
				if out == nil {
					out = make([]byte, bitutil.BytesForBits(n))
					bitutil.SetBitsTo(out, 0, n, true)
				}
				bitutil.CopyBitmap(m, 0, int(end-start), out, int(off))
			}
		}
		off += run
	}

	return out
}

// advance consumes rows without materializing their positions. This is used
// when a row-id column is already complete and only cursor alignment matters.
// Keep the cursor at an exact span boundary until the next read, matching next.
func (c *rowPositionCursor) advance(rows int64) {
	if rows <= 0 {
		return
	}

	spans := c.src.spans
	if len(spans) == 0 {
		c.consumed += rows

		return
	}

	for c.spanIdx < len(spans)-1 {
		remaining := spans[c.spanIdx].NumRows - c.consumed
		if remaining <= 0 {
			c.spanIdx++
			c.consumed = 0

			continue
		}
		if rows <= remaining {
			c.consumed += rows

			return
		}

		rows -= remaining
		c.spanIdx++
		c.consumed = 0
	}
	c.consumed += rows
}

// synthesizeRowLineageColumns fills the requested row-lineage columns from task
// constants: per the v3 spec a null value inherits first_row_id + position /
// data_sequence_number, a non-null value is kept. A column absent from the batch
// is appended. The caller sets synthesizeRowID/synthesizeSeq only when the
// matching task constant is present.
//
// MUST run before any row-dropping step: _row_id is first_row_id + the row's
// ORIGINAL position, drawn from cursor (advanced once per row in the full batch),
// so it is only correct before rows are dropped. ToRequestedSchema then resolves
// the columns by reserved field id.
func synthesizeRowLineageColumns(
	ctx context.Context,
	cursor *rowPositionCursor,
	task FileScanTask,
	batch arrow.RecordBatch,
	synthesizeRowID, synthesizeSeq bool,
) (arrow.RecordBatch, error) {
	alloc := compute.GetAllocator(ctx)
	schema := batch.Schema()
	nrows := batch.NumRows()

	// Copy the schema and column lists only when a value must be synthesized.
	// Completely materialized lineage columns can reuse the entire input batch.
	var fields []arrow.Field
	var newCols []arrow.Array
	var built []arrow.Array
	defer func() {
		for _, a := range built {
			a.Release()
		}
	}()

	// The row-position cursor must consume every physical row, including
	// rows whose explicit value wins. A complete row-id column can advance
	// the cursor in bulk; other cases call perRow for each row.
	synth := func(name string, fieldID int, perRow func(k int64), value func(k int64) int64) error {
		idx := fieldIndexByID(schema, fieldID)
		var existing *array.Int64
		if idx >= 0 {
			var ok bool
			if existing, ok = batch.Column(idx).(*array.Int64); !ok {
				return fmt.Errorf("row-lineage column %s is %s, want int64", name, batch.Column(idx).DataType())
			}
		}
		if existing != nil && existing.NullN() == 0 {
			// The input already contains every value. In the row-id case,
			// advance past the batch without reconstructing each position.
			if perRow != nil {
				cursor.advance(nrows)
			}

			return nil
		}

		if newCols == nil {
			fields = append([]arrow.Field(nil), schema.Fields()...)
			newCols = append([]arrow.Array(nil), batch.Columns()...)
		}
		bldr := array.NewInt64Builder(alloc)
		defer bldr.Release()
		bldr.Reserve(int(nrows))
		for k := range nrows {
			if perRow != nil {
				perRow(k)
			}
			if existing != nil && !existing.IsNull(int(k)) {
				bldr.Append(existing.Value(int(k)))
			} else {
				bldr.Append(value(k))
			}
		}
		arr := bldr.NewArray()
		built = append(built, arr)

		if idx >= 0 {
			newCols[idx] = arr

			return nil
		}
		fields = append(fields, arrow.Field{
			Name:     name,
			Type:     arrow.PrimitiveTypes.Int64,
			Nullable: true,
			Metadata: arrow.NewMetadata([]string{ArrowParquetFieldIDKey}, []string{strconv.Itoa(fieldID)}),
		})
		newCols = append(newCols, arr)

		return nil
	}

	if synthesizeRowID {
		first := *task.FirstRowID
		var pos int64
		if err := synth(iceberg.RowIDColumnName, iceberg.RowIDFieldID,
			func(int64) { pos = cursor.next() },
			func(int64) int64 { return first + pos },
		); err != nil {
			return nil, err
		}
	}
	if synthesizeSeq {
		seq := *task.DataSequenceNumber
		if err := synth(iceberg.LastUpdatedSequenceNumberColumnName, iceberg.LastUpdatedSequenceNumberFieldID, nil,
			func(int64) int64 {
				return seq
			}); err != nil {
			return nil, err
		}
	}

	if newCols == nil {
		batch.Retain()

		return batch, nil
	}

	meta := schema.Metadata()

	return array.NewRecordBatch(arrow.NewSchema(fields, &meta), newCols, nrows), nil
}

// nullRowLineageColumns replaces stored row-lineage columns with nulls for a
// data file whose first_row_id is null. The v3 reader requirements say a reader
// must produce null for _row_id and _last_updated_sequence_number in that case,
// and the "read non-null values without modification" rule applies only when
// first_row_id is set. A column absent from the batch is left to the projector,
// which fills it with nulls.
func nullRowLineageColumns(ctx context.Context, batch arrow.RecordBatch, rowID, seq bool) (arrow.RecordBatch, error) {
	schema := batch.Schema()
	var newCols []arrow.Array
	var built []arrow.Array
	defer func() {
		for _, a := range built {
			a.Release()
		}
	}()

	for _, col := range []struct {
		want    bool
		fieldID int
	}{
		{rowID, iceberg.RowIDFieldID},
		{seq, iceberg.LastUpdatedSequenceNumberFieldID},
	} {
		if !col.want {
			continue
		}
		idx := fieldIndexByID(schema, col.fieldID)
		if idx < 0 || batch.Column(idx).NullN() == batch.Column(idx).Len() {
			continue
		}
		if newCols == nil {
			newCols = append([]arrow.Array(nil), batch.Columns()...)
		}
		arr := array.MakeArrayOfNull(compute.GetAllocator(ctx), schema.Field(idx).Type, int(batch.NumRows()))
		built = append(built, arr)
		newCols[idx] = arr
	}

	if newCols == nil {
		batch.Retain()

		return batch, nil
	}

	return array.NewRecordBatch(schema, newCols, batch.NumRows()), nil
}

func synthesizeRowPositionColumns(
	ctx context.Context,
	filePath string,
	cursor *rowPositionCursor,
	batch arrow.RecordBatch,
	wantFilePath, wantRowPos bool,
) (arrow.RecordBatch, error) {
	alloc := compute.GetAllocator(ctx)
	schema := batch.Schema()
	nrows := batch.NumRows()

	fields := append([]arrow.Field(nil), schema.Fields()...)
	newCols := append([]arrow.Array(nil), batch.Columns()...)
	var built []arrow.Array
	defer func() {
		for _, a := range built {
			a.Release()
		}
	}()

	if wantFilePath {
		bldr := array.NewStringBuilder(alloc)
		defer bldr.Release()
		bldr.Reserve(int(nrows))
		for range nrows {
			bldr.Append(filePath)
		}
		arr := bldr.NewArray()
		built = append(built, arr)
		fields = append(fields, arrow.Field{
			Name:     iceberg.FilePathColumnName,
			Type:     arrow.BinaryTypes.String,
			Nullable: false,
			Metadata: arrow.NewMetadata([]string{ArrowParquetFieldIDKey}, []string{strconv.Itoa(iceberg.FilePathFieldID)}),
		})
		newCols = append(newCols, arr)
	}
	if wantRowPos {
		bldr := array.NewInt64Builder(alloc)
		defer bldr.Release()
		bldr.Reserve(int(nrows))
		for range nrows {
			bldr.Append(cursor.next())
		}
		arr := bldr.NewArray()
		built = append(built, arr)
		fields = append(fields, arrow.Field{
			Name:     iceberg.RowPositionColumnName,
			Type:     arrow.PrimitiveTypes.Int64,
			Nullable: false,
			Metadata: arrow.NewMetadata([]string{ArrowParquetFieldIDKey}, []string{strconv.Itoa(iceberg.RowPositionFieldID)}),
		})
		newCols = append(newCols, arr)
	}

	meta := schema.Metadata()

	return array.NewRecordBatch(arrow.NewSchema(fields, &meta), newCols, nrows), nil
}

func (as *arrowScan) processRecords(
	ctx context.Context,
	task tblutils.Enumerated[FileScanTask],
	fileSchema *iceberg.Schema,
	rowFilter iceberg.BooleanExpression,
	rdr tblutils.FileReader,
	columns []int,
	pipeline []recProcessFn,
	posSource *rowPositionSource,
	sink *recordSink,
) error {
	filters, err := as.foldTaskFilters(task.Value.File, fileSchema, rowFilter)
	if err != nil {
		return err
	}

	return as.processRecordsWithPlans(ctx, task, fileSchema, filters.rowFilter, filters.pruningFilter, rdr, columns, pipeline, posSource, nil, nil, sink, nil, nil)
}

// adjustParquetTaskRange keeps a planned range within the physical file when
// manifest and footer sizes differ. It only clamps ranges that run past the
// physical end; caller-owned task boundaries must never be extended.
func adjustParquetTaskRange(task FileScanTask, physicalFileSize int64) (start, length int64) {
	start, length = task.Start, task.Length
	if task.File == nil || physicalFileSize <= 0 || start < 0 || start > physicalFileSize {
		return start, length
	}

	maxLength := physicalFileSize - start
	if length > maxLength {
		length = maxLength
	}

	return start, length
}

func (as *arrowScan) processRecordsWithPlans(
	ctx context.Context,
	task tblutils.Enumerated[FileScanTask],
	fileSchema *iceberg.Schema,
	rowFilter iceberg.BooleanExpression,
	rowGroupExpr iceberg.BooleanExpression,
	rdr tblutils.FileReader,
	columns []int,
	pipeline []recProcessFn,
	posSource *rowPositionSource,
	fullyDeleted func(firstRowPos, numRows int64) bool,
	rowGroupFilter func() *tblutils.RowGroupRowFilter,
	sink *recordSink,
	plans *compiledFileFilterPlans,
	matched *matchedBatches,
) (err error) {
	var (
		testRowGroups any
		recRdr        array.RecordReader
	)
	// Both filters arrive folded with the file's identity partition values; see foldTaskFilters.
	pruningFilter := rowFilter
	if rowGroupExpr != nil {
		pruningFilter = rowGroupExpr
	}
	if pruningFilter == nil {
		pruningFilter = iceberg.AlwaysTrue{}
	}

	// Avro's OCF reader currently reads the whole file. A remote planner may
	// produce partial file ranges; reading each as a full OCF would duplicate rows.
	if task.Value.File.FileFormat() == iceberg.AvroFile &&
		(task.Value.Start != 0 ||
			(task.Value.Length != 0 && task.Value.Length != task.Value.File.FileSizeBytes())) {
		return fmt.Errorf("%w: partial Avro scan task ranges are not supported", iceberg.ErrNotImplemented)
	}

	// Row-group stats/dictionary/bloom pruning skips whole groups, so emitted batches no
	// longer cover contiguous file positions. Steps that key on the original
	// position (row-lineage _row_id, positional/DV deletes, generated position
	// deletes) recover it from posSource, which the tester seeds with each
	// surviving group's file position before any record is read, so pruning
	// stays enabled.
	switch {
	case task.Value.File.FileFormat() == iceberg.ParquetFile:
		var pruning *compiledFileFilterPlan
		if plans != nil {
			pruning = plans.pruning
		}
		if pruning == nil {
			pruning, err = compilePruningPlan(fileSchema, as.logicalFilterSchema(as.projectedSchema), pruningFilter, as.caseSensitive)
			if err != nil {
				return err
			}
		}
		tester := pruning.rowGroupTester()
		// A complete task already reads every row group. Leave its byte range
		// unset so malformed or legacy row-group offsets cannot change the
		// historical full-file behavior. A zero-value task is also treated as
		// complete for callers that omit the range. Split and remote partial
		// tasks carry their range through to the reader.
		if task.Value.Start != 0 ||
			(task.Value.Length != 0 && task.Value.Length != task.Value.File.FileSizeBytes()) {
			tester.RangeSet = true
			tester.Start, tester.Length = adjustParquetTaskRange(task.Value, rdr.SourceFileSize())
			tester.PlanningSplitOffsets = iceinternal.BorrowedDataFileSplitOffsets(task.Value.File)
		}
		if posSource != nil {
			tester.Survivors = &posSource.spans
			tester.FullyDeleted = fullyDeleted
		}
		tester.RowFilter = rowGroupFilter
		if matched != nil {
			tester.AllMatch = newParquetRowGroupStrictEvaluator(matched.plan.strictFilter)
			tester.AllMatchFieldIDs = matched.plan.strictFieldIDs
			tester.Matched = &matched.spans
		}
		testRowGroups = tester
	}

	if err := sink.reserve(ctx, task.Index); err != nil {
		return err
	}
	recRdr, err = rdr.GetRecords(ctx, columns, testRowGroups)
	if err != nil {
		return err
	}
	defer recRdr.Release()

	var (
		idx  int
		prev arrow.RecordBatch
	)

	for rec := range decodedBatches(ctx, recRdr, sink.readAhead) {
		if ctx.Err() != nil {
			rec.Release()

			break
		}
		if prev != nil {
			sink.send(enumeratedRecord{Record: tblutils.Enumerated[arrow.RecordBatch]{
				Value: prev, Index: idx, Last: false,
			}, Task: task})
			idx++
		}

		prev = rec
		if matched != nil {
			matched.advance(prev.NumRows())
		}
		for _, f := range pipeline {
			prev, err = f(prev)
			if err != nil {
				return err
			}
		}
	}

	if ctx.Err() != nil {
		// The scan stopped, for example at its row limit. Do not decode the
		// rest of the file; prev may not be its last batch.
		if prev != nil {
			prev.Release()
		}

		return context.Cause(ctx)
	}

	if prev != nil {
		sink.send(enumeratedRecord{Record: tblutils.Enumerated[arrow.RecordBatch]{
			Value: prev, Index: idx, Last: true,
		}, Task: task})
	} else {
		// The reader produced no batches (e.g. every row group was pruned by
		// stats). The sequenced channel in createIterator still needs this
		// task's Last record to release the following tasks' records, so emit
		// an empty batch just like the dropFile path does; without it every
		// record queued behind this task is silently discarded on close.
		var emptySchema *arrow.Schema
		emptySchema, err = as.emptyBatchSchema()
		if err != nil {
			return err
		}
		sink.send(enumeratedRecord{Record: tblutils.Enumerated[arrow.RecordBatch]{
			Value: array.NewRecordBatch(emptySchema, nil, 0), Index: idx, Last: true,
		}, Task: task})
	}

	if recRdr.Err() != nil && recRdr.Err() != io.EOF {
		err = recRdr.Err()
	}

	return err
}

// decodedBatches yields each batch of rdr retained; the caller releases it.
// With readAhead, a goroutine decodes the next batch while the caller
// processes the current one, and stops decoding once the caller stops or ctx
// is done. rdr.Err is safe to read once the loop ends.
func decodedBatches(ctx context.Context, rdr array.RecordReader, readAhead bool) iter.Seq[arrow.RecordBatch] {
	if !readAhead {
		return func(yield func(arrow.RecordBatch) bool) {
			for rdr.Next() {
				rec := rdr.RecordBatch()
				rec.Retain()
				if !yield(rec) {
					return
				}
			}
		}
	}

	return func(yield func(arrow.RecordBatch) bool) {
		ctx, stop := context.WithCancel(ctx)
		ch := make(chan arrow.RecordBatch)
		go func() {
			defer close(ch)
			for ctx.Err() == nil && rdr.Next() {
				rec := rdr.RecordBatch()
				rec.Retain()
				ch <- rec
			}
		}()
		defer func() {
			stop()
			for rec := range ch {
				rec.Release()
			}
		}()

		for rec := range ch {
			if !yield(rec) {
				return
			}
		}
	}
}

func pruningFilterHasMissingInitialDefault(
	filter iceberg.BooleanExpression,
	logicalSchema, fileSchema *iceberg.Schema,
) (bool, error) {
	if logicalSchema == nil || fileSchema == nil {
		return false, nil
	}

	fieldIDs, err := iceberg.ExtractFieldIDs(filter)
	if err != nil {
		return false, err
	}

	for _, fieldID := range fieldIDs {
		if _, found := fileSchema.FindFieldByID(fieldID); found {
			continue
		}

		field, found := logicalSchema.FindFieldByID(fieldID)
		if found && field.InitialDefault != nil {
			return true, nil
		}
	}

	return false, nil
}

// identityPartitionConstants returns the data file's identity partition
// values keyed by source field ID. A writer may leave an identity partition
// column out of its data files, as Delta and Hive-style layouts do; the spec's
// column projection rule 1 reads such a field from the partition value.
func identityPartitionConstants(meta Metadata, file iceberg.DataFile) map[int]any {
	if meta == nil || file == nil {
		return nil
	}
	spec := meta.PartitionSpecByID(int(file.SpecID()))
	if spec == nil {
		return nil
	}
	var partition map[int]any
	var constants map[int]any
	for _, field := range spec.Fields() {
		switch field.Transform.(type) {
		case iceberg.IdentityTransform, *iceberg.IdentityTransform:
		default:
			continue
		}
		if len(field.SourceIDs) != 1 {
			continue
		}
		if partition == nil {
			partition = dataFilePartition(file)
			if len(partition) == 0 {
				return nil
			}
		}
		value, ok := partition[field.FieldID]
		if !ok {
			continue
		}
		if b, isBytes := value.([]byte); isBytes {
			value = slices.Clone(b)
		}
		// Partition() returns decimals as DecimalLiteral; the projection's
		// default path takes the Decimal it wraps.
		if d, ok := value.(iceberg.DecimalLiteral); ok {
			value = iceberg.Decimal(d)
		}
		if constants == nil {
			constants = make(map[int]any)
		}
		constants[field.SourceIDs[0]] = value
	}

	return constants
}

// identityPartitionValue converts a partition value to typ, the type its source
// field has in the schema being read. A manifest keeps the partition type the
// file was written with, so a field promoted since, such as float to double,
// still carries the narrower value.
func identityPartitionValue(value any, typ iceberg.Type) (any, error) {
	var lit iceberg.Literal
	switch v := value.(type) {
	case iceberg.Literal:
		lit = v
	case bool:
		lit = iceberg.NewLiteral(v)
	case int32:
		lit = iceberg.NewLiteral(v)
	case int64:
		lit = iceberg.NewLiteral(v)
	case float32:
		lit = iceberg.NewLiteral(v)
	case float64:
		lit = iceberg.NewLiteral(v)
	case iceberg.Date:
		lit = iceberg.NewLiteral(v)
	case iceberg.Time:
		lit = iceberg.NewLiteral(v)
	case iceberg.Timestamp:
		lit = iceberg.NewLiteral(v)
	case iceberg.TimestampNano:
		lit = iceberg.NewLiteral(v)
	case string:
		lit = iceberg.NewLiteral(v)
	case []byte:
		lit = iceberg.NewLiteral(v)
	case iceberg.UUID:
		lit = iceberg.NewLiteral(v)
	case iceberg.Decimal:
		lit = iceberg.NewLiteral(v)
	default:
		return nil, fmt.Errorf("%w: partition value %v (%T) for type %s", iceberg.ErrInvalidArgument, value, value, typ)
	}

	converted, err := lit.To(typ)
	if err != nil {
		return nil, fmt.Errorf("partition value %v for type %s: %w", value, typ, err)
	}

	return converted.Any(), nil
}

// taskFilters holds what a file task derives from the file's identity partition
// values, computed once per task by foldTaskFilters: the values themselves,
// keyed by source field ID, and the row and row-group filters folded with them.
type taskFilters struct {
	partitionConstants map[int]any
	rowFilter          iceberg.BooleanExpression
	// pruningFilter is the folded row-group filter, nil when the scan has none.
	pruningFilter iceberg.BooleanExpression
	// folded reports whether either filter changed, so it holds for this file
	// only and the task cannot use the plans cached by file schema.
	folded bool
}

func (as *arrowScan) foldTaskFilters(file iceberg.DataFile, fileSchema *iceberg.Schema, rowFilter iceberg.BooleanExpression) (taskFilters, error) {
	constants := identityPartitionConstants(as.metadata, file)
	rowFilter, foldedRow, err := foldIdentityPartitionConstants(rowFilter, fileSchema, constants)
	if err != nil {
		return taskFilters{}, err
	}
	pruningFilter, foldedPruning, err := foldIdentityPartitionConstants(as.rowGroupFilter, fileSchema, constants)
	if err != nil {
		return taskFilters{}, err
	}

	return taskFilters{
		partitionConstants: constants,
		rowFilter:          rowFilter,
		pruningFilter:      pruningFilter,
		folded:             foldedRow || foldedPruning,
	}, nil
}

// cachedFilterPlansForTask returns the filter plans cached by file schema, or
// nil when the task's filters hold for this file only and must be compiled for it.
func (as *arrowScan) cachedFilterPlansForTask(file iceberg.DataFile, fileSchema *iceberg.Schema, fileOnly bool) (*compiledFileFilterPlans, error) {
	if fileOnly {
		return nil, nil
	}

	return as.cachedFileFilterPlans(fileSchema, file.FileFormat() == iceberg.ParquetFile)
}

// foldIdentityPartitionConstants rewrites a bound filter for one data file.
// A predicate on a field the file does not store, but whose value an identity
// partition gives, is replaced by its result for that value. Left alone, the
// translation to the file schema would read the field as null in every row. It
// reports whether it replaced anything; a filter it changed holds for this file
// only and must not be cached by file schema.
func foldIdentityPartitionConstants(filter iceberg.BooleanExpression, fileSchema *iceberg.Schema, constants map[int]any) (iceberg.BooleanExpression, bool, error) {
	if filter == nil || fileSchema == nil || len(constants) == 0 {
		return filter, false, nil
	}

	folder := &partitionConstantFolder{fileSchema: fileSchema, constants: constants}
	folded, err := iceberg.VisitExpr(filter, folder)
	if err != nil {
		return nil, false, err
	}
	if !folder.changed {
		return filter, false, nil
	}

	return folded, true, nil
}

type partitionConstantFolder struct {
	fileSchema *iceberg.Schema
	constants  map[int]any
	changed    bool
}

func (*partitionConstantFolder) VisitTrue() iceberg.BooleanExpression { return iceberg.AlwaysTrue{} }

func (*partitionConstantFolder) VisitFalse() iceberg.BooleanExpression { return iceberg.AlwaysFalse{} }

func (*partitionConstantFolder) VisitNot(child iceberg.BooleanExpression) iceberg.BooleanExpression {
	return iceberg.NewNot(child)
}

func (*partitionConstantFolder) VisitAnd(left, right iceberg.BooleanExpression) iceberg.BooleanExpression {
	return iceberg.NewAnd(left, right)
}

func (*partitionConstantFolder) VisitOr(left, right iceberg.BooleanExpression) iceberg.BooleanExpression {
	return iceberg.NewOr(left, right)
}

func (*partitionConstantFolder) VisitUnbound(pred iceberg.UnboundPredicate) iceberg.BooleanExpression {
	panic(fmt.Errorf("%w: expected bound predicate, got: %s", iceberg.ErrInvalidArgument, pred.Term()))
}

func (f *partitionConstantFolder) VisitBound(pred iceberg.BoundPredicate) iceberg.BooleanExpression {
	if _, ok := pred.Term().(iceberg.BoundReference); !ok {
		return pred
	}
	field := pred.Ref().Field()
	value, ok := f.constants[field.ID]
	if !ok {
		return pred
	}
	if _, stored := f.fileSchema.FindFieldByID(field.ID); stored {
		return pred
	}

	ref := iceberg.Reference(field.Name)
	var unbound iceberg.UnboundPredicate
	switch p := pred.(type) {
	case iceberg.BoundUnaryPredicate:
		unbound = p.AsUnbound(ref)
	case iceberg.BoundLiteralPredicate:
		unbound = p.AsUnbound(ref, p.Literal())
	case iceberg.BoundSetPredicate:
		unbound = p.AsUnbound(ref, p.Literals().Members())
	default:
		return pred
	}

	// The partition value stands in for the column, so neither default applies.
	field.InitialDefault, field.WriteDefault = nil, nil
	constantSchema := iceberg.NewSchema(0, field)
	withContext := func(err error) error {
		return fmt.Errorf("identity partition value for column %q (id %d): %w", field.Name, field.ID, err)
	}

	if value == nil {
		if pred.Ref().Field().InitialDefault == nil {
			// The translation already reads a missing field as null.
			return pred
		}
		// Rebind to the field without its initial-default, so the translation
		// reads it as null and not as the default.
		field.Required = false
		rebound, err := unbound.Bind(iceberg.NewSchema(0, field), true)
		if err != nil {
			panic(withContext(err))
		}
		f.changed = true

		return rebound
	}

	value, err := identityPartitionValue(value, field.Type)
	if err != nil {
		panic(withContext(err))
	}
	eval, err := iceberg.ExpressionEvaluator(constantSchema, unbound, true)
	if err != nil {
		panic(withContext(err))
	}
	matches, err := eval(partitionConstantRow{value})
	if err != nil {
		panic(withContext(err))
	}
	f.changed = true
	if matches {
		return iceberg.AlwaysTrue{}
	}

	return iceberg.AlwaysFalse{}
}

// partitionConstantRow is the one-field row a folded predicate is evaluated on.
type partitionConstantRow [1]any

func (r partitionConstantRow) Size() int       { return len(r) }
func (r partitionConstantRow) Get(pos int) any { return r[pos] }
func (partitionConstantRow) Set(int, any)      {}

// canReuseProjection detects batches whose columns already have the requested
// types, names and field IDs, so only the field metadata has to change. With
// allowNested it also accepts struct, list and map columns whose Arrow layout
// already matches the output. Schema evolution, promotions, defaults and
// changed column ordering need the full projection.
func canReuseProjection(requested, fileSchema *iceberg.Schema, input, output *arrow.Schema, allowNested bool) bool {
	if requested == nil || fileSchema == nil || input == nil || output == nil {
		return false
	}

	fields := requested.Fields()
	if len(fields) != input.NumFields() || len(fields) != output.NumFields() {
		return false
	}

	// Cheap Arrow checks first, so input that does not qualify is rejected
	// before the Iceberg schema walk.
	for i, field := range fields {
		source, target := input.Field(i), output.Field(i)
		if source.Name != field.Name || target.Name != field.Name ||
			!arrow.TypeEqual(source.Type, target.Type) || len(input.FieldIndices(field.Name)) != 1 {
			return false
		}
		if _, primitive := field.Type.(iceberg.PrimitiveType); !primitive &&
			(!allowNested || !reusableNested(source.Type, target.Type)) {
			return false
		}
		if id, ok := source.Metadata.GetValue(ArrowParquetFieldIDKey); ok {
			parsed, err := strconv.Atoi(id)
			if err != nil || parsed != field.ID {
				return false
			}
		}
	}

	for _, field := range fields {
		fileField, ok := fileSchema.FindFieldByID(field.ID)
		if !ok || fileField.Name != field.Name || !sameFileType(fileSchema, field.Type, fileField.Type) {
			return false
		}
	}

	return true
}

// sameFileType reports whether the file type matches the requested type with
// no promotion, and every nested requested field exists in the file schema
// under the same ID and name. Docs, defaults and nullability may differ: the
// projection takes those from the requested schema.
func sameFileType(fileSchema *iceberg.Schema, requested, file iceberg.Type) bool {
	nested, ok := requested.(iceberg.NestedType)
	if !ok {
		return file.Equals(requested)
	}
	if requested.Type() != file.Type() {
		return false
	}
	for _, field := range nested.Fields() {
		fileField, ok := fileSchema.FindFieldByID(field.ID)
		if !ok || fileField.Name != field.Name || !sameFileType(fileSchema, field.Type, fileField.Type) {
			return false
		}
	}

	return true
}

// reusableNested reports whether src, already TypeEqual to dst, is built only
// of structs, lists, maps and plain leaves, and any field IDs it carries match
// dst.
func reusableNested(src, dst arrow.DataType) bool {
	switch src.ID() {
	case arrow.STRUCT, arrow.LIST, arrow.LARGE_LIST, arrow.MAP:
	case arrow.EXTENSION, arrow.DICTIONARY:
		return false
	default:
		_, nested := src.(arrow.NestedType)

		return !nested
	}

	srcFields, dstFields := src.(arrow.NestedType).Fields(), dst.(arrow.NestedType).Fields()
	for i, f := range srcFields {
		if id, ok := f.Metadata.GetValue(ArrowParquetFieldIDKey); ok {
			want, _ := dstFields[i].Metadata.GetValue(ArrowParquetFieldIDKey)
			if id != want {
				return false
			}
		}
		if !reusableNested(f.Type, dstFields[i].Type) {
			return false
		}
	}

	return true
}

func (as *arrowScan) recordsFromTask(ctx context.Context, task tblutils.Enumerated[FileScanTask], sink *recordSink, positionalDeleteBitmap *dv.RoaringPositionBitmap, dvBitmap *dv.RoaringPositionBitmap, eqDeleteSets []*equalityDeleteSet, invariants *arrowScanInvariants) (err error) {
	defer func() {
		if err != nil {
			sink.fail(ctx, task, err)
		}
	}()

	var (
		rowFilter   iceberg.BooleanExpression
		rdr         tblutils.FileReader
		iceSchema   *iceberg.Schema
		colIndices  []int
		filterFunc  recProcessFn
		dropFile    bool
		filterPlans *compiledFileFilterPlans
	)

	rowFilter, err = as.rowFilterForTask(task.Value)
	if err != nil {
		return err
	}

	addedPos, addedBitmap, addedEq, err := as.loadAddedDeletes(ctx, task.Value)
	if err != nil {
		return err
	}
	projectionEqSets := make([]*equalityDeleteSet, 0, len(eqDeleteSets)+len(addedEq))
	projectionEqSets = append(projectionEqSets, eqDeleteSets...)
	projectionEqSets = append(projectionEqSets, addedEq...)

	iceSchema, colIndices, rdr, err = as.prepareToRead(ctx, task.Value.File, invariants, projectionEqSets)
	if err != nil {
		return err
	}
	defer iceinternal.CheckedClose(rdr, &err)
	filters, err := as.foldTaskFilters(task.Value.File, iceSchema, rowFilter)
	if err != nil {
		return err
	}
	rowFilter = filters.rowFilter
	needsLogicalDefaultFilter, err := filterHasMissingNestedInitialDefault(rowFilter, iceSchema)
	if err != nil {
		return err
	}
	if needsLogicalDefaultFilter {
		iceSchema, err = fullPhysicalReadSchema(rdr, invariants)
		if err != nil {
			return err
		}
		colIndices = nil
	}
	// A task with its own residual filter cannot share the plans cached by file schema either.
	filterPlans, err = as.cachedFilterPlansForTask(
		task.Value.File, iceSchema, filters.folded || needsLogicalDefaultFilter || task.Value.Residual != nil)
	if err != nil {
		return err
	}

	pipeline := make([]recProcessFn, 0, 5)
	pipeline = append(pipeline, normalizePhysicalReadBatch(ctx, iceSchema, invariants.tableProperties, as.useLargeTypes))

	// Synthesize lineage before any row-dropping step so deletes/filters can't
	// renumber survivors' _row_id; readSchema carries the field ids for
	// ToRequestedSchema. Gated so non-lineage scans keep the allocation-free path.
	readSchema := iceSchema
	rowLineageEnabled := rowLineageEnabledOption(as.options)
	_, wantRowID := invariants.metadataColumns[iceberg.RowIDFieldID]
	_, wantSeqNum := invariants.metadataColumns[iceberg.LastUpdatedSequenceNumberFieldID]
	_, wantFilePath := invariants.metadataColumns[iceberg.FilePathFieldID]
	_, wantRowPos := invariants.metadataColumns[iceberg.RowPositionFieldID]
	// A data file with a null first_row_id (any file of a snapshot written before
	// the table was upgraded to v3) reads null for both lineage columns, so the
	// sequence number is only inherited when a first_row_id is too.
	synthesizeRowID := rowLineageEnabled && wantRowID && task.Value.FirstRowID != nil
	synthesizeSeq := rowLineageEnabled && wantSeqNum && task.Value.FirstRowID != nil &&
		task.Value.DataSequenceNumber != nil

	// Every position-keyed step (_row_id synthesis, _pos synthesis, positional/DV deletes) needs
	// each row's original file position; under row-group pruning the emitted rows
	// are non-contiguous. processRecords seeds one shared source with the
	// surviving groups and each step takes its own cursor over it.
	hasDV := dvBitmap != nil && !dvBitmap.IsEmpty()
	// Per the v3 spec a DV supersedes positional delete files for a data file, so
	// when both are attached (only possible on a hand-built task; PlanFiles never
	// produces it) the DV wins and positional deletes are ignored. This mirrors
	// the planner (scanner.go) and Java's DeleteFileIndex, and keeps at most one
	// row-dropping position step in the pipeline so cursors never run over a
	// sequence an earlier step already shortened.
	applyPosDeletes := positionalDeleteBitmap != nil && !positionalDeleteBitmap.IsEmpty() && !hasDV
	addedHasDV := addedBitmap != nil && !addedBitmap.IsEmpty()
	// An added deletion vector supersedes added position deletes, matching the
	// rule used for the deletes already on the task.
	addedHasPos := addedPos != nil && !addedPos.IsEmpty() && !addedHasDV
	var positionSink func([]int64)
	if as.added != nil && task.Value.File != nil {
		positionSink = as.added.positionSinks[task.Value.File.FilePath()]
	}
	stampPos := addedHasPos || addedHasDV || positionSink != nil
	var (
		posSource    *rowPositionSource
		fullyDeleted func(firstRowPos, numRows int64) bool
	)
	if synthesizeRowID || applyPosDeletes || hasDV || stampPos || wantRowPos {
		posSource = &rowPositionSource{}
	}

	if synthesizeRowID || synthesizeSeq {
		// Mirror the columns synthesize will append so ToRequestedSchema never
		// resolves a lineage field missing from the batch.
		readSchema = iceberg.SchemaWithRowLineageColumns(iceSchema, synthesizeRowID, synthesizeSeq)
		taskVal := task.Value
		// Only _row_id depends on position, so a cursor is taken only then.
		var cursor *rowPositionCursor
		if synthesizeRowID {
			cursor = posSource.cursor()
		}
		pipeline = append(pipeline, func(r arrow.RecordBatch) (arrow.RecordBatch, error) {
			defer r.Release()

			return synthesizeRowLineageColumns(ctx, cursor, taskVal, r, synthesizeRowID, synthesizeSeq)
		})
	}

	// A file with a null first_row_id reads null lineage even if it stores values.
	if rowLineageEnabled && task.Value.FirstRowID == nil && (wantRowID || wantSeqNum) {
		pipeline = append(pipeline, func(r arrow.RecordBatch) (arrow.RecordBatch, error) {
			defer r.Release()

			return nullRowLineageColumns(ctx, r, wantRowID, wantSeqNum)
		})
	}

	if len(projectionEqSets) > 0 {
		equalitySchema, schemaErr := equalityDeleteReadSchema(
			readSchema, invariants.tableSchema, as.metadata.Schemas(), projectionEqSets)
		if schemaErr != nil {
			return schemaErr
		}
		if equalitySchema != readSchema {
			inputSchema := readSchema
			outputSchema := equalitySchema
			equalityConstants, convErr := convertPartitionConstants(outputSchema, filters.partitionConstants)
			if convErr != nil {
				return convErr
			}
			pipeline = append(pipeline, func(r arrow.RecordBatch) (arrow.RecordBatch, error) {
				defer r.Release()

				// An equality delete keyed on a field the file leaves to its
				// identity partition must compare the partition value, not null.
				return projectToRequestedSchema(ctx, outputSchema, inputSchema, r, SchemaOptions{
					DowncastTimestamp: true,
					IncludeFieldIDs:   true,
					UseLargeTypes:     as.useLargeTypes,
					TableProperties:   invariants.tableProperties,
				}, nil, equalityConstants)
			})
			readSchema = equalitySchema
		}
	}

	if wantFilePath || wantRowPos {
		readSchema = iceberg.SchemaWithRowPositionColumns(readSchema, wantFilePath, wantRowPos)
		filePath := task.Value.File.FilePath()
		var cursor *rowPositionCursor
		if wantRowPos {
			cursor = posSource.cursor()
		}
		pipeline = append(pipeline, func(r arrow.RecordBatch) (arrow.RecordBatch, error) {
			defer r.Release()

			return synthesizeRowPositionColumns(ctx, filePath, cursor, r, wantFilePath, wantRowPos)
		})
	}

	if stampPos {
		pipeline = append(pipeline, stampChangelogFilePos(ctx, posSource.cursor()))
	}

	if applyPosDeletes {
		pipeline = append(pipeline,
			processPositionalDeleteBitmap(ctx, positionalDeleteBitmap, posSource.cursor()))
		fullyDeleted = func(first, n int64) bool {
			return positionalDeleteBitmap.ContainsAllInRange(uint64(first), uint64(first+n))
		}
	}

	if hasDV {
		rowCount := task.Value.File.Count()
		pipeline = append(pipeline, filterByDeletionVector(ctx, dvBitmap, rowCount, posSource.cursor()))
		// The DV filter keeps rows past a stale row count, so only groups
		// inside it can be skipped.
		fullyDeleted = func(first, n int64) bool {
			return first+n <= rowCount && dvBitmap.ContainsAllInRange(uint64(first), uint64(first+n))
		}
	}

	if len(eqDeleteSets) > 0 {
		eqFn, eqErr := processEqualityDeletesColumnarForFile(ctx, eqDeleteSets, readSchema, task.Value.File.FilePath())
		if eqErr != nil {
			return eqErr
		}

		pipeline = append(pipeline, eqFn)
	}

	if as.added != nil {
		pipeline = append(pipeline, keepAddedDeleteRows(ctx, addedPos, addedHasPos, addedBitmap, task.Value.File.Count(), addedEq, readSchema, task.Value.File.FilePath(), stampPos, positionSink))
		if stampPos {
			pipeline = append(pipeline, dropChangelogFilePos)
		}
	}

	var recordPlan *compiledFileFilterPlan
	var logicalDefaultSchema *iceberg.Schema
	var logicalDefaultConstants map[int]any
	if needsLogicalDefaultFilter {
		logicalDefaultSchema = as.logicalFilterSchema(nil)
		if logicalDefaultSchema == nil {
			return fmt.Errorf("%w: missing logical schema for nested initial-default filter", iceberg.ErrInvalidSchema)
		}
		// Keep synthesized or stored lineage columns through this intermediate
		// projection, even when they are not part of the table schema.
		_, hasRowID := readSchema.FindFieldByID(iceberg.RowIDFieldID)
		_, hasSeq := readSchema.FindFieldByID(iceberg.LastUpdatedSequenceNumberFieldID)
		if hasRowID || hasSeq {
			logicalDefaultSchema = iceberg.SchemaWithRowLineageColumns(logicalDefaultSchema, hasRowID, hasSeq)
		}
		if wantFilePath || wantRowPos {
			logicalDefaultSchema = iceberg.SchemaWithRowPositionColumns(logicalDefaultSchema, wantFilePath, wantRowPos)
		}
		logicalDefaultConstants, err = convertPartitionConstants(logicalDefaultSchema, filters.partitionConstants)
		if err != nil {
			return err
		}
		recordPlan, err = as.compileRecordPlan(logicalDefaultSchema, rowFilter)
		if err != nil {
			return err
		}
	} else if filterPlans != nil && (readSchema == iceSchema || filterPlans.record == nil || len(filterPlans.record.extracts) == 0) {
		recordPlan = filterPlans.record
	} else {
		recordPlan, err = as.compileRecordPlan(readSchema, rowFilter)
		if err != nil {
			return err
		}
	}
	filterFunc, dropFile, err = as.getRecordFilterFromPlan(ctx, recordPlan)
	if err != nil {
		return err
	}

	if dropFile {
		var emptySchema *arrow.Schema
		emptySchema, err = as.emptyBatchSchema()
		if err != nil {
			return err
		}
		if err = sink.reserve(ctx, task.Index); err != nil {
			return err
		}
		sink.send(enumeratedRecord{Task: task, Record: tblutils.Enumerated[arrow.RecordBatch]{
			Value: array.NewRecordBatch(emptySchema, nil, 0), Index: 0, Last: true,
		}})

		return err
	}

	if needsLogicalDefaultFilter {
		// Project the historical file into the logical schema before evaluating
		// the predicate. A nested default applies beneath a present parent, but
		// must remain null beneath a null parent. Translating the missing child
		// into a file-wide constant loses that distinction.
		inputSchema, outputSchema := readSchema, logicalDefaultSchema
		pipeline = append(pipeline, func(r arrow.RecordBatch) (arrow.RecordBatch, error) {
			defer r.Release()

			return projectToRequestedSchema(ctx, outputSchema, inputSchema, r, SchemaOptions{
				DowncastTimestamp: true,
				IncludeFieldIDs:   true,
				UseLargeTypes:     as.useLargeTypes,
				TableProperties:   invariants.tableProperties,
			}, nil, logicalDefaultConstants)
		})
		readSchema = outputSchema
	}
	var matched *matchedBatches
	if filterFunc != nil {
		// Earlier steps only drop rows when the read schema is the file's, so
		// the filter then sees the values the row-group statistics describe.
		if readSchema == iceSchema && recordPlan.strictFilter != nil &&
			task.Value.File.FileFormat() == iceberg.ParquetFile {
			matched = &matchedBatches{plan: recordPlan}
			filterFunc = matched.filter(filterFunc)
		}
		pipeline = append(pipeline, filterFunc)
	}

	projectedConstants, err := convertPartitionConstants(as.projectedSchema, filters.partitionConstants)
	if err != nil {
		return err
	}

	// The filter is checked on raw file columns, so only when no step before it
	// changes column values. With a row limit the scan may stop after a few
	// batches, so checking every group first would cost more than it saves.
	var rowGroupFilter func() *tblutils.RowGroupRowFilter
	if filterFunc != nil && filterPlans != nil && readSchema == iceSchema && as.added == nil && as.rowLimit < 0 &&
		task.Value.File.FileFormat() == iceberg.ParquetFile {
		rowGroupFilter = func() *tblutils.RowGroupRowFilter { return as.rowGroupRowFilter(ctx, rdr, invariants) }
	}

	projector := newRecordProjector(as.projectedSchema, readSchema, SchemaOptions{
		// A nanosecond file column under a microsecond table column, such
		// as Spark's INT96 timestamps, is floored to the microsecond on
		// every format version, as Java's Parquet readers do. A column the
		// table declares as timestamp_ns is read as is. The row filter
		// compares the same floored values (flooredTimestampPredicate).
		DowncastTimestamp:  true,
		UseLargeTypes:      as.useLargeTypes,
		TableProperties:    invariants.tableProperties,
		dictionaryFieldIDs: as.dictionaryFieldIDs,
	}, invariants.outputArrowSchema)
	projector.partitionConstants = projectedConstants
	pipeline = append(pipeline, func(r arrow.RecordBatch) (arrow.RecordBatch, error) {
		defer r.Release()

		return projector.project(ctx, r)
	})

	err = as.processRecordsWithPlans(ctx, task, iceSchema, rowFilter, filters.pruningFilter, rdr, colIndices, pipeline, posSource, fullyDeleted, rowGroupFilter, sink, filterPlans, matched)

	return err
}

// rowGroupRowFilter returns the scan's row filter compiled against only the
// columns it reads from rdr, or nil if it cannot be.
func (as *arrowScan) rowGroupRowFilter(ctx context.Context, rdr tblutils.FileReader, invariants *arrowScanInvariants) *tblutils.RowGroupRowFilter {
	ids := set[int]{}
	if err := addFilterFieldIDs(ids, as.boundRowFilter); err != nil {
		return nil
	}
	arrowSchema, cols, err := rdr.PrunedSchema(ids, invariants.nameMapping)
	if err != nil || len(cols) == 0 {
		return nil
	}
	filterSchema, err := dataFileSchemaToIceberg(arrowSchema, invariants.arrowToIcebergOptions())
	if err != nil {
		return nil
	}
	plans, err := as.cachedFileFilterPlans(filterSchema, false)
	if err != nil {
		return nil
	}
	plan := plans.record
	if plan == nil || plan.recordFilter == nil || plan.dropFile || len(plan.extracts) > 0 {
		return nil
	}

	return &tblutils.RowGroupRowFilter{Cols: cols, Match: plan.rowMatcher(ctx)}
}

func (as *arrowScan) producePosDeletesFromTask(ctx context.Context, task tblutils.Enumerated[FileScanTask], positionalDeletes positionDeletes, eqDeleteSets []*equalityDeleteSet, sink *recordSink, invariants *arrowScanInvariants) (err error) {
	defer func() {
		if err != nil {
			sink.fail(ctx, task, err)
		}
	}()

	var (
		rdr         tblutils.FileReader
		iceSchema   *iceberg.Schema
		colIndices  []int
		filterFunc  recProcessFn
		dropFile    bool
		filterPlans *compiledFileFilterPlans
	)

	iceSchema, colIndices, rdr, err = as.prepareToRead(ctx, task.Value.File, invariants, eqDeleteSets)
	if err != nil {
		return err
	}
	defer iceinternal.CheckedClose(rdr, &err)
	if task.Value.File.FileFormat() == iceberg.ParquetFile && len(colIndices) == 0 {
		iceSchema, colIndices, err = positionDeleteFallbackProjection(rdr, invariants)
		if err != nil {
			return err
		}
	}

	filters, err := as.foldTaskFilters(task.Value.File, iceSchema, as.boundRowFilter)
	if err != nil {
		return err
	}
	rowFilter := filters.rowFilter
	needsLogicalDefaultFilter, err := filterHasMissingNestedInitialDefault(rowFilter, iceSchema)
	if err != nil {
		return err
	}
	if needsLogicalDefaultFilter {
		iceSchema, err = fullPhysicalReadSchema(rdr, invariants)
		if err != nil {
			return err
		}
		colIndices = nil
	}
	filterPlans, err = as.cachedFilterPlansForTask(
		task.Value.File, iceSchema, filters.folded || needsLogicalDefaultFilter)
	if err != nil {
		return err
	}

	// The file path goes on last, so only the rows to delete get a copy of it, not every row read.
	pathField, posField := iceberg.PositionalDeleteSchema.Field(0), iceberg.PositionalDeleteSchema.Field(1)
	enrichedIcebergSchema := iceberg.NewSchema(iceSchema.ID+1, append(iceSchema.Fields(), posField)...)

	// Each row's original file position is stamped into the generated delete
	// records and matched against any pre-existing positional deletes. Under the
	// delete filter, pruned row groups hold no matching rows, so skipping them
	// drops no generated deletes; cursors over the shared source keep the
	// emitted positions correct across the gaps.
	posSource := &rowPositionSource{}
	pipeline := make([]recProcessFn, 0, 3)
	pipeline = append(pipeline, normalizePhysicalReadBatch(ctx, iceSchema, invariants.tableProperties, as.useLargeTypes))
	pipeline = append(pipeline, appendPositionColumn(ctx, posSource.cursor()))
	if len(positionalDeletes) > 0 {
		deletes, err := collectPosDeleteBitmap(positionalDeletes)
		if err != nil {
			return err
		}

		pipeline = append(pipeline, processPositionalDeleteBitmap(ctx, deletes, posSource.cursor()))
	}
	if as.existingDeleteBitmaps != nil {
		if existingDV := as.existingDeleteBitmaps[task.Value.File.FilePath()]; existingDV != nil && !existingDV.IsEmpty() {
			if len(positionalDeletes) > 0 {
				return fmt.Errorf("cannot apply both positional delete files and deletion vector bitmap for %s", task.Value.File.FilePath())
			}
			pipeline = append(pipeline, filterByDeletionVector(ctx, existingDV, task.Value.File.Count(), posSource.cursor()))
		}
	}

	if needsLogicalDefaultFilter {
		logicalSchema := as.logicalFilterSchema(nil)
		if logicalSchema == nil {
			return fmt.Errorf("%w: missing logical schema for nested initial-default delete filter", iceberg.ErrInvalidSchema)
		}
		// Keep pos while applying defaults to the actual columns: it is still
		// needed to write the delete records.
		logicalFields := append(logicalSchema.Fields(), posField)
		logicalWithPos := iceberg.NewSchemaWithIdentifiers(logicalSchema.ID, logicalSchema.IdentifierFieldIDs(), logicalFields...)
		logicalConstants, projectionErr := convertPartitionConstants(logicalWithPos, filters.partitionConstants)
		if projectionErr != nil {
			return projectionErr
		}
		physicalWithPos := enrichedIcebergSchema
		pipeline = append(pipeline, func(r arrow.RecordBatch) (arrow.RecordBatch, error) {
			defer r.Release()

			return projectToRequestedSchema(ctx, logicalWithPos, physicalWithPos, r, SchemaOptions{
				DowncastTimestamp: true,
				IncludeFieldIDs:   true,
				UseLargeTypes:     as.useLargeTypes,
				TableProperties:   invariants.tableProperties,
			}, nil, logicalConstants)
		})
		enrichedIcebergSchema = logicalWithPos
		filterFunc, dropFile, err = as.getRecordFilter(ctx, logicalSchema, rowFilter)
	} else if filterPlans != nil {
		filterFunc, dropFile, err = as.getRecordFilterFromPlan(ctx, filterPlans.record)
	} else {
		filterFunc, dropFile, err = as.getRecordFilter(ctx, iceSchema, rowFilter)
	}
	if err != nil {
		return err
	}

	// Nothing to delete in a dropped file
	if dropFile {
		var emptySchema *arrow.Schema
		emptySchema, err = SchemaToArrowSchema(iceberg.PositionalDeleteSchema, nil, false, as.useLargeTypes)
		if err != nil {
			return err
		}
		if err = sink.reserve(ctx, task.Index); err != nil {
			return err
		}
		sink.send(enumeratedRecord{Task: task, Record: tblutils.Enumerated[arrow.RecordBatch]{
			Value: array.NewRecordBatch(emptySchema, nil, 0), Index: 0, Last: true,
		}})

		return err
	}

	if filterFunc != nil {
		pipeline = append(pipeline, filterFunc)
	}
	// Equality deletes drop rows, so they run after every step that reads a position cursor, and after the
	// filter, so only matched rows are probed.
	if len(eqDeleteSets) > 0 {
		eqSchema, err := equalityDeleteReadSchema(enrichedIcebergSchema, invariants.tableSchema, as.metadata.Schemas(), eqDeleteSets)
		if err != nil {
			return err
		}
		eqFn, err := processEqualityDeletesColumnarForFile(ctx, eqDeleteSets, eqSchema, task.Value.File.FilePath())
		if err != nil {
			return err
		}
		if eqSchema == enrichedIcebergSchema {
			pipeline = append(pipeline, eqFn)
		} else {
			constants, err := convertPartitionConstants(eqSchema, filters.partitionConstants)
			if err != nil {
				return err
			}
			convert := func(to, from *iceberg.Schema) recProcessFn {
				return func(r arrow.RecordBatch) (arrow.RecordBatch, error) {
					defer r.Release()

					return projectToRequestedSchema(ctx, to, from, r, SchemaOptions{IncludeFieldIDs: true, UseLargeTypes: as.useLargeTypes, TableProperties: invariants.tableProperties}, nil, constants)
				}
			}
			pipeline = append(pipeline, convert(eqSchema, enrichedIcebergSchema), eqFn, convert(enrichedIcebergSchema, eqSchema))
		}
	}
	if as.deleteMatcher != nil {
		constants, err := convertPartitionConstants(as.projectedSchema, filters.partitionConstants)
		if err != nil {
			return err
		}
		pipeline = append(pipeline, matchDeleteRows(ctx, as.deleteMatcher, as.projectedSchema, enrichedIcebergSchema, constants, as.useLargeTypes))
	}
	stampedIcebergSchema := iceberg.NewSchema(iceSchema.ID+1, append(enrichedIcebergSchema.Fields(), pathField)...)
	pipeline = append(pipeline, appendFilePathColumn(cmp.Or(as.filePathAllocator, compute.GetAllocator(ctx)), task.Value.File.FilePath()), func(r arrow.RecordBatch) (arrow.RecordBatch, error) {
		defer r.Release()

		return ToRequestedSchema(ctx, iceberg.PositionalDeleteSchema, stampedIcebergSchema, r, SchemaOptions{IncludeFieldIDs: true, UseLargeTypes: as.useLargeTypes})
	})

	err = as.processRecordsWithPlans(ctx, task, iceSchema, rowFilter, filters.pruningFilter, rdr, colIndices, pipeline, posSource, nil, nil, sink, filterPlans, nil)

	return err
}

// matchDeleteRows keeps the rows matcher selects. The matcher sees them in the table's schema, as tableSchema projects
// it, not in the data file's: names, promoted types and columns the file lacks (as their identity partition value,
// else their default or null) all follow the table.
func matchDeleteRows(ctx context.Context, matcher *deleteRowMatcher, tableSchema, fileSchema *iceberg.Schema, partitionConstants map[int]any, useLargeTypes bool) recProcessFn {
	return func(r arrow.RecordBatch) (arrow.RecordBatch, error) {
		defer r.Release()

		asTable, err := projectToRequestedSchema(ctx, tableSchema, fileSchema, r, SchemaOptions{DowncastTimestamp: true, IncludeFieldIDs: true, UseLargeTypes: useLargeTypes}, nil, partitionConstants)
		if err != nil {
			return nil, err
		}
		defer asTable.Release()

		mask, err := matcher.match(ctx, asTable)
		if err != nil {
			return nil, err
		}
		if mask == nil {
			return nil, errors.New("delete row matcher returned no mask")
		}
		defer mask.Release()
		if mask.Len() != int(r.NumRows()) {
			return nil, fmt.Errorf("delete row matcher returned %d values for %d rows", mask.Len(), r.NumRows())
		}

		return compute.FilterRecordBatch(ctx, r, mask, compute.DefaultFilterOptions())
	}
}

func createIterator(ctx context.Context, numWorkers uint, records <-chan enumeratedRecord, deletesPerFile perFilePosDeletes, cancel context.CancelCauseFunc, rowLimit int64) iter.Seq2[arrow.RecordBatch, error] {
	return createIteratorWithCleanup(ctx, numWorkers, records, deletesPerFile, cancel, rowLimit, nil)
}

func createIteratorWithCleanup(ctx context.Context, numWorkers uint, records <-chan enumeratedRecord, deletesPerFile perFilePosDeletes, cancel context.CancelCauseFunc, rowLimit int64, cleanup func()) iter.Seq2[arrow.RecordBatch, error] {
	isBeforeAny := func(batch enumeratedRecord) bool {
		return batch.Task.Index < 0
	}

	sequenced := tblutils.MakeSequencedChanWithDiscard(uint(numWorkers), records,
		func(left, right *enumeratedRecord) bool {
			switch {
			case isBeforeAny(*left):
				return true
			case isBeforeAny(*right):
				return false
			case left.Err != nil || right.Err != nil:
				return true
			case left.Task.Index == right.Task.Index:
				return left.Record.Index < right.Record.Index
			default:
				return left.Task.Index < right.Task.Index
			}
		}, func(prev, next *enumeratedRecord) bool {
			switch {
			case isBeforeAny(*prev):
				return next.Task.Index == 0 && next.Record.Index == 0
			case next.Err != nil:
				return true
			case prev.Task.Index == next.Task.Index:
				return next.Record.Index == prev.Record.Index+1
			default:
				return next.Task.Index == prev.Task.Index+1 &&
					prev.Record.Last && next.Record.Index == 0
			}
		}, enumeratedRecord{Task: tblutils.Enumerated[FileScanTask]{Index: -1}}, func(rec enumeratedRecord) {
			rec.credits.release()
			if rec.Record.Value != nil {
				rec.Record.Value.Release()
			}
		})

	return iterateRecords(ctx, sequenced, deletesPerFile, cancel, rowLimit, cleanup)
}

// iterateRecords yields batches in the order they arrive on records.
func iterateRecords(ctx context.Context, records <-chan enumeratedRecord, deletesPerFile perFilePosDeletes, cancel context.CancelCauseFunc, rowLimit int64, cleanup func()) iter.Seq2[arrow.RecordBatch, error] {
	totalRowCount := int64(0)

	return func(yield func(arrow.RecordBatch, error) bool) {
		defer func() {
			for rec := range records {
				rec.credits.release()
				if rec.Record.Value != nil {
					rec.Record.Value.Release()
				}
			}

			releasePerFilePosDeletes(deletesPerFile)
			if cleanup != nil {
				cleanup()
			}
		}()

		defer cancel(nil)

		for {
			select {
			case <-ctx.Done():
				if err := context.Cause(ctx); err != nil {
					yield(nil, err)
				}

				return
			case enum, ok := <-records:
				if !ok {
					if err := context.Cause(ctx); err != nil {
						yield(nil, err)
					}

					return
				}

				enum.credits.release()
				if enum.Err != nil {
					yield(nil, enum.Err)

					return
				}

				rec := enum.Record.Value
				if rowLimit > 0 {
					if totalRowCount >= rowLimit {
						rec.Release()

						return
					} else if totalRowCount+rec.NumRows() > rowLimit {
						defer rec.Release()
						rec = rec.NewSlice(0, rowLimit-totalRowCount)
					}
				}

				if rec.NumRows() == 0 {
					// skip empty records
					rec.Release()

					continue
				}

				if !yield(rec, nil) {
					return
				}
				totalRowCount += rec.NumRows()
				if rowLimit > 0 && totalRowCount >= rowLimit {
					return
				}
			}
		}
	}
}

// newScanTaskChannel buffers enough work to keep scan workers busy without
// copying the entire task list into the channel for large scans.
func newScanTaskChannel(taskCount, numWorkers int) chan tblutils.Enumerated[FileScanTask] {
	return make(chan tblutils.Enumerated[FileScanTask], min(taskCount, 2*numWorkers))
}

func (as *arrowScan) recordBatchesFromTasksAndDeletes(ctx context.Context, tasks []FileScanTask, positionDeleteLoader *lazyPositionDeleteLoader, dvLoader *lazyDeletionVectorLoader, equalityDeleteLoader *lazyEqualityDeleteLoader, invariants *arrowScanInvariants) iter.Seq2[arrow.RecordBatch, error] {
	cleanup := func() {
		if positionDeleteLoader != nil {
			positionDeleteLoader.release()
		}
		if as.added != nil && as.added.posLoader != nil {
			as.added.posLoader.release()
		}
	}

	return as.recordBatchesWithCleanup(ctx, tasks, 0, positionDeleteLoader, dvLoader, equalityDeleteLoader, invariants, cleanup, 2*len(tasks) <= as.concurrency)
}

// recordBatchesWithCleanup is recordBatchesFromTasksAndDeletes with the
// cleanup run when iteration ends chosen by the caller. tasks start at
// loaderOffset in the task slice positionDeleteLoader was built from.
// readAhead decodes each file's next batch while the current one is
// processed, on a second goroutine per file.
func (as *arrowScan) recordBatchesWithCleanup(ctx context.Context, tasks []FileScanTask, loaderOffset int, positionDeleteLoader *lazyPositionDeleteLoader, dvLoader *lazyDeletionVectorLoader, equalityDeleteLoader *lazyEqualityDeleteLoader, invariants *arrowScanInvariants, cleanup func(), readAhead bool) iter.Seq2[arrow.RecordBatch, error] {
	return func(yield func(arrow.RecordBatch, error) bool) {
		extSet := substrait.NewExtensionSet()
		scanCtx, cancel := context.WithCancelCause(exprs.WithExtensionIDSet(ctx, extSet))
		numWorkers := min(as.concurrency, len(tasks))
		taskChan := newScanTaskChannel(len(tasks), numWorkers)
		records := make(chan enumeratedRecord, numWorkers)
		var window *taskWindow
		if !as.unordered {
			window = newTaskWindow(numWorkers)
		}
		var eqRelease *equalityDeleteTaskRelease
		if !as.keepEqualityDeleteSets {
			eqRelease = newEqualityDeleteTaskRelease(equalityDeleteLoader, tasks)
		}

		var wg sync.WaitGroup
		wg.Add(numWorkers)
		for range numWorkers {
			go func() {
				defer wg.Done()
				sink := newRecordSink(records, window)
				sink.readAhead = readAhead
				for {
					select {
					case <-scanCtx.Done():
						return
					case task, ok := <-taskChan:
						if !ok {
							return
						}
						if scanCtx.Err() != nil {
							return
						}

						filePath := task.Value.File.FilePath()
						var positionalDeleteBitmap *dv.RoaringPositionBitmap
						if positionDeleteLoader != nil {
							var err error
							positionalDeleteBitmap, err = positionDeleteLoader.load(scanCtx, loaderOffset+task.Index, filePath)
							if err != nil {
								sink.fail(scanCtx, task, err)
								cancel(err)

								return
							}
						}

						dvBitmap, err := dvLoader.load(scanCtx, filePath)
						if err != nil {
							sink.fail(scanCtx, task, err)
							cancel(err)

							return
						}
						eqDeleteSets, err := equalityDeleteLoader.load(scanCtx, task.Value)
						if err != nil {
							sink.fail(scanCtx, task, err)
							cancel(err)

							return
						}

						if err := as.recordsFromTask(scanCtx, task, sink,
							positionalDeleteBitmap,
							dvBitmap,
							eqDeleteSets,
							invariants); err != nil {
							cancel(err)

							return
						}
						eqRelease.finish(task.Index)
					}
				}
			}()
		}

		go func() {
			defer func() {
				close(taskChan)
				wg.Wait()
				eqRelease.finishRest()
				close(records)
			}()

			for i, t := range tasks {
				select {
				case <-scanCtx.Done():
					return
				case taskChan <- tblutils.Enumerated[FileScanTask]{
					Value: t, Index: i, Last: i == len(tasks)-1,
				}:
				}
			}
		}()

		if as.unordered {
			iterateRecords(scanCtx, records, nil, cancel, as.rowLimit, cleanup)(yield)

			return
		}
		createIteratorWithCleanup(scanCtx, uint(numWorkers), records, nil,
			cancel, as.rowLimit, cleanup)(yield)
	}
}

// GetRecords prepares the projected Arrow schema and a single-use record
// iterator. Positional- and equality-delete files are opened and read during
// iteration. Errors from those files are delivered through the iterator only if
// iteration reaches the task that encounters the error; a row limit or early
// termination may finish the scan before the error is observed. Deletion-vector
// errors are returned before the iterator is created.
//
// An ordered scan may open a data file and read its delete files while that
// task waits for its turn, up to 2*concurrency-1 tasks ahead of the consumer.
// Errors from that early work are held until the task is within concurrency
// tasks of the consumer.
func (as *arrowScan) GetRecords(ctx context.Context, tasks []FileScanTask) (*arrow.Schema, iter.Seq2[arrow.RecordBatch, error], error) {
	resultSchema, reads, err := as.prepareTaskReads(ctx, tasks)
	if err != nil {
		return nil, nil, err
	}
	if reads == nil {
		return resultSchema, func(yield func(arrow.RecordBatch, error) bool) {}, nil
	}

	return resultSchema, as.recordBatchesFromTasksAndDeletes(reads.ctx, tasks,
		reads.positionDeletes, reads.deletionVectors, reads.equalityDeletes, reads.invariants), nil
}

// GetRecordsPerTask is GetRecords returning one single-use stream per task,
// in task order. The streams share one set of delete-file loaders, so a
// delete file that applies to several tasks is read once, and they may be
// read concurrently and in any order. release frees the shared position
// deletes and must be called once, after the last stream is done.
func (as *arrowScan) GetRecordsPerTask(ctx context.Context, tasks []FileScanTask) (*arrow.Schema, []iter.Seq2[arrow.RecordBatch, error], func(), error) {
	// Added-delete reads go through GetRecords only. This path does not
	// release the added position-delete loader.
	if as.added != nil {
		return nil, nil, nil, fmt.Errorf("%w: added-delete reads go through GetRecords only", ErrInvalidOperation)
	}
	resultSchema, reads, err := as.prepareTaskReads(ctx, tasks)
	if err != nil {
		return nil, nil, nil, err
	}

	streams := make([]iter.Seq2[arrow.RecordBatch, error], len(tasks))
	if reads == nil {
		for i := range streams {
			streams[i] = func(yield func(arrow.RecordBatch, error) bool) {}
		}

		return resultSchema, streams, func() {}, nil
	}

	for i := range tasks {
		streams[i] = as.recordBatchesWithCleanup(reads.ctx, tasks[i:i+1], i,
			reads.positionDeletes, reads.deletionVectors, reads.equalityDeletes, reads.invariants, nil, false)
	}

	return resultSchema, streams, reads.positionDeletes.release, nil
}

// minLimitedBatchSize bounds the per-batch overhead of a small limit.
const minLimitedBatchSize = 1024

// limitedBatchConfig returns cfg with the Parquet batch size shrunk to
// fit the row limit, or nil when that does not apply. A row filter or deletes
// can drop most rows of a file, and then many small batches cost more than a
// few large ones, so those scans keep the configured size. Only data-file
// reads use the result: delete files are always read in full.
func (as *arrowScan) limitedBatchConfig(cfg tblutils.ParquetReadConfig, tasks []FileScanTask) *tblutils.ParquetReadConfig {
	if as.rowLimit <= 0 || !isAlwaysTrueFilter(as.boundRowFilter) ||
		as.deleteMatcher != nil || as.existingDeleteBitmaps != nil || as.added != nil {
		return nil
	}
	for _, task := range tasks {
		if !isAlwaysTrueFilter(task.Residual) || len(task.DeleteFiles) > 0 ||
			len(task.EqualityDeleteFiles) > 0 || len(task.DeletionVectorFiles) > 0 {
			return nil
		}
	}

	if as.rowLimit >= cfg.BatchSize {
		return nil
	}
	size := max(minLimitedBatchSize, int64(1)<<bits.Len64(uint64(as.rowLimit-1)))
	if size >= cfg.BatchSize {
		return nil
	}
	limited := cfg // so that cfg stays off the heap in the common case above
	limited.BatchSize = size

	return &limited
}

func isAlwaysTrueFilter(filter iceberg.BooleanExpression) bool {
	return filter == nil || filter.Equals(iceberg.AlwaysTrue{})
}

// taskReads is the state shared by every task read of one scan: the
// prepared context and the lazily loaded delete files.
type taskReads struct {
	ctx             context.Context
	invariants      *arrowScanInvariants
	positionDeletes *lazyPositionDeleteLoader
	deletionVectors *lazyDeletionVectorLoader
	equalityDeletes *lazyEqualityDeleteLoader
}

// prepareTaskReads resolves the projected Arrow schema and the state to
// read tasks with. It returns nil reads when the row limit is zero or there are no tasks.
func (as *arrowScan) prepareTaskReads(ctx context.Context, tasks []FileScanTask) (*arrow.Schema, *taskReads, error) {
	var err error
	as.useLargeTypes, err = strconv.ParseBool(as.options.Get(ScanOptionArrowUseLargeTypes, "false"))
	if err != nil {
		as.useLargeTypes = false
	}

	tableProperties := as.metadata.Properties()
	parquetCfg, err := tblutils.ParseParquetReadConfigWithOverrides(tableProperties, as.options)
	if err != nil {
		return nil, nil, err
	}
	if as.arrowBatchSize > 0 {
		parquetCfg.BatchSize = int64(as.arrowBatchSize)
	}
	ctx = tblutils.WithParquetReadConfig(ctx, parquetCfg)

	resultSchema, err := SchemaToArrowSchemaWithOptions(as.projectedSchema, ArrowSchemaOptions{
		UseLargeTypes:      as.useLargeTypes,
		TableProperties:    tableProperties,
		dictionaryFieldIDs: as.dictionaryFieldIDs,
	})
	if err != nil {
		return nil, nil, err
	}

	if as.rowLimit == 0 || len(tasks) == 0 {
		return resultSchema, nil, nil
	}
	as.limitedReadConfig = nil
	if as.arrowBatchSize <= 0 && as.options.Get(ParquetBatchSizeKey, "") == "" {
		as.limitedReadConfig = as.limitedBatchConfig(parquetCfg, tasks)
	}

	if len(tasks) > 1 {
		as.cacheFileReadPlan = true
		ctx = tblutils.WithParquetMetadataCache(ctx)
	} else {
		as.cacheFileReadPlan = false
	}

	invariants, err := as.scanInvariants(tableProperties)
	if err != nil {
		return nil, nil, err
	}
	invariants.outputArrowSchema = resultSchema
	if err := as.addTaskProjectedFieldIDs(invariants, tasks); err != nil {
		return nil, nil, err
	}

	// Index DV ownership up front, but defer Puffin reads until a task using a
	// referenced data file enters the iterator. The loader keeps each shared
	// Puffin group cached after its first read.
	dvLoader, err := newLazyDeletionVectorLoader(as.fs, tasks)
	if err != nil {
		return nil, nil, err
	}
	dvLoader.directRead = true

	equalityDeleteLoader, err := newLazyEqualityDeleteLoader(
		as.fs, invariants.tableSchema, nil, invariants.nameMapping, tasks)
	if err != nil {
		return nil, nil, err
	}
	if equalityDeleteLoader.needsSchemaHistory() {
		equalityDeleteLoader.tableSchemas = as.metadata.Schemas()
	}
	equalityDeleteLoader.addFieldIDs(invariants.projectedIDs)

	positionDeleteLoader := newLazyPositionDeleteLoader(as.fs, tasks)
	if positionDeleteLoader != nil {
		positionDeleteLoader.cache = as.deleteBitmapCache
	}
	if as.added != nil {
		if err := as.prepareAddedDeleteLoaders(invariants); err != nil {
			positionDeleteLoader.release()

			return nil, nil, err
		}
	}

	return resultSchema, &taskReads{
		ctx:             ctx,
		invariants:      invariants,
		positionDeletes: positionDeleteLoader,
		deletionVectors: dvLoader,
		equalityDeletes: equalityDeleteLoader,
	}, nil
}
