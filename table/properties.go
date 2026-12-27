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
	"math"
	"slices"
	"strings"

	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/table/internal"
)

const (
	WriteDataPathKey                        = "write.data.path"
	WriteMetadataPathKey                    = "write.metadata.path"
	WriteMetadataLocationKey                = "write.metadata.location"
	WriteObjectStorePartitionedPathsKey     = "write.object-storage.partitioned-paths"
	WriteObjectStorePartitionedPathsDefault = true
	ObjectStoreEnabledKey                   = "write.object-storage.enabled"
	ObjectStoreEnabledDefault               = false

	// ReadSplitTargetSizeKey controls coalescing of safe row-group ranges during
	// local Parquet scan planning. Remote plans already contain catalog-owned
	// ranges and do not use this property.
	ReadSplitTargetSizeKey     = "read.split.target-size"
	ReadSplitTargetSizeDefault = 128 * 1024 * 1024 // 128 MiB

	// ReadManifestListCacheEnabledKey controls reuse of decoded snapshot
	// manifest lists across scans and commits of a table handle. Commits also
	// keep the manifest list they write so the next commit does not read it
	// back. Disable it to avoid retaining manifest descriptors between
	// operations.
	ReadManifestListCacheEnabledKey     = "read.manifest-list-cache.enabled"
	ReadManifestListCacheEnabledDefault = true

	// IOManifestCacheEnabledKey controls Java-compatible raw manifest-file
	// content caching. These settings come from catalog/FileIO properties;
	// saved per-table configuration overrides matching catalog keys.
	IOManifestCacheEnabledKey     = "io.manifest.cache-enabled"
	IOManifestCacheEnabledDefault = false

	// IOManifestCacheExpirationIntervalMsKey controls how long an unused cached
	// manifest remains eligible for reuse. Expired bytes are removed lazily on
	// cache access or insertion. Zero disables time-based expiration, matching
	// Java Iceberg's ContentCache. Invalid negative values warn and disable
	// the Go cache rather than throwing a Java ValidationException.
	IOManifestCacheExpirationIntervalMsKey     = "io.manifest.cache.expiration-interval-ms"
	IOManifestCacheExpirationIntervalMsDefault = 60 * 1000

	// IOManifestCacheMaxTotalBytesKey bounds total retained manifest content per
	// independently loaded table. Commit-derived handles share the same budget.
	// Non-positive or unparsable values warn and disable the Go cache, whereas
	// Java Iceberg rejects them.
	IOManifestCacheMaxTotalBytesKey     = "io.manifest.cache.max-total-bytes"
	IOManifestCacheMaxTotalBytesDefault = 100 * 1024 * 1024

	// IOManifestCacheMaxContentLengthKey skips caching individual manifests
	// larger than this size. Non-positive or unparsable values warn and disable
	// the Go cache, whereas Java Iceberg rejects them.
	IOManifestCacheMaxContentLengthKey     = "io.manifest.cache.max-content-length"
	IOManifestCacheMaxContentLengthDefault = 8 * 1024 * 1024

	// IOManifestEntryCacheMaxEntriesKey enables a per-table cache of decoded
	// manifest entries for projected scan planning (ToArrowRecords and
	// ToArrowTable). It is read from catalog config, not table properties.
	// The bound is a total entry count, not bytes, and entries do not expire.
	// Unset or non-positive values disable the cache.
	IOManifestEntryCacheMaxEntriesKey = "io.manifest.entry-cache.max-entries"

	// These Java-compatible properties are reserved for future task-group
	// planning. They are exported so applications can share configuration
	// names across Iceberg implementations.
	ReadSplitPlanningLookbackKey     = "read.split.planning-lookback"
	ReadSplitPlanningLookbackDefault = 10
	ReadSplitOpenFileCostKey         = "read.split.open-file-cost"
	ReadSplitOpenFileCostDefault     = 4 * 1024 * 1024 // 4 MiB

	DefaultNameMappingKey = "schema.name-mapping.default"

	MetricsModeColumnConfPrefix    = "write.metadata.metrics.column"
	DefaultWriteMetricsModeKey     = "write.metadata.metrics.default"
	DefaultWriteMetricsModeDefault = "truncate(16)"

	ParquetRowGroupSizeBytesKey              = internal.ParquetRowGroupSizeBytesKey
	ParquetRowGroupSizeBytesDefault          = internal.ParquetRowGroupSizeBytesDefault
	ParquetRowGroupLimitKey                  = internal.ParquetRowGroupLimitKey
	ParquetRowGroupLimitDefault              = internal.ParquetRowGroupLimitDefault
	ParquetPageSizeBytesKey                  = internal.ParquetPageSizeBytesKey
	ParquetPageSizeBytesDefault              = internal.ParquetPageSizeBytesDefault
	ParquetPageRowLimitKey                   = internal.ParquetPageRowLimitKey
	ParquetPageRowLimitDefault               = internal.ParquetPageRowLimitDefault
	ParquetDictSizeBytesKey                  = internal.ParquetDictSizeBytesKey
	ParquetDictSizeBytesDefault              = internal.ParquetDictSizeBytesDefault
	ParquetPageVersionKey                    = internal.ParquetPageVersionKey
	ParquetPageVersionDefault                = internal.ParquetPageVersionDefault
	ParquetCompressionKey                    = internal.ParquetCompressionKey
	ParquetCompressionDefault                = internal.ParquetCompressionDefault
	ParquetCompressionLevelKey               = internal.ParquetCompressionLevelKey
	ParquetCompressionLevelDefault           = internal.ParquetCompressionLevelDefault
	ParquetCompressionColumnCodecKeyPrefix   = internal.ParquetCompressionColumnCodecKeyPrefix
	ParquetCompressionColumnLevelKeyPrefix   = internal.ParquetCompressionColumnLevelKeyPrefix
	DeleteParquetRowGroupSizeBytesKey        = "write.delete.parquet.row-group-size-bytes"
	DeleteParquetPageSizeBytesKey            = "write.delete.parquet.page-size-bytes"
	DeleteParquetPageRowLimitKey             = "write.delete.parquet.page-row-limit"
	DeleteParquetDictSizeBytesKey            = "write.delete.parquet.dict-size-bytes"
	DeleteParquetPageVersionKey              = "write.delete.parquet.page-version"
	DeleteParquetCompressionKey              = "write.delete.parquet.compression-codec"
	DeleteParquetCompressionLevelKey         = "write.delete.parquet.compression-level"
	ParquetBloomFilterMaxBytesKey            = internal.ParquetBloomFilterMaxBytesKey
	ParquetBloomFilterMaxBytesDefault        = internal.ParquetBloomFilterMaxBytesDefault
	ParquetBloomFilterAdaptiveEnabledKey     = internal.ParquetBloomFilterAdaptiveEnabledKey
	ParquetBloomFilterAdaptiveEnabledDefault = internal.ParquetBloomFilterAdaptiveEnabledDefault
	ParquetBloomFilterColumnEnabledKeyPrefix = internal.ParquetBloomFilterColumnEnabledKeyPrefix
	ParquetBloomFilterColumnFPPKeyPrefix     = internal.ParquetBloomFilterColumnFPPKeyPrefix
	ParquetBloomFilterColumnNDVKeyPrefix     = internal.ParquetBloomFilterColumnNDVKeyPrefix
	ParquetColumnStatsEnabledKeyPrefix       = internal.ParquetColumnStatsEnabledKeyPrefix

	// Go-specific Parquet reader properties. Table properties provide defaults;
	// WithOptions overrides them per scan.
	ParquetMaxCompressedPageSizeBytesKey       = internal.ParquetMaxCompressedPageSizeBytesKey
	ParquetMaxCompressedPageSizeBytesDefault   = internal.ParquetMaxCompressedPageSizeBytesDefault
	ParquetMaxUncompressedPageSizeBytesKey     = internal.ParquetMaxUncompressedPageSizeBytesKey
	ParquetMaxUncompressedPageSizeBytesDefault = internal.ParquetMaxUncompressedPageSizeBytesDefault
	ParquetPageStreamingEnabledKey             = internal.ParquetPageStreamingEnabledKey
	ParquetPageStreamingEnabledDefault         = internal.ParquetPageStreamingEnabledDefault
	ParquetBufferedStreamEnabledKey            = internal.ParquetBufferedStreamEnabledKey
	ParquetBufferedStreamEnabledDefault        = internal.ParquetBufferedStreamEnabledDefault
	ParquetBufferSizeBytesKey                  = internal.ParquetBufferSizeBytesKey
	ParquetBufferSizeBytesDefault              = internal.ParquetBufferSizeBytesDefault
	ParquetPreAllocBinaryDataKey               = internal.ParquetPreAllocBinaryDataKey
	ParquetPreAllocBinaryDataDefault           = internal.ParquetPreAllocBinaryDataDefault

	ParquetBatchSizeKey     = internal.ParquetBatchSizeKey
	ParquetBatchSizeDefault = internal.ParquetBatchSizeDefault

	// ParquetPreallocBinaryKey reserves string and binary read buffers from
	// column chunk metadata instead of growing them. WithOptions overrides it
	// per scan.
	ParquetPreallocBinaryKey     = internal.ParquetPreallocBinaryKey
	ParquetPreallocBinaryDefault = internal.ParquetPreallocBinaryDefault

	// ParquetPageIndexReadKey skips the pages of a scan that the Parquet page
	// index proves hold no matching row. WithOptions overrides it per scan.
	ParquetPageIndexReadKey     = internal.ParquetPageIndexReadKey
	ParquetPageIndexReadDefault = internal.ParquetPageIndexReadDefault

	// ParquetCoalesceReadsKey fetches the projected column chunks of each
	// row group together from non-local files, and fetches the next row groups
	// ahead of the reader. WithOptions overrides it per scan.
	ParquetCoalesceReadsKey     = internal.ParquetCoalesceReadsKey
	ParquetCoalesceReadsDefault = internal.ParquetCoalesceReadsDefault

	// ParquetLateMaterializationKey reads, from each row group the row filter
	// checks, only the batches where it matches. It applies when no projected
	// column is repeated and all have a page index, also to the scans of
	// copy-on-write deletes. WithOptions overrides it per scan.
	ParquetLateMaterializationKey     = internal.ParquetLateMaterializationKey
	ParquetLateMaterializationDefault = internal.ParquetLateMaterializationDefault

	// ManifestMergeEnabledKey merges data manifests on appends, overwrites,
	// deletes, file replacements and row deltas. Delete manifests stay unmerged.
	ManifestMergeEnabledKey     = "commit.manifest-merge.enabled"
	ManifestMergeEnabledDefault = false

	ManifestTargetSizeBytesKey     = "commit.manifest.target-size-bytes"
	ManifestTargetSizeBytesDefault = 8 * 1024 * 1024 // 8 MB

	ManifestMinMergeCountKey     = "commit.manifest.min-count-to-merge"
	ManifestMinMergeCountDefault = 100

	ManifestMergeMaxConcurrencyKey     = "commit.manifest-merge.max-concurrency"
	ManifestMergeMaxConcurrencyDefault = 0

	WritePartitionSummaryLimitKey     = "write.summary.partition-limit"
	WritePartitionSummaryLimitDefault = 0

	WriteDeleteModeKey     = "write.delete.mode"
	WriteDeleteModeDefault = WriteModeCopyOnWrite

	// WriteEqualityDeleteAutoPositionKey lets Transaction.CommitEqualityDeletes
	// write position deletes or deletion vectors instead of equality deletes
	// when the keys hit few data files.
	WriteEqualityDeleteAutoPositionKey     = "write.equality-delete.auto-position-deletes"
	WriteEqualityDeleteAutoPositionDefault = false

	// MetadataDeleteAfterCommitEnabledKey controls whether old metadata JSON
	// files pruned from metadata-log are deleted immediately after a commit.
	// It operates independently of gc.enabled (metadata files are table-private),
	// except that metadata-only snapshot expiration ([WithMetadataOnly]) always
	// suppresses post-commit deletion of pruned metadata files and reports them
	// via [DeletionCandidates.MetadataFiles].
	MetadataDeleteAfterCommitEnabledKey     = "write.metadata.delete-after-commit.enabled"
	MetadataDeleteAfterCommitEnabledDefault = false

	MetadataPreviousVersionsMaxKey     = "write.metadata.previous-versions-max"
	MetadataPreviousVersionsMaxDefault = 100

	MetadataCompressionKey     = "write.metadata.compression-codec"
	MetadataCompressionDefault = "none"

	WriteDeleteFormatDefaultKey = "write.delete.format.default"
	WriteFormatDefaultKey       = "write.format.default"
	WriteFormatDefaultDefault   = "parquet"

	WriteTargetFileSizeBytesKey           = "write.target-file-size-bytes"
	WriteTargetFileSizeBytesDefault       = 512 * 1024 * 1024 // 512 MB
	WriteDeleteTargetFileSizeBytesKey     = "write.delete.target-file-size-bytes"
	WriteDeleteTargetFileSizeBytesDefault = 64 * 1024 * 1024 // 64 MB

	// WriteFanoutMaxLiveWritersKey caps the partition writers a fanout write
	// keeps open at once, raised to the number of write workers if that is
	// larger. The least recently used writer is closed to make room, so input
	// that cycles through more partitions than the cap writes about one file
	// per partition per pass instead of one per partition. A value <= 0, the
	// default, means no cap.
	WriteFanoutMaxLiveWritersKey     = "write.fanout.max-live-writers"
	WriteFanoutMaxLiveWritersDefault = 0

	// WriteMaxQueuedBytesKey caps the record-batch bytes queued across all
	// rolling writers of one write. A non-positive value turns the budget
	// off, so only the per-writer batch count applies.
	WriteMaxQueuedBytesKey     = "write.max-queued-bytes"
	WriteMaxQueuedBytesDefault = 256 * 1024 * 1024 // 256 MiB

	ParquetPageIndexEnabledKey      = internal.ParquetPageIndexEnabledKey
	ParquetPageIndexEnabledDefault  = internal.ParquetPageIndexEnabledDefault
	ParquetShredVariantsKey         = internal.ParquetShredVariantsKey
	ParquetShredVariantsDefault     = internal.ParquetShredVariantsDefault
	ParquetVariantBufferSizeKey     = internal.ParquetVariantBufferSizeKey
	ParquetVariantBufferSizeDefault = internal.ParquetVariantBufferSizeDefault

	GCEnabledKey     = "gc.enabled"
	GCEnabledDefault = true

	MinSnapshotsToKeepKey     = "history.expire.min-snapshots-to-keep"
	MinSnapshotsToKeepDefault = 1

	MaxSnapshotAgeMsKey     = "history.expire.max-snapshot-age-ms"
	MaxSnapshotAgeMsDefault = int64(5 * 24 * 60 * 60 * 1000)

	MaxRefAgeMsKey     = "history.expire.max-ref-age-ms"
	MaxRefAgeMsDefault = int64(math.MaxInt64)

	legacyMinSnapshotsToKeepKey = "min-snapshots-to-keep"
	legacyMaxSnapshotAgeMsKey   = "max-snapshot-age-ms"
	legacyMaxRefAgeMsKey        = "max-ref-age-ms"

	// CommitNumRetriesKey is the number of commit retry attempts before
	// giving up on ErrCommitFailed from the catalog.
	//
	// The default is 4, as in Java and PyIceberg; set it to 0 to fail on
	// the first conflict. Each retry attempt reloads the current catalog
	// state and replays the update against it (see doCommit's
	// refresh-and-replay loop), so retries resolve both transient catalog
	// flakiness (dropped connections, brief 409 during leader election)
	// and genuine OCC conflicts from concurrent writers.
	//
	// Commits that carry delete-file removals (e.g. the
	// deleteFilesToRemove argument of [Transaction.ReplaceFiles], or a
	// v3 merge-on-read delete superseding an existing deletion vector)
	// never replay regardless of this setting: removal identity is
	// snapshot-relative, so those commits fail with ErrCommitFailed on
	// the first conflict. The caller must reload the table and
	// re-resolve the removals against the current snapshot in a new
	// transaction; the failed transaction's staged removals cannot be
	// rebased.
	CommitNumRetriesKey     = "commit.retry.num-retries"
	CommitNumRetriesDefault = 4

	// CommitMinRetryWaitMsKey is the initial wait time in milliseconds
	// for exponential backoff between commit retry attempts. Default: 100ms.
	CommitMinRetryWaitMsKey     = "commit.retry.min-wait-ms"
	CommitMinRetryWaitMsDefault = 100

	// CommitMaxRetryWaitMsKey is the maximum wait time in milliseconds
	// between commit retry attempts. Default: 60s.
	CommitMaxRetryWaitMsKey     = "commit.retry.max-wait-ms"
	CommitMaxRetryWaitMsDefault = 60 * 1000

	// CommitTotalRetryTimeoutMsKey bounds the total time spent across all
	// retry attempts. Default: 30 minutes.
	CommitTotalRetryTimeoutMsKey     = "commit.retry.total-timeout-ms"
	CommitTotalRetryTimeoutMsDefault = 30 * 60 * 1000
)

// IsGCEnabled reports whether garbage collection (physical file deletion) is
// enabled for the given table properties. A missing "gc.enabled" key returns
// [GCEnabledDefault]. Otherwise GC is enabled only when the value is a
// case-insensitive "true"; any other value, including "1", "true " (with
// surrounding whitespace), or arbitrary text, disables it.
//
// This is exported so the table/maintenance package can gate destructive
// operations on it; the parsing rules above are part of that contract.
func IsGCEnabled(props iceberg.Properties) bool {
	value, ok := props[GCEnabledKey]
	if !ok {
		return GCEnabledDefault
	}

	return strings.EqualFold(value, "true")
}

// Reserved properties
const (
	PropertyFormatVersion            = "format-version"
	PropertyUUID                     = "uuid"
	PropertySnapshotCount            = "snapshot-count"
	PropertyCurrentSnapshotID        = "current-snapshot-id"
	PropertyCurrentSnapshotSummary   = "current-snapshot-summary"
	PropertyCurrentSnapshotTimestamp = "current-snapshot-timestamp-ms"
	PropertyCurrentSchema            = "current-schema"
	PropertyDefaultPartitionSpec     = "default-partition-spec"
	PropertyDefaultSortOrder         = "default-sort-order"
)

var reservedProperties = [...]string{
	PropertyFormatVersion,
	PropertyUUID,
	PropertySnapshotCount,
	PropertyCurrentSnapshotID,
	PropertyCurrentSnapshotSummary,
	PropertyCurrentSnapshotTimestamp,
	PropertyCurrentSchema,
	PropertyDefaultPartitionSpec,
	PropertyDefaultSortOrder,
}

// ReservedProperties returns a new slice of reserved table property names.
// Mutating the returned slice does not change metadata validation.
func ReservedProperties() []string {
	return slices.Clone(reservedProperties[:])
}

// Metadata compression codecs
const (
	MetadataCompressionCodecNone = "none"
	MetadataCompressionCodecGzip = "gzip"
	MetadataCompressionCodecZstd = "zstd"
)

// Write modes
const (
	WriteModeCopyOnWrite = "copy-on-write"
	WriteModeMergeOnRead = "merge-on-read"
)
