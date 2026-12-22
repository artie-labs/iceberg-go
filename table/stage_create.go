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
	"encoding/json"
	"fmt"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/artie-labs/iceberg-go"
	"github.com/google/uuid"
)

// incompatiblePropertyExactKeys lists lowercase table property keys that must
// never be copied from a source table to a cloned or staged destination table.
// They cover Iceberg reserved metadata keys, storage locations, credentials,
// ownership/audit metadata, and catalog-managed identity properties.
var incompatiblePropertyExactKeys = map[string]struct{}{
	// Location and path properties that would cause destination writes to
	// overlap the source table's storage layout.
	"location":                   {},
	WriteDataPathKey:             {},
	WriteMetadataPathKey:         {},
	WriteMetadataLocationKey:     {},
	"write.folder-storage.path":  {},
	"write.object-storage.path":  {},
	"metadata_location":          {},
	"previous_metadata_location": {},
	"warehouse":                  {},
	"uri":                        {},

	// Credential and authentication properties.
	"token":                 {},
	"credential":            {},
	"credentials":           {},
	"io-impl":               {},
	"aws_access_key_id":     {},
	"aws_secret_access_key": {},
	"aws_session_token":     {},
	"access-key-id":         {},
	"secret-access-key":     {},
	"session-token":         {},

	// Ownership, audit, and catalog-managed identity properties.
	"owner":                 {},
	"created-at":            {},
	"created-by":            {},
	"updated-at":            {},
	"updated-by":            {},
	"table_type":            {},
	"external":              {},
	"external.table.purge":  {},
	"provider":              {},
	"iceberg.table-uuid":    {},
	"iceberg.table-id":      {},
	"last_modified_by":      {},
	"last_modified_time":    {},
	"transient_lastddltime": {},
}

// incompatiblePropertyPrefixes lists lowercase key prefixes excluded when
// copying table properties to a staged/cloned destination table: storage/auth
// credentials, catalog-specific settings, and maintenance-private bookkeeping.
var incompatiblePropertyPrefixes = []string{
	// Storage and catalog credentials / session config.
	"s3.",
	"gcs.",
	"adls.",
	"azure.",
	"aws.",
	"oss.",
	"client.",
	"rest.",
	"oauth2.",
	"header.",
	"glue.",
	"hive.",
	"jdbc.",
	"nessie.",
	"polaris.",
	"catalog.",
	"io.",
	"fs.",
	"hadoop.",

	// Maintenance-private, clone-private, and internal bookkeeping properties.
	"maintenance.",
	"artie.maintenance.",
	"iceberg.maintenance.",
	"compaction.",
	"clone.",
	"artie.clone.",
	"internal.",
	"private.",
	"_",
}

// IsCompatibleTableProperty reports whether a table property key is safe to
// copy from a source table to a newly staged or cloned destination table.
// It returns true for schema.name-mapping.default, format/read/write tuning
// properties, and user properties, and false for Iceberg reserved properties,
// location/path overrides, storage credentials, ownership metadata, and
// maintenance-private properties.
func IsCompatibleTableProperty(key string) bool {
	if key == "" {
		return false
	}

	lower := strings.ToLower(key)
	for _, reserved := range reservedProperties {
		if lower == reserved {
			return false
		}
	}
	if _, excluded := incompatiblePropertyExactKeys[lower]; excluded {
		return false
	}
	for _, prefix := range incompatiblePropertyPrefixes {
		if strings.HasPrefix(lower, prefix) {
			return false
		}
	}

	return true
}

// FilterCompatibleProperties returns a new Properties map containing only
// table properties safe to copy to a destination table during staged creation
// or cloning. Location, credential, ownership, reserved, and
// maintenance-private properties are excluded, while compatible properties
// such as schema.name-mapping.default and writer/reader settings are preserved.
func FilterCompatibleProperties(props iceberg.Properties) iceberg.Properties {
	if len(props) == 0 {
		return iceberg.Properties{}
	}

	filtered := make(iceberg.Properties, len(props))
	for k, v := range props {
		if IsCompatibleTableProperty(k) {
			filtered[k] = v
		}
	}

	return filtered
}

// locationPropertyKeys lists table property keys that carry storage paths
// whose locations must not overlap between a source table and a cloned or
// staged destination table.
var locationPropertyKeys = []string{
	WriteDataPathKey,
	WriteMetadataPathKey,
	WriteMetadataLocationKey,
	"write.folder-storage.path",
	"write.object-storage.path",
}

// normalizeLocationForOverlap normalizes a table or storage path for overlap
// detection: it trims whitespace, lowercases the URI scheme and host/bucket,
// collapses common cloud scheme aliases (s3a/s3n -> s3, gcs -> gs,
// abfss -> abfs, wasbs -> wasb), treats file:///abs/path identically to
// /abs/path, cleans path segments, and removes trailing slashes.
func normalizeLocationForOverlap(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}

	if rawScheme, rest, ok := strings.Cut(trimmed, "://"); ok {
		scheme := strings.ToLower(rawScheme)
		switch scheme {
		case "s3a", "s3n":
			scheme = "s3"
		case "gcs":
			scheme = "gs"
		case "abfss":
			scheme = "abfs"
		case "wasbs":
			scheme = "wasb"
		}

		if scheme == "file" {
			if strings.HasPrefix(strings.ToLower(rest), "localhost/") {
				rest = rest[len("localhost"):]
			}
			if strings.HasPrefix(rest, "/") {
				clean := path.Clean(rest)
				if clean == "/" {
					return "/"
				}

				return strings.TrimRight(clean, "/")
			}
		}

		var authority, p string
		if auth, suffix, hasSlash := strings.Cut(rest, "/"); hasSlash {
			authority = strings.ToLower(auth)
			p = "/" + suffix
		} else {
			authority = strings.ToLower(rest)
		}

		if p == "" || p == "/" {
			return scheme + "://" + authority
		}

		clean := strings.TrimRight(path.Clean(p), "/")
		if clean == "" || clean == "/" {
			return scheme + "://" + authority
		}

		return scheme + "://" + authority + clean
	}

	// Normalize Hadoop-style single-slash local file URIs (file:/tmp/wh/src)
	// identically to file:///tmp/wh/src and /tmp/wh/src.
	if len(trimmed) > len("file:/") && strings.EqualFold(trimmed[:len("file:/")], "file:/") {
		trimmed = trimmed[len("file:"):]
	}

	clean := path.Clean(trimmed)
	if clean == "/" {
		return "/"
	}

	return strings.TrimRight(clean, "/")
}

func normalizedLocationsOverlap(normA, normB string) bool {
	if normA == "" || normB == "" {
		return false
	}
	if normA == normB {
		return true
	}
	if normA == "/" {
		return strings.HasPrefix(normB, "/")
	}
	if normB == "/" {
		return strings.HasPrefix(normA, "/")
	}

	return strings.HasPrefix(normB, normA+"/") || strings.HasPrefix(normA, normB+"/")
}

// ValidateNonOverlappingLocation ensures destLocation is non-empty and does not
// overlap sourceLocation (neither identical nor a parent/child path prefix),
// accounting for scheme aliases (s3/s3a/s3n, gs/gcs, abfs/abfss), scheme and
// bucket/host case differences, and trailing slashes.
func ValidateNonOverlappingLocation(sourceLocation, destLocation string) error {
	dst := normalizeLocationForOverlap(destLocation)
	if dst == "" {
		return fmt.Errorf("%w: destination location must be non-empty", iceberg.ErrInvalidArgument)
	}

	src := normalizeLocationForOverlap(sourceLocation)
	if src == "" {
		return nil
	}

	if normalizedLocationsOverlap(src, dst) {
		return fmt.Errorf("%w: destination location %q overlaps source location %q",
			iceberg.ErrInvalidArgument, destLocation, sourceLocation)
	}

	return nil
}

// ValidateNonOverlappingLocations ensures that none of the destination storage
// paths (destLocation plus any write.data.path / write.metadata.path /
// storage-path properties in destProps) overlap any of the source storage paths
// (sourceLocation plus any storage-path properties in sourceProps).
// When requireDestLocation is true, destLocation must be non-empty.
func ValidateNonOverlappingLocations(
	sourceLocation string,
	sourceProps iceberg.Properties,
	destLocation string,
	destProps iceberg.Properties,
	requireDestLocation bool,
) error {
	if requireDestLocation && normalizeLocationForOverlap(destLocation) == "" {
		return fmt.Errorf("%w: destination location must be non-empty", iceberg.ErrInvalidArgument)
	}

	type labeledPath struct {
		label string
		raw   string
		norm  string
	}
	collect := func(baseLabel, base string, props iceberg.Properties) []labeledPath {
		paths := make([]labeledPath, 0, 1+len(locationPropertyKeys))
		if norm := normalizeLocationForOverlap(base); norm != "" {
			paths = append(paths, labeledPath{label: baseLabel, raw: base, norm: norm})
		}
		for _, k := range locationPropertyKeys {
			if v := props[k]; v != "" {
				if norm := normalizeLocationForOverlap(v); norm != "" {
					paths = append(paths, labeledPath{label: k, raw: v, norm: norm})
				}
			}
		}

		return paths
	}

	srcPaths := collect("source location", sourceLocation, sourceProps)
	dstPaths := collect("destination location", destLocation, destProps)
	for _, s := range srcPaths {
		for _, d := range dstPaths {
			if normalizedLocationsOverlap(s.norm, d.norm) {
				return fmt.Errorf("%w: %s %q overlaps %s %q",
					iceberg.ErrInvalidArgument, d.label, d.raw, s.label, s.raw)
			}
		}
	}

	return nil
}

type preserveMetadataCfg struct {
	tableUUID          uuid.UUID
	formatVersion      *int
	extraProps         iceberg.Properties
	lastColumnID       *int
	lastPartitionID    *int
	lastSequenceNumber *int64
	nextRowID          *int64
	additionalSchemas  []*iceberg.Schema
	additionalSpecs    []iceberg.PartitionSpec
	additionalOrders   []SortOrder
}

// PreserveMetadataOption customizes ID-preserving metadata construction via
// [NewMetadataPreservingIDs] and [NewStagedMetadataFromSource].
type PreserveMetadataOption func(*preserveMetadataCfg)

// WithPreservedTableUUID sets the fresh table UUID for the constructed metadata.
// If unset or uuid.Nil, a new random UUID is generated.
func WithPreservedTableUUID(id uuid.UUID) PreserveMetadataOption {
	return func(cfg *preserveMetadataCfg) {
		cfg.tableUUID = id
	}
}

// WithPreservedFormatVersion overrides the metadata format version (1, 2, or 3).
// When used with NewStagedMetadataFromSource, downgrading below the source
// format version is rejected.
func WithPreservedFormatVersion(version int) PreserveMetadataOption {
	return func(cfg *preserveMetadataCfg) {
		cfg.formatVersion = &version
	}
}

// WithPreservedProperties merges additional or override table properties on top
// of the base properties.
func WithPreservedProperties(props iceberg.Properties) PreserveMetadataOption {
	return func(cfg *preserveMetadataCfg) {
		if len(props) == 0 {
			return
		}
		if cfg.extraProps == nil {
			cfg.extraProps = iceberg.Properties{}
		}
		maps.Copy(cfg.extraProps, props)
	}
}

// WithPreservedLastColumnID sets the minimum last-column-id high-water mark.
func WithPreservedLastColumnID(id int) PreserveMetadataOption {
	return func(cfg *preserveMetadataCfg) {
		cfg.lastColumnID = &id
	}
}

// WithPreservedLastPartitionID sets the minimum last-partition-id high-water mark.
func WithPreservedLastPartitionID(id int) PreserveMetadataOption {
	return func(cfg *preserveMetadataCfg) {
		cfg.lastPartitionID = &id
	}
}

// WithPreservedLastSequenceNumber sets the initial last-sequence-number high-water mark.
func WithPreservedLastSequenceNumber(seq int64) PreserveMetadataOption {
	return func(cfg *preserveMetadataCfg) {
		cfg.lastSequenceNumber = &seq
	}
}

// WithPreservedNextRowID sets the initial next-row-id high-water mark (v3+ only).
func WithPreservedNextRowID(nextRowID int64) PreserveMetadataOption {
	return func(cfg *preserveMetadataCfg) {
		cfg.nextRowID = &nextRowID
	}
}

// WithPreservedAdditionalSchemas registers extra historical schemas whose IDs
// and nested field IDs are preserved alongside the current schema.
func WithPreservedAdditionalSchemas(schemas ...*iceberg.Schema) PreserveMetadataOption {
	return func(cfg *preserveMetadataCfg) {
		cfg.additionalSchemas = append(cfg.additionalSchemas, schemas...)
	}
}

// WithPreservedAdditionalPartitionSpecs registers extra historical partition
// specs whose spec IDs, field IDs, and transforms are preserved alongside the
// default partition spec.
func WithPreservedAdditionalPartitionSpecs(specs ...iceberg.PartitionSpec) PreserveMetadataOption {
	return func(cfg *preserveMetadataCfg) {
		cfg.additionalSpecs = append(cfg.additionalSpecs, specs...)
	}
}

// WithPreservedAdditionalSortOrders registers extra historical sort orders
// whose order IDs are preserved alongside the default sort order.
func WithPreservedAdditionalSortOrders(orders ...SortOrder) PreserveMetadataOption {
	return func(cfg *preserveMetadataCfg) {
		cfg.additionalOrders = append(cfg.additionalOrders, orders...)
	}
}

// NewMetadataPreservingIDs creates new table metadata without renumbering any
// schema field IDs, schema IDs, partition spec IDs, partition field IDs, or
// sort order IDs. Unlike [NewMetadata], it preserves exact nested struct/list/map
// field IDs, identifier field IDs, column defaults, historical specs/orders,
// and ID high-water marks while assigning a fresh table UUID.
func NewMetadataPreservingIDs(
	sc *iceberg.Schema,
	partitions *iceberg.PartitionSpec,
	sortOrder SortOrder,
	location string,
	props iceberg.Properties,
	opts ...PreserveMetadataOption,
) (Metadata, error) {
	if sc == nil {
		return nil, fmt.Errorf("%w: schema is nil", iceberg.ErrInvalidArgument)
	}

	var cfg preserveMetadataCfg
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	inputProps := iceberg.Properties{}
	if props != nil {
		maps.Copy(inputProps, props)
	}
	if cfg.extraProps != nil {
		maps.Copy(inputProps, cfg.extraProps)
	}

	formatVersion := DefaultFormatVersion
	if verStr, ok := inputProps[PropertyFormatVersion]; ok {
		v, err := strconv.Atoi(verStr)
		if err != nil {
			return nil, fmt.Errorf("%w: %s", iceberg.ErrInvalidFormatVersion, verStr)
		}
		formatVersion = v
		delete(inputProps, PropertyFormatVersion)
	}
	if cfg.formatVersion != nil {
		formatVersion = *cfg.formatVersion
	}

	tableUUID := cfg.tableUUID
	if tableUUID == uuid.Nil {
		tableUUID = uuid.New()
	}

	// Collect and sort all schemas by ID without renumbering.
	schemasByID := make(map[int]*iceberg.Schema, 1+len(cfg.additionalSchemas))
	for _, s := range cfg.additionalSchemas {
		if s == nil {
			return nil, fmt.Errorf("%w: additional schema is nil", iceberg.ErrInvalidArgument)
		}
		if err := validateNoReservedFieldIDs(s); err != nil {
			return nil, err
		}
		if err := validateUniqueFieldIDs(s); err != nil {
			return nil, err
		}
		if existing, dup := schemasByID[s.ID]; dup && !existing.Equals(s) {
			return nil, fmt.Errorf("%w: duplicate schema ID %d", iceberg.ErrInvalidArgument, s.ID)
		}
		schemasByID[s.ID] = cloneSchema(s)
	}
	if err := validateNoReservedFieldIDs(sc); err != nil {
		return nil, err
	}
	if err := validateUniqueFieldIDs(sc); err != nil {
		return nil, err
	}
	if existing, dup := schemasByID[sc.ID]; dup && !existing.Equals(sc) {
		return nil, fmt.Errorf("%w: duplicate schema ID %d", iceberg.ErrInvalidArgument, sc.ID)
	}
	schemasByID[sc.ID] = cloneSchema(sc)

	sortedSchemas := make([]*iceberg.Schema, 0, len(schemasByID))
	for _, s := range schemasByID {
		sortedSchemas = append(sortedSchemas, s)
	}
	slices.SortFunc(sortedSchemas, func(a, b *iceberg.Schema) int {
		return cmp.Compare(a.ID, b.ID)
	})

	// Collect and sort all partition specs by ID.
	defaultSpec := iceberg.UnpartitionedSpec.Clone()
	if partitions != nil {
		defaultSpec = partitions.Clone()
	}
	specsByID := make(map[int]iceberg.PartitionSpec, 1+len(cfg.additionalSpecs))
	for _, sp := range cfg.additionalSpecs {
		if existing, dup := specsByID[sp.ID()]; dup && !existing.Equals(sp) {
			return nil, fmt.Errorf("%w: duplicate partition spec ID %d", iceberg.ErrInvalidArgument, sp.ID())
		}
		specsByID[sp.ID()] = sp.Clone()
	}
	if existing, dup := specsByID[defaultSpec.ID()]; dup && !existing.Equals(defaultSpec) {
		return nil, fmt.Errorf("%w: duplicate partition spec ID %d", iceberg.ErrInvalidArgument, defaultSpec.ID())
	}
	specsByID[defaultSpec.ID()] = defaultSpec

	sortedSpecs := make([]iceberg.PartitionSpec, 0, len(specsByID))
	for _, sp := range specsByID {
		sortedSpecs = append(sortedSpecs, sp)
	}
	slices.SortFunc(sortedSpecs, func(a, b iceberg.PartitionSpec) int {
		return cmp.Compare(a.ID(), b.ID())
	})

	// Collect and sort all sort orders by ID.
	defaultOrder := sortOrder
	if defaultOrder.Fields() == nil && defaultOrder.OrderID() == 0 {
		defaultOrder = UnsortedSortOrder
	}
	ordersByID := make(map[int]SortOrder, 1+len(cfg.additionalOrders))
	for _, o := range cfg.additionalOrders {
		if existing, dup := ordersByID[o.OrderID()]; dup && !existing.Equals(o) {
			return nil, fmt.Errorf("%w: duplicate sort order ID %d", iceberg.ErrInvalidArgument, o.OrderID())
		}
		ordersByID[o.OrderID()] = cloneSortOrder(o)
	}
	if existing, dup := ordersByID[defaultOrder.OrderID()]; dup && !existing.Equals(defaultOrder) {
		return nil, fmt.Errorf("%w: duplicate sort order ID %d", iceberg.ErrInvalidArgument, defaultOrder.OrderID())
	}
	ordersByID[defaultOrder.OrderID()] = cloneSortOrder(defaultOrder)

	sortedOrders := make([]SortOrder, 0, len(ordersByID))
	for _, o := range ordersByID {
		sortedOrders = append(sortedOrders, o)
	}
	slices.SortFunc(sortedOrders, func(a, b SortOrder) int {
		return cmp.Compare(a.OrderID(), b.OrderID())
	})

	builder, err := NewMetadataBuilder(formatVersion)
	if err != nil {
		return nil, err
	}
	if err := builder.SetUUID(tableUUID); err != nil {
		return nil, err
	}

	for _, s := range sortedSchemas {
		if err := builder.AddSchema(s); err != nil {
			return nil, err
		}
	}
	if err := builder.SetCurrentSchemaID(sc.ID); err != nil {
		return nil, err
	}
	if cfg.lastColumnID != nil {
		if err := builder.SetLastColumnID(*cfg.lastColumnID); err != nil {
			return nil, err
		}
	}

	// Validate default spec strictly against the current schema before adding.
	defaultSpecID := defaultSpec.ID()
	if _, err := defaultSpec.BindToSchema(builder.CurrentSchema(), nil, &defaultSpecID); err != nil {
		return nil, err
	}
	for i := range sortedSpecs {
		sp := sortedSpecs[i]
		if err := builder.AddPartitionSpecPreservingID(&sp); err != nil {
			return nil, err
		}
	}
	if err := builder.SetDefaultSpecID(defaultSpec.ID()); err != nil {
		return nil, err
	}
	if cfg.lastPartitionID != nil {
		if builder.lastPartitionID == nil || *cfg.lastPartitionID > *builder.lastPartitionID {
			if err := builder.SetLastPartitionID(*cfg.lastPartitionID); err != nil {
				return nil, err
			}
		}
	}

	// Validate default sort order strictly against the current schema.
	if !defaultOrder.IsUnsorted() {
		if err := defaultOrder.CheckCompatibility(builder.CurrentSchema()); err != nil {
			return nil, fmt.Errorf("default sort order %s is not compatible with current schema: %w", defaultOrder, err)
		}
	}
	for i := range sortedOrders {
		o := sortedOrders[i]
		if err := builder.AddSortOrderPreservingID(&o); err != nil {
			return nil, err
		}
	}
	if err := builder.SetDefaultSortOrderID(defaultOrder.OrderID()); err != nil {
		return nil, err
	}

	if cfg.lastSequenceNumber != nil {
		if err := builder.SetLastSequenceNumber(*cfg.lastSequenceNumber); err != nil {
			return nil, err
		}
	}
	if cfg.nextRowID != nil {
		if err := builder.SetNextRowID(*cfg.nextRowID); err != nil {
			return nil, err
		}
	}

	if err := builder.SetLoc(location); err != nil {
		return nil, err
	}
	if err := builder.SetProperties(inputProps); err != nil {
		return nil, err
	}

	return builder.Build()
}

// NewStagedMetadataFromSource builds fresh staged table metadata derived from
// source while preserving exact schema/nested field IDs, identifier field IDs,
// column defaults, multi-spec partition history (spec IDs, field IDs,
// transforms), sort orders and order IDs, ID high-water marks (last-column-id,
// last-partition-id, last-sequence-number, and v3 next-row-id), format version,
// and compatible table properties (including schema.name-mapping.default).
//
// The resulting metadata always receives a fresh table UUID distinct from
// source.TableUUID(), a validated non-overlapping destination location, and no
// snapshots, refs, logs, or statistics.
func NewStagedMetadataFromSource(source Metadata, destLocation string, opts ...PreserveMetadataOption) (Metadata, error) {
	if source == nil {
		return nil, fmt.Errorf("%w: source metadata is nil", iceberg.ErrInvalidArgument)
	}
	if err := ValidateNonOverlappingLocation(source.Location(), destLocation); err != nil {
		return nil, err
	}

	var cfg preserveMetadataCfg
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	formatVersion := source.FormatVersion()
	if cfg.formatVersion != nil {
		if *cfg.formatVersion < formatVersion {
			return nil, fmt.Errorf("%w: downgrading format version from %d to %d is not allowed",
				iceberg.ErrInvalidArgument, formatVersion, *cfg.formatVersion)
		}
		formatVersion = *cfg.formatVersion
	}

	tableUUID := cfg.tableUUID
	if tableUUID == uuid.Nil {
		tableUUID = uuid.New()
	}
	if source.TableUUID() != uuid.Nil && tableUUID == source.TableUUID() {
		return nil, fmt.Errorf("%w: destination table UUID must differ from source table UUID %s",
			iceberg.ErrInvalidArgument, source.TableUUID())
	}

	props := FilterCompatibleProperties(source.Properties())
	if cfg.extraProps != nil {
		for k, v := range cfg.extraProps {
			if k == PropertyFormatVersion {
				ver, err := strconv.Atoi(v)
				if err != nil {
					return nil, fmt.Errorf("%w: %s", iceberg.ErrInvalidFormatVersion, v)
				}
				if ver < formatVersion {
					return nil, fmt.Errorf("%w: downgrading format version from %d to %d is not allowed",
						iceberg.ErrInvalidArgument, formatVersion, ver)
				}
				formatVersion = ver

				continue
			}
			props[k] = v
		}
	}

	if err := ValidateNonOverlappingLocations(source.Location(), source.Properties(), destLocation, props, true); err != nil {
		return nil, err
	}

	lastColumnID := source.LastColumnID()
	if cfg.lastColumnID != nil {
		lastColumnID = max(lastColumnID, *cfg.lastColumnID)
	}

	var lastPartitionID *int
	if srcLastPart := source.LastPartitionSpecID(); srcLastPart != nil {
		v := *srcLastPart
		lastPartitionID = &v
	}
	if cfg.lastPartitionID != nil {
		v := *cfg.lastPartitionID
		if lastPartitionID != nil {
			v = max(*lastPartitionID, v)
		}
		lastPartitionID = &v
	}

	lastSeqNum := int64(0)
	if formatVersion >= 2 {
		lastSeqNum = source.LastSequenceNumber()
	}
	if cfg.lastSequenceNumber != nil {
		if formatVersion < 2 && *cfg.lastSequenceNumber != 0 {
			return nil, fmt.Errorf("%w: format version %d does not support non-zero last-sequence-number %d",
				iceberg.ErrInvalidArgument, formatVersion, *cfg.lastSequenceNumber)
		}
		lastSeqNum = max(lastSeqNum, *cfg.lastSequenceNumber)
	}

	nextRowID := int64(0)
	if formatVersion >= minFormatVersionRowLineage {
		nextRowID = source.NextRowID()
	}
	if cfg.nextRowID != nil {
		if formatVersion < minFormatVersionRowLineage && *cfg.nextRowID != 0 {
			return nil, fmt.Errorf("%w: format version %d does not support non-zero next-row-id %d",
				iceberg.ErrInvalidArgument, formatVersion, *cfg.nextRowID)
		}
		nextRowID = max(nextRowID, *cfg.nextRowID)
	}

	curSchema := source.CurrentSchema()
	if curSchema == nil {
		return nil, fmt.Errorf("%w: source metadata has no current schema", ErrInvalidMetadata)
	}
	defaultSpec := source.PartitionSpec()
	defaultOrder := source.SortOrder()

	preserveOpts := []PreserveMetadataOption{
		WithPreservedTableUUID(tableUUID),
		WithPreservedFormatVersion(formatVersion),
		WithPreservedLastColumnID(lastColumnID),
		WithPreservedAdditionalSchemas(source.Schemas()...),
		WithPreservedAdditionalPartitionSpecs(source.PartitionSpecs()...),
		WithPreservedAdditionalSortOrders(source.SortOrders()...),
	}
	if lastPartitionID != nil {
		preserveOpts = append(preserveOpts, WithPreservedLastPartitionID(*lastPartitionID))
	}
	if formatVersion >= 2 {
		preserveOpts = append(preserveOpts, WithPreservedLastSequenceNumber(lastSeqNum))
	}
	if formatVersion >= minFormatVersionRowLineage {
		preserveOpts = append(preserveOpts, WithPreservedNextRowID(nextRowID))
	}
	if len(cfg.additionalSchemas) > 0 {
		preserveOpts = append(preserveOpts, WithPreservedAdditionalSchemas(cfg.additionalSchemas...))
	}
	if len(cfg.additionalSpecs) > 0 {
		preserveOpts = append(preserveOpts, WithPreservedAdditionalPartitionSpecs(cfg.additionalSpecs...))
	}
	if len(cfg.additionalOrders) > 0 {
		preserveOpts = append(preserveOpts, WithPreservedAdditionalSortOrders(cfg.additionalOrders...))
	}

	meta, err := NewMetadataPreservingIDs(
		curSchema,
		&defaultSpec,
		defaultOrder,
		strings.TrimRight(destLocation, "/"),
		props,
		preserveOpts...,
	)
	if err != nil {
		return nil, err
	}

	// Preserve v3 encryption keys if present on the source table.
	if formatVersion >= 3 {
		keys := slices.Collect(source.EncryptionKeys())
		if len(keys) > 0 {
			bldr, err := MetadataBuilderFromBase(meta, "")
			if err != nil {
				return nil, err
			}
			for _, key := range keys {
				if err := bldr.AddEncryptionKey(key); err != nil {
					return nil, err
				}
			}
			meta, err = bldr.Build()
			if err != nil {
				return nil, err
			}
		}
	}

	return meta, nil
}

// StagedCreateUpdatesFromMetadata constructs the ordered Iceberg REST commit
// updates required to materialize meta under an assert-create requirement.
//
// Standard Iceberg REST CommitTable updates can faithfully preserve exact
// nested schema field IDs, identifier field IDs, column defaults, sequential
// schema IDs (0..N-1), sequential partition spec IDs (0..M-1) with their exact
// partition field IDs and transforms, sequential sort order IDs (0 for
// unsorted, 1..K for sorted), format version, table UUID, location, encryption
// keys (v3+), and table properties.
//
// Standard REST updates do NOT carry high-water marks above present fields
// (last-column-id above highest schema field ID, last-partition-id above
// highest partition field ID, non-zero last-sequence-number, or v3
// next-row-id) nor non-sequential schema/spec/sort-order IDs. Callers targeting
// a REST catalog should validate parity via [ValidateStagedCreateRESTPreservation]
// and [VerifyStagedCreateRESTParity].
func StagedCreateUpdatesFromMetadata(meta Metadata) []Update {
	if meta == nil {
		return nil
	}

	schemas := meta.Schemas()
	slices.SortFunc(schemas, func(a, b *iceberg.Schema) int {
		return cmp.Compare(a.ID, b.ID)
	})
	specs := meta.PartitionSpecs()
	slices.SortFunc(specs, func(a, b iceberg.PartitionSpec) int {
		return cmp.Compare(a.ID(), b.ID())
	})
	orders := meta.SortOrders()
	slices.SortFunc(orders, func(a, b SortOrder) int {
		return cmp.Compare(a.OrderID(), b.OrderID())
	})

	updates := make([]Update, 0, len(schemas)+len(specs)+len(orders)+8)
	updates = append(updates,
		NewAssignUUIDUpdate(meta.TableUUID()),
		NewUpgradeFormatVersionUpdate(meta.FormatVersion()),
	)

	curSchema := meta.CurrentSchema()
	for _, s := range schemas {
		updates = append(updates, NewAddSchemaUpdate(s))
	}
	activeSchemaID := -1
	if curSchema != nil {
		if len(schemas) > 0 && schemas[len(schemas)-1].ID == curSchema.ID {
			updates = append(updates, NewSetCurrentSchemaUpdate(-1))
		} else {
			updates = append(updates, NewSetCurrentSchemaUpdate(curSchema.ID))
		}
		activeSchemaID = curSchema.ID
	}

	// Emit partition specs in ID order. If a historical spec references a column
	// only present in an older schema, temporarily switch current-schema-id to
	// that schema so strict REST servers can bind the spec cleanly.
	for i := range specs {
		sp := specs[i]
		if targetSchemaID, ok := findCompatibleSchemaIDForSpec(sp, activeSchemaID, schemas); ok && targetSchemaID != activeSchemaID {
			updates = append(updates, NewSetCurrentSchemaUpdate(targetSchemaID))
			activeSchemaID = targetSchemaID
		}
		updates = append(updates, NewAddPartitionSpecUpdate(&sp, i == 0))
	}
	if curSchema != nil && activeSchemaID != curSchema.ID {
		updates = append(updates, NewSetCurrentSchemaUpdate(curSchema.ID))
		activeSchemaID = curSchema.ID
	}
	defaultSpecID := meta.DefaultPartitionSpec()
	if len(specs) > 0 && specs[len(specs)-1].ID() == defaultSpecID {
		updates = append(updates, NewSetDefaultSpecUpdate(-1))
	} else {
		updates = append(updates, NewSetDefaultSpecUpdate(defaultSpecID))
	}

	// Emit sort orders in ID order, temporarily switching schema if needed for
	// historical sort orders that reference dropped columns.
	for i := range orders {
		o := orders[i]
		if !o.IsUnsorted() {
			if targetSchemaID, ok := findCompatibleSchemaIDForSortOrder(o, activeSchemaID, schemas); ok && targetSchemaID != activeSchemaID {
				updates = append(updates, NewSetCurrentSchemaUpdate(targetSchemaID))
				activeSchemaID = targetSchemaID
			}
		}
		updates = append(updates, NewAddSortOrderUpdate(&o))
	}
	if curSchema != nil && activeSchemaID != curSchema.ID {
		updates = append(updates, NewSetCurrentSchemaUpdate(curSchema.ID))
	}
	defaultOrderID := meta.DefaultSortOrder()
	if len(orders) > 0 && orders[len(orders)-1].OrderID() == defaultOrderID {
		updates = append(updates, NewSetDefaultSortOrderUpdate(-1))
	} else {
		updates = append(updates, NewSetDefaultSortOrderUpdate(defaultOrderID))
	}

	if loc := meta.Location(); loc != "" {
		updates = append(updates, NewSetLocationUpdate(loc))
	}
	if props := meta.Properties(); len(props) > 0 {
		updates = append(updates, NewSetPropertiesUpdate(props))
	}
	if meta.FormatVersion() >= 3 {
		for key := range meta.EncryptionKeys() {
			updates = append(updates, NewAddEncryptionKeyUpdate(key))
		}
	}

	return updates
}

func findCompatibleSchemaIDForSpec(spec iceberg.PartitionSpec, activeSchemaID int, schemas []*iceberg.Schema) (int, bool) {
	specID := spec.ID()
	for _, s := range schemas {
		if s != nil && s.ID == activeSchemaID {
			if _, err := spec.BindToSchema(s, nil, &specID); err == nil {
				return s.ID, true
			}

			break
		}
	}
	for _, s := range schemas {
		if s == nil || s.ID == activeSchemaID {
			continue
		}
		if _, err := spec.BindToSchema(s, nil, &specID); err == nil {
			return s.ID, true
		}
	}

	return 0, false
}

func findCompatibleSchemaIDForSortOrder(order SortOrder, activeSchemaID int, schemas []*iceberg.Schema) (int, bool) {
	for _, s := range schemas {
		if s != nil && s.ID == activeSchemaID {
			if err := order.CheckCompatibility(s); err == nil {
				return s.ID, true
			}

			break
		}
	}
	for _, s := range schemas {
		if s == nil || s.ID == activeSchemaID {
			continue
		}
		if err := order.CheckCompatibility(s); err == nil {
			return s.ID, true
		}
	}

	return 0, false
}

// ApplyStagedUpdates applies additional staged updates onto base metadata
// without mutating the caller's Update values and while resolving -1 schema,
// spec, and sort-order references to the last-added IDs emitted in wire order
// by [StagedCreateUpdatesFromMetadata] (i.e. the highest schema, spec, and
// sort-order IDs in base), ensuring local staged metadata and REST commit
// replay agree even when the current/default ID is not the highest ID.
func ApplyStagedUpdates(base Metadata, stagedUpdates []Update) (Metadata, error) {
	if len(stagedUpdates) == 0 {
		return base, nil
	}

	encoded, err := json.Marshal(stagedUpdates)
	if err != nil {
		return nil, err
	}
	var localUpdates Updates
	if err := json.Unmarshal(encoded, &localUpdates); err != nil {
		return nil, err
	}

	bldr, err := MetadataBuilderFromBase(base, "")
	if err != nil {
		return nil, err
	}
	if schemas := base.Schemas(); len(schemas) > 0 {
		lastSchemaID := schemas[0].ID
		for _, s := range schemas[1:] {
			lastSchemaID = max(lastSchemaID, s.ID)
		}
		bldr.lastAddedSchemaID = &lastSchemaID
	}
	if specs := base.PartitionSpecs(); len(specs) > 0 {
		lastSpecID := specs[0].ID()
		for _, sp := range specs[1:] {
			lastSpecID = max(lastSpecID, sp.ID())
		}
		bldr.lastAddedPartitionID = &lastSpecID
	}
	if orders := base.SortOrders(); len(orders) > 0 {
		lastOrderID := orders[0].OrderID()
		for _, o := range orders[1:] {
			lastOrderID = max(lastOrderID, o.OrderID())
		}
		bldr.lastAddedSortOrderID = &lastOrderID
	}

	for _, u := range localUpdates {
		if err := u.Apply(bldr); err != nil {
			return nil, err
		}
	}

	return bldr.Build()
}
