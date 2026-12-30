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
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/internal/fileuri"
	"github.com/artie-labs/iceberg-go/internal/schemes"
	"github.com/artie-labs/iceberg-go/internal/uuid"
)

// ErrStagedCreatePreservationUnsupported is returned when requested metadata
// preservation cannot be faithfully committed through standard Iceberg REST
// CommitTable updates on top of the phase-1 staged table — for example, when
// the target metadata requires high-water marks above the highest present
// column/partition field ID, non-zero last-sequence-number or v3 next-row-id,
// non-sequential schema/spec/sort-order IDs, or when phase-1 server renumbering
// collides with the requested IDs. Such tables require catalog-side metadata
// creation (such as [NewStagedMetadataFromSource]) rather than standard
// two-phase REST updates.
var ErrStagedCreatePreservationUnsupported = errors.New("staged create preservation unsupported by standard REST updates")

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
	"signer.",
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
	"spark.hadoop.",
	"spark.sql.catalog.",
	"flink.hadoop.",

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

// credentialKeyTerms lists terms that mark a property as a credential wherever
// they appear in the key, so that engine-namespaced forms such as
// spark.hadoop.fs.s3a.secret.key are caught too. Keys are compared lowercase
// with separators removed. Dropping a harmless property that happens to match
// is preferred over copying a secret to another table.
var credentialKeyTerms = []string{
	"secret",
	"password",
	"passwd",
	"passphrase",
	"pwd",
	"credential",
	"token",
	"accesskey",
	"accountkey",
	"privatekey",
	"sharedkey",
	"apikey",
	"connectionstring",
	"jsonkey",
	"azuresas",
}

var propertyKeySeparators = strings.NewReplacer(".", "", "-", "", "_", "")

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
	setting := lower
	if strings.HasPrefix(lower, "write.") {
		// Per-column settings end in a column name, which may be "password".
		setting, _, _ = strings.Cut(lower, ".column.")
	}
	compact := propertyKeySeparators.Replace(setting)
	for _, term := range credentialKeyTerms {
		if strings.Contains(compact, term) {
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

// overlapLocation is a storage location normalized for overlap detection.
// Local locations have no scheme or authority.
type overlapLocation struct {
	scheme, authority string
	// resolved has ".", ".." and repeated slashes resolved, as file systems do.
	resolved string
	// literal is the path's other possible reading: object stores treat keys as
	// opaque strings, and a local //host/share may be a Windows network path.
	literal string
}

func (l overlapLocation) isEmpty() bool { return l.resolved == "" }

func (l overlapLocation) overlaps(other overlapLocation) bool {
	// An empty authority, as in hdfs:///db, means a configured default that may
	// be the other location's authority.
	if l.scheme != other.scheme ||
		(l.authority != other.authority && l.authority != "" && other.authority != "") {
		return false
	}

	return pathsOverlap(l.resolved, other.resolved) || pathsOverlap(l.literal, other.literal)
}

func pathsOverlap(a, b string) bool {
	a, b = strings.TrimRight(a, "/")+"/", strings.TrimRight(b, "/")+"/"

	return strings.HasPrefix(a, b) || strings.HasPrefix(b, a)
}

// normalizeLocationForOverlap maps spellings of the same storage location to
// one form. Schemes served by the same storage backend are equal, as are all
// local path and file URI forms. Where spellings are ambiguous it errs towards
// reporting an overlap, since a missed one lets two tables share files.
func normalizeLocationForOverlap(raw string) overlapLocation {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return overlapLocation{}
	}

	scheme, rest, ok := strings.Cut(trimmed, ":")
	scheme = strings.ToLower(scheme)
	switch {
	case ok && scheme == "file":
		return normalizeLocalLocation(fileURILocalPath(trimmed, rest))
	case !ok || len(scheme) < 2 || strings.ContainsAny(scheme, `/\`) || !strings.HasPrefix(rest, "/"):
		// No scheme, a Windows drive, or a colon inside a local path.
		return normalizeLocalLocation(trimmed)
	}

	backend := schemes.BackendFor(scheme)
	if scheme == "gcs" {
		backend = "gcs"
	}
	if backend != "" {
		// Object store URIs always name a bucket, so s3a:/bucket/key can only
		// mean s3a://bucket/key.
		rest = strings.TrimLeft(rest, "/")
	} else {
		backend = scheme
		rest = strings.TrimPrefix(rest, "//")
	}
	authority, key, _ := strings.Cut(rest, "/")

	return overlapLocation{
		scheme:    backend,
		authority: normalizeAuthority(backend, authority),
		resolved:  path.Clean("/" + key),
		literal:   "/" + key,
	}
}

// normalizeAuthority lowercases a URI authority and drops its port. For Azure
// it also reduces container@account.dfs.core.windows.net to container@account,
// because the dfs and blob endpoints serve the same data.
func normalizeAuthority(backend, authority string) string {
	authority = strings.ToLower(authority)
	if i := strings.LastIndexByte(authority, ':'); i >= 0 && strings.Trim(authority[i+1:], "0123456789") == "" {
		authority = authority[:i]
	}
	if container, host, ok := strings.Cut(authority, "@"); ok && backend == "azure" {
		account, _, _ := strings.Cut(host, ".")
		authority = container + "@" + account
	}

	return authority
}

// fileURILocalPath decodes a file URI as local file IO does.
func fileURILocalPath(uri, rest string) string {
	parsed, err := fileuri.Parse(uri)
	if err != nil {
		// Local IO rejects this URI too; compare its undecoded path.
		return "/" + strings.TrimLeft(rest, "/")
	}
	host := parsed.Host()
	if host != "" && !strings.EqualFold(host, "localhost") && !fileuri.IsWindowsDriveHost(host) {
		return `\\` + host + parsed.LocalPath(false)
	}

	return parsed.LocalPath(true)
}

// normalizeLocalLocation makes a local path absolute and cleans it. Windows
// drive and network paths are recognized on every host and compared
// case-insensitively.
func normalizeLocalLocation(p string) overlapLocation {
	if p == "" {
		return overlapLocation{}
	}
	if fileuri.IsWindowsDriveURIPath(p) {
		p = p[1:]
	}
	isNetwork := strings.HasPrefix(p, `\\`)
	if !isNetwork && !strings.HasPrefix(p, "/") && !fileuri.HasWindowsDrivePrefix(p) {
		if abs, err := filepath.Abs(p); err == nil {
			p = abs
		}
	}

	windows := strings.ToLower(strings.ReplaceAll(p, `\`, "/"))
	if fileuri.HasWindowsDrivePrefix(p) {
		// Clean below the drive, so that ".." cannot remove it.
		clean := windows[:2] + path.Clean("/"+windows[2:])

		return overlapLocation{resolved: clean, literal: clean}
	}
	loc := overlapLocation{resolved: path.Clean(p)}
	loc.literal = loc.resolved
	if strings.HasPrefix(windows, "//") {
		loc.literal = "/" + path.Clean(windows[1:])
		if isNetwork {
			loc.resolved = loc.literal
		}
	}

	return loc
}

// ValidateNonOverlappingLocation ensures that sourceLocation and destLocation
// are both non-empty and do not overlap: neither identical nor one a parent of
// the other. Different spellings of one location (scheme aliases such as
// s3/s3a, host case, trailing slashes, file URIs) count as the same location.
func ValidateNonOverlappingLocation(sourceLocation, destLocation string) error {
	return ValidateNonOverlappingLocations(sourceLocation, nil, destLocation, nil, true)
}

// ValidateNonOverlappingLocations ensures that none of the destination storage
// paths (destLocation plus any write.data.path / write.metadata.path /
// storage-path properties in destProps) overlap any of the source storage paths
// (sourceLocation plus any storage-path properties in sourceProps).
// sourceLocation must be non-empty, as an overlap cannot be ruled out without
// it. When requireDestLocation is true, destLocation must be non-empty too.
func ValidateNonOverlappingLocations(
	sourceLocation string,
	sourceProps iceberg.Properties,
	destLocation string,
	destProps iceberg.Properties,
	requireDestLocation bool,
) error {
	if normalizeLocationForOverlap(sourceLocation).isEmpty() {
		return fmt.Errorf("%w: source location must be non-empty", iceberg.ErrInvalidArgument)
	}
	if requireDestLocation && normalizeLocationForOverlap(destLocation).isEmpty() {
		return fmt.Errorf("%w: destination location must be non-empty", iceberg.ErrInvalidArgument)
	}

	type labeledPath struct {
		label string
		raw   string
		norm  overlapLocation
	}
	collect := func(baseLabel, base string, props iceberg.Properties) []labeledPath {
		paths := make([]labeledPath, 0, 1+len(locationPropertyKeys))
		if norm := normalizeLocationForOverlap(base); !norm.isEmpty() {
			paths = append(paths, labeledPath{label: baseLabel, raw: base, norm: norm})
		}
		for _, k := range locationPropertyKeys {
			if v := props[k]; v != "" {
				if norm := normalizeLocationForOverlap(v); !norm.isEmpty() {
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
			if s.norm.overlaps(d.norm) {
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
// If unset or the zero UUID, a new random UUID is generated.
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

// WithPreservedLastColumnID sets the minimum last-column-id high-water mark. A
// value below the highest field ID in use has no effect.
func WithPreservedLastColumnID(id int) PreserveMetadataOption {
	return func(cfg *preserveMetadataCfg) {
		cfg.lastColumnID = &id
	}
}

// WithPreservedLastPartitionID sets the minimum last-partition-id high-water
// mark. A value below the highest partition field ID in use has no effect.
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
	if tableUUID == (uuid.UUID{}) {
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
	builder.preserving = true
	if err := builder.SetUUID(tableUUID); err != nil {
		return nil, err
	}

	for _, s := range sortedSchemas {
		if err := builder.addSchema(s, nil, true); err != nil {
			return nil, err
		}
	}
	if err := builder.SetCurrentSchemaID(sc.ID); err != nil {
		return nil, err
	}
	// The setters reject negative marks, and marks below the IDs in use, which
	// are only a minimum here.
	if id := cfg.lastColumnID; id != nil && (*id < 0 || *id > builder.lastColumnId) {
		if err := builder.SetLastColumnID(*id); err != nil {
			return nil, err
		}
	}

	// The default spec must fit the current schema, not just a historical one.
	// Only void fields may outlive their source column.
	for _, f := range defaultSpec.Fields() {
		if _, isVoid := f.Transform.(iceberg.VoidTransform); isVoid {
			continue
		}
		if err := checkPartitionFieldFits(f, builder.CurrentSchema()); err != nil {
			return nil, fmt.Errorf("default partition spec is not compatible with current schema: %w", err)
		}
	}
	for i := range sortedSpecs {
		sp := sortedSpecs[i]
		for _, f := range sp.Fields() {
			// An ID assigned here could be one that a later spec or a dropped
			// partition field already used.
			if f.FieldID == 0 {
				return nil, fmt.Errorf("%w: partition field %q in spec %d has no field ID", iceberg.ErrInvalidArgument, f.Name, sp.ID())
			}
		}
		if err := builder.AddPartitionSpecPreservingID(&sp); err != nil {
			return nil, err
		}
	}
	if err := builder.SetDefaultSpecID(defaultSpec.ID()); err != nil {
		return nil, err
	}
	if id := cfg.lastPartitionID; id != nil && (*id < 0 || *id > *builder.lastPartitionID) {
		if err := builder.SetLastPartitionID(*id); err != nil {
			return nil, err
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
//
// The format version is the source's unless opts raise it. As in
// [NewMetadataPreservingIDs], [WithPreservedFormatVersion] takes precedence over
// a format-version property.
func NewStagedMetadataFromSource(source Metadata, destLocation string, opts ...PreserveMetadataOption) (Metadata, error) {
	if source == nil {
		return nil, fmt.Errorf("%w: source metadata is nil", iceberg.ErrInvalidArgument)
	}

	var cfg preserveMetadataCfg
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	props := FilterCompatibleProperties(source.Properties())
	maps.Copy(props, cfg.extraProps)

	formatVersion := source.FormatVersion()
	if v, ok := props[PropertyFormatVersion]; ok {
		ver, err := strconv.Atoi(v)
		if err != nil {
			return nil, fmt.Errorf("%w: %s", iceberg.ErrInvalidFormatVersion, v)
		}
		formatVersion = ver
		delete(props, PropertyFormatVersion)
	}
	if cfg.formatVersion != nil {
		formatVersion = *cfg.formatVersion
	}
	if formatVersion < source.FormatVersion() {
		return nil, fmt.Errorf("%w: downgrading format version from %d to %d is not allowed",
			iceberg.ErrInvalidArgument, source.FormatVersion(), formatVersion)
	}

	tableUUID := cfg.tableUUID
	if tableUUID == (uuid.UUID{}) {
		tableUUID = uuid.New()
	}
	if source.TableUUID() != (uuid.UUID{}) && tableUUID == source.TableUUID() {
		return nil, fmt.Errorf("%w: destination table UUID must differ from source table UUID %s",
			iceberg.ErrInvalidArgument, source.TableUUID())
	}

	if err := ValidateNonOverlappingLocations(source.Location(), source.Properties(), destLocation, props, true); err != nil {
		return nil, err
	}
	// Store the location without surrounding spaces and trailing slashes, but
	// keep the slashes of a root such as "/" or "file:///".
	destLocation = strings.TrimSpace(destLocation)
	if trimmed := strings.TrimRight(destLocation, "/"); trimmed != "" && !strings.HasSuffix(trimmed, ":") {
		destLocation = trimmed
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
		destLocation,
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
// next-row-id) nor non-sequential schema/spec/sort-order IDs. Nor can they
// recreate equal schemas, specs, or sort orders under different IDs, since
// a server may reuse the first match, or a spec or sort order whose source
// columns are not all in one remaining schema. The updates are still returned
// for such metadata, but replaying them fails or gives different IDs, so callers
// targeting a REST catalog must validate parity via
// [ValidateStagedCreateRESTPreservation] and [VerifyStagedCreateRESTParity].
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

// ValidateStagedCreateRESTPreservation validates that target can be faithfully
// materialized through standard Iceberg REST CommitTable updates without losing
// high-water marks or renumbering schema, partition spec, or sort order IDs.
//
// It returns [ErrStagedCreatePreservationUnsupported] if target requires:
//   - last-column-id strictly greater than the highest field ID across schemas
//     (deprecated add-schema.last-column-id is ignored by standard REST servers),
//   - last-partition-id strictly greater than the highest partition field ID
//     across specs (or above PartitionDataIDStart-1 for unpartitioned tables),
//   - non-zero last-sequence-number (v2+) or non-zero next-row-id (v3+),
//   - non-sequential schema IDs (not 0..N-1), partition spec IDs (not 0..M-1),
//     or sort order IDs (unsorted != 0 or sorted not 1..K),
//   - equal schemas, partition specs, or sort orders under different IDs,
//   - snapshots, refs, or statistics, or
//   - anything else that replaying [StagedCreateUpdatesFromMetadata] onto empty
//     metadata does not reproduce, such as a partition spec or sort order whose
//     source columns are not all in one schema.
func ValidateStagedCreateRESTPreservation(target Metadata) error {
	if target == nil {
		return fmt.Errorf("%w: target metadata is nil", iceberg.ErrInvalidArgument)
	}

	if err := rejectTableState(target); err != nil {
		return err
	}

	schemas := target.Schemas()
	slices.SortFunc(schemas, func(a, b *iceberg.Schema) int {
		return cmp.Compare(a.ID, b.ID)
	})
	maxFieldID := 0
	schemaIDs := make(map[string]int, len(schemas))
	for i, s := range schemas {
		if s.ID != i {
			return fmt.Errorf("%w: non-sequential schema ID %d (expected %d) cannot be preserved via standard REST add-schema updates",
				ErrStagedCreatePreservationUnsupported, s.ID, i)
		}
		content, err := schemaContent(s)
		if err != nil {
			return err
		}
		if earlier, ok := schemaIDs[content]; ok {
			return fmt.Errorf("%w: schemas %d and %d are equal, so a server may merge them",
				ErrStagedCreatePreservationUnsupported, earlier, s.ID)
		}
		schemaIDs[content] = s.ID
		maxFieldID = max(maxFieldID, s.HighestFieldID())
	}
	if target.LastColumnID() > maxFieldID {
		return fmt.Errorf("%w: last-column-id %d exceeds highest schema field ID %d (deprecated add-schema.last-column-id is ignored by standard REST servers)",
			ErrStagedCreatePreservationUnsupported, target.LastColumnID(), maxFieldID)
	}

	specs := target.PartitionSpecs()
	slices.SortFunc(specs, func(a, b iceberg.PartitionSpec) int {
		return cmp.Compare(a.ID(), b.ID())
	})
	maxPartFieldID := iceberg.PartitionDataIDStart - 1
	for i, sp := range specs {
		if sp.ID() != i {
			return fmt.Errorf("%w: non-sequential partition spec ID %d (expected %d) cannot be preserved via standard REST add-spec updates",
				ErrStagedCreatePreservationUnsupported, sp.ID(), i)
		}
		// The replay below keeps such specs apart because it also compares IDs, but
		// a server may match on the fields alone.
		for _, earlier := range specs[:i] {
			if sp.CompatibleWith(&earlier) {
				return fmt.Errorf("%w: partition specs %d and %d have the same fields, so a server may merge them",
					ErrStagedCreatePreservationUnsupported, earlier.ID(), sp.ID())
			}
		}
		maxPartFieldID = max(maxPartFieldID, sp.LastAssignedFieldID())
	}
	if lastPartID := target.LastPartitionSpecID(); lastPartID != nil && *lastPartID > maxPartFieldID {
		return fmt.Errorf("%w: last-partition-id %d exceeds highest partition field ID %d across specs",
			ErrStagedCreatePreservationUnsupported, *lastPartID, maxPartFieldID)
	}

	orders := target.SortOrders()
	slices.SortFunc(orders, func(a, b SortOrder) int {
		return cmp.Compare(a.OrderID(), b.OrderID())
	})
	nextSortedID := UnsortedSortOrderID + 1
	for _, o := range orders {
		if o.IsUnsorted() {
			if o.OrderID() != UnsortedSortOrderID {
				return fmt.Errorf("%w: unsorted sort order ID %d must be %d",
					ErrStagedCreatePreservationUnsupported, o.OrderID(), UnsortedSortOrderID)
			}

			continue
		}
		if o.OrderID() != nextSortedID {
			return fmt.Errorf("%w: non-sequential sort order ID %d (expected %d) cannot be preserved via standard REST add-sort-order updates",
				ErrStagedCreatePreservationUnsupported, o.OrderID(), nextSortedID)
		}
		nextSortedID++
	}

	if target.FormatVersion() >= 2 && target.LastSequenceNumber() > 0 {
		return fmt.Errorf("%w: non-zero last-sequence-number %d cannot be preserved via standard REST staged-create updates",
			ErrStagedCreatePreservationUnsupported, target.LastSequenceNumber())
	}
	if target.FormatVersion() >= minFormatVersionRowLineage && target.NextRowID() > 0 {
		return fmt.Errorf("%w: non-zero next-row-id %d cannot be preserved via standard REST staged-create updates",
			ErrStagedCreatePreservationUnsupported, target.NextRowID())
	}

	encoded, err := json.Marshal(StagedCreateUpdatesFromMetadata(target))
	if err != nil {
		return fmt.Errorf("%w: encoding staged-create updates failed: %w", ErrStagedCreatePreservationUnsupported, err)
	}
	_, err = verifyReplayFromEmpty(target, encoded)

	return err
}

// VerifyStagedCreateRESTParity validates target against standard REST update
// constraints and replays the JSON-encoded phase2Updates using standard
// (non-preserving) Iceberg update semantics on BOTH phase1Base (when non-nil,
// modeling servers that apply assert-create commits onto the phase-1 staged
// table) and an empty metadata builder (modeling servers that build from empty
// on assert-create).
//
// If any schema (ID, field IDs, nested structure, defaults, identifiers),
// partition spec (ID, field IDs, source IDs, transforms), sort order (ID,
// fields), current/default ID, format version, UUID, location, encryption key,
// high-water mark, or target property differs from target, it fails closed with
// [ErrStagedCreatePreservationUnsupported]. On success it returns the metadata
// replayed onto phase1Base, or onto empty metadata when phase1Base is nil.
//
// phase2Updates must only recreate target: adding snapshots, refs, or
// statistics in the same commit is rejected.
func VerifyStagedCreateRESTParity(phase1Base, target Metadata, phase2Updates []Update) (Metadata, error) {
	if err := ValidateStagedCreateRESTPreservation(target); err != nil {
		return nil, err
	}

	encoded, err := json.Marshal(phase2Updates)
	if err != nil {
		return nil, fmt.Errorf("%w: encoding phase-2 updates failed: %w", ErrStagedCreatePreservationUnsupported, err)
	}

	replayFromEmpty, err := verifyReplayFromEmpty(target, encoded)
	if err != nil {
		return nil, err
	}

	if phase1Base == nil {
		return replayFromEmpty, nil
	}

	bldr, err := MetadataBuilderFromBase(phase1Base, "")
	if err != nil {
		return nil, err
	}
	// Schema reuse during the replay is stricter than a server's: it depends on
	// the order of identifier field IDs. Start from the replayed form of schemas
	// that phase 1 already created with the same content.
	for i, s := range bldr.schemaList {
		for _, replayed := range replayFromEmpty.Schemas() {
			if schemasEqualForParity(replayed, s) {
				bldr.schemaList[i] = replayed
			}
		}
	}
	bldr.schemaIndex = buildSchemaIndex(bldr.schemaList)
	replayOnBase, err := replayWireUpdates(bldr, encoded)
	if err != nil {
		return nil, fmt.Errorf("%w: replaying updates onto phase-1 staged metadata failed: %w",
			ErrStagedCreatePreservationUnsupported, err)
	}
	if err := assertPreservedMetadataParity(target, replayOnBase, false); err != nil {
		return nil, fmt.Errorf("%w: phase-1 staged metadata parity mismatch: %w",
			ErrStagedCreatePreservationUnsupported, err)
	}
	if err := rejectTableState(replayOnBase); err != nil {
		return nil, fmt.Errorf("phase-1 staged metadata: %w", err)
	}

	return replayOnBase, nil
}

// VerifyCommittedPreservedMetadata verifies that the table metadata returned by
// a catalog after phase-2 commit matches the expected preserved target metadata
// across format version, UUID, location, schemas (IDs and field IDs), partition
// specs, sort orders, high-water marks, encryption keys, and properties.
// committed may have extra properties; snapshots and refs are not compared.
// Callers that commit the staged-create updates themselves should call this on
// the server's response to detect a catalog that silently renumbered IDs.
func VerifyCommittedPreservedMetadata(expected, committed Metadata) error {
	if expected == nil || committed == nil {
		return fmt.Errorf("%w: expected and committed metadata are required", ErrStagedCreatePreservationUnsupported)
	}
	if err := assertPreservedMetadataParity(expected, committed, false); err != nil {
		return fmt.Errorf("%w: committed metadata parity mismatch: %w",
			ErrStagedCreatePreservationUnsupported, err)
	}

	return nil
}

func verifyReplayFromEmpty(target Metadata, encodedUpdates []byte) (Metadata, error) {
	bldr, err := NewMetadataBuilder(1)
	if err != nil {
		return nil, err
	}
	replayed, err := replayWireUpdates(bldr, encodedUpdates)
	if err != nil {
		return nil, fmt.Errorf("%w: replaying updates from empty metadata failed: %w",
			ErrStagedCreatePreservationUnsupported, err)
	}
	if err := assertPreservedMetadataParity(target, replayed, true); err != nil {
		return nil, fmt.Errorf("%w: empty-base replay mismatch: %w",
			ErrStagedCreatePreservationUnsupported, err)
	}
	if err := rejectTableState(replayed); err != nil {
		return nil, err
	}

	return replayed, nil
}

// rejectTableState fails if meta has state beyond the table definition, which
// staged-create updates do not carry.
func rejectTableState(meta Metadata) error {
	refs := 0
	for range meta.Refs() {
		refs++
	}
	stats := len(slices.Collect(meta.Statistics())) + len(slices.Collect(meta.PartitionStatistics()))
	if snapshots := len(meta.Snapshots()); snapshots+refs+stats > 0 {
		return fmt.Errorf("%w: %d snapshots, %d refs, and %d statistics files cannot be part of a staged create",
			ErrStagedCreatePreservationUnsupported, snapshots, refs, stats)
	}

	return nil
}

func replayWireUpdates(bldr *MetadataBuilder, encodedUpdates []byte) (Metadata, error) {
	var decoded Updates
	if err := json.Unmarshal(encodedUpdates, &decoded); err != nil {
		return nil, err
	}
	for _, u := range decoded {
		if err := u.Apply(bldr); err != nil {
			return nil, err
		}
	}

	return bldr.Build()
}

// schemaContent returns a JSON form of s that is the same for equivalent
// schemas: it ignores the ID, the order of identifier field IDs, how numbers in
// defaults are written, and explicit geometry and geography type defaults.
func schemaContent(s *iceberg.Schema) (string, error) {
	identifiers := s.IdentifierFieldIDs()
	slices.Sort(identifiers)
	content, err := json.Marshal(iceberg.NewSchemaWithIdentifiers(0, identifiers, s.Fields()...))
	if err == nil {
		decoder := json.NewDecoder(bytes.NewReader(content))
		decoder.UseNumber()
		var value any
		if err = decoder.Decode(&value); err == nil {
			content, err = json.Marshal(normalizeSchemaJSON(value, false))
		}
	}
	if err != nil {
		return "", fmt.Errorf("%w: encoding schema %d failed: %w", ErrStagedCreatePreservationUnsupported, s.ID, err)
	}

	return string(content), nil
}

// normalizeSchemaJSON normalizes numbers and geo type names in decoded schema
// JSON. Strings inside a column default are data, so they are left alone.
func normalizeSchemaJSON(value any, inDefault bool) any {
	switch v := value.(type) {
	case map[string]any:
		for key, element := range v {
			if name, ok := element.(string); ok && !inDefault && slices.Contains([]string{"type", "element", "key", "value"}, key) {
				v[key] = normalizeGeoTypeName(name)
			} else {
				v[key] = normalizeSchemaJSON(element, inDefault || key == "initial-default" || key == "write-default")
			}
		}
	case []any:
		for i, element := range v {
			v[i] = normalizeSchemaJSON(element, inDefault)
		}
	case json.Number:
		// 256 bits keeps every long distinct, unlike float64. Formatting a huge
		// exponent takes seconds, so keep the text of numbers beyond any double.
		f, _, err := big.ParseFloat(v.String(), 10, 256, big.ToNearestEven)
		if err == nil && !f.IsInf() && max(f.MantExp(nil), -f.MantExp(nil)) <= 2048 {
			return json.Number(f.Text('g', -1))
		}
	}

	return value
}

// normalizeGeoTypeName removes the default algorithm and CRS from the name of a
// geometry or geography type, such as "geography(OGC:CRS84, spherical)".
func normalizeGeoTypeName(name string) string {
	if strings.HasPrefix(name, "geography(") {
		name = strings.Replace(name, ", spherical)", ")", 1)
	}
	switch name {
	case "geometry(" + iceberg.DefaultGeoCRS + ")":
		return "geometry"
	case "geography(" + iceberg.DefaultGeoCRS + ")":
		return "geography"
	}

	return name
}

func schemasEqualForParity(a, b *iceberg.Schema) bool {
	if a.ID != b.ID {
		return false
	}
	aContent, errA := schemaContent(a)
	bContent, errB := schemaContent(b)

	return errA == nil && errB == nil && aContent == bContent
}

func assertPreservedMetadataParity(want, got Metadata, exactProps bool) error {
	if want.FormatVersion() != got.FormatVersion() {
		return fmt.Errorf("format-version mismatch: want %d, got %d", want.FormatVersion(), got.FormatVersion())
	}
	if want.TableUUID() != got.TableUUID() {
		return fmt.Errorf("table-uuid mismatch: want %s, got %s", want.TableUUID(), got.TableUUID())
	}
	if want.Location() != got.Location() {
		return fmt.Errorf("location mismatch: want %q, got %q", want.Location(), got.Location())
	}

	// Schemas parity (exact set, IDs, field IDs, nested types, identifiers, defaults, current ID).
	wantSchemas := want.Schemas()
	gotSchemas := got.Schemas()
	if len(wantSchemas) != len(gotSchemas) {
		return fmt.Errorf("schema count mismatch: want %d, got %d (fields renumbered or equal schemas merged)",
			len(wantSchemas), len(gotSchemas))
	}
	slices.SortFunc(wantSchemas, func(a, b *iceberg.Schema) int { return cmp.Compare(a.ID, b.ID) })
	slices.SortFunc(gotSchemas, func(a, b *iceberg.Schema) int { return cmp.Compare(a.ID, b.ID) })
	for i := range wantSchemas {
		if !schemasEqualForParity(wantSchemas[i], gotSchemas[i]) {
			return fmt.Errorf("schema at index %d mismatch: want ID %d, got ID %d",
				i, wantSchemas[i].ID, gotSchemas[i].ID)
		}
	}
	if want.CurrentSchema().ID != got.CurrentSchema().ID {
		return fmt.Errorf("current-schema-id mismatch: want %d, got %d", want.CurrentSchema().ID, got.CurrentSchema().ID)
	}

	// Partition specs parity (exact set, spec IDs, field IDs, source IDs, transforms, default spec ID).
	wantSpecs := want.PartitionSpecs()
	gotSpecs := got.PartitionSpecs()
	if len(wantSpecs) != len(gotSpecs) {
		return fmt.Errorf("partition spec count mismatch: want %d, got %d", len(wantSpecs), len(gotSpecs))
	}
	slices.SortFunc(wantSpecs, func(a, b iceberg.PartitionSpec) int { return cmp.Compare(a.ID(), b.ID()) })
	slices.SortFunc(gotSpecs, func(a, b iceberg.PartitionSpec) int { return cmp.Compare(a.ID(), b.ID()) })
	for i := range wantSpecs {
		if !wantSpecs[i].Equals(gotSpecs[i]) {
			return fmt.Errorf("partition spec at index %d mismatch: want %s, got %s",
				i, wantSpecs[i].String(), gotSpecs[i].String())
		}
	}
	if want.DefaultPartitionSpec() != got.DefaultPartitionSpec() {
		return fmt.Errorf("default-spec-id mismatch: want %d, got %d",
			want.DefaultPartitionSpec(), got.DefaultPartitionSpec())
	}

	// Sort orders parity (exact set, order IDs, fields, default sort order ID).
	wantOrders := want.SortOrders()
	gotOrders := got.SortOrders()
	if len(wantOrders) != len(gotOrders) {
		return fmt.Errorf("sort order count mismatch: want %d, got %d", len(wantOrders), len(gotOrders))
	}
	slices.SortFunc(wantOrders, func(a, b SortOrder) int { return cmp.Compare(a.OrderID(), b.OrderID()) })
	slices.SortFunc(gotOrders, func(a, b SortOrder) int { return cmp.Compare(a.OrderID(), b.OrderID()) })
	for i := range wantOrders {
		if !wantOrders[i].Equals(gotOrders[i]) {
			return fmt.Errorf("sort order at index %d mismatch: want ID %d, got ID %d",
				i, wantOrders[i].OrderID(), gotOrders[i].OrderID())
		}
	}
	if want.DefaultSortOrder() != got.DefaultSortOrder() {
		return fmt.Errorf("default-sort-order-id mismatch: want %d, got %d",
			want.DefaultSortOrder(), got.DefaultSortOrder())
	}

	// High-water marks parity.
	if want.LastColumnID() != got.LastColumnID() {
		return fmt.Errorf("last-column-id mismatch: want %d, got %d", want.LastColumnID(), got.LastColumnID())
	}
	wantLP := partitionFieldIDFloor(want.LastPartitionSpecID(), want.PartitionSpecs())
	gotLP := partitionFieldIDFloor(got.LastPartitionSpecID(), got.PartitionSpecs())
	if wantLP != gotLP {
		return fmt.Errorf("last-partition-id mismatch: want %d, got %d", wantLP, gotLP)
	}
	if want.LastSequenceNumber() != got.LastSequenceNumber() {
		return fmt.Errorf("last-sequence-number mismatch: want %d, got %d",
			want.LastSequenceNumber(), got.LastSequenceNumber())
	}
	if want.NextRowID() != got.NextRowID() {
		return fmt.Errorf("next-row-id mismatch: want %d, got %d", want.NextRowID(), got.NextRowID())
	}

	// Properties parity.
	wantProps := want.Properties()
	gotProps := got.Properties()
	if exactProps {
		if !maps.Equal(wantProps, gotProps) {
			return errors.New("table properties mismatch")
		}
	} else {
		for k, v := range wantProps {
			if gotV, ok := gotProps[k]; !ok || gotV != v {
				// Leave out the values, which may be credentials.
				return fmt.Errorf("table property %q mismatch", k)
			}
		}
	}

	// v3 Encryption keys parity.
	if want.FormatVersion() >= 3 {
		wantKeys := slices.Collect(want.EncryptionKeys())
		gotKeys := slices.Collect(got.EncryptionKeys())
		if len(wantKeys) != len(gotKeys) {
			return fmt.Errorf("encryption key count mismatch: want %d, got %d", len(wantKeys), len(gotKeys))
		}
		slices.SortFunc(wantKeys, func(a, b EncryptionKey) int { return cmp.Compare(a.KeyID, b.KeyID) })
		slices.SortFunc(gotKeys, func(a, b EncryptionKey) int { return cmp.Compare(a.KeyID, b.KeyID) })
		for i := range wantKeys {
			if !wantKeys[i].Equals(gotKeys[i]) {
				return fmt.Errorf("encryption key %q mismatch", wantKeys[i].KeyID)
			}
		}
	}

	return nil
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
// replay agree even when the current/default ID is not the highest ID. The
// updates are applied as decoded from JSON, so anything they do not serialize is
// ignored, as it would be by a server.
func ApplyStagedUpdates(base Metadata, stagedUpdates []Update) (Metadata, error) {
	if base == nil {
		return nil, fmt.Errorf("%w: base metadata is nil", iceberg.ErrInvalidArgument)
	}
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
