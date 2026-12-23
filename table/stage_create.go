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
	"fmt"
	"path"
	"path/filepath"
	"strings"

	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/internal/fileuri"
	"github.com/artie-labs/iceberg-go/internal/schemes"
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
