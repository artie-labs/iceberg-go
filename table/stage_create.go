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
	"strings"

	"github.com/artie-labs/iceberg-go"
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
