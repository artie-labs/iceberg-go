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
	"github.com/artie-labs/iceberg-go"
	tableinternal "github.com/artie-labs/iceberg-go/table/internal"
)

// maxPrunedPartitionsPerSpec caps the partitions OR-ed into one manifest filter; above it the spec's manifests are all read.
const maxPrunedPartitionsPerSpec = 256

// deleteTargets selects the deletion vectors and position deletes that can apply to a set of data files.
// Like Java's DeleteFileIndex with a PartitionSet, it relies on a position delete or deletion vector having
// the spec and partition of its data file, as the spec requires. A deletion vector stamped with another spec or
// partition is not found, so a delete writes a second live deletion vector for its file. Whenever a check is
// inconclusive, it keeps the manifest or entry.
type deleteTargets struct {
	meta       *MetadataBuilder
	paths      map[string]struct{}
	partitions map[string]struct{}        // canonicalPartitionKey of each target
	unkeyed    map[int32]struct{}         // specs with a target partition that has no canonical key
	bySpec     map[int32][]map[int]any    // distinct target partitions per spec
	evals      map[int32]manifestFilterFn // nil keeps every manifest of the spec
}

type manifestFilterFn = func(iceberg.ManifestFile) (bool, error)

func newDeleteTargets(meta *MetadataBuilder, files []iceberg.DataFile) *deleteTargets {
	t := &deleteTargets{
		meta:       meta,
		paths:      make(map[string]struct{}, len(files)),
		partitions: make(map[string]struct{}),
		unkeyed:    make(map[int32]struct{}),
		bySpec:     make(map[int32][]map[int]any),
		evals:      make(map[int32]manifestFilterFn),
	}
	for _, f := range files {
		t.paths[f.FilePath()] = struct{}{}
		specID, partition := f.SpecID(), dataFilePartition(f)
		key, err := canonicalPartitionKey(specID, partition)
		if err != nil {
			t.unkeyed[specID] = struct{}{}
		} else if _, seen := t.partitions[key]; seen {
			continue
		} else {
			t.partitions[key] = struct{}{}
		}
		t.bySpec[specID] = append(t.bySpec[specID], partition)
	}

	return t
}

// mayContain reports whether a delete manifest may hold deletes for a target.
func (t *deleteTargets) mayContain(m iceberg.ManifestFile) bool {
	specID := m.PartitionSpecID()
	spec, err := t.meta.GetSpecByID(int(specID))
	if err != nil || spec == nil || spec.IsUnpartitioned() {
		return true
	}
	partitions, ok := t.bySpec[specID]
	if !ok {
		return false
	}
	eval, ok := t.evals[specID]
	if !ok {
		eval = t.manifestFilter(*spec, partitions)
		t.evals[specID] = eval
	}
	if eval == nil {
		return true
	}
	use, err := eval(m)

	return err != nil || use
}

func (t *deleteTargets) manifestFilter(spec iceberg.PartitionSpec, partitions []map[int]any) manifestFilterFn {
	if len(partitions) > maxPrunedPartitionsPerSpec {
		return nil
	}
	schema := t.meta.CurrentSchema()
	rowFilter, err := tableinternal.BuildPartitionMatchPredicate(spec, schema, partitions)
	if err != nil {
		return nil
	}
	partitionFilter, err := newInclusiveProjection(schema, spec, true)(rowFilter)
	if err != nil {
		return nil
	}
	eval, err := newManifestEvaluator(spec, schema, partitionFilter, true)
	if err != nil {
		return nil
	}

	return eval
}

// applies reports whether a live delete file may apply to a target. Equality deletes never do: the caller
// only needs deletion vectors and position deletes.
func (t *deleteTargets) applies(df iceberg.DataFile) bool {
	switch df.ContentType() {
	case iceberg.EntryContentEqDeletes:
		return false
	case iceberg.EntryContentPosDeletes:
	default:
		return true
	}
	if path := referencedDataFilePath(df); path != "" {
		_, ok := t.paths[path]

		return ok
	}
	if _, ok := t.unkeyed[df.SpecID()]; ok {
		return true
	}
	key, err := canonicalPartitionKey(df.SpecID(), dataFilePartition(df))
	if err != nil {
		return true
	}
	_, ok := t.partitions[key]

	return ok
}
