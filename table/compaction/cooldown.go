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

package compaction

import (
	"fmt"
	"time"

	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/internal"
	"github.com/artie-labs/iceberg-go/table"
	tblutils "github.com/artie-labs/iceberg-go/table/internal"
)

func (cfg Config) cooldownEnabled() bool {
	return cfg.MinFileAge != 0 || cfg.MinPartitionIdleAge != 0
}

// filterHot runs before candidate selection: even a right-sized file can
// keep a partition active. tasks is the planner's private whole-file copy.
func (cfg Config) filterHot(tasks []table.FileScanTask, snapshots []table.Snapshot, now time.Time, plan *Plan) ([]table.FileScanTask, error) {
	if len(snapshots) == 0 || now.IsZero() {
		return nil, fmt.Errorf("%w: compaction age filters require snapshot history and a planning time", table.ErrInvalidOperation)
	}
	timestamps := make(map[int64]int64, len(snapshots))
	for _, snapshot := range snapshots {
		timestamps[snapshot.SnapshotID] = snapshot.TimestampMs
	}
	fileCutoff := now.Add(-cfg.MinFileAge).UnixMilli()
	partitionCutoff := now.Add(-cfg.MinPartitionIdleAge).UnixMilli()
	hot := make([]bool, len(tasks))
	var keys []string
	var partitions map[string]bool
	if cfg.MinPartitionIdleAge > 0 {
		keys = make([]string, len(tasks))
		partitions = make(map[string]bool)
	}
	for i, task := range tasks {
		latest, err := lastAddition(task, timestamps)
		if err != nil {
			return nil, err
		}
		hot[i] = cfg.MinFileAge > 0 && latest > fileCutoff
		if keys != nil {
			key, err := tblutils.CanonicalPartitionKey(task.File.SpecID(), internal.BorrowedDataFilePartition(task.File))
			if err != nil {
				return nil, fmt.Errorf("%w: invalid partition for compaction data file %q: %v", table.ErrInvalidOperation, task.File.FilePath(), err)
			}
			keys[i] = key
			if latest > partitionCutoff {
				partitions[key] = true
			}
		}
	}

	cold := tasks[:0]
	for i, task := range tasks {
		if hot[i] || (keys != nil && partitions[keys[i]]) {
			plan.SkippedHotFiles++

			continue
		}
		cold = append(cold, task)
	}
	plan.SkippedHotPartitions = len(partitions)
	plan.SkippedFiles += plan.SkippedHotFiles

	return cold, nil
}

func lastAddition(task table.FileScanTask, timestamps map[int64]int64) (int64, error) {
	var latest int64
	for _, files := range [][]iceberg.DataFile{{task.File}, task.DeleteFiles, task.EqualityDeleteFiles, task.DeletionVectorFiles} {
		for _, file := range files {
			if source, ok := file.(interface{ AddedSnapshotID() (int64, bool) }); ok {
				// A v1 manifest with no adding snapshot inherits the -1 sentinel.
				if id, known := source.AddedSnapshotID(); known && id >= 0 {
					latest = max(latest, timestamps[id])

					continue
				}
			}

			return 0, fmt.Errorf("%w: missing adding snapshot for compaction input %q", table.ErrInvalidOperation, task.File.FilePath())
		}
	}

	return latest, nil
}
