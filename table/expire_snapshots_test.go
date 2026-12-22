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
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestExpireSnapshotsMetadataOnlyOptionValidationAndHelpers(t *testing.T) {
	t.Run("DeletionCandidates Empty and AllFiles are deduplicated and sorted", func(t *testing.T) {
		var empty DeletionCandidates
		assert.True(t, empty.Empty())
		assert.Nil(t, empty.AllFiles())

		c := DeletionCandidates{
			ExpiredSnapshotIDs: []int64{1, 2},
			DataFiles:          []string{"s3://b/d2.parquet", "s3://b/d1.parquet"},
			DeleteFiles:        []string{"s3://b/del1.parquet"},
			ManifestFiles:      []string{"s3://b/m1.avro"},
			ManifestListFiles:  []string{"s3://b/ml1.avro"},
			StatisticsFiles:    []string{"s3://b/s1.puffin"},
			MetadataFiles:      []string{"s3://b/v0.metadata.json", "s3://b/d1.parquet", ""},
		}
		assert.False(t, c.Empty())
		assert.Equal(t, []string{
			"s3://b/d1.parquet",
			"s3://b/d2.parquet",
			"s3://b/del1.parquet",
			"s3://b/m1.avro",
			"s3://b/ml1.avro",
			"s3://b/s1.puffin",
			"s3://b/v0.metadata.json",
		}, c.AllFiles())
	})
}
