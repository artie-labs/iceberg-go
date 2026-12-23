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

package table_test

import (
	"maps"
	"os"
	"testing"

	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFilterCompatibleProperties(t *testing.T) {
	kept := iceberg.Properties{
		table.DefaultNameMappingKey: "[]",
		table.ParquetCompressionKey: "zstd",
		"encryption.key-id":         "k1",
		"team":                      "data",
		table.MetricsModeColumnConfPrefix + ".password": "none",
	}
	in := maps.Clone(kept)
	for _, k := range []string{
		"",
		// Reserved and exact keys.
		table.PropertyFormatVersion, table.PropertyUUID, table.WriteDataPathKey,
		"write.object-storage.path", "write.folder-storage.path", "owner", "Token",
		// Prefixes.
		"s3.endpoint", "client.region", "rest.uri", "maintenance.last-run", "_private",
		// Credentials nested under other namespaces.
		"spark.hadoop.fs.s3a.secret.key", "spark.hadoop.fs.s3a.endpoint",
		"spark.sql.catalog.prod.uri", "my.fs.s3a.access.key", "my.fs.azure.account.key.acct",
		"custom.db_password", "custom.clientSecret", "custom.session-token", "custom.api_key",
		"my.fs.azure.sas.container.acct", "my.gcs.jsonkey", "custom.pwd",
		"signer.uri", "signer.endpoint",
	} {
		in[k] = "x"
	}

	assert.Equal(t, kept, table.FilterCompatibleProperties(in))
	assert.Contains(t, in, "s3.endpoint", "input must not be modified")
	assert.NotNil(t, table.FilterCompatibleProperties(nil))
}

func TestValidateNonOverlappingLocation_Spellings(t *testing.T) {
	for _, tc := range []struct{ name, src, dst string }{
		{"oss alias", "s3://b/db/t", "oss://b/db/t/x"},
		{"single slash object store", "s3://b/db/t", "s3a:/b/db/t"},
		{"azure endpoints", "abfss://c@acct.dfs.core.windows.net/t", "wasbs://c@acct.blob.core.windows.net/t"},
		{"port", "hdfs://nn:8020/db/t", "hdfs://nn/db/t"},
		{"bucket root", "s3://b", "s3://b/db/t"},
		{"literal parent segment", "s3://b/db/t", "s3://b/db/t/../u"},
		{"resolved parent segment", "s3://b/db/t", "s3://b/db/u/../t"},
		{"repeated slash", "s3://b/db/t", "s3://b//db//t"},
		{"percent-encoded file URI", "file:///tmp/a%20b", "/tmp/a b/sub"},
		{"file single slash", "file:/tmp/t", "/tmp/t"},
		{"file localhost", "file://LOCALHOST/tmp/t", "/tmp/t"},
		{"local parent segment", "/tmp/t", "/tmp/u/../t"},
		{"local root", "/", "/tmp/t"},
		{"windows drive", `C:\Warehouse\t`, "file:///c:/warehouse/t/sub"},
		{"windows drive host", "file://C:/wh/t", "file:C:/wh/t"},
		{"windows drive root", "C:/", "file:///C:/wh"},
		{"windows drive parent of root", "C:/../wh/t", "C:/wh/t/sub"},
		{"windows drive back to root", `C:\x\..`, "C:/wh"},
		{"windows network path", `\\srv\share\t`, `\\SRV\share\t\sub`},
		{"windows network file URI", "file://srv/share/t", `\\srv\share\t`},
		{"slash network path", "//srv/share/t", `\\srv\share\t`},
		{"repeated leading slash", "//tmp/t", "/tmp/t"},
		{"relative current directory", ".", "wh/t"},
		{"default namenode", "hdfs:///db/t", "hdfs://nn/db/t"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.ErrorIs(t, table.ValidateNonOverlappingLocation(tc.src, tc.dst), iceberg.ErrInvalidArgument)
			assert.ErrorIs(t, table.ValidateNonOverlappingLocation(tc.dst, tc.src), iceberg.ErrInvalidArgument)
		})
	}

	for _, tc := range []struct{ name, src, dst string }{
		{"sibling prefix", "s3://b/db/t", "s3://b/db/t2"},
		{"other bucket", "s3://b/db/t", "s3://c/db/t"},
		{"other backend", "s3://b/db/t", "gs://b/db/t"},
		{"other azure account", "abfs://c@a.dfs.core.windows.net/t", "abfs://c@b.dfs.core.windows.net/t"},
		{"other azure container", "abfs://c@a.dfs.core.windows.net/t", "abfs://d@a.dfs.core.windows.net/t"},
		{"object keys are not decoded", "s3://b/a%20b", "s3://b/a b"},
		{"other drive", "C:/wh/t", "D:/wh/t"},
		{"colon in local path", "/tmp/a:b", "/tmp/a"},
		{"file host", "file://server/share/t", "/share/t"},
		{"other file host", "file://server/share/t", "file://other/share/t"},
		{"other namenode", "hdfs://nn1/db/t", "hdfs://nn2/db/t"},
		{"windows network share and local path", `\\srv\share\t`, "/srv/share/t"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.NoError(t, table.ValidateNonOverlappingLocation(tc.src, tc.dst))
			assert.NoError(t, table.ValidateNonOverlappingLocation(tc.dst, tc.src))
		})
	}
}

func TestValidateNonOverlappingLocation_RelativeAndAbsolute(t *testing.T) {
	wd, err := os.Getwd()
	require.NoError(t, err)
	assert.ErrorIs(t, table.ValidateNonOverlappingLocation(wd+"/wh/t", "wh/t/sub"), iceberg.ErrInvalidArgument)
	assert.NoError(t, table.ValidateNonOverlappingLocation(wd+"/wh/t", "wh/u"))
}

func TestValidateNonOverlappingLocations_EmptyAndPathProperties(t *testing.T) {
	const src, dst = "s3://b/src", "s3://b/dst"
	for _, empty := range []string{"", "  ", "file://"} {
		assert.ErrorContains(t, table.ValidateNonOverlappingLocation(empty, dst), "source location")
		assert.ErrorContains(t, table.ValidateNonOverlappingLocation(src, empty), "destination location")
		// The destination may be chosen later, but its path properties still count.
		require.NoError(t, table.ValidateNonOverlappingLocations(src, nil, empty, nil, false))
		assert.ErrorIs(t, table.ValidateNonOverlappingLocations(src, nil, empty,
			iceberg.Properties{table.WriteDataPathKey: src + "/data"}, false), iceberg.ErrInvalidArgument)
	}
	for _, key := range []string{
		table.WriteDataPathKey, table.WriteMetadataPathKey, table.WriteMetadataLocationKey,
		"write.folder-storage.path", "write.object-storage.path",
	} {
		assert.ErrorContains(t, table.ValidateNonOverlappingLocations(src,
			iceberg.Properties{key: "s3://b/shared"}, "s3://b/shared/dst", nil, true), key)
	}
}
