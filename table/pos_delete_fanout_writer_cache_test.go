// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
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
	"unsafe"

	"github.com/artie-labs/iceberg-go"
	"github.com/stretchr/testify/require"
)

func newPosDeleteWriterCacheFixture(t *testing.T, path string) (*positionDeletePartitionedFanoutWriter, rollingWriterKey) {
	t.Helper()
	meta, err := newPositionDeletePartitionedMetadata(t, 2).Build()
	require.NoError(t, err)

	pCtx := partitionContext{partitionData: map[int]any{iceberg.PartitionDataIDStart: 1}, specID: 0}
	factory := &writerFactory{}
	p := newPositionDeletePartitionedFanoutWriter(meta, map[string]partitionContext{path: pCtx}, nil, factory)
	partitionPath, err := p.partitionPath(pCtx)
	require.NoError(t, err)
	key := rollingWriterKey{0, partitionPath}
	factory.writers.Store(key, &RollingDataWriter{key: key, factory: factory})

	return p, key
}

func TestPosDeleteFanoutWriterCache(t *testing.T) {
	const path = "file://namespace/age_bucket=1/test.parquet"

	t.Run("reuses writer across batches for the same file, with the path copied out of the batch", func(t *testing.T) {
		p, key := newPosDeleteWriterCacheFixture(t, path)
		buf := []byte(path)
		first, err := p.writerFor(t.Context(), unsafe.String(&buf[0], len(buf)), nil)
		require.NoError(t, err)
		copy(buf, "zzzzzzzz")
		p.writerFactory.writers.Store(key, &RollingDataWriter{key: key, factory: p.writerFactory})

		second, err := p.writerFor(t.Context(), path, nil)
		require.NoError(t, err)
		require.Same(t, first, second)
	})

	t.Run("goes back to the factory once the writer is unregistered", func(t *testing.T) {
		p, key := newPosDeleteWriterCacheFixture(t, path)
		first, err := p.writerFor(t.Context(), path, nil)
		require.NoError(t, err)
		first.unregister()
		replacement := &RollingDataWriter{key: key, factory: p.writerFactory}
		p.writerFactory.writers.Store(key, replacement)

		second, err := p.writerFor(t.Context(), path, nil)
		require.NoError(t, err)
		require.Same(t, replacement, second)
	})
}
