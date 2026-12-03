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
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// slowCloseFS is a LocalFS whose file Close waits for release (when set) and
// then sleeps for delay, like the final upload to an object store. Close of a
// file whose path contains failOn fails.
type slowCloseFS struct {
	iceio.LocalFS

	delay   time.Duration
	release chan struct{}
	failOn  string

	inFlight atomic.Int64
	peak     atomic.Int64
	closed   atomic.Int64
}

func (f *slowCloseFS) Create(ctx context.Context, name string) (iceio.FileWriter, error) {
	w, err := f.LocalFS.Create(ctx, name)
	if err != nil {
		return nil, err
	}

	return &slowCloseWriter{FileWriter: w, fs: f, name: name}, nil
}

type slowCloseWriter struct {
	iceio.FileWriter

	fs   *slowCloseFS
	name string
}

func (w *slowCloseWriter) Close() error {
	f := w.fs
	n := f.inFlight.Add(1)
	for p := f.peak.Load(); n > p && !f.peak.CompareAndSwap(p, n); p = f.peak.Load() {
	}
	if f.release != nil {
		<-f.release
	}
	time.Sleep(f.delay)
	f.inFlight.Add(-1)
	defer f.closed.Add(1)

	if err := w.FileWriter.Close(); err != nil {
		return err
	}
	if f.failOn != "" && strings.Contains(w.name, f.failOn) {
		return errors.New("upload failed: " + w.name)
	}

	return nil
}

// openPartitionWriters makes a factory on fs with one open writer per
// partition, each holding one row. outputCh has room for every data file.
func openPartitionWriters(tb testing.TB, fs iceio.WriteFileIO, partitions int) (*writerFactory, chan iceberg.DataFile) {
	tb.Helper()

	arrSchema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true}}, nil)
	icebergSchema, err := ArrowSchemaToIcebergWithFreshIDs(arrSchema, false)
	require.NoError(tb, err)

	loc := filepath.ToSlash(tb.TempDir())
	spec := iceberg.NewPartitionSpec()
	meta, err := NewMetadata(icebergSchema, &spec, UnsortedSortOrder, loc, iceberg.Properties{})
	require.NoError(tb, err)
	metaBuilder, err := MetadataBuilderFromBase(meta, "")
	require.NoError(tb, err)

	writeUUID := uuid.New()
	factory, err := newWriterFactory(loc, recordWritingArgs{
		sc:        arrSchema,
		fs:        fs,
		writeUUID: &writeUUID,
		counter: func(yield func(int) bool) {
			for i := 0; yield(i); i++ {
			}
		},
	}, metaBuilder, icebergSchema, 1<<30)
	require.NoError(tb, err)

	bldr := array.NewRecordBuilder(memory.DefaultAllocator, arrSchema)
	bldr.Field(0).(*array.Int32Builder).Append(1)
	record := bldr.NewRecordBatch()
	bldr.Release()
	defer record.Release()

	outputCh := make(chan iceberg.DataFile, partitions)
	for i := range partitions {
		writer, err := factory.getOrCreateRollingDataWriter(context.Background(), fmt.Sprintf("p%03d", i), nil, outputCh, spec)
		require.NoError(tb, err)
		require.NoError(tb, writer.Add(record))
	}

	return factory, outputCh
}

func BenchmarkWriterFactoryCloseAll(b *testing.B) {
	for _, partitions := range []int{8, 64} {
		b.Run(fmt.Sprintf("%d_partitions", partitions), func(b *testing.B) {
			fs := &slowCloseFS{delay: 2 * time.Millisecond}
			for b.Loop() {
				b.StopTimer()
				factory, _ := openPartitionWriters(b, fs, partitions)
				b.StartTimer()
				if err := factory.closeAll(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
