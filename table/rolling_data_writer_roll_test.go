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

// uploadOnCloseFS is a LocalFS whose file Close sleeps for delay, like the
// final upload to an object store. Close of a file whose name ends with
// failSuffix fails.
type uploadOnCloseFS struct {
	iceio.LocalFS

	delay      time.Duration
	failSuffix string
}

func (f *uploadOnCloseFS) Create(ctx context.Context, name string) (iceio.FileWriter, error) {
	w, err := f.LocalFS.Create(ctx, name)
	if err != nil {
		return nil, err
	}

	return &uploadOnCloseWriter{FileWriter: w, fs: f, name: name}, nil
}

type uploadOnCloseWriter struct {
	iceio.FileWriter

	fs   *uploadOnCloseFS
	name string
}

func (w *uploadOnCloseWriter) Close() error {
	time.Sleep(w.fs.delay)
	if err := w.FileWriter.Close(); err != nil {
		return err
	}
	if w.fs.failSuffix != "" && strings.HasSuffix(w.name, w.fs.failSuffix) {
		return errors.New("upload failed: " + w.name)
	}

	return nil
}

// overlapFS records whether the first file was still closing when the second
// file was created, which only happens when the first close runs in the
// background.
type overlapFS struct {
	iceio.LocalFS

	secondCreated chan struct{}
	overlapped    atomic.Bool
}

func (f *overlapFS) Create(ctx context.Context, name string) (iceio.FileWriter, error) {
	w, err := f.LocalFS.Create(ctx, name)
	if err != nil {
		return nil, err
	}
	switch {
	case strings.HasSuffix(name, "-00001.parquet"):
		return &overlapWriter{FileWriter: w, fs: f}, nil
	case strings.HasSuffix(name, "-00002.parquet"):
		close(f.secondCreated)
	}

	return w, nil
}

type overlapWriter struct {
	iceio.FileWriter

	fs *overlapFS
}

func (w *overlapWriter) Close() error {
	select {
	case <-w.fs.secondCreated:
		w.fs.overlapped.Store(true)
	case <-time.After(5 * time.Second):
	}

	return w.FileWriter.Close()
}

var rollTestSchema = arrow.NewSchema([]arrow.Field{
	{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
}, nil)

func newRollTestFactory(tb testing.TB, fs iceio.WriteFileIO, targetFileSize int64) *writerFactory {
	tb.Helper()

	icebergSchema, err := ArrowSchemaToIcebergWithFreshIDs(rollTestSchema, false)
	require.NoError(tb, err)

	loc := filepath.ToSlash(tb.TempDir())
	spec := iceberg.NewPartitionSpec()
	meta, err := NewMetadata(icebergSchema, &spec, UnsortedSortOrder, loc, iceberg.Properties{})
	require.NoError(tb, err)
	metaBuilder, err := MetadataBuilderFromBase(meta, "")
	require.NoError(tb, err)

	writeUUID := uuid.New()
	factory, err := newWriterFactory(loc, recordWritingArgs{
		sc:        rollTestSchema,
		fs:        fs,
		writeUUID: &writeUUID,
		counter: func(yield func(int) bool) {
			for i := 0; yield(i); i++ {
			}
		},
	}, metaBuilder, icebergSchema, targetFileSize)
	require.NoError(tb, err)

	return factory
}

func buildRollTestRecord(rows int) arrow.RecordBatch {
	bldr := array.NewRecordBuilder(memory.DefaultAllocator, rollTestSchema)
	defer bldr.Release()

	ids := bldr.Field(0).(*array.Int64Builder)
	names := bldr.Field(1).(*array.StringBuilder)
	for i := range rows {
		ids.Append(int64(i))
		names.Append(fmt.Sprintf("name-%d", i%1000))
	}

	return bldr.NewRecordBatch()
}

// writeRolled writes batches through one rolling writer with a 1 byte target,
// so every batch rolls to its own file, and returns the data files in order.
func writeRolled(factory *writerFactory, record arrow.RecordBatch, batches int) ([]iceberg.DataFile, error) {
	outputCh := make(chan iceberg.DataFile, batches+1)
	writer := factory.newRollingDataWriter(context.Background(), "", nil, outputCh, factory.currentSpec)
	for range batches {
		if err := writer.Add(record); err != nil {
			writer.abortAndWait()

			return nil, err
		}
	}
	err := writer.closeAndWait()
	close(outputCh)

	var files []iceberg.DataFile
	for df := range outputCh {
		files = append(files, df)
	}

	return files, err
}

func TestRollingDataWriterBackgroundRollClose(t *testing.T) {
	record := buildRollTestRecord(100)
	defer record.Release()

	t.Run("keeps rolled files in order", func(t *testing.T) {
		fs := &uploadOnCloseFS{delay: time.Millisecond}
		factory := newRollTestFactory(t, fs, 1)
		defer factory.stopCount()

		files, err := writeRolled(factory, record, 6)
		require.NoError(t, err)
		require.Len(t, files, 6)
		for i, df := range files {
			require.True(t, strings.HasSuffix(df.FilePath(), fmt.Sprintf("-%05d.parquet", i+1)), df.FilePath())
			require.EqualValues(t, 100, df.Count())
		}
	})

	t.Run("closes a rolled file while the next file is written", func(t *testing.T) {
		fs := &overlapFS{secondCreated: make(chan struct{})}
		factory := newRollTestFactory(t, fs, 1)
		defer factory.stopCount()

		files, err := writeRolled(factory, record, 3)
		require.NoError(t, err)
		require.Len(t, files, 3)
		require.True(t, fs.overlapped.Load())
	})

	t.Run("returns the error of a rolled file", func(t *testing.T) {
		fs := &uploadOnCloseFS{failSuffix: "-00002.parquet"}
		factory := newRollTestFactory(t, fs, 1)
		defer factory.stopCount()

		_, err := writeRolled(factory, record, 6)
		require.ErrorContains(t, err, "upload failed")
	})
}

func BenchmarkRollingDataWriterRoll(b *testing.B) {
	const batches = 8
	record := buildRollTestRecord(50_000)
	defer record.Release()

	for _, delay := range []time.Duration{0, 2 * time.Millisecond} {
		b.Run(fmt.Sprintf("close_delay_%s", delay), func(b *testing.B) {
			fs := &uploadOnCloseFS{delay: delay}
			factory := newRollTestFactory(b, fs, 1)
			defer factory.stopCount()

			for b.Loop() {
				files, err := writeRolled(factory, record, batches)
				if err != nil {
					b.Fatal(err)
				}
				if len(files) != batches {
					b.Fatalf("got %d files, want %d", len(files), batches)
				}
			}
		})
	}
}
