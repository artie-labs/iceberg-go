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
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	iceio "github.com/artie-labs/iceberg-go/io"
)

// latencyIO adds a fixed delay to every Open, and headDelay for headPath and
// slowPaths. With readDelay set, the first read of a file's first half (its
// data, not the footer) also sleeps.
type latencyIO struct {
	iceio.LocalFS

	headPath  string
	slowPaths map[string]bool
	headDelay time.Duration
	delay     time.Duration
	readDelay time.Duration
}

func (l *latencyIO) Open(ctx context.Context, name string) (iceio.File, error) {
	if name == l.headPath || l.slowPaths[name] {
		time.Sleep(l.headDelay)
	} else {
		time.Sleep(l.delay)
	}

	f, err := l.LocalFS.Open(ctx, name)
	if err != nil || l.readDelay == 0 {
		return f, err
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()

		return nil, err
	}

	return &latencyFile{File: f, size: info.Size(), delay: l.readDelay}, nil
}

type latencyFile struct {
	iceio.File

	size  int64
	delay time.Duration
	once  sync.Once
}

func (f *latencyFile) ReadAt(p []byte, off int64) (int, error) {
	if off < f.size/2 {
		f.once.Do(func() { time.Sleep(f.delay) })
	}

	return f.File.ReadAt(p, off)
}

func BenchmarkArrowScanUnorderedSlowHeadTask(b *testing.B) {
	const (
		files       = 32
		rowsPerFile = 2048
		numWorkers  = 4
		delay       = 2 * time.Millisecond
		headDelay   = 20 * time.Millisecond
	)

	for _, unordered := range []bool{false, true} {
		b.Run(fmt.Sprintf("unordered_%t", unordered), func(b *testing.B) {
			dir := filepath.ToSlash(b.TempDir())
			fs := &latencyIO{delay: delay, headDelay: headDelay}
			tbl, tasks := newReorderScanFixture(b, dir, files, rowsPerFile, fs)
			fs.headPath = tasks[0].File.FilePath()

			opts := []ScanOption{WithMaxConcurrency(numWorkers)}
			if unordered {
				opts = append(opts, WithUnordered())
			}

			ctx := context.Background()
			b.ReportAllocs()
			for b.Loop() {
				_, records, err := tbl.Scan(opts...).ReadTasks(ctx, tasks)
				if err != nil {
					b.Fatal(err)
				}
				var rows int64
				for rec, err := range records {
					if err != nil {
						b.Fatal(err)
					}
					rows += rec.NumRows()
					rec.Release()
				}
				if rows != files*rowsPerFile {
					b.Fatalf("read %d rows, want %d", rows, files*rowsPerFile)
				}
			}
		})
	}
}

// BenchmarkArrowScanOrderedOpenLatency reads an ordered scan while workers
// wait for their turn to decode. In slow_every_5th, every 5th file is slow to
// open, so workers behind it can open their next file early. In
// uniform_slow_consumer, files are alike and the consumer is close to the
// workers' speed; it guards against handing turns out of task order.
func BenchmarkArrowScanOrderedOpenLatency(b *testing.B) {
	const (
		files       = 32
		rowsPerFile = 2048
		numWorkers  = 4
	)

	for _, tc := range []struct {
		name               string
		slowEvery          int
		readDelay, consume time.Duration
	}{
		{name: "slow_every_5th", slowEvery: 5},
		{name: "uniform_slow_consumer", readDelay: 8 * time.Millisecond, consume: 3 * time.Millisecond},
	} {
		b.Run(tc.name, func(b *testing.B) {
			dir := filepath.ToSlash(b.TempDir())
			fs := &latencyIO{
				delay: 2 * time.Millisecond, headDelay: 12 * time.Millisecond,
				readDelay: tc.readDelay, slowPaths: map[string]bool{},
			}
			tbl, tasks := newReorderScanFixture(b, dir, files, rowsPerFile, fs)
			for i, task := range tasks {
				if tc.slowEvery > 0 && i%tc.slowEvery == 0 {
					fs.slowPaths[task.File.FilePath()] = true
				}
			}

			ctx := context.Background()
			b.ReportAllocs()
			for b.Loop() {
				_, records, err := tbl.Scan(WithMaxConcurrency(numWorkers)).ReadTasks(ctx, tasks)
				if err != nil {
					b.Fatal(err)
				}
				var rows int64
				for rec, err := range records {
					if err != nil {
						b.Fatal(err)
					}
					rows += rec.NumRows()
					rec.Release()
					time.Sleep(tc.consume)
				}
				if rows != files*rowsPerFile {
					b.Fatalf("read %d rows, want %d", rows, files*rowsPerFile)
				}
			}
		})
	}
}
