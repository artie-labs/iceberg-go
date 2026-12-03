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
	"bytes"
	"context"
	"iter"
	"sync"

	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
)

const manifestMergePrefetchLimit = 8

type prefetchedManifest struct {
	done    chan struct{}
	content []byte
	err     error
}

// prefetchManifests yields the bytes of each manifest in bin order. It keeps up
// to manifestMergePrefetchLimit reads running ahead of the caller and starts
// the next one only when the caller takes a manifest. Once the loop ends, reads
// not yet started are skipped and reads in flight are joined.
func prefetchManifests(ctx context.Context, fs iceio.IO, bin []iceberg.ManifestFile) iter.Seq2[[]byte, error] {
	return func(yield func([]byte, error) bool) {
		ctx, cancel := context.WithCancel(ctx)
		var wg sync.WaitGroup
		defer func() {
			cancel()
			wg.Wait()
		}()

		slots := make([]prefetchedManifest, len(bin))
		start := func(i int) {
			if i >= len(bin) {
				return
			}
			slot := &slots[i]
			slot.done = make(chan struct{})
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer close(slot.done)
				slot.content, slot.err = readManifestBytes(ctx, fs, bin[i])
			}()
		}
		for i := range manifestMergePrefetchLimit {
			start(i)
		}

		for i := range slots {
			slot := &slots[i]
			select {
			case <-slot.done:
			case <-ctx.Done():
				yield(nil, ctx.Err())

				return
			}
			if slot.err != nil {
				yield(nil, slot.err)

				return
			}
			start(i + manifestMergePrefetchLimit)
			content := slot.content
			slot.content = nil
			if !yield(content, nil) {
				return
			}
		}
	}
}

func readManifestBytes(ctx context.Context, fs iceio.IO, manifest iceberg.ManifestFile) (_ []byte, err error) {
	f, err := fs.Open(ctx, manifest.FilePath())
	if err != nil {
		return nil, err
	}
	defer func() {
		if closeErr := f.Close(); err == nil {
			err = closeErr
		}
	}()

	buf := bytes.NewBuffer(make([]byte, 0, max(manifest.Length(), 0)+bytes.MinRead))
	if _, err := buf.ReadFrom(f); err != nil {
		return nil, err
	}

	return buf.Bytes(), nil
}

// prefetchedManifestIO serves one manifest's bytes and passes other paths through.
type prefetchedManifestIO struct {
	iceio.IO
	path    string
	content []byte
}

func (p *prefetchedManifestIO) Open(ctx context.Context, name string) (iceio.File, error) {
	if name != p.path {
		return p.IO.Open(ctx, name)
	}

	return newCachedManifestFile(name, p.content), nil
}
