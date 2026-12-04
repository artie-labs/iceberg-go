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
// to manifestMergePrefetchLimit reads running ahead of the caller. Each read
// holds a token from tokens until the caller takes its bytes, so bins that
// share tokens share one limit, plus the one manifest each caller is decoding.
// A nil tokens gives the bin its own limit. Once the loop ends, reads not yet
// started are skipped, reads in flight are joined and held tokens are returned.
func prefetchManifests(ctx context.Context, fs iceio.IO, bin []iceberg.ManifestFile, tokens chan struct{}) iter.Seq2[[]byte, error] {
	if tokens == nil {
		tokens = make(chan struct{}, manifestMergePrefetchLimit)
	}

	return func(yield func([]byte, error) bool) {
		ctx, cancel := context.WithCancel(ctx)
		var wg sync.WaitGroup
		held, next := 0, 0
		defer func() {
			cancel()
			wg.Wait()
			for range held {
				<-tokens
			}
		}()

		slots := make([]prefetchedManifest, len(bin))
		start := func() {
			i := next
			slot := &slots[i]
			slot.done = make(chan struct{})
			held++
			next++
			wg.Go(func() {
				defer close(slot.done)
				slot.content, slot.err = readManifestBytes(ctx, fs, bin[i])
			})
		}
		startAhead := func(end int) {
			for next < min(end, len(bin)) {
				select {
				case tokens <- struct{}{}:
					start()
				default:
					return
				}
			}
		}
		startAhead(manifestMergePrefetchLimit)

		for i := range slots {
			// Starts are in bin order, so a bin waits here only when it holds
			// no tokens.
			if next == i {
				select {
				case tokens <- struct{}{}:
					start()
				case <-ctx.Done():
					yield(nil, ctx.Err())

					return
				}
			}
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
			content := slot.content
			slot.content = nil
			<-tokens
			held--
			startAhead(i + 1 + manifestMergePrefetchLimit)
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
