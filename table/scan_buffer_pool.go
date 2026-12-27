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
	"math/bits"
	"sync"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow/memory"
)

// scanBufferPool is shared by every scan with [WithPooledBuffers], so buffers
// freed by one scan are reused by the next.
var scanBufferPool memory.Allocator = &bufferPool{}

// bufferPool is an Arrow allocator that reuses freed buffers, grouped by size
// class. It hands out zeroed memory, as Go's allocator does.
type bufferPool struct {
	pools [4 * 64]sync.Pool
}

// sizeClass returns the class of n-byte buffers and the size they are rounded
// up to. Every doubling has four classes, so at most a fifth of a buffer over
// 16 bytes is unused; a column chunk can be tens of megabytes.
func sizeClass(n int) (class, size int) {
	shift := max(bits.Len(uint(n-1)), 4) - 3
	steps := (n-1)>>shift + 1 // 5 to 8, or less under 16 bytes
	steps = max(steps, 5)

	return 4*shift + steps - 5, steps << shift
}

func (p *bufferPool) Allocate(size int) []byte {
	if size <= 0 {
		return nil
	}
	c, rounded := sizeClass(size)
	if v := p.pools[c].Get(); v != nil {
		b := (*v.(*[]byte))[:size:size]
		clear(b)

		return b
	}

	// arrow-go treats cap() as usable length, so cap must equal size.
	return make([]byte, rounded)[:size:size]
}

// Free must get back a slice from Allocate or Reallocate, unchanged: it
// widens the slice to its size class. arrow-go's Buffer does this.
func (p *bufferPool) Free(b []byte) {
	if cap(b) == 0 {
		return
	}
	c, rounded := sizeClass(cap(b))
	full := unsafe.Slice(&b[:1][0], rounded)
	p.pools[c].Put(&full)
}

func (p *bufferPool) Reallocate(size int, b []byte) []byte {
	if cap(b) > 0 && size > 0 {
		c, rounded := sizeClass(size)
		if old, _ := sizeClass(cap(b)); c == old {
			nb := unsafe.Slice(&b[:1][0], rounded)[:size:size]
			if size > len(b) {
				clear(nb[len(b):])
			}

			return nb
		}
	}
	nb := p.Allocate(size)
	copy(nb, b)
	p.Free(b)

	return nb
}
