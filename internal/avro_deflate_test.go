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

package internal

import (
	"bytes"
	"compress/flate"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/twmb/avro/ocf"
)

func TestDeflateCodecMatchesOCFDeflate(t *testing.T) {
	ref := ocf.DeflateCodec(flate.DefaultCompression)
	codec := NewDeflateCodec()
	for _, tc := range []struct {
		name string
		src  []byte
	}{
		{"empty", nil},
		{"repetitive", bytes.Repeat([]byte("manifest entry "), 10_000)},
		{"short", []byte("abc")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want, err := ref.Compress(tc.src)
			require.NoError(t, err)
			got, err := codec.Compress(tc.src)
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}
}

func BenchmarkDeflateCodec(b *testing.B) {
	var src []byte
	for i := 0; len(src) < 64<<10; i++ {
		src = append(src, "manifest entry "...)
		src = append(src, byte(i), byte(i>>8), byte(i*7919))
	}
	codec := NewDeflateCodec()
	for _, size := range []struct {
		name string
		n    int
	}{
		{"4KiB", 4 << 10},
		{"64KiB", 64 << 10},
	} {
		b.Run(size.name, func(b *testing.B) {
			in := src[:size.n]
			b.ReportAllocs()
			b.SetBytes(int64(len(in)))
			if _, err := codec.Compress(in); err != nil {
				b.Fatal(err)
			}
			for b.Loop() {
				if _, err := codec.Compress(in); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
