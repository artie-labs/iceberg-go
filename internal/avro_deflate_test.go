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

			out, err := codec.DecompressBounded(got, 1<<20)
			require.NoError(t, err)
			require.Equal(t, len(tc.src), len(out))
			require.True(t, bytes.Equal(tc.src, out))
		})
	}
}
