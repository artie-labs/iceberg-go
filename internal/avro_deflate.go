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
	"sync"

	"github.com/twmb/avro/ocf"
)

var deflateWriters = sync.Pool{New: func() any {
	w, _ := flate.NewWriter(nil, flate.DefaultCompression)

	return w
}}

// DeflateCodec is ocf.DeflateCodec(flate.DefaultCompression) with pooled
// flate writers and a reused output buffer. The returned block is only valid
// until the next Compress call; ocf.Writer copies it before then.
type DeflateCodec struct {
	ocf.Codec
	buf bytes.Buffer
}

func NewDeflateCodec() *DeflateCodec {
	return &DeflateCodec{Codec: ocf.DeflateCodec(flate.DefaultCompression)}
}

func (c *DeflateCodec) Compress(src []byte) ([]byte, error) {
	c.buf.Reset()
	w := deflateWriters.Get().(*flate.Writer)
	w.Reset(&c.buf)
	_, err := w.Write(src)
	if err == nil {
		err = w.Close()
	}
	w.Reset(nil)
	deflateWriters.Put(w)

	return c.buf.Bytes(), err
}

func (c *DeflateCodec) DecompressBounded(src []byte, limit int64) ([]byte, error) {
	return c.Codec.(ocf.BoundedDecompressor).DecompressBounded(src, limit)
}
