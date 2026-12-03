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
	"io"
	"sync"

	"github.com/twmb/avro/ocf"
)

// pooledDeflater forwards flate output to dst, so a pooled flate.Writer needs
// one Reset per block and holds no buffer while pooled. Writers go back to the
// pool already reset.
type pooledDeflater struct {
	fw  *flate.Writer
	dst io.Writer
}

func (d *pooledDeflater) Write(p []byte) (int, error) {
	return d.dst.Write(p)
}

var deflaters = sync.Pool{New: func() any {
	d := &pooledDeflater{}
	d.fw, _ = flate.NewWriter(d, flate.DefaultCompression)

	return d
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
	d := deflaters.Get().(*pooledDeflater)
	d.dst = &c.buf
	_, err := d.fw.Write(src)
	if err == nil {
		err = d.fw.Close()
	}
	d.dst = nil
	d.fw.Reset(d)
	deflaters.Put(d)

	return c.buf.Bytes(), err
}

func (c *DeflateCodec) DecompressBounded(src []byte, limit int64) ([]byte, error) {
	return c.Codec.(ocf.BoundedDecompressor).DecompressBounded(src, limit)
}
