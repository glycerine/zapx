//  Copyright (c) 2017 Couchbase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// 		http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package zap

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"sync"

	"github.com/RoaringBitmap/roaring/v2"
	index "github.com/blevesearch/bleve_index_api"
)

var intItPool = sync.Pool{New: func() any { return new(roaring.IntIterator) }}

// writeDocsWithLen writes a postings list's documents in whichever form
// is smaller: their steps as uvarints, or roaring's bytes (run-optimized:
// r is changed). Before them a uvarint: their length << 1, | 1 when they
// are steps (readDocs).
func writeDocsWithLen(r *roaring.Bitmap, w io.Writer,
	reuseBufVarint []byte) (int, error) {
	bb := roaringBufPool.Get().(*bytes.Buffer)
	defer roaringBufPool.Put(bb)
	bb.Reset()

	// the steps, into the pooled buffer; and whether two documents are
	// next to each other (else runs never help: RunOptimize is skipped)
	var vb [binary.MaxVarintLen64]byte
	prev, adjacent := uint32(0), false
	it := intItPool.Get().(*roaring.IntIterator)
	defer intItPool.Put(it)
	it.Initialize(r)
	for k := 0; it.HasNext(); k++ {
		d := it.Next()
		if k > 0 && d == prev+1 {
			adjacent = true
		}
		bb.Write(vb[:binary.PutUvarint(vb[:], uint64(d-prev))])
		prev = d
	}
	if adjacent {
		r.RunOptimize()
	}
	var buf []byte
	flag := uint64(0)
	if bb.Len() < int(r.GetSerializedSizeInBytes()) {
		buf, flag = bb.Bytes(), 1
	} else {
		bb.Reset()
		if _, err := r.WriteTo(bb); err != nil {
			return 0, err
		}
		buf = bb.Bytes()
	}

	var tw int

	if fw, ok := w.(*FileWriter); ok && fw != nil {
		buf = fw.process(buf)
	}

	// write out the length and the form
	n := binary.PutUvarint(reuseBufVarint, uint64(len(buf))<<1|flag)
	nw, err := w.Write(reuseBufVarint[:n])
	tw += nw
	if err != nil {
		return tw, err
	}

	nw, err = w.Write(buf)
	tw += nw
	if err != nil {
		return tw, err
	}

	return tw, nil
}

// readDocs reads into r a postings list's documents that
// writeDocsWithLen wrote as steps. It lays them out in roaring's
// serialized form (no runs) in a buffer and has r read that in place,
// as it reads a segment's own roaring bytes. docs is scratch, kept.
//
// The buffer is new, r's for good, unless reuse: roaring shares
// containers read in place (copy on write) with the bitmaps r is ORed
// into, taking their bytes as immutable as a segment's, so no one can
// say when they are done with it. Only a caller that keeps no bitmap
// built from r past its next read (a merge) passes reuse, and sbuf,
// the buffer of r's last read, to be written over.
func readDocs(r *roaring.Bitmap, b []byte, docs []uint32, sbuf []byte, reuse bool) ([]uint32, []byte, error) {
	docs = docs[:0]
	prev := uint64(0)
	for len(b) > 0 {
		v, n := binary.Uvarint(b)
		if n <= 0 || prev+v > math.MaxUint32 {
			return docs, sbuf, fmt.Errorf("postings docs: bad step")
		}
		prev += v
		docs = append(docs, uint32(prev))
		b = b[n:]
	}
	// containers: runs of documents with the same high 16 bits
	nc := 0
	for i := range docs {
		if i == 0 || docs[i]>>16 != docs[i-1]>>16 {
			nc++
		}
	}
	size := 8 + 8*nc
	for i := 0; i < len(docs); {
		j := i
		for j < len(docs) && docs[j]>>16 == docs[i]>>16 {
			j++
		}
		if j-i > 4096 {
			size += 8192
		} else {
			size += 2 * (j - i)
		}
		i = j
	}
	if reuse && cap(sbuf) >= size {
		sbuf = sbuf[:size]
	} else {
		sbuf = make([]byte, size)
	}
	le := binary.LittleEndian
	le.PutUint32(sbuf, 12346) // serialCookieNoRunContainer
	le.PutUint32(sbuf[4:], uint32(nc))
	kc, offs, data := 8, 8+4*nc, 8+8*nc
	for i := 0; i < len(docs); {
		j := i
		for j < len(docs) && docs[j]>>16 == docs[i]>>16 {
			j++
		}
		le.PutUint16(sbuf[kc:], uint16(docs[i]>>16))
		le.PutUint16(sbuf[kc+2:], uint16(j-i-1))
		le.PutUint32(sbuf[offs:], uint32(data))
		kc, offs = kc+4, offs+4
		if j-i > 4096 {
			words := sbuf[data : data+8192]
			clear(words)
			for _, d := range docs[i:j] {
				lo := d & 0xffff
				words[lo>>3] |= 1 << (lo & 7)
			}
			data += 8192
		} else {
			for _, d := range docs[i:j] {
				le.PutUint16(sbuf[data:], uint16(d))
				data += 2
			}
		}
		i = j
	}
	if _, err := r.FromBuffer(sbuf); err != nil {
		return docs, sbuf, fmt.Errorf("postings docs: %v", err)
	}
	return docs, sbuf, nil
}

func persistFieldsSection(fieldsInv []string,
	fieldsOptions map[string]index.FieldIndexingOptions, w *FileWriter,
	opaque map[int]resetable) (uint64, error) {
	var rv uint64
	fieldsOffsets := make([]uint64, 0, len(fieldsInv))

	for fieldID, fieldName := range fieldsInv {
		// record start of this field
		fieldsOffsets = append(fieldsOffsets, uint64(w.Count()))
		fieldOpts := fieldsOptions[fieldName]
		fieldName := w.process([]byte(fieldName))

		// write field name length
		_, err := writeUvarints(w, uint64(len(fieldName)))
		if err != nil {
			return 0, err
		}

		// write out the field name
		_, err = w.Write(fieldName)
		if err != nil {
			return 0, err
		}

		// write out the field options
		_, err = writeUvarints(w, uint64(fieldOpts))
		if err != nil {
			return 0, err
		}

		// write out the number of field-specific indexes
		_, err = writeUvarints(w, uint64(len(segmentSections)))
		if err != nil {
			return 0, err
		}

		// now write pairs of index section ids, and start addresses for each field
		// which has a specific section's data. this serves as the starting point
		// using which a field's section data can be read and parsed.
		for segmentSectionType, segmentSectionImpl := range segmentSections {
			binary.Write(w, binary.BigEndian, segmentSectionType)
			binary.Write(w, binary.BigEndian, uint64(segmentSectionImpl.AddrForField(opaque, fieldID)))
		}
	}

	rv = uint64(w.Count())
	// write out number of fields
	_, err := writeUvarints(w, uint64(len(fieldsInv)))
	if err != nil {
		return 0, err
	}
	// now write out the fields index
	for fieldID := range fieldsInv {
		err := binary.Write(w, binary.BigEndian, fieldsOffsets[fieldID])
		if err != nil {
			return 0, err
		}
	}

	return rv, nil
}

// FooterSize is the size of the footer record in bytes
// crc + id length + ver + chunk + sectionsIndexOffset + stored offset + num docs
// Does not include the length of the id because it is variable length
const FooterSize = 4 + 4 + 4 + 4 + 8 + 8 + 8

func persistFooter(numDocs, storedIndexOffset, sectionsIndexOffset uint64,
	chunkMode, version, crcBeforeFooter uint32, writerIn io.Writer, fileWriterID string) error {
	w := NewCountHashWriter(writerIn)
	w.crc = crcBeforeFooter

	// Write the writer id
	_, err := w.Write([]byte(fileWriterID))
	if err != nil {
		return err
	}

	// Write the length of the writer id
	err = binary.Write(w, binary.BigEndian, uint32(len(fileWriterID)))
	if err != nil {
		return err
	}

	// write out the number of docs
	err = binary.Write(w, binary.BigEndian, numDocs)
	if err != nil {
		return err
	}

	// write out the stored field index location:
	err = binary.Write(w, binary.BigEndian, storedIndexOffset)
	if err != nil {
		return err
	}

	// write out the sections index location
	err = binary.Write(w, binary.BigEndian, sectionsIndexOffset)
	if err != nil {
		return err
	}

	// write out 32-bit chunk factor
	err = binary.Write(w, binary.BigEndian, chunkMode)
	if err != nil {
		return err
	}

	// write out 32-bit version
	err = binary.Write(w, binary.BigEndian, version)
	if err != nil {
		return err
	}

	// write out CRC-32 of everything upto but not including this CRC
	err = binary.Write(w, binary.BigEndian, w.crc)
	if err != nil {
		return err
	}
	return nil
}

func writeUvarints(w io.Writer, vals ...uint64) (tw int, err error) {
	buf := make([]byte, binary.MaxVarintLen64)
	for _, val := range vals {
		n := binary.PutUvarint(buf, val)
		var nw int
		nw, err = w.Write(buf[:n])
		tw += nw
		if err != nil {
			return tw, err
		}
	}
	return tw, err
}

// roaringBufPool: buffers bitmaps are serialized into on their way out,
// rather than a new one for each (each term's postings).
var roaringBufPool = sync.Pool{New: func() any { return new(bytes.Buffer) }}
