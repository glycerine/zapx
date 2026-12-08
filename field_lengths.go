package zap

import (
	"encoding/binary"
	"math"
	"sync"

	"github.com/RoaringBitmap/roaring/v2"
	index "github.com/blevesearch/bleve_index_api"
	seg "github.com/blevesearch/scorch_segment_api/v2"
)

// The field lengths section keeps, for each indexed field, every
// document's length of it (its analyzed tokens; 0 when it has none),
// how many documents have it and their total: what BM25 needs, as
// Lucene computes it (avgdl is total / docs, a document's own length
// its dl). A field's data:
//
//	uvarint fieldNotUninverted, twice (no doc values, as every section)
//	uvarint documents in the segment
//	uvarint documents with the field
//	uvarint total length
//	uvarint n, then n bytes (through the writer's process): the
//	  lengths, a little-endian uint32 each, one per document
func init() {
	registerSegmentSection(SectionFieldLengths, &fieldLengthsSection{})
}

type fieldLengthsSection struct{}

func (fieldLengthsSection) Process(opaque map[int]resetable, docNum uint32, f index.Field, fieldID uint16) {
	if fieldID == math.MaxUint16 || f == nil || !f.Options().IsIndexed() {
		return
	}
	for _, excluded := range invertedTextIndexSectionExclusionChecks {
		if excluded(f) {
			return
		}
	}
	o := flOpaque(opaque)
	for int(fieldID) >= len(o.lens) {
		o.lens = append(o.lens, nil)
	}
	l := o.lens[fieldID]
	for int(docNum) >= len(l) {
		l = append(l, 0)
	}
	l[docNum] += uint32(f.AnalyzedLength())
	o.lens[fieldID] = l
}

func (fieldLengthsSection) Persist(opaque map[int]resetable, w *FileWriter) error {
	o := flOpaque(opaque)
	for fieldID, l := range o.lens {
		if l == nil {
			continue
		}
		at, err := o.write(w, l, o.numDocs)
		if err != nil {
			return err
		}
		o.addrs[uint16(fieldID)] = at
	}
	return nil
}

func (fieldLengthsSection) AddrForField(opaque map[int]resetable, fieldID int) int {
	return flOpaque(opaque).addrs[uint16(fieldID)]
}

func (fieldLengthsSection) Merge(opaque map[int]resetable, segments []*SegmentBase, drops []*roaring.Bitmap,
	fieldsInv []string, newDocNumsIn [][]uint64, w *FileWriter, closeCh chan struct{}) error {
	o := flOpaque(opaque)
	n := 0
	for _, nd := range newDocNumsIn {
		for _, x := range nd {
			if x != docDropped {
				n++
			}
		}
	}
	for fieldID, name := range fieldsInv {
		var out []uint32
		for segI, sb := range segments {
			if isClosed(closeCh) {
				return seg.ErrClosed
			}
			lens, _, _, ok := sb.FieldLengths(name)
			if !ok {
				continue
			}
			if out == nil {
				out = make([]uint32, n)
			}
			for old, l := range lens {
				if old < len(newDocNumsIn[segI]) {
					if nd := newDocNumsIn[segI][old]; nd != docDropped && l > 0 {
						out[nd] = l
					}
				}
			}
		}
		if out == nil {
			continue
		}
		at, err := o.write(w, out, n)
		if err != nil {
			return err
		}
		o.addrs[uint16(fieldID)] = at
	}
	return nil
}

func (fieldLengthsSection) InitOpaque(args map[string]interface{}) resetable {
	o := &fieldLengthsOpaque{addrs: map[uint16]int{}}
	for k, v := range args {
		o.Set(k, v)
	}
	return o
}

func flOpaque(opaque map[int]resetable) *fieldLengthsOpaque {
	if _, ok := opaque[SectionFieldLengths]; !ok {
		opaque[SectionFieldLengths] = fieldLengthsSection{}.InitOpaque(nil)
	}
	return opaque[SectionFieldLengths].(*fieldLengthsOpaque)
}

type fieldLengthsOpaque struct {
	lens    [][]uint32 // by field id, by doc
	numDocs int
	addrs   map[uint16]int
	buf     []byte
	written uint64
}

func (o *fieldLengthsOpaque) Reset() error {
	for i := range o.lens {
		o.lens[i] = o.lens[i][:0]
		o.lens[i] = nil
	}
	o.lens = o.lens[:0]
	o.numDocs = 0
	clear(o.addrs)
	o.written = 0
	return nil
}

func (o *fieldLengthsOpaque) Set(key string, value interface{}) {
	if key == "results" {
		o.numDocs = len(value.([]index.Document))
	}
}

func (o *fieldLengthsOpaque) BytesWritten() uint64 { return o.written }

// write puts one field's lengths (padded to numDocs) and returns where
// they start.
func (o *fieldLengthsOpaque) write(w *FileWriter, l []uint32, numDocs int) (int, error) {
	var docs, total uint64
	for _, x := range l {
		if x > 0 {
			docs++
			total += uint64(x)
		}
	}
	at := w.Count()
	b := o.buf[:0]
	b = binary.AppendUvarint(b, fieldNotUninverted)
	b = binary.AppendUvarint(b, fieldNotUninverted)
	b = binary.AppendUvarint(b, uint64(numDocs))
	b = binary.AppendUvarint(b, docs)
	b = binary.AppendUvarint(b, total)
	raw := make([]byte, 4*numDocs)
	for i, x := range l {
		binary.LittleEndian.PutUint32(raw[4*i:], x)
	}
	raw = w.process(raw)
	b = binary.AppendUvarint(b, uint64(len(raw)))
	o.buf = b
	if _, err := w.Write(b); err != nil {
		return 0, err
	}
	if _, err := w.Write(raw); err != nil {
		return 0, err
	}
	o.written += uint64(w.Count() - at)
	return at, nil
}

// fieldLensCache holds a segment's field lengths, decoded on first use.
type fieldLensCache struct {
	mu sync.Mutex
	m  map[string]*fieldLens
}

type fieldLens struct {
	lens        []uint32
	docs, total uint64
}

// FieldLengths returns field's length (analyzed tokens) in each of the
// segment's documents (0: none), how many have the field, and their
// total length; ok false if the segment does not hold them (it was
// written before they were kept, or the field is not indexed).
func (sb *SegmentBase) FieldLengths(field string) (lens []uint32, docs, total uint64, ok bool) {
	c := sb.flCache
	if c != nil {
		c.mu.Lock()
		fl, hit := c.m[field]
		c.mu.Unlock()
		if hit {
			if fl == nil {
				return nil, 0, 0, false
			}
			return fl.lens, fl.docs, fl.total, true
		}
	}
	fl := sb.loadFieldLens(field)
	if c != nil {
		c.mu.Lock()
		if c.m == nil {
			c.m = map[string]*fieldLens{}
		}
		c.m[field] = fl
		c.mu.Unlock()
	}
	if fl == nil {
		return nil, 0, 0, false
	}
	return fl.lens, fl.docs, fl.total, true
}

func (sb *SegmentBase) loadFieldLens(field string) *fieldLens {
	id, ok := sb.fieldsMap[field]
	if !ok || int(id-1) >= len(sb.fieldsSectionsMap) {
		return nil
	}
	sm := sb.fieldsSectionsMap[id-1]
	if len(sm) <= SectionFieldLengths || sm[SectionFieldLengths] == 0 {
		return nil
	}
	pos := sm[SectionFieldLengths]
	next := func() uint64 {
		v, n := binary.Uvarint(sb.mem[pos:])
		pos += uint64(n)
		return v
	}
	next()
	next()
	numDocs := next()
	docs := next()
	total := next()
	rawLen := next()
	raw, err := sb.fileReader.process(sb.mem[pos : pos+rawLen])
	if err != nil || uint64(len(raw)) < 4*numDocs {
		return nil
	}
	lens := make([]uint32, numDocs)
	for i := range lens {
		lens[i] = binary.LittleEndian.Uint32(raw[4*i:])
	}
	return &fieldLens{lens: lens, docs: docs, total: total}
}
