package zap

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/rand"
	"path/filepath"
	"testing"

	"github.com/RoaringBitmap/roaring/v2"
)

// A postings list's documents are written in whichever form is smaller:
// their steps as uvarints, or roaring's (run-optimized: a term in nearly
// every document takes a few bytes). The length before them says
// which (its low bit set: steps).
func TestPostingsDocsTakeTheSmallerForm(t *testing.T) {
	dir := t.TempDir()
	bl := NewBlockLocsPlugin()
	sb, _, err := bl.New(posTestDocs("a", 300, 1))
	if err != nil {
		t.Fatal(err)
	}
	s := persistAndOpen(t, bl, sb, filepath.Join(dir, "a.zap"))
	steps, roar := 0, 0
	for _, field := range []string{"body", "body2", "tag", "_all", "_id"} {
		d, err := s.dictionary(field)
		if err != nil {
			t.Fatal(err)
		}
		it, err := d.fst.Iterator(nil, nil)
		for err == nil {
			k, v := it.Current()
			if h0, _ := binary.Uvarint(s.mem[v:]); v&FSTValEncodingMask != FSTValEncoding1Hit && h0&1 == 0 {
				// (a term in one document is one record, without a list)
				p, perr := d.postingsListFromOffset(v, nil, nil)
				if perr != nil {
					t.Fatal(perr)
				}
				var want []byte
				prev := uint32(0)
				for _, doc := range p.postings.ToArray() {
					want = binary.AppendUvarint(want, uint64(doc-prev))
					prev = doc
				}
				_, n1 := binary.Uvarint(s.mem[v:])
				_, n2 := binary.Uvarint(s.mem[v+uint64(n1):])
				h, _ := binary.Uvarint(s.mem[v+uint64(n1+n2):])
				size, isSteps := int(h>>1), h&1 == 1
				rb := p.postings.Clone()
				rb.RunOptimize()
				rs := int(rb.GetSerializedSizeInBytes())
				if min(len(want), rs) != size || isSteps != (len(want) < rs) {
					t.Fatalf("%s %q: %d docs in %d bytes (steps %v); steps take %d, roaring %d",
						field, k, p.postings.GetCardinality(), size, isSteps, len(want), rs)
				}
				if isSteps {
					steps++
				} else {
					roar++
				}
			}
			err = it.Next()
		}
	}
	t.Logf("lists as steps %d, as roaring %d", steps, roar)
	if steps == 0 || roar == 0 {
		t.Fatalf("want lists of both forms")
	}
}

// Any set of documents comes back exactly from either form: sparse,
// dense (over 4096 in a container, yet smaller as steps), several
// containers, numbers near 1<<32, runs.
func TestPostingsDocsRoundTrip(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	sets := map[string][]uint32{
		"one":      {7},
		"zero":     {0},
		"top":      {math.MaxUint32 - 1, math.MaxUint32},
		"runs":     nil,
		"dense":    nil,
		"spread":   nil,
		"crossing": nil,
	}
	for d := uint32(0); d < 70000; d += 1 + uint32(r.Intn(25)) {
		sets["dense"] = append(sets["dense"], d) // ~5000 a container
	}
	for d := uint32(3); d < 1<<31; d += 1 + uint32(r.Intn(1<<22)) {
		sets["spread"] = append(sets["spread"], d)
	}
	for d := uint32(100); d < 400000; d += 1000 {
		for k := uint32(0); k < 30; k++ {
			sets["runs"] = append(sets["runs"], d+k)
		}
	}
	for d := uint32(65530); d < 65545; d++ {
		sets["crossing"] = append(sets["crossing"], d)
	}
	var docs []uint32
	var sbuf []byte
	got := roaring.NewBitmap()
	for name, set := range sets {
		in := roaring.BitmapOf(set...)
		var w bytes.Buffer
		if _, err := writeDocsWithLen(in.Clone(), &w, make([]byte, binary.MaxVarintLen64)); err != nil {
			t.Fatal(err)
		}
		h, n := binary.Uvarint(w.Bytes())
		b := w.Bytes()[n:]
		if int(h>>1) != len(b) {
			t.Fatalf("%s: length %d, %d bytes", name, h>>1, len(b))
		}
		if h&1 == 1 {
			var err error
			docs, sbuf, err = readDocs(got, b, docs, sbuf, true)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
		} else if _, err := got.FromBuffer(b); err != nil {
			t.Fatal(err)
		}
		if !got.Equals(in) {
			t.Fatalf("%s (steps %v): %d docs back, want %d", name, h&1 == 1, got.GetCardinality(), in.GetCardinality())
		}
		t.Logf("%-8s %6d docs: %6d bytes, steps %v", name, in.GetCardinality(), len(b), h&1 == 1)
	}
}

// Bitmaps read from steps hold up after the postings list is reused for
// other terms: roaring shares a read bitmap's containers (copy on
// write, taking them as immutable as a segment's mapped bytes), as
// DocNumbers does ORing each id's documents together.
func TestPostingsDocsOutliveReuse(t *testing.T) {
	dir := t.TempDir()
	bl := NewBlockLocsPlugin()
	sb, _, err := bl.New(posTestDocs("a", 300, 1))
	if err != nil {
		t.Fatal(err)
	}
	s := persistAndOpen(t, bl, sb, filepath.Join(dir, "a.zap"))
	ids := []string{"a003", "a017", "a150", "a299"}
	got, err := s.DocNumbers(ids)
	if err != nil {
		t.Fatal(err)
	}
	want := roaring.New()
	for _, id := range ids {
		one, err := s.DocNumbers([]string{id})
		if err != nil {
			t.Fatal(err)
		}
		if one.GetCardinality() != 1 {
			t.Fatalf("%s: %d docs", id, one.GetCardinality())
		}
		want.Or(one)
	}
	if !got.Equals(want) || got.GetCardinality() != uint64(len(ids)) {
		t.Fatalf("DocNumbers %v, want %v", got.ToArray(), want.ToArray())
	}
}
