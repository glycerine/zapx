package zap

import (
	"encoding/binary"
	"path/filepath"
	"testing"
)

// A postings list's record starts with the byte lengths of its freq and
// location streams, which end where it starts (not their offsets in
// the file, 3 or 4 bytes in a large segment); a stream's header is the
// ends of all its chunks but the last, which its length gives (their
// count the segment's documents and the chunk size give). So a term in
// one document, its streams of one chunk, pays a byte for each length
// and nothing for headers.
func TestPostingsRecordIsLengths(t *testing.T) {
	dir := t.TempDir()
	bl := NewBlockLocsPlugin()
	sb, _, err := bl.New(posTestDocs("a", 300, 1))
	if err != nil {
		t.Fatal(err)
	}
	s := persistAndOpen(t, bl, sb, filepath.Join(dir, "a.zap"))
	if len(s.mem) < 1<<21 {
		t.Fatalf("segment of %d bytes: want offsets of 3 bytes or more", len(s.mem))
	}
	singles := 0
	for _, field := range []string{"body", "body2", "_id"} {
		d, err := s.dictionary(field)
		if err != nil {
			t.Fatal(err)
		}
		it, err := d.fst.Iterator(nil, nil)
		for err == nil {
			k, v := it.Current()
			if v&FSTValEncodingMask != FSTValEncoding1Hit {
				p, perr := d.postingsListFromOffset(v, nil, nil)
				if perr != nil {
					t.Fatal(perr)
				}
				tfLen, n1 := binary.Uvarint(s.mem[v:])
				locLen, n2 := binary.Uvarint(s.mem[v+uint64(n1):])
				if p.freqOffset != v-tfLen-locLen || (locLen > 0 && p.locOffset != v-locLen) {
					t.Fatalf("%s %q: record %d %d at %d; streams at %d, %d", field, k, tfLen, locLen, v, p.freqOffset, p.locOffset)
				}
				if p.postings.GetCardinality() == 1 {
					singles++
					if n1+n2 != 2 {
						t.Fatalf("%s %q: one doc; record lengths take %d bytes", field, k, n1+n2)
					}
					// no header: the stream is the posting's freq value alone
					v, m := binary.Uvarint(s.mem[p.freqOffset:])
					pi := p.iterator(true, false, false, nil)
					x, _ := pi.Next()
					if freq, _, _ := decodeFreqLocs(v); x == nil || freq != x.Frequency() || uint64(m) != tfLen {
						t.Fatalf("%s %q: one doc; freq stream %d bytes, its value %d bytes", field, k, tfLen, m)
					}
				}
			}
			err = it.Next()
		}
	}
	if singles == 0 {
		t.Fatal("no terms of one document")
	}
}

// A term in one document is one record: its document number (shifted,
// the low bit set) then the posting's freq value and its location run
// at once, no lengths: the freq value is a uvarint and the run's size
// follows from it. Other lists' records start with their freq stream's
// length, shifted, the low bit clear.
func TestOneDocumentTermIsOneRecord(t *testing.T) {
	dir := t.TempDir()
	bl := NewBlockLocsPlugin()
	sb, _, err := bl.New(posTestDocs("a", 300, 1))
	if err != nil {
		t.Fatal(err)
	}
	s := persistAndOpen(t, bl, sb, filepath.Join(dir, "a.zap"))
	singles, others := 0, 0
	for _, field := range []string{"body", "body2", "_id", "tag"} {
		d, err := s.dictionary(field)
		if err != nil {
			t.Fatal(err)
		}
		it, err := d.fst.Iterator(nil, nil)
		for err == nil {
			k, v := it.Current()
			if v&FSTValEncodingMask != FSTValEncoding1Hit {
				p, perr := d.postingsListFromOffset(v, nil, nil)
				if perr != nil {
					t.Fatal(perr)
				}
				h, n := binary.Uvarint(s.mem[v:])
				if p.postings.GetCardinality() == 1 {
					singles++
					doc := uint64(p.postings.Minimum())
					if h != doc<<1|1 || p.freqOffset != v+uint64(n) {
						t.Fatalf("%s %q: one doc (%d); record starts %d, freq stream at %d (record at %d)", field, k, doc, h, p.freqOffset, v)
					}
					_, fl := binary.Uvarint(s.mem[p.freqOffset:])
					if p.locLen > 0 && p.locOffset != p.freqOffset+uint64(fl) {
						t.Fatalf("%s %q: one doc; locations at %d, after the freq value %d", field, k, p.locOffset, p.freqOffset+uint64(fl))
					}
				} else {
					others++
					if h&1 != 0 || h>>1 != p.freqLen {
						t.Fatalf("%s %q: %d docs; record starts %d, freq stream %d bytes", field, k, p.postings.GetCardinality(), h, p.freqLen)
					}
				}
			}
			err = it.Next()
		}
	}
	if singles == 0 || others == 0 {
		t.Fatalf("one-doc terms %d, others %d: want both", singles, others)
	}
}
