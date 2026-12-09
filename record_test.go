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
