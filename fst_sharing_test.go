package zap

import (
	"bytes"
	"encoding/binary"
	"path/filepath"
	"testing"

	"github.com/glycerine/vellum"
)

// A segment's term dictionaries share suffixes: each is no larger than
// vellum's default builder (suffix sharing on) makes of the same terms
// and values. Without sharing a dictionary of many terms is a sixth
// larger.
func TestDictionariesShareSuffixes(t *testing.T) {
	dir := t.TempDir()
	bl := NewBlockLocsPlugin()
	sb, _, err := bl.New(posTestDocs("a", 300, 1))
	if err != nil {
		t.Fatal(err)
	}
	s := persistAndOpen(t, bl, sb, filepath.Join(dir, "a.zap"))
	for _, field := range []string{"body", "_id", "_all"} {
		d, err := s.dictionary(field)
		if err != nil {
			t.Fatal(err)
		}
		var b bytes.Buffer
		vb, err := vellum.New(&b, nil)
		if err != nil {
			t.Fatal(err)
		}
		it, err := d.fst.Iterator(nil, nil)
		for err == nil {
			k, v := it.Current()
			if err := vb.Insert(k, v); err != nil {
				t.Fatal(err)
			}
			err = it.Next()
		}
		if err := vb.Close(); err != nil {
			t.Fatal(err)
		}
		if got := dictBytes(s, field); got > b.Len() {
			t.Errorf("%s: dictionary %d bytes; %d with suffixes shared", field, got, b.Len())
		}
	}
}

// dictBytes: the bytes of field's term dictionary (FST) in s.
func dictBytes(s *Segment, field string) int {
	pos := s.fieldsSectionsMap[s.fieldsMap[field]-1][SectionInvertedTextIndex]
	for i := 0; i < 2; i++ { // the doc values' offsets
		_, n := binary.Uvarint(s.mem[pos:])
		pos += uint64(n)
	}
	dictLoc, _ := binary.Uvarint(s.mem[pos:])
	vl, _ := binary.Uvarint(s.mem[dictLoc:])
	return int(vl)
}
