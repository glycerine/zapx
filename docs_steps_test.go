package zap

import (
	"encoding/binary"
	"path/filepath"
	"testing"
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
			if v&FSTValEncodingMask != FSTValEncoding1Hit {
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
