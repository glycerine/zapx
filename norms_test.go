package zap

import (
	"encoding/binary"
	"math"
	"path/filepath"
	"testing"

	"github.com/RoaringBitmap/roaring/v2"
	segment "github.com/blevesearch/scorch_segment_api/v2"
)

// A posting's norm is its document's length of the field, which the
// field lengths section keeps once per document; the postings do not
// repeat it. Their freq/norm stream (past its chunk header) is the
// freq values alone, and each
// posting's Norm still comes out 1/sqrt(length): in new segments, and
// after merges that copy postings or write them again.
func TestNormsAreTheFieldLengths(t *testing.T) {
	dir := t.TempDir()
	bl := NewBlockLocsPlugin()
	build := func(name, id string, seed int64) *Segment {
		sb, _, err := bl.New(posTestDocs(id, 40, seed))
		if err != nil {
			t.Fatal(err)
		}
		return persistAndOpen(t, bl, sb, filepath.Join(dir, name))
	}
	a, b := build("a.zap", "a", 1), build("b.zap", "b", 2)
	merge := func(name string, drops []*roaring.Bitmap) *Segment {
		path := filepath.Join(dir, name)
		if _, _, err := bl.Merge([]segment.Segment{a, b}, drops, path, nil, nil); err != nil {
			t.Fatal(err)
		}
		s, err := bl.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		return s.(*Segment)
	}
	segs := map[string]*Segment{
		"new":             a,
		"merged, copying": merge("c.zap", []*roaring.Bitmap{nil, nil}),
		"merged, again":   merge("d.zap", []*roaring.Bitmap{roaring.BitmapOf(3, 17), nil}),
	}
	for name, s := range segs {
		for _, field := range []string{"body", "body2", "tag", "_all"} {
			lens, _, _, ok := s.FieldLengths(field)
			if !ok {
				t.Fatalf("%s %s: no field lengths", name, field)
			}
			d, err := s.dictionary(field)
			if err != nil {
				t.Fatal(err)
			}
			tfBytes, freqBytes, postings := 0, 0, 0
			it, err := d.fst.Iterator(nil, nil)
			for err == nil {
				_, v := it.Current()
				p, perr := d.postingsListFromOffset(v, nil, nil)
				if perr != nil {
					t.Fatal(perr)
				}
				if v&FSTValEncodingMask != FSTValEncoding1Hit {
					fo, n1 := binary.Uvarint(s.mem[v:])
					lo, _ := binary.Uvarint(s.mem[v+uint64(n1):])
					if lo == termNotEncoded {
						t.Fatalf("%s %s: no locations", name, field)
					}
					// less the chunk header: their count and offsets
					nc, h := binary.Uvarint(s.mem[fo:])
					for k := uint64(0); k < nc; k++ {
						_, m := binary.Uvarint(s.mem[fo+uint64(h):])
						h += m
					}
					tfBytes += int(lo-fo) - h
				}
				pi := p.iterator(true, true, false, nil)
				for x, xerr := pi.Next(); x != nil && xerr == nil; x, xerr = pi.Next() {
					postings++
					want := float64(float32(1 / math.Sqrt(float64(lens[x.Number()]))))
					if x.Norm() != want {
						t.Fatalf("%s %s doc %d: norm %v, want %v (length %d)",
							name, field, x.Number(), x.Norm(), want, lens[x.Number()])
					}
					if v&FSTValEncodingMask != FSTValEncoding1Hit {
						freqBytes += len(binary.AppendUvarint(nil, encodeFreqLocs(x.Frequency(), true, field == "body")))
					}
				}
				err = it.Next()
			}
			if tfBytes*100 > freqBytes*110 {
				t.Errorf("%s %s: freq/norm %d bytes for %d postings; their freqs alone %d: want within 10%%",
					name, field, tfBytes, postings, freqBytes)
			}
		}
	}
}
