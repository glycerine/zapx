package zap

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/RoaringBitmap/roaring/v2"
	index "github.com/blevesearch/bleve_index_api"
	segment "github.com/blevesearch/scorch_segment_api/v2"
)

// newStubFieldPositions is a text field with term vectors that records
// positions only (start and end 0, as brief's ES fields), positions
// skipping where words are missing (stop words keep their place).
func newStubFieldPositions(name string, words []string, positions []int) *stubField {
	freqs := make(index.TokenFrequencies)
	for i, w := range words {
		tf, ok := freqs[w]
		if !ok {
			tf = &index.TokenFreq{Term: []byte(w)}
			freqs[w] = tf
		}
		tf.SetFrequency(tf.Frequency() + 1)
		tf.Locations = append(tf.Locations, &index.TokenLocation{Position: positions[i]})
	}
	f := newStubFieldSplitString(name, nil, "", false, false, true)
	f.analyzedFreqs = freqs
	f.analyzedLen = len(words)
	return f
}

// posTestDocs: documents whose body records positions only, with
// gaps, and fields whose runs are not positions only: offsets (body2)
// and array positions (tag).
func posTestDocs(id string, n int, seed int64) []index.Document {
	r := rand.New(rand.NewSource(seed))
	vocab := make([]string, 400)
	for i := range vocab {
		vocab[i] = fmt.Sprintf("w%d", i)
	}
	var docs []index.Document
	for d := 0; d < n; d++ {
		var words []string
		var ps []int
		p := 0
		for k := 50 + r.Intn(3000); k > 0; k-- {
			p += 1 + r.Intn(2) // sometimes a stop word's place between
			ps = append(ps, p)
			words = append(words, vocab[int(float64(len(vocab))*r.Float64()*r.Float64())])
		}
		did := fmt.Sprintf("%s%03d", id, d)
		docs = append(docs, newStubDocument(did, []*stubField{
			newStubFieldSplitString("_id", nil, did, true, false, false),
			newStubFieldPositions("body", words, ps),
			newStubFieldSplitString("body2", nil, strings.Join(words[:20], " "), false, false, true),
			newStubFieldSplitString("tag", []uint64{0}, "cold warm", true, false, true),
			newStubFieldSplitString("tag", []uint64{1}, "dark cold", true, false, true),
		}, "_all"))
	}
	return docs
}

// A run of positions only (one field, the posting's; no offsets or
// array positions; as many as the term's frequency) is written as its
// positions alone: the first, then each step, as uvarints. Nothing else:
// no length, field, start or end.
func TestPosLocsRunIsItsPositions(t *testing.T) {
	ps := []uint64{3, 9, 10, 300, 70000}
	var w locRunWriter
	w.reset(locsBlock, nil)
	w.postField = 2
	for _, p := range ps {
		w.add(2, p, 0, 0, nil)
	}
	got := w.finishRun(uint64(len(ps)))
	var want []byte
	prev := uint64(0)
	for _, p := range ps {
		want = binary.AppendUvarint(want, p-prev)
		prev = p
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("run %x, want %x", got, want)
	}
}

// Segments of the block format hold exactly what v17 segments do when
// runs of positions only mix with others; through skipping (Advance),
// merges that copy runs and merges that write them again, from and to
// other formats. Runs of positions only take hardly more than their
// steps as uvarints.
func TestPosLocsSegments(t *testing.T) {
	dir := t.TempDir()
	v17, dl, bl := &ZapPlugin{}, NewDeltaLocsPlugin(), NewBlockLocsPlugin()
	build := func(p *ZapPlugin, name, id string, seed int64) *Segment {
		sb, _, err := p.New(posTestDocs(id, 40, seed))
		if err != nil {
			t.Fatal(err)
		}
		return persistAndOpen(t, p, sb, filepath.Join(dir, name))
	}
	oldA, bA := build(v17, "oldA.zap", "a", 1), build(bl, "bA.zap", "a", 1)
	oldB, bB := build(v17, "oldB.zap", "b", 2), build(bl, "bB.zap", "b", 2)
	dA := build(dl, "dA.zap", "a", 1)
	if d := compareSegments(oldA, bA); d != "" {
		t.Fatalf("v17 and block segments differ: %s", d)
	}
	// locations of body: bytes per location
	locBytes, nlocs, ideal := 0, 0, 0
	d, err := bA.dictionary("body")
	if err != nil {
		t.Fatal(err)
	}
	it, err := d.fst.Iterator(nil, nil)
	for err == nil {
		_, v := it.Current()
		if v&FSTValEncodingMask != FSTValEncoding1Hit {
			fo, n1 := binary.Uvarint(bA.mem[v:])
			lo, _ := binary.Uvarint(bA.mem[v+uint64(n1):])
			_ = fo
			locBytes += int(v - lo)
			p, err := d.postingsListFromOffset(v, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			pi := p.iterator(true, true, true, nil)
			for x, err := pi.Next(); x != nil && err == nil; x, err = pi.Next() {
				nlocs += len(x.Locations())
				prev := uint64(0)
				for _, l := range x.Locations() {
					ideal += len(binary.AppendUvarint(nil, l.Pos()-prev))
					prev = l.Pos()
				}
			}
		}
		err = it.Next()
	}
	t.Logf("body: %d locations in %d bytes: %.2f B/loc; their steps as uvarints %d bytes",
		nlocs, locBytes, float64(locBytes)/float64(nlocs), ideal)
	if locBytes*100 > ideal*105 {
		t.Errorf("body: locations take %d bytes, their steps %d: want within 5%%", locBytes, ideal)
	}
	// skipping: Advance to every third doc gives v17's locations there
	for _, term := range []string{"w0", "w5", "w77", "cold"} {
		for _, field := range []string{"body", "tag", "_all"} {
			a, b := advanceLocs(t, oldA, field, term), advanceLocs(t, bA, field, term)
			if !reflect.DeepEqual(a, b) {
				t.Fatalf("%s %s: advancing, locations differ", field, term)
			}
		}
	}
	merge := func(p *ZapPlugin, name string, segs ...*Segment) *Segment {
		in := make([]segment.Segment, len(segs))
		drops := make([]*roaring.Bitmap, len(segs))
		for i, s := range segs {
			in[i] = s
		}
		drops[0] = roaring.BitmapOf(3, 17)
		path := filepath.Join(dir, name)
		if _, _, err := p.Merge(in, drops, path, nil, nil); err != nil {
			t.Fatal(err)
		}
		s, err := p.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		return s.(*Segment)
	}
	mergeNoDrops := func(p *ZapPlugin, name string, segs ...*Segment) *Segment {
		in := make([]segment.Segment, len(segs))
		for i, s := range segs {
			in[i] = s
		}
		path := filepath.Join(dir, name)
		if _, _, err := p.Merge(in, make([]*roaring.Bitmap, len(segs)), path, nil, nil); err != nil {
			t.Fatal(err)
		}
		s, err := p.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		return s.(*Segment)
	}
	want := merge(v17, "m17.zap", oldA, oldB)
	for name, got := range map[string]*Segment{
		"block from block": merge(bl, "mbb.zap", bA, bB),
		"block from v17":   merge(bl, "mb17.zap", oldA, oldB),
		"block from delta": merge(bl, "mbd.zap", dA, oldB),
		"v17 from block":   merge(v17, "m17b.zap", bA, bB),
		"delta from block": merge(dl, "mdb.zap", bA, bB),
	} {
		if d := compareSegments(want, got); d != "" {
			t.Fatalf("%s: merged segments differ: %s", name, d)
		}
	}
	wantCopy := mergeNoDrops(v17, "c17.zap", oldA, oldB)
	if d := compareSegments(wantCopy, mergeNoDrops(bl, "cbb.zap", bA, bB)); d != "" {
		t.Fatalf("block from block, copying: %s", d)
	}
}

// advanceLocs: the locations of term in field at every third document,
// reached by Advance.
func advanceLocs(t *testing.T, s *Segment, field, term string) []string {
	t.Helper()
	d, err := s.dictionary(field)
	if err != nil {
		t.Fatal(err)
	}
	pl, err := d.PostingsList([]byte(term), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	it := pl.Iterator(true, true, true, nil)
	var out []string
	for doc := uint64(0); doc < s.Count(); doc += 3 {
		p, err := it.Advance(doc)
		if err != nil {
			t.Fatal(err)
		}
		if p == nil {
			break
		}
		for _, l := range p.Locations() {
			out = append(out, fmt.Sprintf("%d %s %d %d %d %v", p.Number(), l.Field(), l.Pos(), l.Start(), l.End(), l.ArrayPositions()))
		}
		doc = p.Number()
	}
	return out
}
