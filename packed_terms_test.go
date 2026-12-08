package zap

import (
	"path/filepath"
	"sort"
	"sync/atomic"
	"testing"

	index "github.com/blevesearch/bleve_index_api"
)

// packedTermsField is a stubField whose terms come packed, as bleve's
// analysis keeps them (VisitPackedTerms), its TokenFreqs without
// Locations; maps counts the calls for TokenFreqs.
type packedTermsField struct {
	*stubField
	maps *atomic.Int64
}

func (p *packedTermsField) HasPackedLocations() bool { return true }

func (p *packedTermsField) PackedTermCount() int { return len(p.stubField.analyzedFreqs) }

func (p *packedTermsField) terms() []string {
	var ts []string
	for t := range p.stubField.analyzedFreqs {
		ts = append(ts, t)
	}
	sort.Strings(ts)
	return ts
}

func (p *packedTermsField) body(term string) (int, []byte) {
	tf := p.stubField.analyzedFreqs[term]
	var locs []testLoc
	for _, l := range tf.Locations {
		locs = append(locs, testLoc{pos: uint64(l.Position), start: uint64(l.Start), end: uint64(l.End)})
	}
	return len(locs), packTestBody(locs)
}

func (p *packedTermsField) VisitPackedTerms(fn func(term []byte, freq int, field string, arrayPositions []uint64, n int, packed []byte)) {
	for _, t := range p.terms() {
		n, b := p.body(t)
		fn([]byte(t), p.stubField.analyzedFreqs[t].Frequency(), "", p.arrayPositions, n, b)
	}
}

func (p *packedTermsField) VisitPackedLocations(term string, fn func(field string, arrayPositions []uint64, n int, packed []byte)) {
	if _, ok := p.stubField.analyzedFreqs[term]; ok {
		n, b := p.body(term)
		fn("", p.arrayPositions, n, b)
	}
}

func (p *packedTermsField) AnalyzedTokenFrequencies() index.TokenFrequencies {
	p.maps.Add(1)
	rv := index.TokenFrequencies{}
	for t, tf := range p.stubField.analyzedFreqs {
		c := &index.TokenFreq{Term: tf.Term}
		c.SetFrequency(tf.Frequency())
		rv[t] = c
	}
	return rv
}

// A segment of fields whose terms come packed (VisitPackedTerms) holds
// what one of the same fields as TokenFreqs does, two same-named fields
// of a document sharing a term included, and is built without asking
// any of them for their TokenFreqs.
func TestPackedTermsFields(t *testing.T) {
	var maps atomic.Int64
	docs := func(packed bool) []index.Document {
		var out []index.Document
		for i, id := range []string{"a", "b", "c"} {
			fs := []*stubField{
				newStubFieldSplitString("_id", nil, id, true, false, false),
				newStubFieldSplitString("body", nil, "the cold dark night the night "+id, false, false, true),
				newStubFieldSplitString("tag", []uint64{0}, "cold warm", true, false, true),
				newStubFieldSplitString("tag", []uint64{1}, "dark cold x"+string(rune('a'+i)), true, false, true),
			}
			d := newStubDocument(id, fs, "_all")
			if packed {
				for k, f := range d.fields {
					if f.name != "_id" {
						d.packedFields = append(d.packedFields, k)
					}
				}
				d.packedMaps = &maps
			}
			out = append(out, d)
		}
		return out
	}
	dir := t.TempDir()
	p := NewBlockLocsPlugin()
	build := func(packed bool, name string) *Segment {
		sb, _, err := p.New(docs(packed))
		if err != nil {
			t.Fatal(err)
		}
		return persistAndOpen(t, p, sb, filepath.Join(dir, name))
	}
	plain := build(false, "plain.zap")
	maps.Store(0)
	packed := build(true, "packed.zap")
	if d := compareSegments(plain, packed); d != "" {
		t.Fatalf("segments differ: %s", d)
	}
	if n := maps.Load(); n != 0 {
		t.Fatalf("packed fields were asked for their TokenFreqs %d times, want none", n)
	}
}
