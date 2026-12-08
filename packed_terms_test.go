package zap

import (
	"fmt"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"unsafe"

	index "github.com/blevesearch/bleve_index_api"
)

// packedStubField is a stubField whose terms come packed, as bleve's
// analysis keeps them (VisitPackedTerms), its TokenFreqs without
// Locations; maps counts the calls for TokenFreqs.
type packedStubField struct {
	*stubField
	maps *atomic.Int64

	// the sorted terms and their packed locations, made once
	sorted []string
	bodies [][]byte
	counts []int
}

func (p *packedStubField) HasPackedLocations() bool { return true }

func (p *packedStubField) PackedTermCount() int { return len(p.stubField.analyzedFreqs) }

func (p *packedStubField) terms() []string {
	var ts []string
	for t := range p.stubField.analyzedFreqs {
		ts = append(ts, t)
	}
	sort.Strings(ts)
	return ts
}

func (p *packedStubField) body(term string) (int, []byte) {
	tf := p.stubField.analyzedFreqs[term]
	var locs []testLoc
	for _, l := range tf.Locations {
		locs = append(locs, testLoc{pos: uint64(l.Position), start: uint64(l.Start), end: uint64(l.End)})
	}
	return len(locs), packTestBody(locs)
}

func (p *packedStubField) VisitPackedTerms(fn func(term []byte, freq int, field string, arrayPositions []uint64, n int, packed []byte)) {
	if p.sorted == nil {
		p.sorted = p.terms()
		for _, t := range p.sorted {
			n, b := p.body(t)
			p.counts, p.bodies = append(p.counts, n), append(p.bodies, b)
		}
	}
	for i, t := range p.sorted {
		fn(unsafe.Slice(unsafe.StringData(t), len(t)), p.stubField.analyzedFreqs[t].Frequency(), "", p.arrayPositions, p.counts[i], p.bodies[i])
	}
}

func (p *packedStubField) VisitPackedLocations(term string, fn func(field string, arrayPositions []uint64, n int, packed []byte)) {
	if _, ok := p.stubField.analyzedFreqs[term]; ok {
		n, b := p.body(term)
		fn("", p.arrayPositions, n, b)
	}
}

func (p *packedStubField) AnalyzedTokenFrequencies() index.TokenFrequencies {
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

// Building a segment of many small packed docs again (the interim
// pooled) allocates little a posting besides the segment's own bytes:
// the runs of packed locations come from one backing of 24-byte runs,
// not a slice grown for each term of 64-byte ones; no doc-value term
// lists are made for fields without doc values; and the segment's
// buffer is sized once, near what it holds, rather than guessed from
// the last segment and then grown to twice what it held. Before: 129.6
// bytes a posting in all, the buffer 2.1 times the segment.
func TestPackedTermsAllocsPerPosting(t *testing.T) {
	docs, per := packedTestDocs(2000)
	postings := 0
	for _, n := range per {
		postings += n
	}
	p := NewBlockLocsPlugin()
	var segLen, segCap int
	build := func() {
		sb, _, err := p.New(docs)
		if err != nil {
			t.Fatal(err)
		}
		b := sb.(*SegmentBase)
		segLen, segCap = len(b.mem), cap(b.mem)
		sb.Close()
	}
	build() // warm the stub fields' caches and the pooled interim
	best := uint64(1 << 62)
	for range 3 {
		var m0, m1 runtime.MemStats
		runtime.ReadMemStats(&m0)
		build()
		runtime.ReadMemStats(&m1)
		best = min(best, m1.TotalAlloc-m0.TotalAlloc)
	}
	other := float64(best-uint64(segCap)) / float64(postings)
	t.Logf("%d docs, %d postings: %d bytes allocated, the segment %d bytes in a buffer of %d; %.1f bytes a posting besides",
		len(docs), postings, best, segLen, segCap, other)
	if other > 32 {
		t.Fatalf("%.1f bytes allocated a posting besides the segment, want at most 32", other)
	}
	if segCap*10 > segLen*14 {
		t.Fatalf("segment buffer %d bytes for %d: want at most 1.4 times", segCap, segLen)
	}
}

// packedTestDocs is n small docs of a packed body field of 60 words,
// and the postings of each.
func packedTestDocs(n int) ([]index.Document, []int) {
	var maps atomic.Int64
	words := []string{"alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel"}
	var docs []index.Document
	var per []int
	for i := range n {
		var b strings.Builder
		distinct := map[string]bool{}
		for k := range 60 {
			w := fmt.Sprintf("%s%d", words[(i+k)%len(words)], (i*7+k*13)%500)
			distinct[w] = true
			if k > 0 {
				b.WriteByte(' ')
			}
			b.WriteString(w)
		}
		per = append(per, len(distinct))
		id := fmt.Sprintf("d%d", i)
		d := newStubDocument(id, []*stubField{
			newStubFieldSplitString("_id", nil, id, true, false, false),
			newStubFieldSplitString("body", nil, b.String(), false, false, true),
		}, "")
		d.packedFields, d.packedMaps = []int{1}, &maps
		d.cacheWrappers()
		docs = append(docs, d)
	}
	return docs, per
}

// Segments built one after another, a little larger each time and with
// collections between, as a shard's indexing builds them, reuse the
// interim's working state: a collection does not take it (a sync.Pool
// is emptied by every one), and a backing outgrown grows with room for
// the next. Before: each segment remade its backings.
func TestSuccessiveSegmentsReuseWorkingState(t *testing.T) {
	docs, per := packedTestDocs(2000)
	p := NewBlockLocsPlugin()
	build := func(n int) int {
		sb, _, err := p.New(docs[:n])
		if err != nil {
			t.Fatal(err)
		}
		c := cap(sb.(*SegmentBase).mem)
		sb.Close()
		return c
	}
	build(2000) // warm the stub fields' caches, all of them
	// then drop that interim, for one warmed by a smaller segment
	for len(interimsKept) > 0 {
		<-interimsKept
	}
	runtime.GC()
	runtime.GC()
	build(1700)
	worst := 0.0
	for _, n := range []int{1800, 1900, 2000} {
		postings := 0
		for _, k := range per[:n] {
			postings += k
		}
		runtime.GC()
		runtime.GC()
		var m0, m1 runtime.MemStats
		runtime.ReadMemStats(&m0)
		segCap := build(n)
		runtime.ReadMemStats(&m1)
		other := float64(m1.TotalAlloc-m0.TotalAlloc-uint64(segCap)) / float64(postings)
		t.Logf("%d docs, %d postings: %.1f bytes a posting besides the segment", n, postings, other)
		worst = max(worst, other)
	}
	if worst > 32 {
		t.Fatalf("%.1f bytes allocated a posting besides the segment, want at most 32", worst)
	}
}
