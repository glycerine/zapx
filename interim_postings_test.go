package zap

import (
	"fmt"
	"runtime"
	"strings"
	"testing"

	index "github.com/blevesearch/bleve_index_api"
)

// Building a segment of one document with many distinct terms (a large
// field) costs little a term: no roaring bitmap (or iterator, or
// serialization buffer) of a term's own while it has one document, and
// term dictionaries sized at once from the doc's own term count rather
// than grown. It took 1,695 bytes a term.
func TestInterimPostingsOneDocTerms(t *testing.T) {
	const terms = 100000
	var b strings.Builder
	for i := range terms {
		fmt.Fprintf(&b, "t%d ", i)
	}
	doc := newStubDocument("a", []*stubField{
		newStubFieldSplitString("_id", nil, "a", true, false, false),
		newStubFieldSplitString("body", nil, strings.TrimSpace(b.String()), false, false, false),
	}, "")
	build := func() uint64 {
		var m0, m1 runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&m0)
		sb, _, err := NewBlockLocsPlugin().New([]index.Document{doc})
		if err != nil {
			t.Fatal(err)
		}
		runtime.ReadMemStats(&m1)
		runtime.KeepAlive(sb)
		return m1.TotalAlloc - m0.TotalAlloc
	}
	build() // pools warmed
	best := build()
	for range 2 {
		best = min(best, build())
	}
	per := float64(best) / terms
	t.Logf("%d terms: %d bytes allocated building the segment, %.0f a term", terms, best, per)
	if per > 700 {
		t.Fatalf("%.0f bytes a term, want at most 700", per)
	}
}
