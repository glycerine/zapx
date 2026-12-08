package zap

import (
	"fmt"
	"testing"

	index "github.com/blevesearch/bleve_index_api"
	segment "github.com/blevesearch/scorch_segment_api/v2"
)

// Doc values of a field whose compression is skipped, then of one
// compressed, in a segment, each read back as written: the one coder
// that codes every field's doc values keeps snappy's output apart from
// the chunk it reads. Before: once a chunk went uncompressed, the
// compressed output went to that chunk's own buffer, the next field's
// chunk compressed into itself.
func TestDocValuesMixedCompression(t *testing.T) {
	var docs []index.Document
	for i := range 3000 {
		id := fmt.Sprintf("d%d", i)
		a := newStubFieldSplitString("a", nil, fmt.Sprintf("plain%d", i), false, true, false)
		a.options |= index.SkipDVCompression
		b := newStubFieldSplitString("b", nil, fmt.Sprintf("packed%d", i%97), false, true, false)
		c := newStubFieldSplitString("c", nil, fmt.Sprintf("other%d", i%13), false, true, false)
		docs = append(docs, newStubDocument(id, []*stubField{
			newStubFieldSplitString("_id", nil, id, true, false, false), a, b, c,
		}, ""))
	}
	for round := range 2 {
		sb, _, err := zapPlugin.New(docs)
		if err != nil {
			t.Fatal(err)
		}
		dv := sb.(segment.DocValueVisitable)
		for _, n := range []int{0, 1, 1023, 1024, 2999} {
			got := map[string]string{}
			_, err := dv.VisitDocValues(uint64(n), []string{"a", "b", "c"}, func(field string, term []byte) {
				got[field] = string(term)
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			want := map[string]string{"a": fmt.Sprintf("plain%d", n), "b": fmt.Sprintf("packed%d", n%97), "c": fmt.Sprintf("other%d", n%13)}
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("round %d doc %d: doc values %v, want %v", round, n, got, want)
			}
		}
		sb.Close()
	}
}
