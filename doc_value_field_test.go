package zap

import (
	"fmt"
	"os"
	"testing"

	"github.com/RoaringBitmap/roaring/v2"
	index "github.com/blevesearch/bleve_index_api"
	seg "github.com/blevesearch/scorch_segment_api/v2"
)

// dvOnlyField is a field that gives its doc value itself (DocValueField)
// and has no terms.
type dvOnlyField struct {
	stubField
	dv []byte
}

func (f *dvOnlyField) DocValue() []byte { return f.dv }

// dvDocument is a stubDocument with other fields too.
type dvDocument struct {
	stubDocument
	extra []index.Field
}

func (d *dvDocument) VisitFields(visitor index.FieldVisitor) {
	d.stubDocument.VisitFields(visitor)
	for _, f := range d.extra {
		visitor(f)
	}
}

// dvOnlyValue is doc i's value: bytes no term holds, with 0xfe in it
// (anything but the terms' separator).
func dvOnlyValue(prefix string, i int) []byte {
	return []byte(fmt.Sprintf("%s%d\xfe%d\xfe%d", prefix, i, i, i))
}

// dvOnlyDocs: docs with an indexed "title" and, every doc but each
// third, the doc-value-only field "v".
func dvOnlyDocs(prefix string, n int) []index.Document {
	var docs []index.Document
	for i := range n {
		id := fmt.Sprintf("%s%d", prefix, i)
		d := &dvDocument{stubDocument: *newStubDocument(id, []*stubField{
			newStubFieldSplitString("_id", nil, id, true, false, false),
			newStubFieldSplitString("title", nil, "t"+id, false, false, false),
		}, "")}
		if i%3 != 2 {
			d.extra = append(d.extra, &dvOnlyField{
				stubField: stubField{name: "v", encodedType: 't', options: index.DocValues},
				dv:        dvOnlyValue(prefix, i),
			})
		}
		docs = append(docs, d)
	}
	return docs
}

func checkDVOnly(t *testing.T, what string, s seg.Segment, want [][]byte) {
	t.Helper()
	dv := s.(seg.DocValueVisitable)
	for n, w := range want {
		var got [][]byte
		_, err := dv.VisitDocValues(uint64(n), []string{"v"}, func(field string, term []byte) {
			got = append(got, append([]byte(nil), term...))
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		switch {
		case w == nil && len(got) != 0:
			t.Fatalf("%s: doc %d has doc values %q, want none", what, n, got)
		case w != nil && (len(got) != 1 || string(got[0]) != string(w)):
			t.Fatalf("%s: doc %d has doc values %q, want %q", what, n, got, w)
		}
	}
	d, err := s.Dictionary("v")
	if err != nil {
		t.Fatal(err)
	}
	it := d.AutomatonIterator(nil, nil, nil)
	if e, _ := it.Next(); e != nil {
		t.Fatalf("%s: field v has the term %q, want none", what, e.Term)
	}
}

// A field that gives its doc value (DocValueField) has that value as
// its doc value, as given, and no term, in a new segment, a persisted
// one and a merge of them. Before: a field's doc values were its terms,
// so a value was a term in the dictionary as well.
func TestDocValueField(t *testing.T) {
	want := func(prefix string, n int, drop ...int) [][]byte {
		var w [][]byte
	next:
		for i := range n {
			for _, d := range drop {
				if d == i {
					continue next
				}
			}
			if i%3 == 2 {
				w = append(w, nil)
			} else {
				w = append(w, dvOnlyValue(prefix, i))
			}
		}
		return w
	}
	sb1, _, err := zapPlugin.New(dvOnlyDocs("a", 7))
	if err != nil {
		t.Fatal(err)
	}
	checkDVOnly(t, "new", sb1, want("a", 7))

	p1, p2, p3 := getTempPath("dv1.zap"), getTempPath("dv2.zap"), getTempPath("dv3.zap")
	for _, p := range []string{p1, p2, p3} {
		_ = os.RemoveAll(p)
		defer os.RemoveAll(p)
	}
	if err := PersistSegmentBase(sb1.(*SegmentBase), p1); err != nil {
		t.Fatal(err)
	}
	sb2, _, err := zapPlugin.New(dvOnlyDocs("b", 4))
	if err != nil {
		t.Fatal(err)
	}
	if err := PersistSegmentBase(sb2.(*SegmentBase), p2); err != nil {
		t.Fatal(err)
	}
	s1, err := zapPlugin.Open(p1)
	if err != nil {
		t.Fatal(err)
	}
	defer s1.Close()
	s2, err := zapPlugin.Open(p2)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	checkDVOnly(t, "opened", s1, want("a", 7))

	drops := []*roaring.Bitmap{roaring.BitmapOf(1), roaring.BitmapOf(0)}
	if _, _, err := zapPlugin.Merge([]seg.Segment{s1, s2}, drops, p3, nil, nil); err != nil {
		t.Fatal(err)
	}
	s3, err := zapPlugin.Open(p3)
	if err != nil {
		t.Fatal(err)
	}
	defer s3.Close()
	checkDVOnly(t, "merged", s3, append(want("a", 7, 1), want("b", 4, 0)...))
}
