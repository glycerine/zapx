package zap

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/RoaringBitmap/roaring/v2"
	index "github.com/blevesearch/bleve_index_api"
	seg "github.com/blevesearch/scorch_segment_api/v2"
)

// fieldLengthDocs: docs whose "body" has the given numbers of words
// (0: no body), and a "title" of one word.
func fieldLengthDocs(prefix string, words []int) []index.Document {
	var docs []index.Document
	for i, n := range words {
		id := fmt.Sprintf("%s%d", prefix, i)
		fs := []*stubField{
			newStubFieldSplitString("_id", nil, id, true, false, false),
			newStubFieldSplitString("title", nil, "t"+id, false, false, false),
		}
		if n > 0 {
			var w []string
			for k := range n {
				w = append(w, fmt.Sprintf("w%d", k))
			}
			fs = append(fs, newStubFieldSplitString("body", nil, strings.Join(w, " "), false, false, true))
		}
		docs = append(docs, newStubDocument(id, fs, ""))
	}
	return docs
}

func checkFieldLengths(t *testing.T, what string, s seg.Segment, field string, want []uint32) {
	t.Helper()
	sb, ok := s.(interface {
		FieldLengths(field string) (lens []uint32, docs, total uint64, ok bool)
	})
	if !ok {
		t.Fatalf("%s: %T has no FieldLengths", what, s)
	}
	lens, docs, total, ok := sb.FieldLengths(field)
	if !ok {
		t.Fatalf("%s: no lengths of %s", what, field)
	}
	var wd, wt uint64
	for _, l := range want {
		if l > 0 {
			wd++
			wt += uint64(l)
		}
	}
	if fmt.Sprint(lens) != fmt.Sprint(want) || docs != wd || total != wt {
		t.Fatalf("%s: %s lengths %v, %d docs, total %d; want %v, %d, %d", what, field, lens, docs, total, want, wd, wt)
	}
}

// A segment keeps each document's length (its analyzed tokens) of each
// field, and how many documents have the field and their total length,
// what BM25 needs (Lucene's avgdl is total / docs): new, persisted and
// opened again, and merged, dropping deleted documents and numbering
// the rest anew.
func TestFieldLengths(t *testing.T) {
	sb1, _, err := zapPlugin.New(fieldLengthDocs("a", []int{3, 0, 5, 1, 4}))
	if err != nil {
		t.Fatal(err)
	}
	checkFieldLengths(t, "new", sb1, "body", []uint32{3, 0, 5, 1, 4})
	checkFieldLengths(t, "new", sb1, "title", []uint32{1, 1, 1, 1, 1})

	p1, p2, p3 := getTempPath("fl1.zap"), getTempPath("fl2.zap"), getTempPath("fl3.zap")
	for _, p := range []string{p1, p2, p3} {
		_ = os.RemoveAll(p)
		defer os.RemoveAll(p)
	}
	if err := PersistSegmentBase(sb1.(*SegmentBase), p1); err != nil {
		t.Fatal(err)
	}
	sb2, _, err := zapPlugin.New(fieldLengthDocs("b", []int{0, 7, 2}))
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
	checkFieldLengths(t, "opened", s1, "body", []uint32{3, 0, 5, 1, 4})

	drops := []*roaring.Bitmap{roaring.BitmapOf(2), roaring.BitmapOf(0)}
	if _, _, err := zapPlugin.Merge([]seg.Segment{s1, s2}, drops, p3, nil, nil); err != nil {
		t.Fatal(err)
	}
	s3, err := zapPlugin.Open(p3)
	if err != nil {
		t.Fatal(err)
	}
	defer s3.Close()
	checkFieldLengths(t, "merged", s3, "body", []uint32{3, 0, 1, 4, 7, 2})
	checkFieldLengths(t, "merged", s3, "title", []uint32{1, 1, 1, 1, 1, 1})
}
