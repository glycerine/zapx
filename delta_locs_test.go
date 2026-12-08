package zap

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/RoaringBitmap/roaring/v2"
	index "github.com/blevesearch/bleve_index_api"
	segment "github.com/blevesearch/scorch_segment_api/v2"
)

// deltaTestDocs: the multi-doc fixture (array positions, a composite
// _all) plus one large text field, many locations per term.
func deltaTestDocs(id string) []index.Document {
	var b strings.Builder
	words := []string{"alpha", "bravo", "charlie", "delta", "echo"}
	for i := 0; i < 60000; i++ {
		fmt.Fprintf(&b, "%s%d ", words[i%len(words)], i%300)
	}
	big := newStubDocument(id, []*stubField{
		newStubFieldSplitString("_id", nil, id, true, false, false),
		newStubFieldSplitString("body", nil, strings.TrimSpace(b.String()), false, false, true),
		newStubFieldSplitString("tag", []uint64{0}, "cold warm", true, false, true),
		newStubFieldSplitString("tag", []uint64{1}, "dark cold", true, false, true),
	}, "_all")
	return append(buildTestAnalysisResultsMulti(), big)
}

func persistAndOpen(t *testing.T, p *ZapPlugin, sb segment.Segment, path string) *Segment {
	t.Helper()
	if err := PersistSegmentBase(sb.(*SegmentBase), path); err != nil {
		t.Fatal(err)
	}
	s, err := p.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s.(*Segment)
}

func fileSize(t *testing.T, path string) int64 {
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return fi.Size()
}

// The delta-location format (VersionDeltaLocs) holds exactly the
// postings and locations the v17 format does, in less space; segments
// of either format open, and merge into either format.
func TestDeltaLocsFormat(t *testing.T) {
	dir := t.TempDir()
	v17, dl := &ZapPlugin{}, NewDeltaLocsPlugin()
	if v17.Version() != Version || dl.Version() != VersionDeltaLocs || dl.Type() != v17.Type() {
		t.Fatalf("versions %d %d", v17.Version(), dl.Version())
	}

	build := func(p *ZapPlugin, name, id string) *Segment {
		sb, _, err := p.New(deltaTestDocs(id))
		if err != nil {
			t.Fatal(err)
		}
		return persistAndOpen(t, p, sb, filepath.Join(dir, name))
	}
	oldA, newA := build(v17, "oldA.zap", "c"), build(dl, "newA.zap", "c")
	oldB, newB := build(v17, "oldB.zap", "d"), build(dl, "newB.zap", "d")
	if oldA.Version() != Version || newA.Version() != VersionDeltaLocs {
		t.Fatalf("footer versions %d %d", oldA.Version(), newA.Version())
	}
	if d := compareSegments(oldA, newA); d != "" {
		t.Fatalf("v17 and delta-location segments differ: %s", d)
	}
	so, sn := fileSize(t, filepath.Join(dir, "oldA.zap")), fileSize(t, filepath.Join(dir, "newA.zap"))
	t.Logf("segment: v17 %d bytes, delta locations %d bytes", so, sn)
	if sn*10 > so*7 {
		t.Fatalf("delta-location segment is %d bytes, v17 %d: want under 70%%", sn, so)
	}
	// a delta plugin opens v17 segments too
	if s, err := dl.Open(filepath.Join(dir, "oldA.zap")); err != nil {
		t.Fatalf("delta plugin opening a v17 segment: %v", err)
	} else {
		s.Close()
	}

	merge := func(p *ZapPlugin, name string, segs ...*Segment) *Segment {
		in := make([]segment.Segment, len(segs))
		drops := make([]*roaring.Bitmap, len(segs))
		for i, s := range segs {
			in[i] = s
		}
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
	want := merge(v17, "m17.zap", oldA, oldB)
	for name, got := range map[string]*Segment{
		"delta from delta": merge(dl, "mdd.zap", newA, newB),
		"delta from v17":   merge(dl, "md17.zap", oldA, oldB),
		"delta from mixed": merge(dl, "mdx.zap", oldA, newB),
		"v17 from delta":   merge(v17, "m17d.zap", newA, newB),
	} {
		if d := compareSegments(want, got); d != "" {
			t.Fatalf("%s: merged segments differ: %s", name, d)
		}
	}
}
