package zap

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	index "github.com/blevesearch/bleve_index_api"
)

// A segment built with no config after one of another location format
// (its pooled interim reused) writes plain v17 locations, as its footer
// says: the earlier format does not carry over.
func TestPooledInterimFormatDoesNotCarryOver(t *testing.T) {
	dir := t.TempDir()
	build := func(name string) *Segment {
		sb, _, err := (&ZapPlugin{}).newWithChunkMode(buildTestAnalysisResultsMulti(), DefaultChunkMode, nil)
		if err != nil {
			t.Fatal(err)
		}
		return persistAndOpen(t, &ZapPlugin{}, sb, filepath.Join(dir, name))
	}
	want := build("want.zap")
	var b strings.Builder
	for i := range 20000 {
		fmt.Fprintf(&b, "t%d ", i)
	}
	big := newStubDocument("a", []*stubField{
		newStubFieldSplitString("_id", nil, "a", true, false, false),
		newStubFieldSplitString("body", nil, strings.TrimSpace(b.String()), false, false, true),
	}, "")
	for range 3 {
		if _, _, err := NewBlockLocsPlugin().New([]index.Document{big}); err != nil {
			t.Fatal(err)
		}
	}
	got := build("got.zap")
	if d := compareSegments(want, got); d != "" {
		t.Fatalf("a no-config segment after block-format ones differs: %s", d)
	}
}

func mustNew(t *testing.T, p *ZapPlugin) *SegmentBase {
	t.Helper()
	sb, _, err := p.New(deltaTestDocs("c"))
	if err != nil {
		t.Fatal(err)
	}
	return sb.(*SegmentBase)
}
