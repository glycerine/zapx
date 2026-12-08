package zap

import (
	"encoding/binary"
	"math"
	"math/rand"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/RoaringBitmap/roaring/v2"
	segment "github.com/blevesearch/scorch_segment_api/v2"
)

type testLoc struct {
	field, pos, start, end uint64
	ap                     []uint64
}

// The block-location codec gives back each run exactly: runs of every
// length around the block sizes, field and array-position changes,
// locations out of order, and values up to 64 bits.
func TestBlockLocsRoundTrip(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	gen := func(n int, mode int) []testLoc {
		out := make([]testLoc, n)
		var pos, start uint64
		field := uint64(r.Intn(3))
		for i := range out {
			switch mode {
			case 0: // a term through a long text
				pos += 1 + uint64(r.Intn(40))
				start += 3 + uint64(r.Intn(250))
			case 1: // anything at all
				pos, start = r.Uint64(), r.Uint64()
			case 2: // backwards
				pos -= uint64(r.Intn(5))
				start -= uint64(r.Intn(30))
			}
			if r.Intn(50) == 0 {
				field = uint64(r.Intn(4))
			}
			l := testLoc{field: field, pos: pos, start: start, end: start + uint64(r.Intn(12))}
			if mode == 1 {
				l.end = r.Uint64()
			}
			if r.Intn(30) == 0 {
				l.ap = []uint64{uint64(r.Intn(3)), math.MaxUint64}
			}
			out[i] = l
		}
		return out
	}
	lens := []int{1, 2, 7, 8, 9, 31, 32, 33, 34, 40, 64, 65, 96, 97, 1000}
	for mode := 0; mode < 3; mode++ {
		for _, n := range lens {
			for k := 0; k < 4; k++ {
				in := gen(n, mode)
				var w locRunWriter
				w.reset(locsBlock, nil)
				for _, l := range in {
					w.add(l.field, l.pos, l.start, l.end, l.ap)
				}
				b := w.finish()
				var got []testLoc
				err := decodeBlockRun(b, func(field, pos, start, end uint64, ap []uint64) {
					var c []uint64
					if len(ap) > 0 {
						c = append(c, ap...)
					}
					got = append(got, testLoc{field, pos, start, end, c})
				})
				if err != nil {
					t.Fatalf("mode %d n %d: %v", mode, n, err)
				}
				if !reflect.DeepEqual(got, in) {
					t.Fatalf("mode %d n %d: decoded run differs", mode, n)
				}
			}
		}
	}
}

// The block-location format (VersionBlockLocs) holds exactly the postings
// and locations the v17 format does, in less space than the delta
// format; segments of every format open, and merge into every format.
func TestBlockLocsFormat(t *testing.T) {
	dir := t.TempDir()
	v17, dl, bl := &ZapPlugin{}, NewDeltaLocsPlugin(), NewBlockLocsPlugin()
	if bl.Version() != VersionBlockLocs || bl.Type() != v17.Type() {
		t.Fatalf("version %d", bl.Version())
	}
	build := func(p *ZapPlugin, name, id string) *Segment {
		sb, _, err := p.New(deltaTestDocs(id))
		if err != nil {
			t.Fatal(err)
		}
		return persistAndOpen(t, p, sb, filepath.Join(dir, name))
	}
	oldA, dA, bA := build(v17, "oldA.zap", "c"), build(dl, "dA.zap", "c"), build(bl, "bA.zap", "c")
	oldB, dB, bB := build(v17, "oldB.zap", "d"), build(dl, "dB.zap", "d"), build(bl, "bB.zap", "d")
	if bA.Version() != VersionBlockLocs {
		t.Fatalf("footer version %d", bA.Version())
	}
	if d := compareSegments(oldA, bA); d != "" {
		t.Fatalf("v17 and block-location segments differ: %s", d)
	}
	sd, sb := fileSize(t, filepath.Join(dir, "dA.zap")), fileSize(t, filepath.Join(dir, "bA.zap"))
	t.Logf("segment: delta locations %d bytes, block locations %d bytes", sd, sb)
	if sb*10 > sd*8 {
		t.Fatalf("block-location segment is %d bytes, delta %d: want under 80%%", sb, sd)
	}
	for _, p := range []*ZapPlugin{v17, dl} {
		if s, err := p.Open(filepath.Join(dir, "bA.zap")); err == nil {
			s.Close()
		}
	}
	if s, err := bl.Open(filepath.Join(dir, "dA.zap")); err != nil {
		t.Fatalf("block plugin opening a delta segment: %v", err)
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
		"block from block": merge(bl, "mbb.zap", bA, bB),
		"block from v17":   merge(bl, "mb17.zap", oldA, oldB),
		"block from delta": merge(bl, "mbd.zap", dA, dB),
		"block from mixed": merge(bl, "mbx.zap", oldA, bB),
		"delta from block": merge(dl, "mdb.zap", bA, bB),
		"v17 from block":   merge(v17, "m17b.zap", bA, bB),
	} {
		if d := compareSegments(want, got); d != "" {
			t.Fatalf("%s: merged segments differ: %s", name, d)
		}
	}
}

// packTestBody packs locs as bleve's analysis keeps a term's locations:
// the first, full blocks with headers (packed), the rest unpacked and
// without a header.
func packTestBody(locs []testLoc) []byte {
	var b []byte
	l0 := locs[0]
	for _, v := range []int64{int64(l0.pos), int64(l0.start), int64(l0.end - l0.start)} {
		b = binary.AppendUvarint(b, zigzag(v))
	}
	prev := l0
	prevLen := int64(l0.end - l0.start)
	rest := locs[1:]
	for len(rest) >= blockLocs {
		var dp, ds, ln []int64
		for _, l := range rest[:blockLocs] {
			dp = append(dp, int64(l.pos-prev.pos))
			ds = append(ds, int64(l.start-prev.start))
			ln = append(ln, int64(l.end-l.start))
			prev = l
		}
		b = AppendLocBlock(b, dp, ds, ln, prevLen, true)
		prevLen = ln[len(ln)-1]
		rest = rest[blockLocs:]
	}
	for _, l := range rest {
		b = binary.AppendUvarint(b, zigzag(int64(l.pos-prev.pos)))
		b = binary.AppendUvarint(b, zigzag(int64(l.start-prev.start)))
		b = binary.AppendUvarint(b, zigzag(int64(l.end-l.start)-prevLen))
		prevLen = int64(l.end - l.start)
		prev = l
	}
	return b
}

// A body packed by bleve's analysis is written into a run as it is
// (addPacked), after and before other groups, and reads back exactly;
// visitGroupBody reads it as it is.
func TestBlockLocsPackedGroups(t *testing.T) {
	r := rand.New(rand.NewSource(2))
	for _, n := range []int{1, 2, 31, 32, 33, 34, 64, 65, 66, 200} {
		var body []testLoc
		var pos, start uint64
		for range n {
			pos += 1 + uint64(r.Intn(30))
			start += 2 + uint64(r.Intn(200))
			body = append(body, testLoc{field: 2, pos: pos, start: start, end: start + uint64(r.Intn(9))})
		}
		packed := packTestBody(body)
		var got []testLoc
		if err := visitGroupBody(packed, n, func(pos, start, end uint64) {
			got = append(got, testLoc{2, pos, start, end, nil})
		}); err != nil || !reflect.DeepEqual(got, body) {
			t.Fatalf("n %d: visitGroupBody: %v", n, err)
		}
		before := testLoc{field: 1, pos: 7, start: 40, end: 44}
		after := testLoc{field: 3, pos: 2, start: 5, end: 9, ap: []uint64{4}}
		for _, f := range []locFormat{locsBlock, locsDelta, locsPlain} {
			var w locRunWriter
			w.reset(f, nil)
			w.add(before.field, before.pos, before.start, before.end, nil)
			if err := w.addPacked(2, nil, n, packed); err != nil {
				t.Fatal(err)
			}
			w.add(after.field, after.pos, after.start, after.end, after.ap)
			b := w.finish()
			want := append(append([]testLoc{before}, body...), after)
			var got []testLoc
			if f == locsBlock {
				err := decodeBlockRun(b, func(field, pos, start, end uint64, ap []uint64) {
					var c []uint64
					if len(ap) > 0 {
						c = append(c, ap...)
					}
					got = append(got, testLoc{field, pos, start, end, c})
				})
				if err != nil {
					t.Fatalf("n %d: %v", n, err)
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("n %d: decoded run differs", n)
				}
			} else if len(b) == 0 {
				t.Fatalf("format %d wrote nothing", f)
			}
		}
	}
}
