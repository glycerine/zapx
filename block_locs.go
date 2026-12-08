package zap

import (
	"encoding/binary"
	"fmt"
	"math/bits"
)

// VersionBlockLocs is the segment format of NewBlockLocsPlugin: Version's
// format, except that each (document, term) run of term locations is
// block-packed (locRunWriter). Its number stays clear of upstream zap
// versions.
const VersionBlockLocs uint32 = 1018

// locFormat is how a segment encodes term locations.
type locFormat uint8

const (
	locsPlain locFormat = iota // Version: uvarints
	locsDelta                  // VersionDeltaLocs: delta uvarints (appendLoc)
	locsBlock                  // VersionBlockLocs: block-packed runs
)

// locFormatConfigKey, set to a locFormat in a segment config, selects the
// format of the segments written with it (deltaLocsConfigKey true
// selects locsDelta).
const locFormatConfigKey = "zapx_loc_format"

func locFormatConfig(config map[string]interface{}) locFormat {
	if f, ok := config[locFormatConfigKey].(locFormat); ok {
		return f
	}
	if deltaLocsConfig(config) {
		return locsDelta
	}
	return locsPlain
}

func versionOf(f locFormat) uint32 {
	switch f {
	case locsDelta:
		return VersionDeltaLocs
	case locsBlock:
		return VersionBlockLocs
	}
	return Version
}

func formatOfVersion(v uint32) (locFormat, bool) {
	switch v {
	case Version:
		return locsPlain, true
	case VersionDeltaLocs:
		return locsDelta, true
	case VersionBlockLocs:
		return locsBlock, true
	}
	return 0, false
}

// The block format of one run of locations:
//
// The run is groups of consecutive locations sharing a field and array
// positions. A group opens with uvarint(field<<2 | more<<1 | hasAP),
// then, if hasAP, uvarint(len(ap)) and the array positions; then its
// first location as zigzag uvarints of its position, start and length
// less the previous location's (of the run; zero before the first).
// If more is set, blocks follow, each uvarint(c) then c locations, until
// a block of fewer than blockLocs (possibly none).
//
// A block of fewer than minPackedBlock locations is zigzag uvarints of
// each one's position and start less the previous location's, and its
// length less the previous length. A larger one is frame-of-reference
// bit-packed: the start of a location is predicted from its position
// step times w/4, w being the block's median of 4*start step / position
// step; zigzag(w), zigzag(min position step), zigzag(min start
// residual), zigzag(min length), then uvarint(widths: position | start
// <<7 | length<<14), then for each location the three, less their
// minimums, in that many bits, little-endian, padded to a byte at the
// block's end.
const (
	blockLocs      = 32
	minPackedBlock = 8
)

// locRunWriter encodes the run of term locations of one (document, term)
// in a segment's format. It holds at most a block of locations at a time
// (block format), however long the run.
type locRunWriter struct {
	f   locFormat
	buf []byte
	st  locState // locsPlain, locsDelta

	// locsBlock
	prevPos, prevStart, prevLen int64
	inGroup, opened             bool // a group is begun; its header written
	field                       uint64
	ap                          []uint64
	first                       [3]int64 // the group's first location, until opened
	n                           int
	dp, ds, ln                  [blockLocs]int64
	lastPos, lastStart          int64

	// counting: keep only the count of the bytes (counted), not them
	counting bool
	counted  int
}

// spill, when counting, counts the bytes so far and drops them.
func (w *locRunWriter) spill() {
	if w.counting {
		w.counted += len(w.buf)
		w.buf = w.buf[:0]
	}
}

// size is the bytes of the run so far, counted or kept.
func (w *locRunWriter) size() int { return w.counted + len(w.buf) }

// reset starts a run of format f, appending to buf.
func (w *locRunWriter) reset(f locFormat, buf []byte) {
	w.f, w.buf, w.st = f, buf, newLocState()
	w.prevPos, w.prevStart, w.prevLen = 0, 0, 0
	w.inGroup, w.opened, w.n = false, false, 0
}

// add appends a location to the run.
func (w *locRunWriter) add(field, pos, start, end uint64, ap []uint64) {
	if w.f != locsBlock {
		w.buf = appendLoc(w.buf, &w.st, w.f == locsDelta, field, pos, start, end, ap)
		return
	}
	p, s, l := int64(pos), int64(start), int64(end-start)
	if !w.inGroup || field != w.field || !sameAP(ap, w.ap) {
		w.endGroup()
		w.inGroup, w.opened, w.field = true, false, field
		w.ap = append(w.ap[:0], ap...)
		w.first = [3]int64{p, s, l}
		w.lastPos, w.lastStart = p, s
		return
	}
	if !w.opened {
		w.openGroup(true)
	}
	w.dp[w.n], w.ds[w.n], w.ln[w.n] = p-w.lastPos, s-w.lastStart, l
	w.lastPos, w.lastStart = p, s
	w.n++
	if w.n == blockLocs {
		w.flushBlock()
		w.spill()
	}
}

// finish ends the run and returns its bytes.
func (w *locRunWriter) finish() []byte {
	if w.f == locsBlock {
		w.endGroup()
	}
	return w.buf
}

func sameAP(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (w *locRunWriter) uv(v uint64) { w.buf = binary.AppendUvarint(w.buf, v) }
func (w *locRunWriter) zz(v int64)  { w.buf = binary.AppendUvarint(w.buf, zigzag(v)) }

// openGroup writes the group's header and first location.
func (w *locRunWriter) openGroup(more bool) {
	h := w.field << 2
	if more {
		h |= 2
	}
	if len(w.ap) > 0 {
		h |= 1
	}
	w.uv(h)
	if len(w.ap) > 0 {
		w.uv(uint64(len(w.ap)))
		for _, a := range w.ap {
			w.uv(a)
		}
	}
	p, s, l := w.first[0], w.first[1], w.first[2]
	w.zz(p - w.prevPos)
	w.zz(s - w.prevStart)
	w.zz(l - w.prevLen)
	w.prevPos, w.prevStart, w.prevLen = p, s, l
	w.opened = true
}

func (w *locRunWriter) endGroup() {
	if !w.inGroup {
		return
	}
	if !w.opened {
		w.openGroup(false)
	} else {
		w.flushBlock() // fewer than blockLocs: the group's last
	}
	w.inGroup = false
}

func (w *locRunWriter) flushBlock() {
	c := w.n
	w.n = 0
	w.uv(uint64(c))
	if c == 0 {
		return
	}
	dp, ds, ln := w.dp[:c], w.ds[:c], w.ln[:c]
	w.prevPos, w.prevStart = w.lastPos, w.lastStart
	if c < minPackedBlock {
		pl := w.prevLen
		for i := range dp {
			w.zz(dp[i])
			w.zz(ds[i])
			w.zz(ln[i] - pl)
			pl = ln[i]
		}
		w.prevLen = pl
		return
	}
	wq := blockWidth(dp, ds)
	var res [blockLocs]int64
	minP, minR, minL := dp[0], int64(0), ln[0]
	for i := range dp {
		res[i] = ds[i] - predStart(dp[i], wq)
		if i == 0 || res[i] < minR {
			minR = res[i]
		}
		minP, minL = min(minP, dp[i]), min(minL, ln[i])
	}
	var maxP, maxR, maxL uint64
	for i := range dp {
		maxP = max(maxP, uint64(dp[i]-minP))
		maxR = max(maxR, uint64(res[i]-minR))
		maxL = max(maxL, uint64(ln[i]-minL))
	}
	bp, br, bl := uint(bits.Len64(maxP)), uint(bits.Len64(maxR)), uint(bits.Len64(maxL))
	w.zz(wq)
	w.zz(minP)
	w.zz(minR)
	w.zz(minL)
	w.uv(uint64(bp) | uint64(br)<<7 | uint64(bl)<<14)
	var bw bitWriter
	bw.buf = w.buf
	for i := range dp {
		bw.put(uint64(dp[i]-minP), bp)
		bw.put(uint64(res[i]-minR), br)
		bw.put(uint64(ln[i]-minL), bl)
	}
	w.buf = bw.done()
	w.prevLen = ln[c-1]
}

// blockWidth is the median, over the locations whose position steps up,
// of 4 * start step / position step: the block's bytes per position in
// quarters.
func blockWidth(dp, ds []int64) int64 {
	var q [blockLocs]int64
	n := 0
	for i := range dp {
		if dp[i] > 0 && ds[i] >= 0 && ds[i] < 1<<40 && dp[i] < 1<<40 {
			q[n] = (4*ds[i] + dp[i]/2) / dp[i]
			n++
		}
	}
	if n == 0 {
		return 0
	}
	// insertion sort: at most blockLocs
	for i := 1; i < n; i++ {
		for j := i; j > 0 && q[j] < q[j-1]; j-- {
			q[j], q[j-1] = q[j-1], q[j]
		}
	}
	return q[n/2]
}

// predStart: the start step predicted for a position step dp at width w
// quarter bytes a position (wrapping, as the decoder does).
func predStart(dp, w int64) int64 { return (dp * w) >> 2 }

type bitWriter struct {
	buf []byte
	acc uint64
	n   uint
}

func (b *bitWriter) put(v uint64, width uint) {
	if width == 0 {
		return
	}
	if width > 32 {
		b.put(v&0xffffffff, 32)
		b.put(v>>32, width-32)
		return
	}
	b.acc |= (v & (1<<width - 1)) << b.n
	b.n += width
	for b.n >= 8 {
		b.buf = append(b.buf, byte(b.acc))
		b.acc >>= 8
		b.n -= 8
	}
}

func (b *bitWriter) done() []byte {
	if b.n > 0 {
		b.buf = append(b.buf, byte(b.acc))
	}
	return b.buf
}

type bitReader struct {
	b   []byte
	p   int
	acc uint64
	n   uint
}

func (r *bitReader) get(width uint) (uint64, error) {
	if width == 0 {
		return 0, nil
	}
	if width > 32 {
		lo, err := r.get(32)
		if err != nil {
			return 0, err
		}
		hi, err := r.get(width - 32)
		return lo | hi<<32, err
	}
	for r.n < width {
		if r.p >= len(r.b) {
			return 0, fmt.Errorf("block locations: packed bits run out")
		}
		r.acc |= uint64(r.b[r.p]) << r.n
		r.p++
		r.n += 8
	}
	v := r.acc & (1<<width - 1)
	r.acc >>= width
	r.n -= width
	return v, nil
}

// decodeBlockRun calls fn with each location of a run in the block
// format (locRunWriter), in order. ap is reused between calls.
func decodeBlockRun(b []byte, fn func(field, pos, start, end uint64, ap []uint64)) error {
	p := 0
	uv := func() (uint64, error) {
		v, k := binary.Uvarint(b[p:])
		if k <= 0 {
			return 0, fmt.Errorf("block locations: bad uvarint at %d of %d", p, len(b))
		}
		p += k
		return v, nil
	}
	zz := func() (int64, error) {
		v, err := uv()
		return unzigzag(v), err
	}
	var prevPos, prevStart, prevLen int64
	var ap []uint64
	emit := func(field uint64) {
		fn(field, uint64(prevPos), uint64(prevStart), uint64(prevStart+prevLen), ap)
	}
	for p < len(b) {
		h, err := uv()
		if err != nil {
			return err
		}
		field := h >> 2
		ap = ap[:0]
		if h&1 == 1 {
			n, err := uv()
			if err != nil {
				return err
			}
			if n > uint64(len(b)) {
				return fmt.Errorf("block locations: %d array positions", n)
			}
			for range n {
				a, err := uv()
				if err != nil {
					return err
				}
				ap = append(ap, a)
			}
		}
		var d [3]int64
		for k := range d {
			if d[k], err = zz(); err != nil {
				return err
			}
		}
		prevPos, prevStart, prevLen = prevPos+d[0], prevStart+d[1], prevLen+d[2]
		emit(field)
		if h&2 == 0 {
			continue
		}
		for {
			c, err := uv()
			if err != nil {
				return err
			}
			if c > blockLocs {
				return fmt.Errorf("block locations: block of %d", c)
			}
			if c < minPackedBlock {
				for range c {
					for k := range d {
						if d[k], err = zz(); err != nil {
							return err
						}
					}
					prevPos, prevStart, prevLen = prevPos+d[0], prevStart+d[1], prevLen+d[2]
					emit(field)
				}
			} else {
				var hd [4]int64
				for k := range hd {
					if hd[k], err = zz(); err != nil {
						return err
					}
				}
				wq, minP, minR, minL := hd[0], hd[1], hd[2], hd[3]
				widths, err := uv()
				if err != nil {
					return err
				}
				bp, br, bl := uint(widths&127), uint(widths>>7&127), uint(widths>>14&127)
				if bp > 64 || br > 64 || bl > 64 {
					return fmt.Errorf("block locations: widths %d %d %d", bp, br, bl)
				}
				r := bitReader{b: b, p: p}
				for range c {
					vp, err := r.get(bp)
					if err != nil {
						return err
					}
					vr, err := r.get(br)
					if err != nil {
						return err
					}
					vl, err := r.get(bl)
					if err != nil {
						return err
					}
					dp := int64(vp) + minP
					prevPos += dp
					prevStart += int64(vr) + minR + predStart(dp, wq)
					prevLen = int64(vl) + minL
					emit(field)
				}
				p = r.p
			}
			if c < blockLocs {
				break
			}
		}
	}
	return nil
}
