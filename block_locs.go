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
// The run is groups of locations sharing a field and array positions,
// each complete in itself. A group opens with uvarint(field<<2 | more<<1
// | hasAP), then, if hasAP, uvarint(len(ap)) and the array positions;
// then its body. The body is its first location as zigzag uvarints of
// its position, start and length; then, if more is set, blocks, each
// uvarint(c<<1 | packed) then c locations, until a block of fewer than
// blockLocs (possibly none).
//
// An unpacked block is, for each location, zigzag uvarints of its
// position and start less the previous location's, and its length less
// the previous length. A packed one is frame-of-reference bit-packed:
// the start of a location is predicted from its position step times
// w/4, w being the block's median of 4*start step / position step;
// zigzag(w), zigzag(min position step), zigzag(min start residual),
// zigzag(min length), then uvarint(widths: position | start<<7 | length
// <<14), then for each location the three, less their minimums, in that
// many bits, little-endian, padded to a byte at the block's end.
//
// bleve's analysis keeps a term's packed locations as a body whose last
// block, fewer than blockLocs, has no header yet (appendPackedGroup).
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

	// postField: the field of the run's postings list. While every
	// location is a position in it alone (no offsets, no array
	// positions), in order, posOnly holds and pbuf their steps.
	postField uint64
	posOnly   bool
	pbuf      []byte
	lastPos   uint64
	npos      uint64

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
	w.posOnly, w.pbuf, w.lastPos, w.npos = true, w.pbuf[:0], 0, 0
	w.f, w.buf, w.st = f, buf, newLocState()
	w.inGroup, w.opened, w.n = false, false, 0
}

// add appends a location to the run.
func (w *locRunWriter) add(field, pos, start, end uint64, ap []uint64) {
	if w.posOnly {
		w.notePos(field, pos, start, end, len(ap))
	}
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
		w.prevPos, w.prevStart, w.prevLen = p, s, l
		return
	}
	if !w.opened {
		w.openGroup(true)
	}
	w.dp[w.n], w.ds[w.n], w.ln[w.n] = p-w.prevPos, s-w.prevStart, l
	w.prevPos, w.prevStart = p, s
	w.n++
	if w.n == blockLocs {
		w.flushBlock()
		w.spill()
	}
}

// addPacked appends a group whose body bleve's analysis packed
// (appendPackedGroup) to the run.
func (w *locRunWriter) addPacked(field uint64, ap []uint64, n int, body []byte) error {
	if w.posOnly && w.f == locsBlock {
		if err := visitGroupBody(body, n, func(pos, start, end uint64) {
			w.notePos(field, pos, start, end, len(ap))
		}); err != nil {
			return err
		}
	}
	if w.f != locsBlock {
		return visitGroupBody(body, n, func(pos, start, end uint64) {
			w.add(field, pos, start, end, ap)
		})
	}
	w.endGroup()
	var err error
	w.buf, err = appendPackedGroup(w.buf, field, ap, n, body)
	w.spill()
	return err
}

// finish ends the run and returns its bytes.
func (w *locRunWriter) finish() []byte {
	if w.f == locsBlock {
		w.endGroup()
	}
	return w.buf
}

// notePos keeps a location's position step while the run is of
// positions only.
func (w *locRunWriter) notePos(field, pos, start, end uint64, nap int) {
	if field != w.postField || start != 0 || end != 0 || nap != 0 || pos < w.lastPos {
		w.posOnly = false
		return
	}
	w.pbuf = binary.AppendUvarint(w.pbuf, pos-w.lastPos)
	w.lastPos = pos
	w.npos++
}

// finishRun ends the run of a posting of freq and returns its bytes. A
// run of freq positions only (posOnly after) is its position steps as
// uvarints, nothing else: the reader knows the count (freq) and field.
// Any other run is in the segment's format, after its length.
func (w *locRunWriter) finishRun(freq uint64) []byte {
	b := w.finish()
	if w.posOnly && w.npos == freq && freq > 0 {
		return w.pbuf
	}
	w.posOnly = false
	return b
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

func appendGroupHeader(buf []byte, field uint64, more bool, ap []uint64) []byte {
	h := field << 2
	if more {
		h |= 2
	}
	if len(ap) > 0 {
		h |= 1
	}
	buf = binary.AppendUvarint(buf, h)
	if len(ap) > 0 {
		buf = binary.AppendUvarint(buf, uint64(len(ap)))
		for _, a := range ap {
			buf = binary.AppendUvarint(buf, a)
		}
	}
	return buf
}

// openGroup writes the group's header and first location.
func (w *locRunWriter) openGroup(more bool) {
	w.buf = appendGroupHeader(w.buf, w.field, more, w.ap)
	for _, v := range w.first {
		w.buf = binary.AppendUvarint(w.buf, zigzag(v))
	}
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
	w.buf = AppendLocBlock(w.buf, w.dp[:c], w.ds[:c], w.ln[:c], w.lenBefore(c), c >= minPackedBlock)
}

// lenBefore: the length of the location before the block of c being
// flushed (the block's lengths are absolute).
func (w *locRunWriter) lenBefore(c int) int64 {
	pl := w.prevLen
	w.prevLen = w.ln[max(c-1, 0)]
	if c == 0 {
		w.prevLen = pl
	}
	return pl
}

// AppendLocBlock appends a block of c = len(dp) locations: their position
// and start steps and lengths, prevLen being the length of the location
// before them; packed or not.
func AppendLocBlock(buf []byte, dp, ds, ln []int64, prevLen int64, packed bool) []byte {
	c := len(dp)
	h := uint64(c) << 1
	if packed && c > 0 {
		h |= 1
	}
	buf = binary.AppendUvarint(buf, h)
	if c == 0 {
		return buf
	}
	if h&1 == 0 {
		pl := prevLen
		for i := range dp {
			buf = binary.AppendUvarint(buf, zigzag(dp[i]))
			buf = binary.AppendUvarint(buf, zigzag(ds[i]))
			buf = binary.AppendUvarint(buf, zigzag(ln[i]-pl))
			pl = ln[i]
		}
		return buf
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
	for _, v := range [4]int64{wq, minP, minR, minL} {
		buf = binary.AppendUvarint(buf, zigzag(v))
	}
	buf = binary.AppendUvarint(buf, uint64(bp)|uint64(br)<<7|uint64(bl)<<14)
	bw := bitWriter{buf: buf}
	for i := range dp {
		bw.put(uint64(dp[i]-minP), bp)
		bw.put(uint64(res[i]-minR), br)
		bw.put(uint64(ln[i]-minL), bl)
	}
	return bw.done()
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

// blockReader reads a group body.
type blockReader struct {
	b                  []byte
	p                  int
	pos, start, length int64
}

func (r *blockReader) uv() (uint64, error) {
	if r.p >= len(r.b) {
		return 0, fmt.Errorf("block locations: %d bytes run out", len(r.b))
	}
	v, k := binary.Uvarint(r.b[r.p:])
	if k <= 0 {
		return 0, fmt.Errorf("block locations: bad uvarint at %d of %d", r.p, len(r.b))
	}
	r.p += k
	return v, nil
}

func (r *blockReader) zz() (int64, error) {
	v, err := r.uv()
	return unzigzag(v), err
}

// first reads a body's first location.
func (r *blockReader) first(fn func(pos, start, end uint64)) error {
	var d [3]int64
	var err error
	for k := range d {
		if d[k], err = r.zz(); err != nil {
			return err
		}
	}
	r.pos, r.start, r.length = d[0], d[1], d[2]
	fn(uint64(r.pos), uint64(r.start), uint64(r.start+r.length))
	return nil
}

// block reads c locations, packed or not (the block's header read).
func (r *blockReader) block(c int, packed bool, fn func(pos, start, end uint64)) error {
	if !packed {
		var d [3]int64
		var err error
		for range c {
			for k := range d {
				if d[k], err = r.zz(); err != nil {
					return err
				}
			}
			r.pos, r.start, r.length = r.pos+d[0], r.start+d[1], r.length+d[2]
			fn(uint64(r.pos), uint64(r.start), uint64(r.start+r.length))
		}
		return nil
	}
	var hd [4]int64
	var err error
	for k := range hd {
		if hd[k], err = r.zz(); err != nil {
			return err
		}
	}
	wq, minP, minR, minL := hd[0], hd[1], hd[2], hd[3]
	widths, err := r.uv()
	if err != nil {
		return err
	}
	bp, br, bl := uint(widths&127), uint(widths>>7&127), uint(widths>>14&127)
	if bp > 64 || br > 64 || bl > 64 {
		return fmt.Errorf("block locations: widths %d %d %d", bp, br, bl)
	}
	br2 := bitReader{b: r.b, p: r.p}
	for range c {
		vp, err := br2.get(bp)
		if err != nil {
			return err
		}
		vr, err := br2.get(br)
		if err != nil {
			return err
		}
		vl, err := br2.get(bl)
		if err != nil {
			return err
		}
		dp := int64(vp) + minP
		r.pos += dp
		r.start += int64(vr) + minR + predStart(dp, wq)
		r.length = int64(vl) + minL
		fn(uint64(r.pos), uint64(r.start), uint64(r.start+r.length))
	}
	r.p = br2.p
	return nil
}

// blocks reads a body's blocks, each with its header, through the last
// (fewer than blockLocs).
func (r *blockReader) blocks(fn func(pos, start, end uint64)) error {
	for {
		h, err := r.uv()
		if err != nil {
			return err
		}
		c := int(h >> 1)
		if h>>1 > blockLocs {
			return fmt.Errorf("block locations: block of %d", h>>1)
		}
		if err := r.block(c, h&1 == 1, fn); err != nil {
			return err
		}
		if c < blockLocs {
			return nil
		}
	}
}

// decodeBlockRun calls fn with each location of a run in the block
// format (locRunWriter), in order. ap is reused between calls.
func decodeBlockRun(b []byte, fn func(field, pos, start, end uint64, ap []uint64)) error {
	r := blockReader{b: b}
	var ap []uint64
	for r.p < len(b) {
		h, err := r.uv()
		if err != nil {
			return err
		}
		field := h >> 2
		ap = ap[:0]
		if h&1 == 1 {
			n, err := r.uv()
			if err != nil {
				return err
			}
			if n > uint64(len(b)) {
				return fmt.Errorf("block locations: %d array positions", n)
			}
			for range n {
				a, err := r.uv()
				if err != nil {
					return err
				}
				ap = append(ap, a)
			}
		}
		emit := func(pos, start, end uint64) { fn(field, pos, start, end, ap) }
		if err := r.first(emit); err != nil {
			return err
		}
		if h&2 == 0 {
			continue
		}
		if err := r.blocks(emit); err != nil {
			return err
		}
	}
	return nil
}

// visitGroupBody calls fn with each of the n locations of a body as
// bleve's analysis keeps it: full blocks with their headers, the last
// (fewer than blockLocs) unpacked and without one.
func visitGroupBody(b []byte, n int, fn func(pos, start, end uint64)) error {
	if n == 0 {
		return nil
	}
	r := blockReader{b: b}
	if err := r.first(fn); err != nil {
		return err
	}
	for range (n - 1) / blockLocs {
		h, err := r.uv()
		if err != nil {
			return err
		}
		if h>>1 != blockLocs {
			return fmt.Errorf("block locations: a full block of %d", h>>1)
		}
		if err := r.block(blockLocs, h&1 == 1, fn); err != nil {
			return err
		}
	}
	return r.block((n-1)%blockLocs, false, fn)
}

// bodyTail is where the headerless last block of a body of n locations
// begins.
func bodyTail(b []byte, n int) (int, error) {
	r := blockReader{b: b}
	if err := r.first(func(_, _, _ uint64) {}); err != nil {
		return 0, err
	}
	for range (n - 1) / blockLocs {
		h, err := r.uv()
		if err != nil {
			return 0, err
		}
		if h&1 == 0 {
			if err := r.block(int(h>>1), false, func(_, _, _ uint64) {}); err != nil {
				return 0, err
			}
			continue
		}
		// skip a packed block by its widths
		for range 4 {
			if _, err := r.uv(); err != nil {
				return 0, err
			}
		}
		widths, err := r.uv()
		if err != nil {
			return 0, err
		}
		nbits := (widths&127 + widths>>7&127 + widths>>14&127) * uint64(h>>1)
		r.p += int((nbits + 7) / 8)
		if r.p > len(b) {
			return 0, fmt.Errorf("block locations: packed block past the body")
		}
	}
	return r.p, nil
}

// appendPackedGroup appends a group of field and ap whose body of n
// locations is as bleve's analysis keeps it (visitGroupBody): the body
// as it is, but for the header its last block lacks.
func appendPackedGroup(buf []byte, field uint64, ap []uint64, n int, body []byte) ([]byte, error) {
	if n == 0 {
		return buf, nil
	}
	buf = appendGroupHeader(buf, field, n > 1, ap)
	if n == 1 {
		return append(buf, body...), nil
	}
	t, err := bodyTail(body, n)
	if err != nil {
		return buf, err
	}
	buf = append(buf, body[:t]...)
	buf = binary.AppendUvarint(buf, uint64((n-1)%blockLocs)<<1)
	return append(buf, body[t:]...), nil
}
