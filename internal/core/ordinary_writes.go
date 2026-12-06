package core

import (
	"github.com/zmuxio/zmux-go/shaping"
	"github.com/zmuxio/zmux-go/varint"
)

// A frozen group keeps the ordinary writer's selected frames, pins and
// reservations across physical writes. Only the currently submitted part
// enters afterBatch and advances the lane and acknowledgement positions.
type frozenWrites struct {
	writer        recWriter
	next          int
	timer         Deadline[*pipeShape]
	handoff, desc int
}

func (s *Session) freezeWrites(w *recWriter, p *Pipe, ol *outLane) {
	b := w.b
	// The group is produced for this lane, which writes nothing else until
	// its last part: its directions bind now, up to the lane position after
	// the last part, as the parts' afterBatch will account it.
	s.bindBatch(p, ol, b.touched, ol.pos+uint64(w.lanePos()))
	b.clearTouched()
	owned := GetBatch()
	*owned, *b = *b, *owned
	f := &frozenWrites{writer: *w}
	f.writer.b = owned
	ol.frozen = f
}

func (f *frozenWrites) ready() Time {
	if f.next == 0 {
		return 0
	}
	return f.writer.b.writes[f.next-1].release
}

// takeDispatch transfers a portion of an existing reservation without a new
// allowance check or a second grant withdrawal.
func (d *shapeDispatch) takeDispatch(n uint64) shapeDispatch {
	out := shapeDispatch{pipe: d.pipe, extra: n, granted: min(n, d.granted)}
	d.extra -= n
	d.granted -= out.granted
	for need := out.granted; need > 0; {
		part := &d.grantParts[0]
		m := min(need, part.n)
		out.grantParts = append(out.grantParts, grantPart{seq: part.seq, n: m})
		need -= m
		part.n -= m
		if part.n == 0 {
			d.grantParts = d.grantParts[1:]
		}
	}
	return out
}

func (s *Session) submitFrozen(p *Pipe, ol *outLane, b *Batch) bool {
	f := ol.frozen
	if at := f.ready(); at > s.now {
		return false
	}
	src := f.writer.b
	lo, at := 0, 0
	if f.next > 0 {
		k := src.writes[f.next-1]
		lo, at = k.first, k.at
	}
	hi, end := len(src.recs), src.n
	last := f.next == len(src.writes)
	if !last {
		next := src.writes[f.next]
		hi, end = next.first, next.at
	}
	first := b.takePart(src, ol, lo, hi, end-at)
	var w recWriter
	w.start(b, f.writer.part(b.recs, last))
	for f.desc < len(f.writer.descs) {
		d := f.writer.descs[f.desc]
		if d.rec >= hi {
			break
		}
		d.rec -= lo
		w.descs = append(w.descs, d)
		if d.d.kind == dAbandon {
			if q := s.pipe(d.d.id); q != nil {
				w.abandonsSent = append(w.abandonsSent, q)
			}
		}
		f.desc++
	}
	for f.handoff < len(src.handoffs) {
		h := src.handoffs[f.handoff]
		if h.record >= hi {
			break
		}
		h.record -= lo
		b.handoffs = append(b.handoffs, h)
		src.handoffs[f.handoff] = batchHandoff{}
		f.handoff++
	}
	encodedStart := at + lo*b.EnvelopeSize()
	encodedEnd := end + hi*b.EnvelopeSize()
	var cost uint64
	for _, span := range src.extraSpans {
		a, z := max(encodedStart, span[0]), min(encodedEnd, span[1])
		if a < z {
			b.extraSpans = append(b.extraSpans, [2]int{a - encodedStart, z - encodedStart})
			cost += uint64(z - a)
		}
	}
	if src.cover.n > 0 && src.coverOffset >= encodedStart && src.coverOffset < encodedEnd {
		b.cover, b.coverOffset = src.cover, src.coverOffset-encodedStart
	}
	b.dispatch = src.dispatch.takeDispatch(cost)
	for i := range src.layouts {
		c := src.layouts[i].take(encodedStart, encodedEnd, lo, hi)
		if c.dispatch.extra > 0 {
			b.layouts = append(b.layouts, c)
		}
	}
	if c := src.deferredCover; c != nil && c.shape != nil && c.record >= lo && c.record < hi {
		// A writer may reach the release cut before the timer callback.
		// Give due effects a chance to withdraw the intent before handoff.
		s.dispatchFeedback()
		if c.shape != nil {
			c.shape.shapeEventsDue(s.now)
		}
		if c.shape != nil {
			c.submit(b, lo, first, encodedStart)
		}
	}
	// Reservations survive the wait, but all proved and unknown costs
	// belong to the second in which this physical write is handed off.
	second := s.shapeSecond()
	b.dispatch.second = second
	for i := range b.layouts {
		b.layouts[i].dispatch.second = second
	}
	s.observeShape(b)
	if last {
		s.releaseFrozen(ol, false)
	} else {
		f.next++
		if ready := f.ready(); ready > s.now {
			f.timer.Value, f.timer.Order = p.sh, int(shapeLayoutRelease)
			s.shp.timers.Set(&f.timer, ready)
		}
	}
	return s.handOff(&w, p, ol, p.sh)
}

// takePart makes b the physical write of the frozen batch src's records
// [lo, hi), n body bytes, handed off by lane owner: it takes src's identity
// (pipe, lane, provisional and progress tracking, shaping state), shares its
// arena, and references the records' segments and pins rebased to the part.
// It returns the first segment of the part in src.
func (b *Batch) takePart(src *Batch, owner *outLane, lo, hi, n int) int {
	b.Pipe, b.Lane, b.owner = src.Pipe, src.Lane, owner
	b.provisional, b.trackProgress, b.shapeProgress, b.shape = src.provisional, src.trackProgress, src.shapeProgress, src.shape
	b.arena, b.sharedArena = src.arena, true
	first := src.recs[lo].firstSeg
	segs := src.segs[first:src.recs[hi-1].endSeg]
	b.segs = append(b.segs, segs...)
	for _, sg := range segs {
		if !sg.pin.none() {
			sg.pin.ref()
			b.pins = append(b.pins, sg.pin)
		}
	}
	b.n = n
	for _, r := range src.recs[lo:hi] {
		r.firstSeg -= first
		r.endSeg -= first
		b.recs = append(b.recs, r)
	}
	return first
}

// part derives the completion context of a frozen layout part carrying recs
// (rebased) from the frozen writer's: a whole copy (pipe, framing,
// deliveryRestricted, ...), then only what differs per part:
//   - recs, anyElic, elicEnd, activity, traffic, onlyPing describe the
//     part's own records;
//   - epochAnswer and the PIPE_PING facts (pingWritten, revalPing, suspPing)
//     stay only on the part carrying that frame;
//   - descs and abandonsSent start empty: submitFrozen appends the part's
//     own frames rebased to its records, without sharing the frozen log;
//   - closed, laneOnly, capped and controlFull are the build's outcome and
//     belong to the last part; earlier parts end nothing;
//   - delayed is cleared: it was the build poll's shaping delay, which the
//     part's release time has already waited out.
func (c *writeCtx) part(recs []recMark, last bool) writeCtx {
	p := *c
	p.descs, p.abandonsSent = nil, nil
	p.recs, p.anyElic, p.elicEnd = len(recs), false, 0
	var flags recordFlags
	var body int
	for _, r := range recs {
		flags |= r.flags
		body += wireOf(r.size, p.framing == FramingBytes, 0)
		if r.eliciting {
			p.anyElic, p.elicEnd = true, body
		}
	}
	p.activity = flags&(flagTraffic|flagPingRequest|flagPingResponse) != 0
	p.traffic = flags&flagTraffic != 0
	p.onlyPing = flags&(flagTraffic|flagPingResponse) == 0
	if flags&flagEpoch == 0 {
		p.epochAnswer = 0
	}
	if flags&flagPipePing == 0 {
		p.pingWritten, p.revalPing, p.suspPing = false, false, false
	}
	if !last {
		p.closed, p.laneOnly, p.capped, p.controlFull = false, false, false, false
	}
	p.delayed = false
	return p
}

// submit installs the padding and, for byte framing, its canonical Size.
// The existing ranges move with their bytes inside this physical write.
func (c *deferredCover) submit(b *Batch, firstRecord, firstSeg, encodedStart int) {
	if reason := c.releaseReason(b.owner); reason != shaping.ReasonNone {
		c.finish(reason)
		return
	}
	if !c.req.Target {
		// Re-admit the window-funded part with any grants issued while parked.
		s := c.shape.s
		n, parts := s.grantFor(c.dispatch.extra-c.dispatch.granted, c.dispatch.grantParts)
		c.dispatch.grantParts = parts
		c.dispatch.granted += n
		s.shapeLedger.reserved -= n
	}
	record, seg := c.record-firstRecord, c.seg-firstSeg
	r := &b.recs[record]
	start := c.recordStart - encodedStart + b.owner.info.SealPrefix
	oldHead, growth := 0, c.cost-c.n
	if b.owner.info.Framing == FramingBytes {
		oldHead = varint.SizeVarint(uint64(r.size))
		a := len(b.arena)
		b.arena = varint.AppendVarint(b.arena, uint64(r.size+c.n))
		b.segs[r.firstSeg] = bseg{a0: a, a1: len(b.arena)}
	}
	b.segs = append(b.segs, bseg{})
	copy(b.segs[seg+1:], b.segs[seg:])
	b.segs[seg] = bseg{ext: zeroPad[:c.n:c.n]}
	r.size += c.n
	r.coverStart, r.coverLen = uint16(c.offset), uint16(c.n)
	r.endSeg++
	for i := record + 1; i < len(b.recs); i++ {
		b.recs[i].firstSeg++
		b.recs[i].endSeg++
	}
	b.n += c.cost
	headEnd, padAt := start+oldHead, start+oldHead+c.offset
	shiftCoverSpans(b.extraSpans, headEnd, growth, padAt, c.n)
	for i := range b.layouts {
		shiftCoverSpans(b.layouts[i].spans, headEnd, growth, padAt, c.n)
	}
	b.cover, b.coverOffset = c.coverResult, padAt+growth
	cost := layoutReservation{dispatch: c.dispatch}
	if growth > 0 {
		cost.spans = append(cost.spans, [2]int{headEnd, headEnd + growth})
	}
	cost.spans = append(cost.spans, [2]int{b.coverOffset, b.coverOffset + c.n})
	b.layouts = append(b.layouts, cost)
	c.finish(shaping.ReasonNone)
}

func shiftCoverSpans(spans [][2]int, headEnd, growth, padAt, pad int) {
	for i, span := range spans {
		if span[0] >= headEnd {
			spans[i][0] += growth
		}
		if span[1] > headEnd {
			spans[i][1] += growth
		}
		if span[0] >= padAt {
			spans[i][0] += pad
		}
		if span[1] > padAt {
			spans[i][1] += pad
		}
	}
}

func (s *Session) releaseFrozen(ol *outLane, lost bool) {
	f := ol.frozen
	if f == nil {
		return
	}
	ol.frozen = nil
	s.shp.timers.Cancel(&f.timer)
	b := f.writer.b
	b.deferredCover.finish(shaping.ReasonCancelled)
	if lost {
		for _, entry := range f.writer.descs[f.desc:] {
			s.lost(&entry.d)
		}
	}
	b.handoffs = b.handoffs[f.handoff:]
	b.Discard()
	s.settleShape(b.dispatch, 0, 0)
	for i := range b.layouts {
		s.settleShape(b.layouts[i].dispatch, 0, 0)
	}
	b.sharedArena = true
	PutBatch(b)
}

func (s *Session) dropFrozen(p *Pipe, lost bool) {
	if p.out != nil {
		for _, ol := range p.out.lanes {
			s.releaseFrozen(ol, lost)
		}
	}
}

// layoutReservation keeps each decision's original grant and its carrier evidence.
// Ancillary padding has its own reservation and encoded spans.
type layoutReservation struct {
	dispatch shapeDispatch
	spans    [][2]int
	hidden   []envelopeCost
}
type envelopeCost struct{ record, bytes int }

func (c *layoutReservation) opaque() uint64 {
	var n uint64
	for _, h := range c.hidden {
		n += uint64(h.bytes)
	}
	return n
}

func (c *layoutReservation) finish(s *Session, uncertain uint64) {
	if n := min(uncertain, c.dispatch.extra); n > 0 {
		s.unknownShape(&c.dispatch, n)
	}
	s.settleShape(c.dispatch, 0, 0)
	c.dispatch = shapeDispatch{}
	c.spans = nil
	c.hidden = nil
}

// take moves the reservation and evidence for one real carrier write.
func (c *layoutReservation) take(start, end, first, last int) (out layoutReservation) {
	var cost uint64
	for len(c.spans) > 0 && c.spans[0][0] < end {
		span := c.spans[0]
		hi := min(span[1], end)
		out.spans = append(out.spans, [2]int{span[0] - start, hi - start})
		cost += uint64(hi - span[0])
		if hi < span[1] {
			c.spans[0][0] = hi
			break
		}
		c.spans = c.spans[1:]
	}
	for len(c.hidden) > 0 && c.hidden[0].record < last {
		h := c.hidden[0]
		h.record -= first
		out.hidden = append(out.hidden, h)
		cost += uint64(h.bytes)
		c.hidden = c.hidden[1:]
	}
	if cost > 0 {
		out.dispatch = c.dispatch.takeDispatch(cost)
	}
	return out
}
