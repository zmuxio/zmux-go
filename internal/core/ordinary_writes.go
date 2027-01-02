package core

import (
	"github.com/zmuxio/zmux-go/internal/shapeacct"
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
	w.descs = f.writer.descs[f.desc:f.desc]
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
	if src.cover.n > 0 && src.coverOffset >= encodedStart && src.coverOffset < encodedEnd {
		b.cover, b.coverOffset = src.cover, src.coverOffset-encodedStart
	}
	s.takeIncrements(b, src, encodedStart, encodedEnd, lo, hi)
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
	// Reservations survive the wait, but all proved and unknown costs,
	// shortfall and clipping belong to the second in which this physical
	// write is handed off.
	s.commitIncrements(b)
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
	b.scope = src.scope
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
//   - recs, anyElic, elicEnd, streamWrite, newData, activity, traffic,
//     onlyPing describe the part's own records;
//   - epochAnswer and the PIPE_PING facts (pingWritten, revalPing, suspPing)
//     stay only on the part carrying that frame;
//   - relief stays on the last part, which is behind the frame it stands for;
//   - descs and abandonsSent start empty: submitFrozen appends the part's
//     own frames rebased to its records, reusing the consumed prefix;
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
	p.streamWrite = flags&flagStream != 0
	p.newData = c.newData && p.streamWrite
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
		p.relief = false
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
	padAt := start + oldHead + c.offset
	for i := range b.spans {
		sp := &b.spans[i]
		sp.lo, sp.hi = shiftCover(sp.lo, start, growth, padAt, c.n), shiftCover(sp.hi-1, start, growth, padAt, c.n)+1
	}
	b.cover, b.coverOffset = c.coverResult, padAt+growth
	inc := b.addIncrement(&c.pay, 0)
	b.addSpan(inc, start, growth)
	b.addSpan(inc, b.coverOffset, c.n)
	c.finish(shaping.ReasonNone)
}

// shiftCover is where encoded byte at moves to when a Size field ending at
// headStart grows by growth bytes and pad bytes are inserted at padAt.
func shiftCover(at, headStart, growth, padAt, pad int) int {
	moved := at
	if at >= headStart {
		moved += growth
	}
	if at >= padAt {
		moved += pad
	}
	return moved
}

func (s *Session) releaseFrozen(ol *outLane, lost bool) {
	f := ol.frozen
	if f == nil {
		return
	}
	ol.frozen = nil
	if s.ga.closeWhenDone && !s.isClosing() {
		s.ga.recheck = true
	}
	s.shp.timers.Cancel(&f.timer)
	b := f.writer.b
	b.deferredCover.finish(shaping.ReasonCancelled)
	for _, entry := range f.writer.descs[f.desc:] {
		if lost {
			s.lost(&entry.d)
		}
		s.cancelAckSlot(&entry.d)
	}
	b.handoffs = b.handoffs[f.handoff:]
	s.DiscardBatch(b)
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

// envelopeCost is the bytes of a write envelope the carrier adds before
// record, outside the batch's encoding.
type envelopeCost struct{ record, bytes int }

// takeIncrements moves to b, the physical write of the frozen batch src's
// encoded bytes [start, end) and records [first, last), what of each
// increment of src lies there, without a new admission: in each chain of
// its payment the accounts that pay first.
func (s *Session) takeIncrements(b, src *Batch, start, end, first, last int) {
	bk := s.book()
	for i := range src.incs {
		c := &src.incs[i]
		inc, cost := -1, uint64(0)
		take := func() int {
			if inc < 0 {
				var pm shapeacct.Payment
				inc = b.addIncrement(&pm, 0)
			}
			return inc
		}
		for j := range src.spans {
			sp := &src.spans[j]
			if sp.inc != i || sp.lo >= end || sp.hi <= start || sp.lo >= sp.hi {
				continue
			}
			lo, hi := max(sp.lo, start), min(sp.hi, end)
			b.addSpan(take(), lo-start, hi-lo)
			cost += uint64(hi - lo)
			sp.lo = hi // what is left of the span belongs to a later write
		}
		for len(c.hidden) > 0 && c.hidden[0].record < last {
			h := c.hidden[0]
			h.record -= first
			d := &b.incs[take()]
			d.hidden = append(d.hidden, h)
			cost += uint64(h.bytes)
			c.hidden = c.hidden[1:]
		}
		if inc >= 0 {
			d := &b.incs[inc]
			d.pay = bk.Take(&c.pay, cost)
			// The padding a record's charge could not pay is counted with
			// the write that hands it off.
			d.clipped, c.clipped = c.clipped, 0
		}
	}
}
