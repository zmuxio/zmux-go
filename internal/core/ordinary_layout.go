package core

import (
	"github.com/zmuxio/zmux-go/internal/shapeacct"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
	"github.com/zmuxio/zmux-go/varint"
)

// The scheduler has already transferred these bytes to the batch. Segment
// offsets refer to its arena or to its existing pins. A layout owns no data.
type ordinaryGroup struct {
	frames           []ordinaryFrame
	earned, receipts []frameRange

	startBytes, budget, descStart, receiptStart int
	pendingOff                                  uint64
	datagramOwn                                 int
}

type ordinaryFrame struct {
	ordinaryHeader                                 int
	control                                        bseg
	payload                                        []bseg
	id, off                                        uint64
	size, own, minimum                             int
	flags                                          recordFlags
	stream, dg, fin, finOnly, noLen, setup, elicit bool
}

type frameRange struct{ frame, start, end int }

type sizedRecord struct {
	plan             shaping.RecordPlan
	first, end, size int
	writeStart       bool
	release          Time
}

type ordinaryLayout struct {
	parts                  []frameRange
	records                []sizedRecord
	wire, body             int
	samples                int
	peakRecords, peakParts int
}

type carrierWrite struct {
	first, at int // first record and body offset of the write
	release   Time
}

func sliceSegments(out, segs []bseg, skip, count int) []bseg {
	for _, s := range segs {
		if count == 0 {
			break
		}
		size := s.a1 - s.a0
		if s.ext != nil {
			size = len(s.ext)
		}
		if skip >= size {
			skip -= size
			continue
		}
		n := min(count, size-skip)
		if s.ext != nil {
			s.ext = s.ext[skip : skip+n : skip+n]
		} else {
			s.a0 += skip
			s.a1 = s.a0 + n
		}
		out = append(out, s)
		count -= n
		skip = 0
	}
	return out
}

func (f *ordinaryFrame) header(start, n int, withLen bool) int {
	switch {
	case f.stream:
		return wire.StreamHeaderLen(f.id, f.off+uint64(start), n, withLen)
	case f.dg:
		return datagramFrameLen(n, withLen && !f.noLen) - n
	default:
		return 0
	}
}

// pack uses the same header widths as flushPend. Only STREAM can be split.
// The tail of each actual record omits LEN, including one cut mid-STREAM.
func (l *ordinaryLayout) pack(g *ordinaryGroup, pos *frameRange, limit int) sizedRecord {
	r := sizedRecord{first: len(l.parts)}
	promote := 0
frames:
	for pos.frame < len(g.frames) {
		f := &g.frames[pos.frame]
		n := f.size - pos.start
		room := limit - r.size - promote
		header := f.header(pos.start, n, false)
		if header+n > room {
			switch {
			case f.stream && n > 0 && room-header >= max(1, f.minimum-pos.start):
				n = room - header
			case len(l.parts) > r.first:
				break frames
			case f.stream && n > 0:
				n = min(n, max(1, f.minimum-pos.start))
			}
		}
		l.parts = append(l.parts, frameRange{pos.frame, pos.start, pos.start + n})
		r.size += promote + header + n
		promote = f.header(pos.start, n, true) - header
		pos.start += n
		if pos.start != f.size {
			break
		}
		pos.frame++
		pos.start = 0
		if f.noLen {
			break
		}
	}
	r.end = len(l.parts)
	return r
}

func (w *recWriter) proposeLayout(g *ordinaryGroup, first shaping.RecordPlan) (*ordinaryLayout, shaping.RecordCursor) {
	ps := w.sh
	pl := first
	l := &w.b.layout
	var pos frameRange
	var cursor shaping.RecordCursor
	writeStart := w.recs == 0 || w.framing == FramingRecords || w.writeStart
	for pos.frame < len(g.frames) {
		start := writeStart || w.framing == FramingRecords
		var release Time
		if len(l.records) > 0 && pl.Delay > 0 {
			if d := ps.s.boundedShapeDelay(Duration(pl.Delay), 0); d > 0 {
				start = true
				release = ps.s.now.Add(d)
			}
		}
		over := 0
		if start {
			over = writeOverhead(ps.p)
		}
		limit := w.recMax
		if pl.MaxLen > 0 {
			limit = min(limit, max(shaping.MinMaxLen, framesOf(pl.MaxLen, w.framing == FramingBytes, over)))
		}
		r := l.pack(g, &pos, limit)
		r.plan, r.writeStart, r.release = pl, start, release
		l.records = append(l.records, r)
		l.body += w.recordWire(r.size)
		l.wire += w.recordWire(r.size) + over
		if pos.frame == len(g.frames) {
			break
		}
		writeStart = pl.Flush || w.framing == FramingRecords
		if pl.Stop || pl.Effects.Set&shaping.EffectStop != 0 {
			pl = shaping.RecordPlan{}
			continue
		}
		v := ps.v
		v.Seq = ps.seq + uint64(len(l.records))
		v.WriteStart = writeStart
		v.Now = ps.v.Now
		if !ps.call(func() {
			if cursor == nil {
				cursor = ps.sh.BeginRecords()
			}
			l.samples++
			pl = cursor.Sample(v)
			pl.Effects = pl.Effects.Clone()
			if pl.Effects.Set&shaping.EffectStop != 0 {
				pl = shaping.RecordPlan{Effects: pl.Effects}
			}
		}) {
			l.reset()
			return l, nil
		}
	}
	return l, cursor
}

func (l *ordinaryLayout) reset() {
	// A short final group is not evidence that the next batch is small.
	// Size the workspace once, at batch handoff, from the busiest group.
	clear(l.records)
	*l = ordinaryLayout{
		peakRecords: max(len(l.records), l.peakRecords),
		peakParts:   max(len(l.parts), l.peakParts),
		records:     l.records[:0], parts: l.parts[:0],
	}
}

func (w *recWriter) endOrdinaryGroup() {
	g := w.group
	w.flushPend(false)
	w.group = nil
	w.b.selecting = nil
	if len(g.frames) == 0 {
		w.end()
		return
	}
	ps := w.sh
	first := ps.plan
	first.MaxLen, first.PadTo = ps.wireMaxLen, ps.wirePadTo
	l, cursor := w.proposeLayout(g, first)
	ordinary := w.recordWire(w.recBytes)
	ordinary += ps.overHere(w)
	extra := uint64(max(0, l.wire-ordinary))
	boundaries := len(l.records) - 1
	// The group pays as one increment under its first plan's charge.
	c := ps.s.payCharge(shaping.ClassRecord, first.Charge)
	accept := len(l.records) > 0 && extra <= ps.s.payRoom(ps.p, c) && l.body <= g.budget
	if accept && len(w.descs) > g.descStart && boundaries > 0 {
		accept = w.historyRoom(len(w.descs) + boundaries + 1)
	}
	if cursor != nil {
		n := 0
		if accept {
			n = l.samples
		}
		if !ps.call(func() { cursor.Finish(n) }) {
			accept = false
		}
	}
	for range boundaries {
		ps.splitOutcome(accept)
	}
	if !accept {
		l.reset()
		for i, f := range g.frames {
			l.parts = append(l.parts, frameRange{frame: i, end: f.size})
		}
		r := sizedRecord{end: len(l.parts), size: w.recBytes}
		r.plan, r.writeStart = first, w.recs == 0 || w.framing == FramingRecords || w.writeStart
		l.records = append(l.records, r)
		l.body = w.recordWire(r.size)
		extra = 0
	}
	inc := -1
	if extra > 0 {
		var pm shapeacct.Payment
		ps.s.book().Pay(&pm, scopeOf(ps.p), c, extra)
		inc = w.b.addIncrement(&pm, 0)
	}
	earned := g.earned
	w.tailSegs, w.headerSpans = w.b.tail, w.b.headers
	w.renderLayout(g, l, inc)
	w.b.tail, w.b.headers = w.tailSegs[:0], w.headerSpans[:0]
	w.b.payload = recycle(w.b.payload)
	g.frames, g.earned, g.receipts = recycle(g.frames), recycle(earned), recycle(g.receipts)
	if first.Effects.Set&shaping.EffectInject != 0 && ps.req.ID == first.Effects.Injection.ID {
		ps.reserveFutureCover()
	}
	if last := l.records[len(l.records)-1].plan; w.stopShape == nil && last.Flush && w.framing == FramingBytes && ps.sh != nil {
		w.pendingFlush, w.pendingFlushCharge = ps, last.Charge
	}
	l.reset()
}

// begin has a real successor. A delay, the carrier, a batch bound or no
// more work would have ended the preceding poll before reaching this call.
func (w *recWriter) acceptTerminalFlush() {
	ps := w.pendingFlush
	w.pendingFlush = nil
	over := writeOverhead(ps.p)
	// The plan that asked for the Flush pays the envelope it adds.
	c := ps.s.payCharge(shaping.ClassRecord, w.pendingFlushCharge)
	ok := uint64(over) <= ps.s.payRoom(ps.p, c)
	ps.splitOutcome(ok)
	if !ok {
		return
	}
	if over > 0 {
		var pm shapeacct.Payment
		ps.s.book().Pay(&pm, scopeOf(ps.p), c, uint64(over))
		inc := w.b.addIncrement(&pm, 0)
		w.b.incs[inc].hidden = append(w.b.incs[inc].hidden, envelopeCost{w.recs, over})
	}
	w.b.writes = append(w.b.writes, carrierWrite{first: w.recs, at: w.b.n})
	w.writeStart = true
	w.sh.fit(w, false)
}

// renderLayout writes the records of layout l; the encoded ranges and the
// hidden envelopes of its framing increment go to the batch's increment
// inc (-1: none).
func (w *recWriter) renderLayout(g *ordinaryGroup, l *ordinaryLayout, inc int) {
	business := w.recBytes
	sizeCredit := 0
	if w.framing == FramingBytes {
		sizeCredit = varint.SizeVarint(uint64(business))
	}
	for i := range g.frames {
		f := &g.frames[i]
		f.ordinaryHeader = f.header(0, f.size, i < len(g.frames)-1)
	}

	pricedSpans, hidden := w.b.priced[:0], w.b.hidden[:0]
	var known, unproved int
	baseOver := w.sh.overHere(w)
	net := max(0, l.wire-w.recordWire(business)-baseOver)
	ps := w.sh
	baseRec := w.recs
	w.b.segs = w.b.segs[:w.sizeSeg]
	w.b.n, w.budget = g.startBytes, g.budget
	w.open, w.rendering = false, true
	w.elicit, w.dataOut, w.controlOut, w.setup = false, false, false, false
	w.recordOwn, w.recordPaced = 0, 0
	w.flags = 0
	boundCover := w.mergeCover
	coverID := ps.req.ID
	w.mergeCover = false
	remaining := l.body
	for i, r := range l.records {
		w.writeStart = r.writeStart
		if i > 0 && r.writeStart && (w.framing == FramingBytes || r.release > 0 || writeOverhead(ps.p) > w.b.EnvelopeSize()) && w.b.n > 0 {
			w.b.writes = append(w.b.writes, carrierWrite{first: w.recs, at: w.b.n, release: r.release})
		}
		remaining -= w.recordWire(r.size)
		w.budget -= remaining
		if ps.sh != nil && w.stopShape == nil {
			w.sh = ps
			ps.planned = true
			ps.plan = r.plan
			// The records of the group pay under its first plan's charge.
			ps.plan.Charge = l.records[0].plan.Charge
			ps.wireMaxLen, ps.wirePadTo = r.plan.MaxLen, r.plan.PadTo
			ps.fit(w, i > 0)
			if i > 0 && r.plan.Delay > 0 {
				ps.s.shapePause(Duration(r.plan.Delay), 0)
			}
			if i > 0 && ps.plan.Effects.Set != 0 {
				if ps.plan.Effects.Set&shaping.EffectGate != 0 {
					w.chargeGate()
				}
				ps.apply(&ps.plan.Effects, 0)
				if ps.sh == nil {
					w.sh = nil
				}
			}
		} else {
			w.sh = nil
		}
		w.begin()
		encodedStart := w.b.EncodedLen()
		w.headerSpans = w.headerSpans[:0]
		for j, part := range l.parts[r.first:r.end] {
			if boundCover && ps.req.ID == coverID && ps.req.Place == shaping.PlaceMergeStreamFirstFrame && g.frames[part.frame].stream && g.frames[part.frame].id == ps.req.Stream && g.frames[part.frame].off == 0 && part.start == 0 {
				w.mergeCover = true
			}
			w.renderFrame(g, part)
			f := &g.frames[part.frame]
			h := f.header(part.start, part.end-part.start, j+r.first+1 < r.end)
			base := min(h, f.ordinaryHeader)
			f.ordinaryHeader -= base
			w.pendingHeader = frameRange{end: h - base}
		}
		if boundCover && ps.req.ID == coverID && ps.req.Place == shaping.PlaceMergeOpportunistic && i+1 == len(l.records) {
			w.mergeCover = true
		}
		w.end()
		mark := &w.b.recs[len(w.b.recs)-1]
		pre, post := 0, 0
		if w.b.owner != nil {
			pre, post = w.b.owner.info.SealPrefix, w.b.owner.info.SealSuffix
		}
		head := 0
		if w.framing == FramingBytes {
			head = varint.SizeVarint(uint64(mark.size))
			businessHead := varint.SizeVarint(uint64(r.size))
			base := min(businessHead, sizeCredit)
			sizeCredit -= base
			if base < businessHead {
				// Per-record shaping growth was attributed by w.end. The
				// split's growth is the leading part of the remaining Size.
				at := encodedStart + pre + head - businessHead
				pricedSpans = append(pricedSpans, [2]int{at, at + businessHead - base})
			}
		}
		if r.writeStart && i > 0 {
			if pre > 0 {
				pricedSpans = append(pricedSpans, [2]int{encodedStart, encodedStart + pre})
			}
			if n := max(0, writeOverhead(ps.p)-pre-post); n > 0 {
				hidden = append(hidden, envelopeCost{baseRec + i, n})
				unproved += n
			}
		}
		for _, span := range w.headerSpans {
			at := encodedStart + pre + head
			pricedSpans = append(pricedSpans, [2]int{at + span[0], at + span[1]})
		}
		if r.writeStart && i > 0 && post > 0 {
			end := w.b.EncodedLen()
			pricedSpans = append(pricedSpans, [2]int{end - post, end})
		}
		w.budget += remaining
	}
	// A shorter tail header elsewhere in the candidate offsets part of the
	// added framing. Attribute only the net increment to accepted bytes.
	for _, span := range pricedSpans {
		known += span[1] - span[0]
	}
	saved := max(0, known+unproved-net)
	for _, span := range pricedSpans {
		n := min(saved, span[1]-span[0])
		saved -= n
		w.b.addSpan(inc, span[0]+n, span[1]-span[0]-n)
	}
	for i := range hidden {
		n := min(saved, hidden[i].bytes)
		saved -= n
		hidden[i].bytes -= n
	}
	if inc >= 0 {
		w.b.incs[inc].hidden = append(w.b.incs[inc].hidden, hidden...)
	}
	w.b.priced, w.b.hidden = recycle(pricedSpans), recycle(hidden)

	w.rendering, w.writeStart = false, false
	w.bindLayout(g, l, baseRec)
}

func (w *recWriter) renderFrame(g *ordinaryGroup, part frameRange) {
	f := &g.frames[part.frame]
	w.flushPend(true)
	w.elicit = w.elicit || f.elicit
	w.flags |= f.flags
	if !f.dg && !f.stream {
		w.b.segs = append(w.b.segs, f.control)
		w.recBytes += f.size
		w.b.n += f.size
		w.budget -= f.size
		w.recordOwn += uint32(f.own)
		w.controlOut = w.controlOut || f.own > 0
		w.setup = w.setup || f.setup
		return
	}
	n := part.end - part.start
	w.pend = pendStream{on: true, dg: f.dg, dgNoLen: f.noLen, id: f.id, off: f.off + uint64(part.start), fin: f.fin && part.end == f.size, n: n, finOnly: f.finOnly}
	for need := n; need > 0; {
		piece := f.payload[0]
		take := piece.a1 - piece.a0
		if piece.ext != nil {
			take = len(piece.ext)
		}
		if take <= need {
			f.payload = f.payload[1:]
		} else {
			take = need
			if piece.ext != nil {
				f.payload[0].ext = piece.ext[take:]
				piece.ext = piece.ext[:take:take]
			} else {
				f.payload[0].a0 += take
				piece.a1 = piece.a0 + take
			}
		}
		w.tailSegs = append(w.tailSegs, piece)
		need -= take
	}
	if f.dg {
		if f.own >= 0 {
			w.recordOwn += uint32(f.own)
			w.dataOut = true
		}
		return
	}
	for len(g.earned) > 0 {
		own := g.earned[0]
		if own.frame != part.frame || own.start >= part.end {
			break
		}
		n := max(0, min(part.end, own.end)-max(part.start, own.start))
		w.recordOwn += uint32(n)
		w.dataOut = w.dataOut || n > 0
		if own.end > part.end {
			break
		}
		g.earned = g.earned[1:]
	}
	w.controlOut = w.controlOut || f.finOnly
}

func (w *recWriter) bindLayout(g *ordinaryGroup, l *ordinaryLayout, base int) {
	if len(l.records) < 2 {
		return
	}
	// Match each receipt or retained STREAM range to its actual record.
	w.b.layoutHandoffs = append(w.b.layoutHandoffs[:0], w.b.handoffs[g.receiptStart:]...)
	handoffs := w.b.layoutHandoffs
	w.b.handoffs = w.b.handoffs[:g.receiptStart]
	var descs []recDesc
	if n := len(w.descs) - g.descStart; n > 0 {
		start := cap(w.descs)
		descs = w.history.remap[start : start+n]
		copy(descs, w.descs[g.descStart:])
	}
	w.descs = w.descs[:g.descStart]
	var receipt, desc int
	for i, r := range l.records {
		for _, part := range l.parts[r.first:r.end] {
			f := &g.frames[part.frame]
			for receipt < len(g.receipts) {
				ref := g.receipts[receipt]
				if ref.frame != part.frame || f.stream && ref.start >= part.end {
					break
				}
				h := handoffs[receipt]
				if f.stream {
					lo, hi := max(part.start, ref.start), min(part.end, ref.end)
					h.lo, h.hi = h.lo+uint64(lo-ref.start), h.lo+uint64(hi-ref.start)
				}
				h.record = base + i
				h.ref.hold()
				w.b.handoffs = append(w.b.handoffs, h)
				if f.stream && ref.end > part.end {
					break
				}
				receipt++
			}
			for desc < len(descs) && descs[desc].frame == part.frame {
				d := descs[desc]
				future := false
				if d.d.kind == dStream {
					start, end := f.off+uint64(part.start), f.off+uint64(part.end)
					if d.d.off >= end && d.d.n != 0 {
						break
					}
					lo, hi := max(d.d.off, start), min(d.d.off+d.d.n, end)
					future = d.d.off+d.d.n > end
					d.d.fin = d.d.fin && !future
					d.d.off, d.d.n = lo, hi-lo
				}
				d.rec = base + i
				w.descs = append(w.descs, d)
				if future {
					descs[desc].d.ackSlot = false
					break
				}
				desc++
			}
		}
	}
	for _, h := range handoffs {
		h.ref.unref()
	}
	w.b.layoutHandoffs = recycle(handoffs)
}

type recordFlags uint8

const (
	flagTraffic recordFlags = 1 << iota
	flagPingRequest
	flagPingResponse
	flagPipePing
	flagEpoch
	flagStream
)

func controlRecordFlags(t uint64) recordFlags {
	switch t {
	case wire.TypeStopSending, wire.TypeResetStream, wire.TypeResetStreamAt:
		return flagTraffic
	case wire.TypePingRequest:
		return flagPingRequest
	case wire.TypePingResponse:
		return flagPingResponse
	case wire.TypePipePing:
		return flagPipePing
	case wire.TypeSessionEpoch:
		return flagEpoch
	default:
		return 0
	}
}
