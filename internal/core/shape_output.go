package core

import (
	"time"

	"github.com/zmuxio/zmux-go/shaping"
	"github.com/zmuxio/zmux-go/varint"
)

// NeedsProgress tells the driver to preserve message-prefix progress when shaping,
// member rotation or a splice uses the completed prefix.
func (b *Batch) NeedsProgress() bool {
	return b.Handoffs() || b.trackProgress || b.shape != nil || b.cover.n != 0 || len(b.incs) != 0
}

// commitShape publishes the outcome once the batch can no longer be rolled back.
// A batch of several writes is held: each part commits when it is handed
// off (submitFrozen).
func (s *Session) commitShape(w *recWriter) {
	b := w.b
	b.scope = scopeOf(s.pipe(b.Pipe))
	if len(b.writes) == 0 {
		s.commitIncrements(b)
	}
	if s.shp == nil {
		return
	}
	if len(w.b.writes) == 0 {
		s.observeShape(w.b)
	}
	w.b.shapeProgress = s.acct.Enabled() || w.b.shape != nil || len(w.b.incs) != 0
	// Inline cover is in the first physical write, which this poll hands
	// off immediately. Frozen cover settles with its own write.
	s.reportCover(w.b.cover)
	if w.stopShape != nil {
		w.stopShape.stop(true)
	}
}

// commitIncrements binds every increment of a batch handed off now to the
// dispatch bin, and counts the shortfall and clipping of its charges.
func (s *Session) commitIncrements(b *Batch) {
	bk := s.book()
	b.second = s.shapeSecond()
	for i := range b.incs {
		c := &b.incs[i]
		bk.CommitAt(&c.pay, b.second)
		if c.clipped != 0 {
			bk.Clip(b.scope, c.clipped)
			c.clipped = 0
		}
	}
}

func (s *Session) observeShape(b *Batch) {
	if p := s.pipe(b.Pipe); p != nil && p.sh != nil && p.sh.sh != nil && b.owner != nil && b.EncodedLen() > 0 {
		b.obs = p.sh.obs.dispatch(b.EncodedLen())
	}
}

func (s *Session) completeShape(b *Batch, n int, current *outLane) {
	if b.owner == nil {
		return
	}
	// WriteDone reports body bytes. Sealed terminal results identify whole
	// messages. Any partial ciphertext prefix was reported by the writer.
	if b.EnvelopeSize() != 0 {
		body, encoded := 0, 0
		for _, r := range b.recs {
			if body+r.size > n {
				break
			}
			body += r.size
			encoded += r.size + b.EnvelopeSize()
		}
		n = encoded
	}
	reason := shaping.ReasonNone
	if b.cover.n != 0 && max(n, b.shapePrefix) < b.EncodedLen() {
		reason = shaping.ReasonPartialProgress
		if n == 0 && b.shapePrefix == 0 {
			reason = shaping.ReasonCarrierRejected
		}
		s.shapeReason(reason)
	}
	s.shapeProgress(b, n, current, reason)
	b.obs.progress(b.shapePrefix, true)
	bk := s.book()
	for i := range b.incs {
		c := &b.incs[i]
		// The driver cannot observe a hidden envelope separately: one of a
		// write the carrier took bytes of stays unresolved.
		bk.Unknown(&c.pay, b.opaqueBefore(c, b.shapePrefix))
		bk.Settle(&c.pay)
	}
	b.incs = b.incs[:0]
	b.spans = recycleScratch(b.spans, &b.smallSpans)
}

// EncodedLen includes the immutable sealing headers and tags.
func (b *Batch) EncodedLen() int { return b.n + len(b.recs)*b.EnvelopeSize() }

// EnvelopeSize gives the zmux sealing prefix and tag present per record.
func (b *Batch) EnvelopeSize() int {
	if b.owner == nil {
		return 0
	}
	return b.owner.info.SealPrefix + b.owner.info.SealSuffix
}

// completedRecords reports each complete carrier unit in dispatch order.
func (s *Session) completedRecords(b *Batch, n int, current *outLane) {
	for b.shapeRecords < len(b.recs) {
		r := b.recs[b.shapeRecords]
		size := r.size + b.EnvelopeSize()
		if b.owner.info.Framing == FramingBytes {
			size += varint.SizeVarint(uint64(r.size))
		}
		if size > n-b.shapeRecordEnd {
			return
		}
		b.shapeRecordEnd += size
		b.shapeRecords++
		s.completeOwn(b, current, uint64(r.own))
		if !b.provisional {
			s.outbound(b.shape, b.Lane, size, shaping.Record, r.data, r.control)
		}
	}
}

func (s *Session) emitShaping(e shaping.Event) {
	s.emit(Event{Kind: EvShaping, Pipe: e.Pipe, Shape: &e})
}

// completeOwn earns the own bytes of a complete record; those of early
// data earn nothing.
func (s *Session) completeOwn(b *Batch, current *outLane, n uint64) {
	if !b.provisional {
		var p *Pipe
		if b.owner == current {
			p = s.pipe(b.Pipe) // the attachment that wrote them is the pipe's
		}
		s.earnOwn(p, n)
	}
}

func (s *Session) outbound(ps *pipeShape, lane uint64, size int, unit shaping.UnitKind, data, control bool) {
	if ps == nil || ps.sh == nil || ps.caps&shaping.CapOutbound == 0 ||
		!data && (!control || ps.caps&shaping.CapIncludeControl == 0) ||
		s.pipe(ps.p.id) != ps.p || ps.p.sh != ps || ps.gen != s.shp.gen || !s.coverEligible(ps.p) {
		return
	}
	ps.eventOn(shaping.Event{Kind: shaping.EventOutbound, Pipe: ps.p.id, Lane: lane, Now: time.Duration(s.now),
		Len: size, Unit: unit, Data: data, Control: control})
}

// markShapeSpans translates frame-relative optional fields after the final
// Size is known, each to the increment it belongs to: the record's or its
// cover's. The driver retains these offsets along with the batch.
func (w *recWriter) markShapeSpans() {
	if w.recAdded != 0 && w.sh != nil {
		w.payRecord(0, 0) // a report of a record that was not planned
	}
	rec, cov := w.recInc, w.coverInc
	w.recInc, w.coverInc = -1, -1
	b := w.b
	start := b.n - w.recBytes + len(b.recs)*b.EnvelopeSize()
	if b.owner != nil {
		start += b.owner.info.SealPrefix
	}
	standalone := w.coverLen != 0 && b.cover.standalone
	if standalone && b.owner != nil {
		info := b.owner.info
		b.addSpan(cov, start-info.SealPrefix, info.SealPrefix)
		b.addSpan(cov, start+w.recBytes, info.SealSuffix)
	}
	if w.framing == FramingBytes && (w.baseFrames > 0 || standalone) {
		// The Size field: what the ordinary layout has, what the record's
		// own increment grew it to, and what its cover grew it by.
		head := varint.SizeVarint(uint64(w.recBytes))
		ordinary, record := 0, 0
		if !standalone {
			ordinary = varint.SizeVarint(uint64(w.baseFrames - w.qualityLen - w.qualityLengthLen))
			record = max(varint.SizeVarint(uint64(w.recBytes-w.coverLen)), ordinary)
		}
		// A Size field widened by both plans starts with the cover's growth,
		// then the record's growth, then its ordinary width.
		b.addSpan(cov, start-head, head-record)
		b.addSpan(rec, start-record, record-ordinary)
	}
	b.addSpan(rec, start+w.qualityStart, w.qualityLen)
	b.addSpan(rec, start+w.qualityLengthStart, w.qualityLengthLen)
	b.addSpan(rec, start+w.lengthStart, w.lengthLen)
	b.addSpan(rec, start+w.padStart, w.padLen)
	if w.coverLen != 0 {
		b.coverOffset = start + w.coverStart
	}
	b.addSpan(cov, start+w.coverStart, w.coverLen)
	w.baseFrames, w.padLen, w.lengthLen = 0, 0, 0
	w.qualityLen, w.qualityLengthLen = 0, 0
}

// TracksShapeProgress reports whether a live prefix can affect shaping.
func (b *Batch) TracksShapeProgress() bool { return b.shapeProgress }

// ShapeWriteProgress reports an absolute accepted prefix while the immutable
// batch remains in flight. Duplicate observations leave both meters unchanged.
func (s *Session) ShapeWriteProgress(b *Batch, n int, now Time) {
	s.SetNow(now)
	var current *outLane
	if p := s.pipe(b.Pipe); p != nil && p.out != nil {
		current = p.out.lane(b.Lane)
	}
	s.shapeProgress(b, n, current, shaping.ReasonNone)
}

// shapeProgress settles the newly proved prefix of a batch: each
// increment's proved part is its encoded ranges in the prefix, the rest
// being ordinary bytes.
func (s *Session) shapeProgress(b *Batch, n int, current *outLane, reason shaping.RuntimeReason) {
	n = min(n, b.EncodedLen())
	if b.owner == nil {
		return
	}
	n = max(n, b.shapePrefix)
	full := n == b.EncodedLen()
	var total uint64
	b.attribute(b.shapePrefix, n)
	for i := range b.incs {
		c := &b.incs[i]
		if full {
			// The whole batch is proved but its hidden envelopes.
			left := c.pay.Left()
			c.proved = max(c.proved, left-min(left, c.opaque()))
		}
		total += c.proved
	}
	baseline := uint64(n-b.shapePrefix) - min(total, uint64(n-b.shapePrefix))
	bk := s.book()
	if b.provisional && !s.earlyAccepted {
		if b.owner == current {
			bk.Ordinary(b.scope, b.second, baseline, true)
		}
		baseline = 0
	}
	bk.Ordinary(b.scope, b.second, baseline, false)
	for i := range b.incs {
		bk.Prove(&b.incs[i].pay, b.incs[i].proved)
	}
	sent := min(n, b.coverOffset+b.cover.n) - max(b.shapePrefix, b.coverOffset)
	b.shapePrefix = n
	b.obs.progress(n, false)
	if sent > 0 || reason != shaping.ReasonNone {
		sent = max(sent, 0)
		sh := s.shp
		sh.stats.InjectionSentBytes = satAdd(sh.stats.InjectionSentBytes, uint64(sent))
		s.emitShaping(shaping.Event{Kind: shaping.EventInjectionCarrierCompleted, Pipe: b.Pipe, Lane: b.Lane,
			Now: time.Duration(s.now), RequestID: b.cover.req.ID, RequestOwner: b.cover.req.Owner, Len: sent, Reason: reason})
	}
	s.completedRecords(b, n, current)
}

// ShapeWriteUnknown retires a submission whose final carrier progress cannot
// be identified. Unresolved bytes expire with their dispatch bin.
func (s *Session) ShapeWriteUnknown(b *Batch, attemptedEnd int) {
	if b.owner == nil {
		return
	}
	s.settleIncrements(b, true, max(b.shapePrefix, min(attemptedEnd, b.EncodedLen())))
	b.obs.progress(b.shapePrefix, true) // only the proved prefix counts
}
