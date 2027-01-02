package core

import (
	"cmp"
	"slices"
	"time"

	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/varint"
)

// queueQuality adds a delivery window to p's next report. A window chained
// to the pending span extends it, its interval and bytes added and the
// weakest load taken, while the span stays within deliveryWindowTarget;
// otherwise the pending span is complete and waits as the ready one. A
// report carries one span of a pipe and reports are at least 1 s apart, so
// a span completed while the ready one waits replaces it: reports are the latest samples, not an account of every byte.
func (s *Session) queueQuality(p *Pipe, obs MeasuredDelivery, chained bool) {
	if obs.Interval < Microsecond || obs.Bytes > varint.MaxVarint || obs.Bytes == 0 && obs.Load == LoadApplicationLimited {
		return
	}
	ps := &p.out.snd
	if q := ps.qualityPending; q != nil {
		interval := q.Interval + obs.Interval
		if chained && interval <= deliveryWindowTarget && q.Bytes <= varint.MaxVarint-obs.Bytes {
			q.End, q.Interval, q.Bytes = obs.End, interval, q.Bytes+obs.Bytes
			q.BytesPerSecond, q.Load = float64(q.Bytes)*1e9/float64(interval), min(q.Load, obs.Load)
			return
		}
		ps.qualityReady, ps.qualityPending = q, ps.qualityReady
	}
	if ps.qualityPending == nil {
		ps.qualityPending = new(MeasuredDelivery)
	}
	*ps.qualityPending = obs
}

// qualityReport is the span p's next report carries: the ready one first.
func (ps *pipeSend) qualityReport() *MeasuredDelivery {
	if ps.qualityReady != nil {
		return ps.qualityReady
	}
	return ps.qualityPending
}

func (ps *pipeSend) qualityReported() {
	if ps.qualityReady != nil {
		ps.qualityReady = nil
	} else {
		ps.qualityPending = nil
	}
}

// sampleCarrier refreshes the counter sample of p's carrier for a later
// report. The query runs in the background, so neither the session nor its
// lock waits; the sampler says when the next request is due.
func (s *Session) sampleCarrier(p *Pipe, now Time) {
	wait := time.Second
	if sampler := p.out.lanes[0].info.CounterSampler; sampler != nil {
		if refresh := s.cfg.traceSampleCarrier(); refresh != nil {
			wait = refresh(sampler)
		} else {
			wait = carrierstats.Refresh(sampler)
		}
	}
	p.out.snd.sampleDue = now.Add(Duration(wait))
}

// carrierLoss is a loss report of one physical carrier. sample becomes the
// carrier's baseline once the report is committed, and published is the
// publication it was taken from.
type carrierLoss struct {
	wire.QualityLoss
	carrier   *carrierstats.Sampler
	sample    carrierstats.Observation
	published uint64
}

// lossReporter reports whether p may name its carrier in a loss entry: the
// peer has the attachment, confirmed and not abandoned.
func lossReporter(p *Pipe) bool {
	return p.out != nil && p.out.lanes[0].info.CounterSampler != nil &&
		(p.mp == nil || p.mp.out != OutNone && p.mp.out != OutJoining && p.mp.out != OutFailed && p.mp.out != OutClosed &&
			!p.mp.retired && !p.mp.abandonSent && !p.mp.abandonRecv)
}

// carrierLosses appends the loss due of each physical carrier, under the
// lowest Pipe ID on it. While no sampler published anything new it only
// reads their publication counts.
func (a *ackState) carrierLosses(losses []carrierLoss) []carrierLoss {
	if a.s.cfg.ClockOrigin.IsZero() {
		return losses
	}
	for _, p := range a.s.pipes {
		if !lossReporter(p) {
			continue
		}
		carrier := p.out.lanes[0].info.CounterSampler
		published := carrier.Published()
		if published == p.out.snd.lossChecked || slices.ContainsFunc(losses, func(l carrierLoss) bool { return l.carrier == carrier }) {
			continue
		}
		loss, ok := a.carrierLoss(p)
		if !ok {
			a.lossExamined(carrier, published)
			continue
		}
		for _, q := range a.s.pipes {
			if q.id < loss.PipeID && lossReporter(q) && q.out.lanes[0].info.CounterSampler == carrier {
				loss.PipeID = q.id
			}
		}
		loss.published = published
		losses = append(losses, loss)
	}
	slices.SortFunc(losses, func(a, b carrierLoss) int { return cmp.Compare(a.PipeID, b.PipeID) })
	return losses
}

// lossExamined records that the carrier's sample was reported or gave
// nothing to report, for every pipe on the carrier.
func (a *ackState) lossExamined(carrier *carrierstats.Sampler, published uint64) {
	for _, p := range a.s.pipes {
		if p.out != nil && p.out.lanes[0].info.CounterSampler == carrier {
			p.out.snd.lossChecked = published
		}
	}
}

// carrierLoss compares the latest counter sample of p's carrier with the
// carrier's baseline. Samples that cannot be compared only move the baseline.
func (a *ackState) carrierLoss(p *Pipe) (loss carrierLoss, ok bool) {
	info := &p.out.lanes[0].info
	next := carrierstats.Cached(info.CounterSampler)
	if !next.Known {
		return loss, false
	}
	base, known := a.lossBase[info.CounterSampler]
	if !known {
		base = info.CounterStart
	}
	if next.At.Before(base.At) {
		return loss, false
	}
	if !base.Known || base.Source != next.Source || base.Generation != next.Generation || next.Sent < base.Sent || next.Lost < base.Lost ||
		next.Sent-base.Sent > varint.MaxVarint {
		a.setLossBase(info.CounterSampler, next)
		return loss, false
	}
	interval := next.At.Sub(base.At) / time.Microsecond
	loss = carrierLoss{carrier: info.CounterSampler, sample: next,
		PipeID: p.id, Interval: uint64(interval), Sent: next.Sent - base.Sent, Lost: next.Lost - base.Lost,
		// The sampler can finish after the session read its clock.
		Delay: uint64(max(a.s.now.Sub(Time(next.At.Sub(a.s.cfg.ClockOrigin))), 0) / Microsecond),
	}
	// Packets sent before the baseline can be declared lost after it. Until
	// the sent count covers them, the baseline stays.
	return loss, interval > 0 && loss.Sent != 0 && loss.Lost <= loss.Sent
}

func (a *ackState) setLossBase(carrier *carrierstats.Sampler, sample carrierstats.Observation) {
	if a.lossBase == nil {
		a.lossBase = make(map[*carrierstats.Sampler]carrierstats.Observation)
	}
	a.lossBase[carrier] = sample
}

// forgetCarrierLoss drops the baseline of the carrier of a retired pipe
// unless another pipe still uses it.
func (s *Session) forgetCarrierLoss(retired *Pipe) {
	if s.ack == nil || len(s.ack.lossBase) == 0 || retired.out == nil {
		return
	}
	carrier := retired.out.lanes[0].info.CounterSampler
	for _, p := range s.pipes {
		if p.out != nil && p.out.lanes[0].info.CounterSampler == carrier {
			return
		}
	}
	delete(s.ack.lossBase, carrier)
}

func qualityEntry(id uint64, q *MeasuredDelivery, now Time) wire.QualityEntry {
	return wire.QualityEntry{PipeID: id, Interval: uint64(q.Interval / Microsecond),
		Delay: uint64(now.Sub(q.End) / Microsecond), Delivered: q.Bytes, Load: uint64(q.Load)}
}

// reportRoom is what a data record leaves for a report that is due: bulk data
// that fills every record would otherwise keep the reports back for good. It
// holds the entries of several pipes; what does not fit stays due. A shaped
// pipe leaves none, its reports take the place of padding.
const reportRoom = 256

// qualityDue reports whether a record of p may carry a report now and there
// is something to report.
func (a *ackState) qualityDue(p *Pipe) bool {
	if !a.s.feat.PeerQuality || a.qualitySeq != 0 && a.s.now.Sub(a.qualityAt) < Second || !a.qualityOpen(p) || p.out.records == 0 {
		return false
	}
	for _, q := range a.s.pipes {
		if q.out != nil && (q.out.snd.qualityReport() != nil ||
			lossReporter(q) && q.out.lanes[0].info.CounterSampler.Published() != q.out.snd.lossChecked) {
			return true
		}
	}
	return false
}

// qualityOpen reports whether the session and p's state admit a report.
func (a *ackState) qualityOpen(p *Pipe) bool {
	s := a.s
	return s.state >= StateActive && s.state < StateClosing && !s.holdSends() && !s.carrierEarlyIn &&
		(p.mp == nil || s.qualityPipeAdmits(p))
}

// qualityAdmits reports whether the open record, one the session writes
// anyway on p, may carry a PIPE_QUALITY: not a setup record, the first
// record of a pipe, a held direction, or a pipe the pipe state rules keep
// for control only.
func (a *ackState) qualityAdmits(w *recWriter, p *Pipe) bool {
	return a.s.feat.PeerQuality && !w.setup && w.recBytes+w.pendLen(false) > 0 &&
		p.out.records+uint64(w.recs) > 0 && a.qualityOpen(p)
}

// qualityPipeAdmits applies the pipe state rules to a report: a DRAINING
// direction whose PIPE_ABANDON exchange is complete carries only PIPE_ACK and
// CONNECTION_CLOSE; a SUSPECT or earlier DRAINING one only as a last resort,
// when it is the first of the control order (the same rule as control frames).
func (s *Session) qualityPipeAdmits(p *Pipe) bool {
	a := p.mp
	if a.firstRecord || !maySend(p, true) || a.out == OutDraining && a.abandonSent && a.abandonRecv {
		return false
	}
	if a.out == OutActive && !a.awaitingProof {
		return true
	}
	first, _ := s.primary()
	return first == p
}

// qualityTables are the entries of one report: the delivery spans of pipes
// and the losses of carriers, each with its encoded table.
type qualityTables struct {
	pipes            []*Pipe
	losses           []carrierLoss
	entries, encoded []byte
	sequence         uint64
	room             int
}

func (q *qualityTables) size() int {
	return wire.PipeQualitySize(q.sequence, len(q.pipes), len(q.entries), len(q.losses), len(q.encoded))
}

// addDeliveries adds the spans of due that fit and reports whether all did.
func (q *qualityTables) addDeliveries(due []*Pipe, now Time) bool {
	for _, p := range due {
		before := len(q.entries)
		q.entries = wire.AppendQualityEntry(q.entries, qualityEntry(p.id, p.out.snd.qualityReport(), now))
		q.pipes = append(q.pipes, p)
		if q.size() > q.room {
			q.entries, q.pipes = q.entries[:before], q.pipes[:len(q.pipes)-1]
		}
	}
	return len(q.pipes) == len(due)
}

// addLosses adds the losses of due that fit and reports whether all did.
func (q *qualityTables) addLosses(due []carrierLoss) bool {
	for _, l := range due {
		before := len(q.encoded)
		q.encoded = wire.AppendQualityLoss(q.encoded, l.QualityLoss)
		q.losses = append(q.losses, l)
		if q.size() > q.room {
			q.encoded, q.losses = q.encoded[:before], q.losses[:len(q.losses)-1]
		}
	}
	return len(q.losses) == len(due)
}

func (a *ackState) writeQuality(w *recWriter) {
	if a.qualitySeq == varint.MaxVarint || a.qualitySeq != 0 && a.s.now.Sub(a.qualityAt) < Second {
		return
	}
	sequence, room := a.qualitySeq+1, w.qualityRoom()
	if room < wire.MinPipeQualitySize {
		return
	}
	var dueScratch [8]*Pipe
	due := dueScratch[:0]
	for _, p := range a.s.pipes {
		if p.out != nil && p.out.snd.qualityReport() != nil {
			due = append(due, p)
		}
	}
	var lossDue [2]carrierLoss
	losses := a.carrierLosses(lossDue[:0])
	if len(due) == 0 && len(losses) == 0 {
		return
	}
	shortest := wire.MaxPipeQualitySize
	for _, p := range due {
		shortest = min(shortest, wire.QualityEntrySize(qualityEntry(p.id, p.out.snd.qualityReport(), a.s.now)))
	}
	for _, l := range losses {
		shortest = min(shortest, wire.QualityLossSize(l.QualityLoss))
	}
	if wire.PipeQualitySize(sequence, 1, shortest, 0, 0) > room {
		return
	}
	slices.SortFunc(due, func(a, b *Pipe) int { return cmp.Compare(a.id, b.id) })
	// The frame's scratch moves to the heap. With a shaping allowance that
	// stays too small every record gets this far, so nothing above allocates.
	var pipeScratch [8]*Pipe
	var lossScratch [2]carrierLoss
	var scratch [256]byte
	var lossBytes [64]byte
	q := qualityTables{pipes: pipeScratch[:0], losses: lossScratch[:0], entries: scratch[:0], encoded: lossBytes[:0],
		sequence: sequence, room: room}
	// What does not fit stays due. A table never holds back the other: the
	// one that took the room second takes it first next time.
	var all bool
	if a.lossFirst {
		all = q.addLosses(losses)
		all = q.addDeliveries(due, a.s.now) && all
	} else {
		all = q.addDeliveries(due, a.s.now)
		all = q.addLosses(losses) && all
	}
	base := w.recBytes + w.pendLen(false)
	lengthStart, lengthLen := base-w.pend.n, w.pendLen(true)-w.pendLen(false)
	qualityStart := base + lengthLen
	if !w.controlFrame(q.size(), false, true, func(b []byte) []byte {
		return wire.AppendPipeQuality(b, q.sequence, len(q.pipes), q.entries, len(q.losses), q.encoded)
	}) {
		return
	}
	if w.sh != nil { // only a shaped record's report is part of its shaped layout
		w.baseFrames = w.recBytes
		w.qualityStart, w.qualityLen = qualityStart, w.recBytes-qualityStart
		w.qualityLengthStart, w.qualityLengthLen = lengthStart, lengthLen
		w.recAdded += uint64(w.recordWire(w.recBytes) - w.recordWire(base))
	}
	for _, sent := range q.pipes {
		sent.out.snd.qualityReported()
	}
	for _, loss := range q.losses {
		a.setLossBase(loss.carrier, loss.sample)
		a.lossExamined(loss.carrier, loss.published)
	}
	if !all {
		a.lossFirst = !a.lossFirst
	}
	a.qualityAt, a.qualitySeq = a.s.now, q.sequence
}

// qualityRoom is space in this record and existing shaping allowance,
// including any framing needed to move a pending STREAM out of tail position.
func (w *recWriter) qualityRoom() int {
	without, with := w.recBytes+w.pendLen(false), w.recBytes+w.pendLen(true)
	hi := min(w.max()-with, w.budget-w.pendLen(true), wire.MaxPipeQualitySize)
	limit := w.budget + w.recBytes
	if w.sh != nil {
		// A shaped record's report is part of its increment.
		limit = min(limit, w.recordWire(without)+int(min(w.shapeRoom(), wire.MaxRecordSize+8)))
	}
	for hi > 0 && w.recordWire(with+hi) > limit {
		hi -= w.recordWire(with+hi) - limit
	}
	return hi
}
