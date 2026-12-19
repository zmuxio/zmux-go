package core

import (
	"cmp"
	"slices"

	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/varint"
)

type qualityCounters struct {
	carrier    carrierstats.CarrierID
	generation uint64
	sent, lost uint64
}

// qualityScope identifies a physical carrier counter stream.
type qualityScope struct {
	carrier    carrierstats.CarrierID
	generation uint64
}

func (c qualityCounters) scope() qualityScope { return qualityScope{c.carrier, c.generation} }

type qualityInterval struct {
	MeasuredDelivery
	counters qualityCounters
}

// queueQuality adds a delivery window to p's next report. A window chained
// to the pending span extends it, its interval and bytes added and the
// weakest load taken, while the span stays within the interval bound;
// otherwise the pending span is complete and waits as the ready one. A
// report carries one span of a pipe and reports are at least 1 s apart, so
// a span completed while the ready one waits replaces it with its counts:
// reports are the latest samples, not an account of every byte.
func (s *Session) queueQuality(p *Pipe, obs MeasuredDelivery, counters qualityCounters, chained bool) {
	if obs.Interval < Microsecond || obs.Interval > wire.MaxQualityIntervalUS*Microsecond ||
		obs.Bytes > varint.MaxVarint || obs.Bytes == 0 && obs.Load == LoadApplicationLimited {
		return
	}
	ps := &p.out.snd
	if q := ps.qualityPending; q != nil {
		interval := q.Interval + obs.Interval
		if chained && interval <= wire.MaxQualityIntervalUS*Microsecond && q.Bytes <= varint.MaxVarint-obs.Bytes {
			q.counters = counters.merge(q.counters)
			q.End, q.Interval, q.Bytes = obs.End, interval, q.Bytes+obs.Bytes
			q.BytesPerSecond, q.Load = float64(q.Bytes)*1e9/float64(interval), min(q.Load, obs.Load)
			return
		}
		ps.qualityReady, ps.qualityPending = q, ps.qualityReady
	}
	if ps.qualityPending == nil {
		ps.qualityPending = new(qualityInterval)
	}
	*ps.qualityPending = qualityInterval{MeasuredDelivery: obs, counters: counters}
}

// qualityReport is the span p's next report carries: the ready one first.
func (ps *pipeSend) qualityReport() *qualityInterval {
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

func (s *Session) qualityCounters(p *Pipe, obs MeasuredDelivery) qualityCounters {
	info := &p.out.lanes[0].info
	// A native pair is meaningful only with a physical scope identified
	// by the carrier binding, and when its timestamps match the interval.
	if info.CounterSampler == nil || info.CarrierIdentity == nil || s.cfg.ClockOrigin.IsZero() {
		return qualityCounters{}
	}
	c := carrierstats.Cached(info.CounterSampler)
	end := Duration(c.At.Sub(s.cfg.ClockOrigin))
	start := Duration(c.At.Add(-c.Interval).Sub(s.cfg.ClockOrigin))
	if c.Interval <= 0 || c.DeltaSent > varint.MaxVarint || c.DeltaLost > c.DeltaSent ||
		end/Microsecond != Duration(obs.End)/Microsecond || start/Microsecond != Duration(obs.Start)/Microsecond ||
		s.ack.qualitySource != "" && s.ack.qualitySource != c.Source {
		return qualityCounters{}
	}
	s.ack.qualitySource = c.Source
	return qualityCounters{carrier: c.ID, generation: c.Generation, sent: c.DeltaSent, lost: c.DeltaLost}
}

func (c qualityCounters) merge(previous qualityCounters) qualityCounters {
	if c.carrier == (carrierstats.CarrierID{}) || c.carrier != previous.carrier ||
		c.generation != previous.generation || c.sent > varint.MaxVarint-previous.sent {
		return qualityCounters{}
	}
	c.sent += previous.sent
	c.lost += previous.lost
	return c
}

func (q *qualityInterval) entry(id uint64, now Time) wire.QualityEntry {
	return wire.QualityEntry{PipeID: id, Interval: uint64(q.Interval / Microsecond),
		Delay: uint64(now.Sub(q.End) / Microsecond), Delivered: q.Bytes, Load: uint64(q.Load),
		Sent: q.counters.sent, Lost: q.counters.lost, HasLoss: q.counters.carrier != (carrierstats.CarrierID{})}
}

// qualityAdmits reports whether the open record, one the session writes
// anyway on p, may carry a PIPE_QUALITY: not a setup record, the first
// record of a pipe, a held direction, or a pipe the pipe state rules keep
// for control only.
func (a *ackState) qualityAdmits(w *recWriter, p *Pipe) bool {
	s := a.s
	return s.feat.PeerQuality && !w.setup && w.recBytes+w.pendLen(false) > 0 &&
		s.state >= StateActive && s.state < StateClosing && !s.holdSends() && !s.carrierEarlyIn &&
		p.out.records+uint64(w.recs) > 0 && (p.mp == nil || s.qualityPipeAdmits(p))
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
	if a.out == OutActive {
		return true
	}
	first, _ := s.primary()
	return first == p
}

func (a *ackState) writeQuality(w *recWriter) {
	if a.qualitySeq == varint.MaxVarint || a.qualitySeq != 0 && a.s.now.Sub(a.qualityAt) < Second {
		return
	}
	room := w.qualityRoom()
	sequence := a.qualitySeq + 1
	header := varint.SizeVarint(wire.TypePipeQuality) + varint.SizeVarint(sequence)
	if room <= header {
		return
	}
	var local [8]*Pipe
	pipes := local[:0]
	for _, p := range a.s.pipes {
		if p.out != nil && p.out.snd.qualityReport() != nil {
			pipes = append(pipes, p)
		}
	}
	slices.SortFunc(pipes, func(a, b *Pipe) int { return cmp.Compare(a.id, b.id) })
	var scratch [256]byte
	entries := scratch[:0]
	n := 0
	for _, p := range pipes {
		q := p.out.snd.qualityReport()
		entry := q.entry(p.id, a.s.now)
		if entry.HasLoss && q.Start < a.qualityLossEnd[q.counters.scope()] {
			// An earlier batch already reported this carrier interval.
			entry.HasLoss, q.counters = false, qualityCounters{}
		}
		if entry.HasLoss {
			for _, prior := range pipes[:n] {
				if qualityLossOverlaps(q, prior.out.snd.qualityReport()) {
					entry.HasLoss = false
					q.counters = qualityCounters{}
					break
				}
			}
		}
		next := wire.AppendQualityEntry(entries, entry)
		if header+varint.SizeVarint(uint64(n+1))+len(next) > room {
			break
		}
		entries = next
		n++
	}
	if n == 0 {
		return
	}
	base := w.recBytes + w.pendLen(false)
	lengthStart, lengthLen := base-w.pend.n, w.pendLen(true)-w.pendLen(false)
	qualityStart := base + lengthLen
	if !w.controlFrame(header+varint.SizeVarint(uint64(n))+len(entries), false, true, func(b []byte) []byte {
		return append(wire.AppendPipeQualityHeader(b, sequence, n), entries...)
	}) {
		return
	}
	if w.sh != nil { // only a shaped record's report is part of its shaped layout
		w.baseFrames = w.recBytes
		w.qualityStart, w.qualityLen = qualityStart, w.recBytes-qualityStart
		w.qualityLengthStart, w.qualityLengthLen = lengthStart, lengthLen
		w.recAdded += uint64(w.recordWire(w.recBytes) - w.recordWire(base))
	}
	for _, sent := range pipes[:n] {
		q := sent.out.snd.qualityReport()
		if q.counters.carrier != (carrierstats.CarrierID{}) {
			for _, other := range pipes[n:] {
				if pending := other.out.snd.qualityReport(); qualityLossOverlaps(q, pending) {
					pending.counters = qualityCounters{}
				}
			}
		}
		if q.counters.carrier != (carrierstats.CarrierID{}) {
			if a.qualityLossEnd == nil {
				a.qualityLossEnd = make(map[qualityScope]Time)
			}
			sc := q.counters.scope()
			a.qualityLossEnd[sc] = max(a.qualityLossEnd[sc], q.End)
		}
		sent.out.snd.qualityReported()
	}
	// Intervals are reported within moments of ending; forget older ones.
	for sc, end := range a.qualityLossEnd {
		if end < a.s.now.Add(-10*Second) {
			delete(a.qualityLossEnd, sc)
		}
	}
	a.qualityAt, a.qualitySeq = a.s.now, sequence
}

func qualityLossOverlaps(a, b *qualityInterval) bool {
	return a.counters.carrier == b.counters.carrier && a.counters.generation == b.counters.generation &&
		a.Start < b.End && b.Start < a.End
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
