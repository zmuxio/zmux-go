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
	backlogged bool
	counters   qualityCounters
}

func (s *Session) queueQuality(p *Pipe, obs MeasuredDelivery, counters qualityCounters) {
	interval := obs.End.Sub(obs.Start)
	if interval < Microsecond || interval > wire.MaxQualityIntervalUS*Microsecond ||
		obs.Bytes > varint.MaxVarint || obs.Bytes == 0 && obs.Load == LoadApplicationLimited {
		return
	}
	sample := qualityInterval{MeasuredDelivery: obs, backlogged: obs.Load == LoadBacklogged,
		counters: counters}
	ps := &p.out.snd
	if previous := ps.qualityPending; previous != nil && previous.End == obs.Start &&
		obs.End.Sub(previous.Start) <= wire.MaxQualityIntervalUS*Microsecond &&
		(previous.backlogged || sample.backlogged) && previous.Bytes <= varint.MaxVarint-obs.Bytes {
		sample.Start, sample.Bytes = previous.Start, previous.Bytes+obs.Bytes
		sample.Load, sample.backlogged = min(previous.Load, sample.Load), true
		sample.counters = sample.counters.merge(previous.counters)
	}
	if ps.qualityPending == nil {
		ps.qualityPending = new(qualityInterval)
	}
	*ps.qualityPending = sample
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
	return wire.QualityEntry{PipeID: id, Interval: uint64(q.End.Sub(q.Start) / Microsecond),
		Delay: uint64(now.Sub(q.End) / Microsecond), Delivered: q.Bytes, Load: uint64(q.Load),
		Sent: q.counters.sent, Lost: q.counters.lost, HasLoss: q.counters.carrier != (carrierstats.CarrierID{})}
}

// qualityAdmits reports whether the open record, one the session writes
// anyway on p, may carry a PIPE_QUALITY: not a setup record, the first
// record of a pipe, a held direction, or a pipe the §11 state rules keep
// for control only (MULTIPATH.md §6.7).
func (a *ackState) qualityAdmits(w *recWriter, p *Pipe) bool {
	s := a.s
	return s.feat.PeerQuality && !w.setup && w.recBytes+w.pendLen(false) > 0 &&
		s.state >= StateActive && s.state < StateClosing && !s.holdSends() && !s.carrierEarlyIn &&
		p.out.records+uint64(w.recs) > 0 && (p.mp == nil || s.qualityPipeAdmits(p))
}

// qualityPipeAdmits applies MULTIPATH.md §11 S1 to a report: a DRAINING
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
	room := w.qualityRoom(a.s)
	sequence := a.qualitySeq + 1
	header := varint.SizeVarint(wire.TypePipeQuality) + varint.SizeVarint(sequence)
	if room <= header {
		return
	}
	var local [8]*Pipe
	pipes := local[:0]
	for _, p := range a.s.pipes {
		if p.out != nil && p.out.snd.qualityPending != nil {
			pipes = append(pipes, p)
		}
	}
	slices.SortFunc(pipes, func(a, b *Pipe) int { return cmp.Compare(a.id, b.id) })
	var scratch [256]byte
	entries := scratch[:0]
	n := 0
	for _, p := range pipes {
		q := p.out.snd.qualityPending
		entry := q.entry(p.id, a.s.now)
		if entry.HasLoss && q.Start < a.qualityLossEnd[q.counters.scope()] {
			// An earlier batch already reported this carrier interval.
			entry.HasLoss, q.counters = false, qualityCounters{}
		}
		if entry.HasLoss {
			for _, prior := range pipes[:n] {
				if qualityLossOverlaps(q, prior.out.snd.qualityPending) {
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
		w.added += uint64(w.recordWire(w.recBytes) - w.recordWire(base))
	}
	for _, sent := range pipes[:n] {
		q := sent.out.snd.qualityPending
		if q.counters.carrier != (carrierstats.CarrierID{}) {
			for _, other := range pipes[n:] {
				if pending := other.out.snd.qualityPending; qualityLossOverlaps(q, pending) {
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
		sent.out.snd.qualityPending = nil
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
func (w *recWriter) qualityRoom(s *Session) int {
	without, with := w.recBytes+w.pendLen(false), w.recBytes+w.pendLen(true)
	hi := min(w.max()-with, w.budget-w.pendLen(true), wire.MaxPipeQualitySize)
	limit := w.budget + w.recBytes
	if s.shp != nil {
		available := s.shapeRoom()
		available -= min(available, w.added)
		limit = min(limit, w.recordWire(without)+int(min(available, wire.MaxRecordSize+8)))
		// A report that fills a planned cut would additionally fund the
		// framing cost of that cut.
		if w.cut > 0 && hi > 0 && with+hi == w.cut {
			ps := w.sh
			cutCost := wireOf(w.cut, ps.sizeField, ps.over) - w.cut
			if w.recordWire(w.cut)+cutCost > limit {
				hi--
			}
		}
	}
	for hi > 0 && w.recordWire(with+hi) > limit {
		hi -= w.recordWire(with+hi) - limit
	}
	return hi
}
