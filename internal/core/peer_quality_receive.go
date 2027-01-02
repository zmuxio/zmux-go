package core

import (
	"math/bits"

	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/wire"
)

type peerQualityReceive struct {
	delivery MeasuredDelivery
	at       Time // when delivery was received
	loss     PeerPhysicalLoss
	total    uint64
	sequence uint64
	known    bool
}

// LossScope is the physical carrier a pipe receives on, as far as it is
// known: without an identity nothing tells which pipes share it, and the pipe
// is a scope of its own.
type LossScope struct {
	carrier carrierstats.CarrierID
	pipe    uint64 // of an unknown carrier
}

func lossScope(p *Pipe) LossScope {
	if carrier := p.in.lanes[0].info.ReceiveCarrier; carrier != (carrierstats.CarrierID{}) {
		return LossScope{carrier: carrier}
	}
	return LossScope{pipe: p.id}
}

// PeerPhysicalLoss is what the peer's counters of the physical inbound
// carrier gained between two of its samples, Start and End. Carrier is zero
// when its identity is unknown.
type PeerPhysicalLoss struct {
	Carrier    carrierstats.CarrierID
	Start, End Time
	At         Time // when it was received
	Sent, Lost uint64
	Sequence   uint64
	Pipe       uint64
}

func (s *Session) receivePipeQuality(p *Pipe, il *inLane, f *wire.Frame, facts *recordFacts) {
	seen := facts.quality
	facts.quality = true
	if seen || il.recs == 0 {
		// A sender must not put one here; the
		// receiver tolerates it and ignores the frame.
		s.stats.QualityDeliveryDiscarded++
		return
	}
	if s.state >= StateClosing {
		return
	}

	timing := s.queueOnLane(il, s.now)
	downlink, known := timing.downlink, timing.hasDownlink
	if !known && p.out != nil && p.rtt().has {
		downlink, known = p.rtt().smoothed/2, true
	}
	it := f.QualityEntries()
	for e, ok := it.Next(); ok; e, ok = it.Next() {
		if q := s.reportedPipe(e.PipeID); q != nil {
			s.acceptQualityEntry(q, f.Seq, e, downlink, known)
		}
	}
	for l, ok := it.NextLoss(); ok; l, ok = it.NextLoss() {
		if q := s.reportedPipe(l.PipeID); q != nil && l.Lost <= l.Sent {
			s.acceptQualityLoss(q, f.Seq, l, downlink, known)
		}
	}
}

// reportedPipe is the current inbound attachment a report names.
func (s *Session) reportedPipe(id uint64) *Pipe {
	if p := s.pipe(id); p != nil && p.in != nil && !p.retired() {
		return p
	}
	return nil
}

// acceptQualityLoss takes a loss entry. It belongs to p's physical carrier,
// whichever pipe names it, and the batches of a carrier are ordered by their
// sequence alone: delivery entries play no part.
func (s *Session) acceptQualityLoss(p *Pipe, seq uint64, l wire.QualityLoss, downlink Duration, known bool) {
	scope := lossScope(p)
	if seq <= s.peerLossSeq[scope] {
		return
	}
	if s.peerLossSeq == nil {
		s.peerLossSeq = make(map[LossScope]uint64)
	}
	s.peerLossSeq[scope] = seq
	if !known {
		return
	}
	start, end, ok := reportedSpan(Time(s.now.Sub(0)-downlink), l.Delay, l.Interval)
	if !ok {
		return
	}
	if p.in.quality == nil {
		p.in.quality = new(peerQualityReceive)
	}
	p.in.quality.loss = PeerPhysicalLoss{Carrier: scope.carrier, Start: start, End: end, At: s.now, Sent: l.Sent, Lost: l.Lost, Sequence: seq, Pipe: p.id}
	s.NotifyCapacity()
	for _, q := range s.pipes {
		if q.in != nil && lossScope(q) == scope {
			s.measured(q)
		}
	}
	s.publishDirection(p, DirectionReceive, PhysicalLossEvidence, 0)
}

func (s *Session) acceptQualityEntry(p *Pipe, seq uint64, e wire.QualityEntry, downlink Duration, known bool) {
	q := p.in.quality
	if q != nil && seq <= q.sequence {
		return
	}
	// Lane positions count each fully applied record once, including ACKs.
	limit := s.initConnWin
	for _, il := range p.in.lanes {
		var carry uint64
		limit, carry = bits.Add64(limit, il.pos, 0)
		if carry != 0 {
			limit = ^uint64(0)
			break
		}
	}
	var accepted uint64
	if q != nil {
		accepted = q.total
	}
	if accepted > limit || e.Delivered > limit-accepted {
		s.stats.QualityDeliveryDiscarded++
		return
	}
	if q == nil {
		q = new(peerQualityReceive)
		p.in.quality = q
	}
	q.total, q.sequence = accepted+e.Delivered, seq
	q.known = false
	s.NotifyCapacity()
	if !known {
		return
	}
	sent := Time(s.now.Sub(0) - downlink)
	if start, end, ok := reportedSpan(sent, e.Delay, e.Interval); ok {
		load := LoadUnknown
		if e.Load <= uint64(LoadBacklogged) {
			load = LoadEvidence(e.Load)
		}
		q.delivery = MeasuredDelivery{
			Start: start, End: end, Interval: MulD(int64(e.Interval), Microsecond), Bytes: e.Delivered,
			BytesPerSecond: float64(e.Delivered) * 1e6 / float64(e.Interval), Load: load,
		}
		q.known, q.at = true, s.now
		s.measured(p)
		s.publishDirection(p, DirectionReceive, DeliveryEvidence, 0)
	}
}

// reportedSpan places an interval that ended delay before the report was
// sent on the local clock, both in microseconds.
func reportedSpan(sent Time, delay, interval uint64) (start, end Time, ok bool) {
	if end, ok = subtractReportDelay(sent, delay); ok {
		start, ok = subtractReportDelay(end, interval)
	}
	return start, end, ok
}

// Keep the sequence while any attachment still uses the carrier.
func (s *Session) forgetPeerLossSequence(retired *Pipe) {
	if len(s.peerLossSeq) == 0 || retired.in == nil {
		return
	}
	scope := lossScope(retired)
	for _, p := range s.pipes {
		if p.in != nil && lossScope(p) == scope {
			return
		}
	}
	delete(s.peerLossSeq, scope)
}

// A peer delay can exceed the signed nanosecond duration range while
// leaving a representable timestamp after subtraction.
func subtractReportDelay(t Time, us uint64) (Time, bool) {
	const signedFloor = 1 << 63
	room := uint64(t) - signedFloor
	if us > room/uint64(Microsecond) {
		return 0, false
	}
	return Time(uint64(t) - us*uint64(Microsecond)), true
}

func (s *Session) ReceiveTimingGeneration(id, lane uint64) (uint64, bool) {
	if p := s.pipe(id); p != nil && p.in != nil {
		if il := p.in.lane(lane); il != nil && il.timing != nil {
			return il.timing.generation, true
		}
	}
	return 0, false
}

// peerLoss is the latest loss the peer reported for the physical carrier p
// receives on, whichever pipe the report named.
func (s *Session) peerLoss(p *Pipe) (loss PeerPhysicalLoss) {
	if len(s.peerLossSeq) == 0 {
		return loss
	}
	scope := lossScope(p)
	for _, q := range s.pipes {
		if q.in != nil && q.in.quality != nil && q.in.quality.loss.Sequence > loss.Sequence && lossScope(q) == scope {
			loss = q.in.quality.loss
		}
	}
	return loss
}
