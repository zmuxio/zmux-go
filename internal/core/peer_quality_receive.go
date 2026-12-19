package core

import (
	"math/bits"

	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/wire"
)

type peerQualityReceive struct {
	delivery MeasuredDelivery
	loss     PeerPhysicalLoss
	total    uint64
	sequence uint64
	known    bool
}

// PeerPhysicalLoss is a peer counter pair scoped to the physical inbound carrier.
type PeerPhysicalLoss struct {
	Carrier    carrierstats.CarrierID
	Start, End Time
	Sent, Lost uint64
	Sequence   uint64
	Pipe       uint64
}

type ReceiveQuality struct {
	Carrier      carrierstats.CarrierID
	Delivery     MeasuredDelivery
	Sequence     uint64
	RTT          Duration
	RTTAt        Time
	QueueDelay   Duration
	QueueAt      Time
	QueueExpiry  Time
	QueueLane    uint64
	QueueVersion uint64
	HasDelivery  bool
	HasRTT       bool
	HasQueue     bool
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

	timing := s.queueOnLane(il)
	downlink, known := timing.downlink, timing.hasDownlink
	if !known && p.out != nil && p.rtt().has {
		downlink, known = p.rtt().smoothed/2, true
	}
	it := f.QualityEntries()
	for e, ok := it.Next(); ok; e, ok = it.Next() {
		if q := s.pipe(e.PipeID); q != nil && q.in != nil && !q.retired() && e.Lost <= e.Sent {
			s.acceptQualityEntry(q, f.Seq, e, downlink, known)
		}
	}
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
	end, ok := subtractReportDelay(Time(s.now.Sub(0)-downlink), e.Delay)
	if !ok {
		return
	}
	start, ok := subtractReportDelay(end, e.Interval)
	if !ok {
		return
	}
	load := LoadUnknown
	if e.Load <= uint64(LoadBacklogged) {
		load = LoadEvidence(e.Load)
	}
	q.delivery = MeasuredDelivery{
		Start: start, End: end, Interval: MulD(int64(e.Interval), Microsecond), Bytes: e.Delivered,
		BytesPerSecond: float64(e.Delivered) * 1e6 / float64(e.Interval), Load: load,
	}
	q.known = true
	s.publishDirection(p, DirectionReceive, DeliveryEvidence, 0)
	if carrier := p.in.lanes[0].info.ReceiveCarrier; e.HasLoss && carrier != (carrierstats.CarrierID{}) {
		q.loss = PeerPhysicalLoss{Carrier: carrier, Start: start, End: end, Sent: e.Sent, Lost: e.Lost, Sequence: seq, Pipe: p.id}
		if s.directionObserver != nil && s.rememberPeerLoss(q.loss) {
			s.publishDirection(p, DirectionReceive, PhysicalLossEvidence, 0)
		}
	}
}

// A loss pair belongs to a physical connection, even if the peer reports it
// through another pipe. The report sequence orders pairs within that scope.
func (s *Session) rememberPeerLoss(loss PeerPhysicalLoss) bool {
	if loss.Sequence <= s.observedPeerLoss[loss.Carrier] {
		return false
	}
	if s.observedPeerLoss == nil {
		s.observedPeerLoss = make(map[carrierstats.CarrierID]uint64)
	}
	s.observedPeerLoss[loss.Carrier] = loss.Sequence
	return true
}

// Keep the sequence while any attachment still uses the carrier.
func (s *Session) forgetObservedPeerLoss(retired *Pipe) {
	if len(s.observedPeerLoss) == 0 || retired.in == nil {
		return
	}
	id := retired.in.lanes[0].info.ReceiveCarrier
	for _, p := range s.pipes {
		if p.in != nil && p.in.lanes[0].info.ReceiveCarrier == id {
			return
		}
	}
	delete(s.observedPeerLoss, id)
}

func (s *Session) ReportedCarrierLoss(id uint64) (loss PeerPhysicalLoss) {
	if p := s.pipe(id); p != nil && p.in != nil && p.in.quality != nil {
		return p.in.quality.loss
	}
	return loss
}

// ReceiveQueueQuality projects the specific lane that accepted a timing sample.
func (s *Session) ReceiveQueueQuality(id, lane uint64) (q ReceiveQuality) {
	if p := s.pipe(id); p != nil && p.in != nil {
		if il := p.in.lane(lane); il != nil {
			q.Carrier = il.info.ReceiveCarrier
			s.projectQueue(il, &q)
		}
	}
	return q
}

func (s *Session) projectQueue(il *inLane, q *ReceiveQuality) {
	if obs := s.queueOnLane(il); obs.valid && (!q.HasQueue || obs.at >= q.QueueAt) {
		q.QueueDelay, q.QueueAt, q.QueueExpiry = obs.delay, obs.at, obs.until
		q.QueueLane, q.QueueVersion, q.HasQueue = il.lane, il.timing.generation, true
	}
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

// ReceiveDirectionQuality projects the inbound direction and its local timing evidence.
func (s *Session) ReceiveDirectionQuality(id uint64) (q ReceiveQuality) {
	p := s.pipe(id)
	if p == nil || p.in == nil {
		return q
	}
	q.Carrier = p.in.lanes[0].info.ReceiveCarrier
	if p.out != nil && p.rtt().has {
		q.RTT, q.RTTAt, q.HasRTT = p.rtt().smoothed, p.rtt().latestAt, true
	}
	if m := p.in.quality; m != nil && m.known {
		q.Delivery, q.Sequence, q.HasDelivery = m.delivery, m.sequence, true
	}
	for _, il := range p.in.lanes {
		s.projectQueue(il, &q)
	}
	return q
}

func (s *Session) ReceiveTimingGeneration(id, lane uint64) (uint64, bool) {
	if p := s.pipe(id); p != nil && p.in != nil {
		if il := p.in.lane(lane); il != nil && il.timing != nil {
			return il.timing.generation, true
		}
	}
	return 0, false
}

// ReceiveCarrierLosses projects one accepted counter pair per physical
// carrier, including pairs reported through sibling attachments.
func (s *Session) ReceiveCarrierLosses() map[carrierstats.CarrierID]PeerPhysicalLoss {
	var losses map[carrierstats.CarrierID]PeerPhysicalLoss
	for _, p := range s.pipes {
		if p.in == nil || p.in.quality == nil || p.in.quality.loss.Sequence == 0 {
			continue
		}
		loss := p.in.quality.loss
		if loss.Sequence > losses[loss.Carrier].Sequence {
			if losses == nil {
				losses = make(map[carrierstats.CarrierID]PeerPhysicalLoss)
			}
			losses[loss.Carrier] = loss
		}
	}
	return losses
}
