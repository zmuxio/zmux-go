package core

import (
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/varint"
)

// Pacing: which pipes the carrier queue limiter paces, and its inputs
// from the sends and acknowledgements of a pipe.

// blind reports an acknowledged pipe whose carrier has neither a low-water
// mark nor an unsent count, so that its queue shows only in the reports.
func (s *Session) blind(p *Pipe) bool {
	return s.ack != nil && p.out != nil && !p.out.lanes[0].info.LowWater && !p.out.backlog
}

// backlogBound reports a carrier that reports its unsent bytes but has no
// low-water mark: the core bounds it as the mark would,
// handing it at most the mark beyond what it holds.
func backlogBound(p *Pipe) bool {
	return p.out != nil && p.out.backlog && !p.out.lanes[0].info.LowWater
}

// lowWaterFloor is the floor of a carrier's low-water mark: 32 KiB per
// pipe of a multipath session, 128 KiB without multipath. The number of live
// pipes does not matter: a pipe left alone for a moment would queue bytes
// that delay interactive data once the others are back.
func (s *Session) lowWaterFloor() uint64 {
	if s.mp != nil {
		return notsentLowat
	}
	return 128 << 10
}

// gateSpace is the room a backlog-bound carrier has: the mark less what it
// holds (its last unsent count plus the write call in progress, which no
// count includes yet, so a stale count never lets it take more). Less than a
// packet is none. The gate shuts and opens by this alone, so that a writer
// that found too little is not woken for the same room.
func (s *Session) gateSpace(p *Pipe) uint64 {
	mark, q := s.lowat(p), s.queuedOn(p)
	if q+packetBytes > mark {
		return 0
	}
	return min(mark-q, 1<<40)
}

// gateRoom shuts the gate of a carrier without room.
func (s *Session) gateRoom(p *Pipe) int64 {
	n := s.gateSpace(p)
	if n == 0 {
		s.closeGate(p)
	} else if p.out.snd.gated {
		s.openGate(p)
	}
	return int64(n)
}

// closeGate gates p until a re-check, scheduled when about half the mark
// should have drained at R_p. The writer is woken then and the driver reads
// the count again.
func (s *Session) closeGate(p *Pipe) {
	ps := &p.out.snd
	held, mark, wait := s.queuedOn(p), s.lowat(p), limGranularity
	if r := p.path().provenRate(); r > 0 {
		wait = max(wait, timeAt(held-min(held, mark/2), r))
	}
	if !ps.gated && p.mp != nil {
		s.passOn(p)
	}
	ps.gated = true
	ps.pace.Value = p
	s.paceTimers.Set(&ps.pace, s.now.Add(wait))
}

func (s *Session) openGate(p *Pipe) {
	p.out.snd.gated = false
	s.paceTimers.Cancel(&p.out.snd.pace)
}

// Each lane releases its own acknowledged bytes, even across a hole.
func (s *Session) limInFlight(p *Pipe) uint64 { return p.path().inFlight(p) }

// heldBytes are the bytes acknowledged on their own lanes beyond the
// cumulative point.
func (s *Session) heldBytes(p *Pipe) uint64 {
	d := p.out
	if len(d.lanes) < 2 {
		return 0
	}
	var unacked uint64
	for _, l := range d.lanes {
		// The first record of a new lane is outside send order.
		// Everything from the first mapped position to pos is contiguous
		// within that lane, even across coarsened send-order segments.
		if l.segs.n > 0 {
			unacked += l.pos - max64(l.acked, l.segs.at(0).pos)
		}
	}
	beyond := d.snd.so - min64(d.snd.so, d.snd.cum)
	return beyond - min64(beyond, unacked)
}

// limParams are the values of p and the session that the limiter uses now.
func (s *Session) limParams(p *Pipe) limParams {
	v := limParams{rate: p.path().re.value(), srtt: s.srttOf(p), budget: s.cfg.LatencyBudget, threshold: 65536,
		ackDelay: defaultAckDelay, chunk: uint64(s.cfg.SpreadChunk)}
	if s.peer.Has&wire.HasAckThreshold != 0 {
		v.threshold = s.peer.AckThreshold
	}
	if s.ack != nil {
		v.ackDelay = s.ack.peerDelay
	}
	return v
}

// srttOf is the smoothed RTT the limiter uses for p.
func (s *Session) srttOf(p *Pipe) Duration {
	if d, ok := p.srtt(); ok {
		return d
	}
	return unobservedRTT
}

// limiterOf returns p's limiter. A pipe without acknowledgements has none.
func (s *Session) limiterOf(p *Pipe) *limiter {
	if s.ack == nil || p.out == nil {
		return nil
	}
	ps := &p.out.snd
	if ps.lim == nil {
		ps.lim = p.path().newLimiter(s.now)
		ps.lim.unpaced = !s.blind(p)
		// A bootstrap ping can precede the first data. Reuse its sample
		// without starting a limiter just for control traffic.
		if _, ok := p.srtt(); !ok && p.id == 0 && s.ping.completed != 0 {
			pp := s.limParams(p)
			ps.lim.pingSample(s.ping.lastRTTAt, s.ping.lastRTT, &pp)
		}
	}
	return ps.lim
}

// paceRoom is the stream data, reinjection and copies p may take now: the
// lesser of both bounds, -1 when p has neither.
func (s *Session) paceRoom(p *Pipe) int64 {
	room := int64(-1)
	if l := s.limiterOf(p); l != nil {
		pp := s.limParams(p)
		room = int64(min(l.room(s.now, s.limInFlight(p), &pp), 1<<40))
	}
	if backlogBound(p) {
		if gate := s.gateRoom(p); room < 0 || gate < room {
			room = gate
		}
	}
	return room
}

// paceShort leaves less than a packet of room for the next acknowledgement
// when n bytes need more than that. Only bytes in flight make the window so
// small, so their acknowledgement ends the hold. A carrier that holds too
// much is asked again.
func (s *Session) paceShort(w *recWriter, n uint64) bool {
	if w.dataRoom < 0 || uint64(w.dataRoom) >= min(n, packetBytes) {
		return false
	}
	p := s.pipe(w.b.Pipe)
	if p == nil {
		return true
	}
	l, pp := p.out.snd.lim, s.limParams(p)
	if l != nil && (!backlogBound(p) || l.room(s.now, s.limInFlight(p)+w.dataSpent, &pp) < packetBytes) {
		l.held = true
	} else if backlogBound(p) {
		s.closeGate(p)
	}
	if p.mp != nil {
		s.passOn(p)
	}
	return true
}

// paceGoesOn reports a turn that used up one handoff while the limiter
// admits another. No acknowledgement or timer is due for it.
func paceGoesOn(w *recWriter, p *Pipe) bool {
	l := p.out.snd.lim
	return w.dataRoom == 0 && l != nil && !l.held
}

// limHeld reports whether the limiter, or the bound of a backlog-bound
// carrier, holds p back now.
func (s *Session) limHeld(p *Pipe) bool {
	return p.out != nil && (p.out.snd.lim != nil && p.out.snd.lim.held || p.out.snd.gated)
}

// A lane may free flight allowance without advancing the cumulative
// point. Recheck a cap hold without taking a delivery or delay sample.
func (s *Session) paceLaneAck(p *Pipe) {
	l := p.out.snd.lim
	if l != nil && l.held && len(p.out.lanes) > 1 {
		s.paceRefresh(p, l)
	}
}

// paceRefresh decides the hold of p again.
func (s *Session) paceRefresh(p *Pipe, l *limiter) {
	pp := s.limParams(p)
	wasHeld := l.held
	l.refresh(s.now, s.limInFlight(p), &pp)
	s.trackPace(p, l, wasHeld)
}

// paceAck feeds an acknowledgement that advanced p's cumulative point.
func (s *Session) paceAck(p *Pipe, now Time, ev *limAck) {
	l := s.limiterOf(p)
	if l == nil {
		return
	}
	ps, pp := &p.out.snd, s.limParams(p)
	pp.busy = l.checkDue(now) && s.otherProbes(p)
	if ev.roundEnd {
		p.path().settleJitter(now, 2*pp.chunk)
	}
	ev.acked, ev.sent = ps.cum, max(ps.elicitEnd, ps.cum)
	wasHeld := l.held
	l.onAck(now, ev, s.limInFlight(p), &pp)
	// The writer may wait for its carrier and not see that a hold begins.
	if l.held && (!wasHeld || l.probing()) && s.dataForPipe(p) {
		s.heldWithData(p)
	}
	s.trackPace(p, l, wasHeld)
}

// otherProbes reports that a pipe other than p lets its queue drain. Two at a
// time would cost the session more than one.
func (s *Session) otherProbes(p *Pipe) bool {
	for _, q := range s.pipes {
		if q != nil && q != p && q.out != nil && q.out.snd.lim != nil && q.out.snd.lim.probing() {
			return true
		}
	}
	return false
}

// paceSent charges one physical write. Only data can borrow future credit.
func (s *Session) paceSent(p *Pipe, b *Batch) {
	l := p.out.snd.lim
	if l == nil {
		return
	}
	pp := s.limParams(p)
	l.settle(s.now, 0, &pp)
	left := l.tokens - float64(b.pos)
	if left < 1 {
		// Control can spend surplus, but must leave the admission byte
		// alone and cannot change an existing deficit.
		var paced uint64
		for i := range b.recs {
			r := &b.recs[i]
			if r.paced != 0 {
				paced += uint64(r.paced) + uint64(varint.SizeVarint(uint64(r.size)))
			}
		}
		left = min(1, l.tokens-float64(paced))
	}
	l.tokens = left
	if l.draining() && l.pr.drained && p.out.snd.elicitEnd > l.pr.startSent {
		l.pr.met = true
	}
	wasHeld := l.held
	l.refresh(s.now, s.limInFlight(p), &pp)
	s.trackPace(p, l, wasHeld)
	if l.held && p.mp != nil {
		s.passOn(p)
	}
}

// pacePing feeds the single pipe's first QX_PING round trip.
func (s *Session) pacePing(rtt Duration) {
	p := s.pipe(0)
	if p == nil || p.out == nil || p.out.snd.lim == nil {
		return // limiterOf takes it
	}
	if _, ok := p.srtt(); !ok {
		pp := s.limParams(p)
		p.out.snd.lim.pingSample(s.now, rtt, &pp)
		s.paceRefresh(p, p.out.snd.lim)
	}
}

// A control write can lift the hold before the timer fires. Cancelling
// that timer must still give the waiting data lanes a turn.
func (s *Session) trackPace(p *Pipe, l *limiter, wasHeld bool) {
	d := &p.out.snd.pace
	due := l.release
	switch {
	case p.out.snd.gated:
		// The timer asks the carrier again. Only a blind one has a release.
	case l.held && due != Never:
		d.Value = p
		s.paceTimers.Set(d, due)
	default:
		s.paceTimers.Cancel(d)
	}
	if wasHeld && !l.held {
		s.paceReleased()
	}
}

func (s *Session) paceReleased() {
	s.wakePrefix()
	s.routeDatagrams()
	s.wakeAllWriters()
}

// paceDeadline is the earliest registered check of work stopped by pacing.
func (s *Session) paceDeadline() Time {
	if s.sched.mask == 0 && (s.mp == nil || s.mp.prefixScheduler == nil || !s.mp.prefixWaiting) &&
		(s.dg == nil || s.dg.sendCount == 0 && s.dg.copyCount == 0) {
		return Never
	}
	return s.paceTimers.Next()
}

func (s *Session) paceTimeout(now Time) {
	if s.paceTimers.Next() > now {
		return
	}
	for d := s.paceTimers.PopDue(now); d != nil; d = s.paceTimers.PopDue(now) {
		p := d.Value
		l := p.out.snd.lim
		if p.out.snd.gated && !p.out.failed {
			// The re-check of a gated carrier: the woken writer reads its
			// count again, and the next write opportunity recomputes the room.
			p.out.snd.gated = false
			s.paceReleased()
			continue
		}
		if l == nil || p.out.failed {
			continue
		}
		s.paceRefresh(p, l)
	}
}
