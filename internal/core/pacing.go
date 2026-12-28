package core

import "github.com/zmuxio/zmux-go/varint"

// Pacing: which pipes the carrier queue limiter paces, and its inputs
// from the sends and acknowledgements of a pipe.

// paced reports whether the limiter paces p: with acknowledgements (a
// multipath session, or the single pipe with pipe acknowledgement), when
// its carrier has neither a low-water mark nor an unsent count.
func (s *Session) paced(p *Pipe) bool {
	return s.ack != nil && p.out != nil && !p.out.lanes[0].info.LowWater && !p.out.lanes[0].info.Backlog
}

// backlogBound reports a carrier that reports its unsent bytes but has no
// low-water mark: the core bounds it as the mark would,
// handing it at most the mark beyond what it holds.
func backlogBound(p *Pipe) bool {
	return p.out != nil && p.out.lanes[0].info.Backlog && !p.out.lanes[0].info.LowWater
}

// lowWaterFloor is the floor of a carrier's low-water mark: 32 KiB per
// pipe of a multipath session, 128 KiB on a single pipe.
func (s *Session) lowWaterFloor() uint64 {
	if s.mp != nil {
		return notsentLowat
	}
	return 128 << 10
}

// gateRoom is the room a backlog-bound carrier has: the mark less what it
// holds (its last unsent count plus the write call in progress, which no
// count includes yet, so a stale count never lets it take more). With no
// room the pipe is gated until a re-check, scheduled when about half the
// mark should have drained at R_p (1 to 20 ms): the writer is woken then
// and the driver reads the count again.
func (s *Session) gateRoom(p *Pipe) int64 {
	ps := &p.out.snd
	mark := s.NotsentLowat(p.id, s.lowWaterFloor())
	q := s.queuedOn(p)
	if q < mark {
		if ps.gated {
			ps.gated = false
			s.paceTimers.Cancel(&ps.pace)
		}
		return int64(min(mark-q, 1<<40))
	}
	wait := 20 * Millisecond
	if r := ps.re.value(); r > 0 {
		wait = Duration(float64(q-mark/2) / r * 1e9)
	}
	ps.gated = true
	ps.pace.Value = p
	s.paceTimers.Set(&ps.pace, s.now.Add(min(max(wait, Millisecond), 20*Millisecond)))
	return 0
}

// limInFlight is the bytes in flight as the limiter counts them: the
// ack-eliciting bytes beyond the cumulative point, less the held bytes of
// a pipe with lanes that it leaves out.
func (s *Session) limInFlight(p *Pipe) uint64 {
	ps := &p.out.snd
	raw := ps.elicitEnd - min64(ps.elicitEnd, ps.cum)
	if ps.lim != nil {
		return raw - min64(raw, ps.lim.leftOut(s.heldBytes(p)))
	}
	return raw
}

// heldBytes are the bytes acknowledged on their own lanes beyond the
// cumulative point.
func (s *Session) heldBytes(p *Pipe) uint64 {
	d := p.out
	if len(d.lanes) < 2 {
		return 0
	}
	var unacked uint64
	for _, l := range d.lanes {
		for i := range l.segs.n {
			g := l.segs.at(i)
			unacked += g.end - max64(g.pos, min64(l.acked, g.end))
		}
	}
	beyond := d.snd.so - min64(d.snd.so, d.snd.cum)
	return beyond - min64(beyond, unacked)
}

// limiterOf returns p's limiter, creating it when p is paced.
func (s *Session) limiterOf(p *Pipe) *limiter {
	if !s.paced(p) {
		p.out.snd.lim = nil
		if !p.out.snd.gated {
			// A gated backlog-bound carrier's re-check uses the same
			// deadline (gateRoom): cancelling it would leave the gate shut.
			s.paceTimers.Cancel(&p.out.snd.pace)
		}
		return nil
	}
	ps := &p.out.snd
	if ps.lim == nil {
		ps.lim = newLimiter(s.now)
		// A bootstrap ping can precede the first data. Reuse its timestamp
		// and sample without starting a limiter just for control traffic.
		if p.id == 0 && s.ping.completed != 0 {
			if _, ok := p.srtt(); !ok {
				pp := s.limParams()
				ps.lim.pingSample(s.ping.lastRTTAt, s.ping.lastRTT, &ps.re, s.srttOf(p), &pp)
			}
		}
	}
	return ps.lim
}

// srttOf is the smoothed RTT the limiter uses for p.
func (s *Session) srttOf(p *Pipe) Duration {
	if d, ok := p.srtt(); ok {
		return d
	}
	return 333 * Millisecond
}

// paceRoom is the stream data, reinjection and copies p may take now;
// -1 when p is not paced.
func (s *Session) paceRoom(p *Pipe) int64 {
	l := s.limiterOf(p)
	if l == nil {
		if backlogBound(p) {
			return s.gateRoom(p)
		}
		return -1
	}
	pp := s.limParams()
	in := s.limInFlight(p)
	r := min(l.room(s.now, in, p.out.snd.re.value(), s.srttOf(p), &pp), 1<<40)
	return int64(r)
}

// limHeld reports whether the limiter, or the bound of a backlog-bound
// carrier, holds p back now.
func (s *Session) limHeld(p *Pipe) bool {
	return p.out != nil && (p.out.snd.lim != nil && p.out.snd.lim.held || p.out.snd.gated)
}

// paceAck feeds an acknowledgement that advanced p's cumulative point.
func (s *Session) paceAck(p *Pipe, ev *limAck) {
	if p.out.snd.lim == nil {
		return
	}
	l := s.limiterOf(p)
	if l == nil {
		return
	}
	ps := &p.out.snd
	ev.acked = ps.cum
	ev.sent = max64(ps.elicitEnd, ps.cum)
	held := s.heldBytes(p)
	l.heldMin.update(s.now, float64(held), l.baseOr(s.srttOf(p)))
	ev.held = l.leftOut(held)
	pp := s.limParams()
	wasHeld := l.held
	l.onAck(s.now, ev, &ps.re, s.srttOf(p), &pp)
	s.trackPace(p, l, wasHeld)
}

// paceSent charges one physical write. Only data can borrow future credit.
func (s *Session) paceSent(p *Pipe, b *Batch) {
	l := p.out.snd.lim
	if l == nil {
		return
	}
	pp := s.limParams()
	srtt, rate := s.srttOf(p), p.out.snd.re.value()
	l.settle(s.now, 0, rate, srtt, &pp)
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
	in := s.limInFlight(p)
	wasHeld := l.held
	l.refresh(s.now, in, rate, srtt, &pp)
	s.trackPace(p, l, wasHeld)
}

// pacePing feeds the single pipe's first QX_PING round trip.
func (s *Session) pacePing(rtt Duration) {
	p := s.pipe(0)
	if p == nil || p.out == nil || p.out.snd.lim == nil {
		return
	}
	if _, ok := p.srtt(); ok {
		return
	}
	if l := s.limiterOf(p); l != nil {
		pp := s.limParams()
		wasHeld := l.held
		l.pingSample(s.now, rtt, &p.out.snd.re, s.srttOf(p), &pp)
		s.trackPace(p, l, wasHeld)
	}
}

// A control write can lift the hold before the timer fires. Cancelling
// that timer must still give the waiting data lanes a turn.
func (s *Session) trackPace(p *Pipe, l *limiter, wasHeld bool) {
	d := &p.out.snd.pace
	if l.held && l.release != Never {
		d.Value = p
		s.paceTimers.Set(d, l.release)
	} else {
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
	pp := s.limParams()
	for d := s.paceTimers.PopDue(now); d != nil; d = s.paceTimers.PopDue(now) {
		p := d.Value
		l := p.out.snd.lim
		if l == nil && p.out.snd.gated && !p.out.failed {
			// The re-check of a gated carrier: the woken writer reads its
			// count again, and the next write opportunity recomputes the room.
			p.out.snd.gated = false
			s.paceReleased()
			continue
		}
		if l == nil || p.out.failed {
			continue
		}
		in := s.limInFlight(p)
		wasHeld := l.held
		l.refresh(now, in, p.out.snd.re.value(), s.srttOf(p), &pp)
		s.trackPace(p, l, wasHeld)
	}
}
