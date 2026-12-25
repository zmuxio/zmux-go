package core

import "math"

// prefixScheduler is allocated on the first tracked STREAM handoff.
type prefixScheduler struct {
	prefixFirst, prefixLast           *Stream
	prefixGate                        gate
	prefixAt                          Time
	prefixBytes, prefixPending        uint64
	prefixWaiting, prefixStateWaiting bool
}

// prefixRepair accounts for one stream's anticipatory copy. Pending bytes
// are in resend and sent bytes are in the ordinary carrier retention log.
type prefixRepair struct {
	source *Pipe // nil: a direction leaves slow pipes (leaveSlow)
	target *Pipe // of a direction that leaves slow pipes
	anchor Time
	lo, hi uint64
	sent   uint64 // end of the portion already passed to a carrier
}

// Each original has a stable address until its ACK, failure or lane
// release. Link the prepaid log entries in stream order rather than
// allocating a second FIFO whose growth could fail after dispatch.
type prefixTrack struct {
	first, last *retained
	prev, next  *Stream
}

func (s *Session) trackPrefix(st *Stream, source *Pipe, r *retained) {
	m := st.snd.mps
	t := &m.prefix
	r.source, r.stream, r.prev = source, st, t.last
	if t.last != nil {
		t.last.next = r
	} else {
		t.first = r
		t.prev = s.mp.prefixLast
		if t.prev != nil {
			t.prev.snd.mps.prefix.next = st
		} else {
			s.mp.prefixFirst = st
		}
		s.mp.prefixLast = st
		if r.d.off <= m.acked.prefix() {
			s.checkPrefixAt(r.confirm)
			s.mp.prefixWaiting = true
		}
	}
	t.last = r
}

// A later lane may ACK before the head. Unlink it before the page is
// reused, even when no contiguous stream prefix advances.
func (s *Session) unlinkOriginal(r *retained) {
	if r.stream == nil {
		return
	}
	t := &r.stream.snd.mps.prefix
	if r.prev != nil {
		r.prev.next = r.next
	} else {
		t.first = r.next
	}
	if r.next != nil {
		r.next.prev = r.prev
	} else {
		t.last = r.prev
	}
	r.stream, r.source, r.prev, r.next = nil, nil, nil, nil
	if t.first != nil {
		return
	}
	if t.prev != nil {
		t.prev.snd.mps.prefix.next = t.next
	} else {
		s.mp.prefixFirst = t.next
	}
	if t.next != nil {
		t.next.snd.mps.prefix.prev = t.prev
	} else {
		s.mp.prefixLast = t.prev
	}
	*t = prefixTrack{}
}

func (s *Session) untrackPrefix(st *Stream) {
	t := &st.snd.mps.prefix
	for t.first != nil {
		s.unlinkOriginal(t.first)
	}
}

func (s *Session) prefixHead(st *Stream, pre uint64, examined *int) (*Pipe, *retained) {
	t := &st.snd.mps.prefix
	for t.first != nil {
		r := t.first
		if examined != nil {
			*examined++
		}
		if r.confirm != 0 && pre < r.d.off+r.d.n {
			return r.source, r
		}
		s.unlinkOriginal(r)
	}
	return nil, nil
}

func (s *Session) schedulePrefix(st *Stream, pre uint64) {
	_, r := s.prefixHead(st, pre, nil)
	if r != nil && r.d.off <= pre {
		s.checkPrefixAt(maxT(1, s.now))
	}
}

func (r prefixRepair) covers(off uint64) bool { return r.sent <= off && off < r.hi }

func (r prefixRepair) pending(acked *rangeSet) uint64 {
	return r.hi - r.sent - acked.covered(r.sent, r.hi)
}

func (s *Session) clearPrefixRepair(m *mpSend) {
	if m.repair.hi == 0 {
		return
	}
	pending := m.repair.pending(&m.acked)
	s.mp.prefixBytes -= pending + m.prefixCopies.covered(m.repair.lo, m.repair.hi)
	s.mp.prefixPending -= pending
	m.prefixCopies = rangeSet{}
	m.repair = prefixRepair{}
	s.wakePrefix()
}

func (s *Session) cancelPrefixTail(m *mpSend) {
	r := m.repair
	m.resend.remove(r.sent, r.hi)
	s.releasePrefixTail(m)
}

// releasePrefixTail releases only the reservation. Native loss keeps
// those bytes in the ordinary reinjection queue.
func (s *Session) releasePrefixTail(m *mpSend) {
	r := &m.repair
	if r.sent == r.hi {
		return
	}
	pending := r.pending(&m.acked)
	s.mp.prefixPending -= pending
	s.mp.prefixBytes -= pending
	r.hi = r.sent
	s.finishPrefixRepair(m)
	s.wakePrefix()
}

// retryPrefixTail releases a reservation whose alternatives lost eligibility.
// The original keeps its earliest deadline and wakes on new evidence.
func (s *Session) retryPrefixTail(st *Stream) {
	s.cancelPrefixTail(st.snd.mps)
	s.mp.prefixWaiting = true
}

func (s *Session) finishPrefixRepair(m *mpSend) {
	if m.repair != (prefixRepair{}) && m.prefixCopies.len() == 0 && m.repair.pending(&m.acked) == 0 {
		m.repair = prefixRepair{}
		s.wakePrefix()
	}
}

// ackPrefixRepair runs before the ACK range is inserted in m.acked.
func (s *Session) ackPrefixRepair(m *mpSend, lo, hi uint64) {
	r := &m.repair
	if r.hi == 0 {
		return
	}
	lo, hi = max64(lo, r.sent), min64(hi, r.hi)
	if lo < hi {
		newly := hi - lo - m.acked.covered(lo, hi)
		s.mp.prefixPending -= newly
		s.mp.prefixBytes -= newly
		if newly != 0 {
			s.wakePrefix()
		}
	}
}

func (s *Session) releasePrefixCopy(m *mpSend, lo, hi uint64) {
	if n := m.prefixCopies.covered(lo, hi); n != 0 {
		s.mp.prefixBytes -= n
		m.prefixCopies.remove(lo, hi)
		s.wakePrefix()
	}
}

// commitPrefixRepair charges actual encoded STREAM payload. ACKed holes
// between this fragment and the handoff cursor have already freed credit.
func (s *Session) commitPrefixRepair(m *mpSend, off, n uint64) {
	r := &m.repair
	end := off + n
	s.mp.prefixPending -= n
	r.sent = end
	m.prefixCopies.add(off, end)
	m.oppSent.add(off, end)
	s.wakePrefix()
}

// reservePrefixCredit admits an opportunistic copy of n bytes against the
// one copy budget of the session: the copies still owed and unacknowledged,
// proactive and opportunistic, stay within copyBound (max(spread_chunk,
// retransmit budget / 64)). A copy that does not fit waits for the next
// event that can change it (an acknowledgement, a pipe state, credit).
func (s *Session) reservePrefixCredit(n uint64) bool {
	if s.copiesOutstanding()+n > s.copyBound() {
		return false
	}
	s.mp.prefixPending += n
	return true
}

func (s *Session) wakePrefix() {
	if s.mp != nil && len(s.pipes) > 1 && s.mp.prefixScheduler != nil && s.mp.prefixWaiting && s.state < StateClosing {
		s.checkPrefixAt(maxT(1, s.now))
		s.mp.prefixWaiting = false
	}
}

func (s *Session) wakePrefixOnPipeState() {
	if s.mp != nil && s.mp.prefixScheduler != nil && s.mp.prefixStateWaiting && s.state < StateClosing {
		s.checkPrefixAt(maxT(1, s.now))
		s.mp.prefixStateWaiting = false
	}
}

// checkLeaving has the directions looked at that leave a pipe (leaveSlow).
func (s *Session) checkLeaving() {
	if s.mp.prefixScheduler != nil {
		s.checkPrefixAt(maxT(1, s.now))
	}
}

// checkPrefixAt keeps one timer for the earliest outstanding check. ACKs
// remove their retained entries; a stale timer therefore does no repair.
func (s *Session) checkPrefixAt(at Time) {
	if at != Never && (s.mp.prefixAt == 0 || at < s.mp.prefixAt) {
		s.mp.prefixAt = at
	}
}

func (s *Session) prefixDeadline(p *Pipe, ahead, length uint64) Time {
	pr, _ := p.mp.effPrio()
	tops := s.fastestOf(pr)
	e := s.estimate(p, &tops, float64(ahead))
	// One return flight and bounded variation beyond the data ETA. Keep
	// the handover estimate even if this path slows or later loses ACKs.
	seconds := e.eta(length) + float64(p.mp.rtt.smoothed/2+minD(e.deviation, p.mp.rtt.smoothed/2)+s.ack.peerDelay)/1e9
	if seconds >= float64(Never)/1e9 {
		return Never
	}
	return s.now.Add(Duration(math.Round(seconds * 1e9)))
}

// prefixTarget selects a ready destination for precisely n bytes, using the
// scheduler's queue forecasts and the alternative's return-flight margin.
// Evidence can survive a temporary writer or admission gate.
func (s *Session) prefixTarget(g *gate, source *Pipe, anchor Time, n uint64) (*Pipe, Time, bool) {
	if source.mp.out != OutActive || !source.mp.peerAttached(source.id) || !maySend(source, false) {
		return nil, Never, false
	}
	var best *Pipe
	var bestETA float64
	repairAt := Never
	eligible := false
	if g != nil {
		s.gateQuality(g)
		var sourceETA float64
		if g.usable(s, source) {
			sourceETA = g.pipeQuality(source, g.tierOf(source)).eta(n)
		} else {
			pr, _ := source.mp.effPrio()
			tops := s.fastestOf(pr)
			sourceETA = s.estimate(source, &tops, s.queued(source)).eta(n)
		}
		original := sourceETA + float64(source.mp.rtt.smoothed/2)/1e9
		for ti := 0; ti <= g.last; ti++ {
			t := g.tiers[ti]
			for i := t.lo; i < t.hi; i++ {
				p := g.pipes[i]
				if p == source || !s.hasDelivery(p, anchor) {
					continue
				}
				eta := g.quality[i].eta(n)
				margin := maxD(50*Millisecond, p.mp.rtt.smoothed/2+s.ack.peerDelay)
				delay := eta + float64(margin)/1e9
				if delay >= original || delay >= float64(Never)/1e9 {
					continue
				}
				eligible = true
				a := p.mp
				if !s.open(p) || !s.takes(g, p) || s.shp != nil && s.shapeHeld(p) ||
					!s.reinjectRoom(p) || a.held1 && n > uint64(s.cfg.SpreadChunk)-a.holdSent {
					continue
				}
				if best == nil || eta < bestETA || eta == bestETA && p.id < best.id {
					best, bestETA, repairAt = p, eta, anchor.Add(Duration(math.Round(delay*1e9)))
				}
			}
		}
	}
	return best, repairAt, eligible
}

// copyTarget is the pipe that takes the copies of a direction which leaves
// slow pipes: the one it is bound for, the fastest under a policy that
// spreads, nil while there is none usable.
func (s *Session) copyTarget(g *gate, st *Stream) *Pipe {
	if g == nil {
		return nil
	}
	if s.policyOf(st) != PolicyAffinity {
		var best *Pipe
		for _, q := range g.pipes {
			if g.tierOf(q) > g.last {
				continue
			}
			if best == nil || s.bindingRate(q) > s.bindingRate(best) ||
				s.bindingRate(q) == s.bindingRate(best) && q.id < best.id {
				best = q
			}
		}
		return best
	}
	if q := s.boundPipe(st); q != nil && g.usable(s, q) {
		return q
	}
	return nil
}

// repairTarget is where the next n bytes of a direction's repair go. Copies
// made to leave slow pipes keep the pipe they were chosen for: another one
// may carry the originals.
func (s *Session) repairTarget(d *decision, st *Stream, n uint64) (*Pipe, bool) {
	r := &st.snd.mps.repair
	if r.source == nil {
		if q := r.target; q != nil && d.g != nil && d.g.usable(s, q) {
			return q, true
		}
		return nil, false
	}
	p, _, eligible := s.prefixTarget(d.g, r.source, r.anchor, n)
	return p, eligible
}

// leaveSlow lets a direction bound for q leave the pipes that q is much
// faster than at once: what they still hold of it and q would deliver
// earlier goes out once more, on q, and its new data follows. Nothing leaves
// q itself, which is no faster than it is. A policy that spreads uses slow
// pipes on purpose: a direction leaves them only while its credit lets it
// send no whole chunk, nor all the new data it has.
func (s *Session) leaveSlow(g *gate, st *Stream) {
	m := st.snd.mps
	q := s.copyTarget(g, st)
	if q == nil || m.resend.len() != 0 {
		return
	}
	if s.policyOf(st) != PolicyAffinity {
		credit := min(st.snd.maxData-min(st.snd.sent, st.snd.maxData), s.conn.sendMax-min(s.conn.sent, s.conn.sendMax))
		if n := min(st.unsent(), uint64(s.cfg.SpreadChunk)); n != 0 && credit >= n {
			return
		}
	}
	fast := s.bindingRate(q)
	first := s.backlog(q)/fast + float64(q.mp.rtt.min)/2e9
	var run rng // one run at a time of what was not sent twice yet
	for r := m.prefix.first; r != nil; r = r.next {
		p := r.source
		if p.mp.out != OutActive && p.mp.out != OutDraining || s.replicated(st, r.d.off, r.d.off+r.d.n) {
			continue
		}
		slow := s.bindingRate(p)
		if fast <= 2*slow || float64(r.order-min(r.order, p.out.snd.cum))/slow <= first+float64(p.mp.rtt.min)/2e9 {
			continue
		}
		m.acked.gaps(r.d.off, r.d.off+r.d.n, func(lo, hi uint64) {
			m.oppSent.gaps(lo, hi, func(lo, hi uint64) {
				switch run.hi {
				case 0:
					run = rng{lo, hi}
				case lo:
					run.hi = hi
				}
			})
		})
	}
	if run.hi != 0 {
		if m.repair.hi == 0 {
			m.repair.lo = run.lo
		}
		m.repair.source, m.repair.target, m.repair.sent, m.repair.hi = nil, q, run.lo, run.hi
		n := m.resend.add(run.lo, run.hi)
		s.mp.prefixPending += n
		s.mp.prefixBytes += n
		s.sched.reinstate(st)
		s.wakeAllWriters()
	}
}

// prefixTimers considers only the first outstanding original of each stream.
// ACKs directly advance that stream's index as its contiguous prefix changes.
func (s *Session) prefixTimers(now Time, apply bool) Time {
	return s.prefixTimersExamined(now, apply, nil)
}

func (s *Session) prefixTimersExamined(now Time, apply bool, examined *int) Time {
	m := s.mp
	if m.prefixScheduler == nil || m.prefixAt == 0 || s.state >= StateClosing {
		return Never
	}
	if !apply || now < m.prefixAt {
		return m.prefixAt
	}
	m.prefixAt = 0
	m.prefixWaiting = false
	m.prefixStateWaiting = false
	if s.state == StateSuspended {
		return Never
	}
	var g *gate
	built := false
	var room uint64
	var next *Stream
	for st := m.prefixFirst; st != nil; st = next {
		next = st.snd.mps.prefix.next
		ms := st.snd.mps
		lo := ms.acked.prefix()
		p, r := s.prefixHead(st, lo, examined)
		if r == nil {
			continue
		}
		if !built {
			g, built = s.buildGate(&m.prefixGate), true
			s.refreshBindings(g)
			m.prefixAt, m.prefixWaiting = 0, false
			limit := s.copyBound()
			room = limit - min64(limit, s.copiesOutstanding())
		}
		s.leaveSlow(g, st)
		if p.mp.out != OutActive || !p.mp.peerAttached(p.id) {
			m.prefixStateWaiting = true
			m.prefixWaiting = m.prefixWaiting || p.mp.out == OutDraining // leaveSlow may have more
			continue
		}
		if lo < r.d.off || ms.oppSent.covered(lo, lo+1) != 0 {
			// Only ACK progress can expose a new prefix.
			m.prefixWaiting = m.prefixWaiting || ms.repair.hi != 0
			continue
		}
		if ms.repair.hi != 0 || ms.resend.len() != 0 {
			m.prefixWaiting = true
			continue
		}
		capEnd := lo + uint64(s.cfg.SpreadChunk)
		hi := r.d.off + r.d.n
		// Stop the repair at the next already-confirmed range.
		k := ms.acked.from(lo + 1)
		if ms.acked.q.valid(k) {
			hi = min64(hi, ms.acked.q.at(k).lo)
		}
		// Budget can restrict the range sent on this cut. Observe the cap
		// even when reservations currently leave no room.
		n := min64(hi, capEnd) - lo
		if n == 0 {
			continue
		}
		if room != 0 {
			n = min64(n, room)
		}
		target, repairAt, _ := s.prefixTarget(g, p, r.sent, n)
		r.confirm = minT(r.confirm, repairAt)
		if r.confirm > now {
			s.checkPrefixAt(r.confirm)
		} else if target != nil && n <= room && s.queuePrefixRepair(p, r.sent, st, lo, n) {
			room -= n
			continue
		}
		m.prefixWaiting = true
	}
	if m.prefixAt == 0 {
		return Never
	}
	return m.prefixAt
}

func (s *Session) queuePrefixRepair(source *Pipe, anchor Time, st *Stream, lo, n uint64) bool {
	sp := &st.snd
	ms := sp.mps
	if n == 0 || lo == 0 && n < sp.preLen {
		return false
	}
	if s.replicated(st, lo, lo+n) || !s.reservePrefixCredit(n) {
		return false
	}
	ms.repair = prefixRepair{source: source, anchor: anchor, lo: lo, hi: lo + n, sent: lo}
	s.mp.prefixBytes += n
	ms.resend.add(lo, lo+n)
	s.sched.reinstate(st)
	s.wakeAllWriters()
	return true
}
