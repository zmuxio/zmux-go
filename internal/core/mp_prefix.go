package core

import (
	"math"
	"slices"
)

// prefixScheduler is allocated on the first tracked STREAM handoff.
type prefixScheduler struct {
	prefixFirst, prefixLast           *Stream
	prefixGate                        gate
	prefixAt                          Time // the earliest later check
	prefixDue                         Time // since when a check is due, 0 for none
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
func (s *Session) commitPrefixRepair(st *Stream, off, n uint64) {
	m := st.snd.mps
	r := &m.repair
	if r.source != nil {
		s.replicaBytes(streamApplicationBytes(st, off, n), true)
	}
	end := off + n
	s.mp.prefixPending -= n
	r.sent = end
	m.prefixCopies.add(off, end)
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
// A check due at once leaves the later one in place.
func (s *Session) checkPrefixAt(at Time) {
	m := s.mp.prefixScheduler
	switch {
	case at == Never:
	case at <= max(1, s.now):
		if m.prefixDue == 0 || at < m.prefixDue {
			m.prefixDue = at
		}
	case m.prefixAt == 0 || at < m.prefixAt:
		m.prefixAt = at
	}
}

// prefixNext is when the next check is due.
func (m *prefixScheduler) prefixNext() Time {
	switch {
	case m == nil:
		return Never
	case m.prefixDue != 0:
		return m.prefixDue
	case m.prefixAt != 0:
		return m.prefixAt
	}
	return Never
}

func (s *Session) prefixDeadline(p *Pipe, base delayBase, ahead, length uint64) Time {
	c := s.routeService(p)
	if c.low <= 0 {
		return Never
	}
	e := s.estimate(p, base, float64(ahead))
	// One return flight and bounded variation beyond the data ETA. Keep
	// the handover estimate even if this path slows or later loses ACKs.
	variation := minD(e.deviation, p.mp.rtt.smoothed/2)
	if !c.known {
		variation, _ = s.uncertainty(p)
		e.arrival = e.delay + float64(ahead)/c.low
		e.rate = c.low
	}
	seconds := e.eta(length) + (float64(p.mp.rtt.smoothed/2)+float64(variation)+float64(s.ack.peerDelay))/1e9
	if seconds >= float64(Never)/1e9 {
		return Never
	}
	return s.now.Add(Duration(math.Round(seconds * 1e9)))
}

// A recovery byte displaces at least one byte of service on the target.
// The original must also lose the race against the target's existing work.
func copyWins(sourceTime, targetTime, bytes, arrival float64) bool {
	return sourceTime-targetTime > targetTime && bytes*sourceTime > arrival
}

func (s *Session) copyArrival(q *Pipe, base delayBase, rate float64) float64 {
	return max(s.queued(q)/rate, float64(s.placementFlight(q))/rate-float64(q.mp.rtt.min)/1e9) + float64(owdFrom(q.mp, base))/1e9
}

// prefixTarget compares ready destinations using their confirmed service.
// They proved it since sent, when the missing range went out. A prefix that
// still grows is not overdue: the wait counts from its last growth.
func (s *Session) prefixTarget(g *gate, st *Stream, source *Pipe, sent Time, n uint64) (*Pipe, Time, bool) {
	if source.mp.out != OutActive || !source.mp.peerAttached(source.id) || !maySend(source, false) {
		return nil, Never, false
	}
	var best *Pipe
	var bestETA float64
	repairAt := Never
	eligible := false
	if g != nil {
		sourceDelay := float64(owdFrom(source.mp, g.base)+max(0, source.mp.rtt.smoothed-source.mp.rtt.min)) / 1e9
		for ti := 0; ti <= g.last; ti++ {
			// Only a ready repair destination can block age overflow.
			if ti > g.fed && best != nil {
				break
			}
			t := g.tiers[ti]
			for i := t.lo; i < t.hi; i++ {
				p := g.pipes[i]
				if p == source {
					continue
				}
				if !s.hasDelivery(p, sent) {
					continue
				}
				speed := s.routeService(p).low
				if speed <= 0 || !p.mp.rtt.has || !source.mp.rtt.has {
					continue
				}
				eta := s.copyArrival(p, g.base, speed) + float64(n)/speed + float64(max(0, p.mp.rtt.smoothed-p.mp.rtt.min))/1e9
				// Both the original and the copy can incur ACK batching.
				u, _ := s.uncertainty(p)
				v, _ := s.uncertainty(source)
				margin := max(u+v, s.ack.peerDelay+max(s.ack.peerDelay, p.mp.rtt.smoothed/2))
				delay := eta + float64(margin)/1e9
				if delay+float64(n)/speed >= sourceDelay || delay >= float64(Never)/1e9 {
					continue
				}
				due := max(sent, st.snd.mps.advanced).Add(Duration(math.Round(delay * 1e9)))
				eligible = true
				if s.resendRoom(p, st) < n {
					continue
				}
				if best == nil || eta < bestETA || eta == bestETA && p.id < best.id {
					best, bestETA, repairAt = p, eta, due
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
	if s.policyOf(st) != PolicyAffinity || s.expectedBytes(st) == 0 {
		var best *Pipe
		var fast float64
		for _, q := range g.pipes {
			if g.tierOf(q) > g.last {
				continue
			}
			if v := s.lastLow(q); best == nil || v > fast || v == fast && q.id < best.id {
				best, fast = q, v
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
			if q != d.p && (s.ackStalled(q, st) || s.laneBlockedFor(q, st)) {
				return nil, true
			}
			return q, true
		}
		return nil, false
	}
	p, _, eligible := s.prefixTarget(d.g, st, r.source, r.anchor, n)
	return p, eligible
}

// sentCopies are the copies of a direction one pipe carries.
type sentCopies struct {
	pipe uint64
	sent rangeSet
}

func (m *mpSend) noteCopy(p *Pipe, off, n uint64) {
	m.oppSent.add(off, off+n)
	i := slices.IndexFunc(m.copies, func(c sentCopies) bool { return c.pipe == p.id })
	if i < 0 {
		i = len(m.copies)
		m.copies = append(m.copies, sentCopies{pipe: p.id})
	}
	m.copies[i].sent.add(off, off+n)
}

func (m *mpSend) copiedOn(p *Pipe) bool {
	return slices.ContainsFunc(m.copies, func(c sentCopies) bool { return c.pipe == p.id })
}

// forgetCopies stops counting the copies a pipe took with it when it ended.
// On a pipe that only got slow they count until the peer has the bytes.
func (s *Session) forgetCopies(p *Pipe) {
	if p.out == nil {
		return
	}
	for _, l := range p.out.lanes {
		for i := range l.log.n {
			d := &l.log.at(i).d
			if d.kind != dStream {
				continue
			}
			if st := s.sendOf(d); st != nil && st.snd.mps != nil {
				st.snd.mps.forgetCopies(p)
			}
		}
	}
}

func (m *mpSend) forgetCopies(p *Pipe) {
	i := slices.IndexFunc(m.copies, func(c sentCopies) bool { return c.pipe == p.id })
	if i < 0 {
		return
	}
	m.copies = slices.Delete(m.copies, i, i+1)
	m.oppSent = rangeSet{}
	for i := range m.copies {
		q := &m.copies[i].sent.q
		for k := q.begin(); q.valid(k); k = q.next(k) {
			m.oppSent.add(q.at(k).lo, q.at(k).hi)
		}
	}
}

// leaves reports whether p, serving no more than slow, delivers the bytes
// up to order so much later than a copy arriving first that sending them
// again at fast pays. When it does not yet, the silence of p can prove
// it, at a time checked then.
func (s *Session) leaves(p *Pipe, order uint64, slow, fast, first float64, base delayBase) bool {
	ahead := float64(order - min(order, p.out.snd.cum))
	// Discount the ACK return flight from the source's
	// unacknowledged position.
	first += float64(p.mp.rtt.min-owdFrom(p.mp, base)) / 1e9
	// Per byte, the saving must exceed the service displaced by the copy,
	// even on an idle target.
	if copyWins(1/slow, 1/fast, ahead, first) {
		return true
	}
	if at := s.overdueAt(p, min(fast/2, ahead/first)); at > s.now {
		s.checkPrefixAt(at)
	}
	return false
}

// sendsNew reports whether the credit of a direction lets it send a whole chunk
// of new data, or all it has.
func (s *Session) sendsNew(st *Stream) bool {
	credit := min(st.snd.maxData-min(st.snd.sent, st.snd.maxData), s.conn.sendMax-min(s.conn.sent, s.conn.sendMax))
	n := min(st.unsent(), uint64(s.cfg.SpreadChunk))
	return n != 0 && credit >= n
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
	if s.policyOf(st) != PolicyAffinity && s.sendsNew(st) {
		return
	}
	// A copy risks no data, and its ACK renews the reading.
	fast := s.lastLow(q)
	if fast <= 0 {
		return
	}
	first := s.copyArrival(q, g.base, fast)
	var run rng // one run at a time of what was not sent twice yet
	var slow float64
	var last *Pipe
	for r := m.prefix.first; r != nil; r = r.next {
		p := r.source
		if p == q || p.mp.out != OutActive && p.mp.out != OutDraining || m.copyQueued(q, r.d.off, r.d.off+r.d.n) {
			continue
		}
		if p != last {
			last, slow = p, s.routeService(p).high
		}
		if !s.leaves(p, r.order, slow, fast, first, g.base) {
			if run.hi != 0 {
				break
			}
			continue
		}
		if run.hi != 0 && run.hi != r.d.off {
			break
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
		s.mp.prefixWaiting = true // for the next run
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
	if s.state >= StateClosing {
		return Never
	}
	if at := m.prefixNext(); !apply || now < at {
		return at
	}
	m.prefixDue = 0
	if m.prefixAt <= now {
		m.prefixAt = 0
	}
	m.prefixWaiting = false
	m.prefixStateWaiting = false
	if s.state == StateSuspended {
		return Never
	}
	g := s.buildGate(&m.prefixGate)
	s.refreshBindings(g)
	m.prefixDue = 0 // the loop below is that check
	limit := s.copyBound()
	allowance := s.replicaRoom()
	room := min(limit-min(limit, s.copiesOutstanding()), allowance-min(allowance, m.prefixPending))
	var next *Stream
	for st := m.prefixFirst; st != nil; st = next {
		next = st.snd.mps.prefix.next
		ms := st.snd.mps
		lo := ms.acked.prefix()
		p, r := s.prefixHead(st, lo, examined)
		if r == nil {
			continue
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
		target, repairAt, _ := s.prefixTarget(g, st, p, r.sent, n)
		r.confirm = minT(r.confirm, repairAt)
		if repairAt > now {
			if r.confirm > now {
				s.checkPrefixAt(r.confirm)
			} else {
				s.checkPrefixAt(repairAt)
			}
		} else if target != nil && n <= room && s.queuePrefixRepair(p, r.sent, st, lo, n) {
			room -= n
			continue
		}
		m.prefixWaiting = true
	}
	return m.prefixNext()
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
