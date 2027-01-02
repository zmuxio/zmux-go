package core

// Probation, its history and revalidation.

const (
	probationFloor = Second
	probationProbe = 200 * Millisecond
	probMaxK       = 6
	probRecent     = 10 // bases after a probation within which trouble raises k
)

// probState is the probation of one outbound pipe.
type probState struct {
	start       Time
	k           int
	ping        Time
	streak      int
	streakUntil Time
	uptime      Duration
	capped      bool
	on          bool
	pinged      bool
	upCounted   bool // the current ACTIVE period counts for the uptime cap
}

// history is the probation history of a path: a pipe of fate group 0, or a
// non-zero fate group of a joiner in one direction.
type history struct {
	k                int
	quietUntil       Time
	uptime, previous Duration
	pending          bool // trouble in or soon after a probation: the next one raises k
	trouble          bool // the path has been suspect or failed
	hasUptime        bool
}

type fateKey struct {
	local bool
	group uint64
}

func (h *history) troubleAt(inProb, upCounted bool, upSince, at Time) {
	if !inProb {
		h.decay(at)
	}
	if upCounted && h.trouble {
		// Alternating short and long up periods must both count.
		h.previous, h.uptime = h.uptime, at.Sub(upSince)
		h.hasUptime = true
	}
	h.trouble = true
	if inProb || h.quietUntil != 0 {
		h.pending = true
	}
	h.quietUntil = 0
}

func (h *history) nextK() int {
	if h.pending {
		h.pending = false
		h.k = min(h.k+1, probMaxK)
	}
	return h.k
}

func (h *history) decay(now Time) {
	if !h.pending && h.quietUntil != 0 && now > h.quietUntil {
		*h = history{}
	}
}

// hist returns the probation history of p's path.
func (s *Session) hist(p *Pipe) *history {
	a := p.mp
	if a.fate == 0 {
		return &a.hist
	}
	m := s.mp
	key := fateKey{a.joinerLocal, a.fate}
	h := m.fateHist[key]
	if h == nil {
		if m.fateHist == nil {
			m.fateHist = map[fateKey]*history{}
		}
		h = &history{}
		m.fateHist[key] = h
	}
	return h
}

// probationBase is the base now; <0 when probation is disabled.
func (s *Session) probationBase(p *Pipe) Duration {
	a := p.mp
	opt := a.probOpt
	if opt < 0 {
		opt = s.cfg.Probation
	}
	switch {
	case opt == 0:
		return -1
	case opt > 0:
		return opt
	}
	srtt4 := 4 * a.rtt.smoothed
	h := s.hist(p)
	if !a.prob.on && a.out == OutActive {
		h.decay(s.now)
	}
	if h.trouble {
		return maxD(probationFloor, srtt4)
	}
	return srtt4
}

// backoffBase is the base of the 10 x base windows: always with the floor.
func (s *Session) backoffBase(p *Pipe) Duration {
	a := p.mp
	opt := a.probOpt
	if opt < 0 {
		opt = s.cfg.Probation
	}
	if opt > 0 {
		return opt
	}
	return maxD(probationFloor, 4*a.rtt.smoothed)
}

// The base follows the current RTT. The uptime cap belongs to this return.
func (s *Session) probationEnd(p *Pipe) (Time, bool) {
	a := p.mp
	if !a.prob.on {
		return 0, false
	}
	base := s.probationBase(p)
	if base < 0 {
		return 0, false
	}
	l := MulD(base, 1<<a.prob.k)
	if a.prob.capped {
		l = minD(l, maxD(base, MulD(a.prob.uptime, 2)))
	}
	return a.prob.start.Add(l), true
}

// startProbation: the pipe joined, or returned from SUSPECT to ACTIVE.
func (s *Session) startProbation(p *Pipe) {
	a := p.mp
	if p.out == nil || p.id == 0 && !a.wasSuspect {
		return
	}
	h := s.hist(p)
	if !a.prob.on && a.out != OutSuspect {
		h.decay(s.now)
	}
	h.quietUntil = 0
	a.prob = probState{on: s.probationBase(p) >= 0, start: s.now, k: h.nextK(),
		upCounted: h.trouble, capped: h.hasUptime, uptime: maxD(h.uptime, h.previous),
		streak: a.prob.streak}
	if !a.prob.on {
		s.endProbation(p, s.now)
	}
	s.resetTrialPipe(p)
	if a.prob.on && a.liveOut() {
		// The first probe goes at once.
		a.prob.ping, a.prob.pinged = s.now, true
		if !a.needPing {
			a.needPing = true
			a.pingSince = s.now
			s.armPathDeadline(p, pathProbe)
		}
		s.wakePipe(p)
	}
	s.armPathDeadline(p, pathProbationEnd)
	s.armPathDeadline(p, pathProbationProbe)
	s.capacityChanged()
}

// Count healthy time only after probation, including when it is disabled.
func (s *Session) endProbation(p *Pipe, at Time) {
	until := at.Add(MulD(s.backoffBase(p), probRecent))
	p.mp.prob.on, p.mp.prob.streakUntil = false, until
	s.scheduleJudgment()
	s.hist(p).quietUntil = until
}

// A full backoff window of active service ends a replacement streak.
func (s *Session) replacementStreak(p *Pipe) int {
	b := &p.mp.prob
	if !b.on && s.now > b.streakUntil {
		return 0
	}
	return b.streak
}

// probationSuspect: the pipe became suspect.
func (s *Session) probationSuspect(p *Pipe) {
	a := p.mp
	a.wasSuspect = true
	if !a.draining && !a.resLimited {
		a.prob.streak = min(probMaxK, s.replacementStreak(p)+1)
	}
	inProb := a.prob.on
	a.prob.on = false
	s.syncPipeHealth(p)
	counted, since := a.prob.upCounted, a.prob.start
	a.prob.upCounted = false
	if a.draining || a.resLimited {
		return
	}
	s.hist(p).troubleAt(inProb, counted, since, s.now)
}

// probationFailed: a failure counts like a suspicion in a fate group's
// history, so that a rejoin on the same path starts with the raised backoff.
func (s *Session) probationFailed(p *Pipe) {
	a := p.mp
	if a.fate == 0 || a.draining || a.resLimited {
		return
	}
	inProb := a.prob.on
	counted, since := a.prob.upCounted, a.prob.start
	a.prob.upCounted = false
	s.hist(p).troubleAt(inProb, counted, since, s.now)
}

// ---- revalidation ----

// RevalidatePipe asks for revalidation of one pipe. An outbound direction
// probes with PIPE_PING. A receive-only pipe waits for its next valid record.
func (s *Session) RevalidatePipe(id uint64, now Time) error {
	s.SetNow(now)
	if !s.multipathActive() {
		return ErrNotNegotiated
	}
	p := s.pipe(id)
	if p == nil {
		return ErrInvalid
	}
	if a := p.mp; a != nil && p.out == nil && !a.reval && a.in == InOpen {
		a.reval = true
		s.syncPipeHealth(p)
	}
	s.revalidateOut(p)
	s.revalidationAsked()
	return nil
}

func (s *Session) revalidateOut(p *Pipe) {
	a := p.mp
	if a == nil || p.out == nil || a.reval || a.out != OutActive && a.out != OutJoining {
		return
	}
	s.resetTrialPipe(p)
	a.reval, a.revalPing = true, true
	s.syncPipeHealth(p)
	s.owePing(p)
}

func (s *Session) revalidationAsked() {
	s.capacityChanged()
	s.checkTakeover()
	s.wakeAllWriters()
}

// revalPingWritten records the probe record's end in send order.
func (s *Session) revalPingWritten(p *Pipe, end uint64) {
	a := p.mp
	a.revalPing = false
	a.revalEnd = end
}

// When the next position cannot be funded, wait for the last ping
// of the group. A partial ACK must never count as proof for it.
func (s *Session) recordPing(a *attach, end uint64) {
	for _, d := range []*directionEvidence{&a.health.send, &a.health.receive} {
		if d.running && d.proof == HealthProofNone && d.probeEnd == 0 {
			d.probeEnd = end // PIPE_PING always uses lane zero
		}
	}
	n := len(a.pingEnds)
	if a.combinedPings != 0 || n == cap(a.pingEnds) && !observationRoom(s, &a.pingEnds, max(1, 2*n)) {
		a.combinedPings++
		a.pingThrough = end
		return
	}
	a.pingEnds = append(a.pingEnds, end)
}

// pingsAcked counts the PIPE_PINGs on p that the acknowledged position
// now covers as answered.
func (s *Session) pingsAcked(p *Pipe) {
	a := p.mp
	acked := p.out.lanes[0].acked
	a.ping.acked(s, acked)
	n := 0
	for n < len(a.pingEnds) && a.pingEnds[n] <= acked {
		n++
	}
	var position uint64
	if n > 0 {
		a.pingsAnswered += uint64(n)
		position = a.pingEnds[n-1]
		a.pingEnds = append(a.pingEnds[:0], a.pingEnds[n:]...)
		if len(a.pingEnds) == 0 {
			releaseObservations(s, &a.pingEnds)
		}
	}
	if a.combinedPings != 0 && a.pingThrough <= acked {
		position = a.pingThrough
		a.pingsAnswered += a.combinedPings
		a.pingThrough, a.combinedPings = 0, 0
	}
	if position != 0 {
		if d := &a.health.send; d.running && d.probeEnd != 0 && position >= d.probeEnd {
			s.healthProof(p, DirOut)
		}
		a.health.proofAsked = false
	}
}

// revalAcked ends a revalidation whose PIPE_PING is acknowledged.
func (s *Session) revalAcked(p *Pipe) {
	a := p.mp
	if a.reval && !a.revalPing && p.out.snd.cum >= a.revalEnd {
		s.endRevalidation(p)
		// The ACK covers the probe that ended revalidation. The new
		// evidence generation starts at the current sender position.
		s.healthProof(p, DirOut)
	}
}

func (s *Session) endRevalidation(p *Pipe) {
	a := p.mp
	if a == nil || !a.reval {
		return
	}
	a.reval, a.revalPing = false, false
	s.syncPipeHealth(p)
	s.capacityChanged()
	s.checkTakeover()
	s.wakeAllWriters()
}

// ---- backup probes ----

// backup reports a pipe probed every standby_probe while the session is
// busy: standby, or of a less-preferred tier than the most-preferred usable.
func (s *Session) backup(p *Pipe) bool {
	pr, sb := p.mp.effPrio()
	if sb {
		return true
	}
	best, ok := ^uint64(0), false
	for _, q := range s.pipes {
		if q.mp == nil || q.out == nil || !s.pipeUsable(q, true) {
			continue
		}
		if qp, qs := q.mp.effPrio(); !qs && qp < best {
			best, ok = qp, true
		}
	}
	return ok && pr > best
}

// markBusy notes a traffic frame; when the session was quiet, backup pipes
// unprobed for longer than standby_probe get a PIPE_PING at once.
func (s *Session) markBusy() {
	m := s.mp
	quiet := s.now >= m.busyUntil
	m.busyUntil = s.now.Add(15 * Second)
	if !quiet || s.cfg.StandbyProbe <= 0 {
		return
	}
	s.refreshProbeDeadlines()
	for _, p := range s.pipes {
		a := p.mp
		if a == nil || p.out == nil || a.needPing || a.unacked || (a.out != OutActive && a.out != OutSuspect) || !s.backup(p) {
			continue
		}
		ref := maxT(a.lastElicit, a.liveAt)
		if s.now >= ref.Add(s.cfg.StandbyProbe) {
			a.needPing = true
			a.pingSince = s.now
			s.armPathDeadline(p, pathProbe)
			s.wakeAllWriters()
		}
	}
}
