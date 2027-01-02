package core

// PathQualityReason is evidence for an advisory on an outbound direction.
// The advisory is independent of the wire protocol and does not own pipe state.
type PathQualityReason uint8

const (
	PathQualityUnknown PathQualityReason = iota + 1
	PathQualityHealthySibling
	PathQualityLocalStall
	PathQualityShared
	PathQualityRestored
)

const pathQualityInterval = Second

func (s *Session) qualityRTT(p *Pipe) (rtt, reference Duration, fresh, hasReference bool) {
	q := p.mp.quality
	if q != nil {
		reference, hasReference = q.floor(s.now)
		rtt, fresh = q.path.latest(s.now)
	}
	return rtt, reference, fresh, hasReference
}

// ownQueue is the time the bytes of this end ahead of the latest sample
// could have taken on p, and whether p has shown it.
func (s *Session) ownQueue(p *Pipe) (Duration, bool) {
	x := p.path()
	if p.mp.quality.own <= packetBytes {
		return 0, true
	}
	low := x.service(s.now).low
	if low <= 0 {
		return 0, false
	}
	return timeAt(p.mp.quality.own, low), true
}

// qualityElevated reports a round trip that neither the base nor the bytes
// of this end explain.
func (s *Session) qualityElevated(p *Pipe) bool {
	rtt, ref, fresh, hasReference := s.qualityRTT(p)
	if !fresh || !hasReference {
		return false
	}
	own, known := s.ownQueue(p)
	x := p.path()
	return known && rtt > ref+own+x.reportDelay()+x.jitter+x.u
}

// qualityRestored reports a round trip that the base and the bytes of this
// end explain.
func (s *Session) qualityRestored(p *Pipe) bool {
	rtt, ref, fresh, hasReference := s.qualityRTT(p)
	own, _ := s.ownQueue(p)
	return fresh && (!hasReference || rtt <= ref+own+p.path().u)
}

func (s *Session) qualityLocalStall(p *Pipe) bool {
	if _, _, stalled := s.writeStall(p); stalled && s.now >= s.writeStallDeadline(p) {
		return true
	}
	// Bytes the carrier keeps are a queue of this end while they leave.
	n, known := s.carrierUnsent(p)
	if !known || n == 0 {
		return false
	}
	x := p.path()
	wait, _ := x.confirmation(s.now, 0)
	wait += x.u
	// A stall outlasts the reading of the service, which nothing renews.
	return s.now.Sub(p.mp.lastAdvance) > wait && x.re.measured && timeAt(n, x.re.value()) > wait
}

func (s *Session) qualityBad(p *Pipe) bool {
	a := p.mp
	if s.qualityElevated(p) || s.qualityLocalStall(p) {
		return true
	}
	return a.unacked && s.hasLiveInbound() && s.now >= a.tref().Add(s.tSuspect(p))
}

func qualityPeer(p *Pipe) bool {
	return p.mp != nil && !p.mp.retired && p.mp.peerAttached(p.id) && p.out != nil && !p.out.failed && (p.mp.out == OutActive || p.mp.out == OutSuspect)
}

// qualityReason compares the directions in the existing FateGroup namespace.
// A stale peer is not evidence that its path is healthy.
func (s *Session) qualityReason(p *Pipe) PathQualityReason {
	a := p.mp
	siblings, bad := 0, 0
	healthy := false
	for _, q := range s.pipes {
		if p == q || !qualityPeer(q) || a.fate == 0 ||
			q.mp.fate != a.fate || q.mp.joinerLocal != a.joinerLocal {
			continue
		}
		siblings++
		if s.qualityBad(q) {
			bad++
		} else if q.mp.quality != nil && q.mp.quality.freshRTT(s.now) && q.mp.quality.rttAt >= a.quality.since && q.effectiveOut() {
			healthy = true
		}
	}
	switch {
	case healthy:
		return PathQualityHealthySibling
	case siblings > 0 && siblings == bad:
		return PathQualityShared
	// The last round trip is as old as the stall.
	case siblings == 0 && a.rtt.has && !s.qualityElevated(p) && s.qualityLocalStall(p):
		for _, q := range s.pipes {
			if p != q && qualityPeer(q) && s.qualityElevated(q) {
				return PathQualityUnknown
			}
		}
		return PathQualityLocalStall
	default:
		return PathQualityUnknown
	}
}

func (s *Session) qualityHasDemand(p *Pipe) bool {
	return unackedStream(p) || s.qualityLocalStall(p)
}

// ReplacementAdvice revalidates a previously observed connection episode.
// The episode timestamp prevents delayed events authorizing a later episode.
func (s *Session) ReplacementAdvice(id uint64) (Time, Duration, bool) {
	p := s.pipe(id)
	if p == nil || !qualityPeer(p) || p.mp.quality == nil || !s.cfg.PathAdvice || s.state != StateActive {
		return 0, 0, false
	}
	q := p.mp.quality
	reason := q.advice
	if (reason != PathQualityHealthySibling && reason != PathQualityLocalStall) ||
		q.recoverAt != 0 || !s.qualityHasDemand(p) || !s.qualityBad(p) {
		return 0, 0, false
	}
	return q.since, s.qualityBackoff(p), true
}

// ReplacementEpisode reports whether an already authorized replacement
// still belongs to the old direction's active degradation episode. Joining
// a replacement itself can change the set of siblings and their load.
func (s *Session) ReplacementEpisode(id uint64, episode Time) bool {
	p := s.pipe(id)
	if p == nil || !qualityPeer(p) || p.mp.quality == nil || !s.cfg.PathAdvice || s.state != StateActive {
		return false
	}
	return episode != 0 && p.mp.quality.since == episode
}

func (s *Session) qualityBackoff(p *Pipe) Duration {
	k := p.mp.prob.streak
	if p.mp.out == OutActive {
		k = s.replacementStreak(p)
	}
	return minD(60*Second, MulD(maxD(Second, s.backoffBase(p)), 1<<k))
}

func (s *Session) reportPathQuality(p *Pipe, reason PathQualityReason) {
	q := p.mp.quality
	if reason == q.advice {
		return
	}
	q.advice = reason
	q.generation++
	s.NotifyCapacity()
	var retry Duration
	if reason == PathQualityHealthySibling || reason == PathQualityLocalStall {
		retry = s.qualityBackoff(p)
	}
	unsent, _ := s.carrierUnsent(p)
	s.emit(Event{Kind: EvPipePathQuality, Pipe: p.id, Code: p.mp.fate, Count: unsent,
		RTT: p.mp.currentRTT(s.now), Rate: s.serviceOf(p, s.now).rate, Wait: retry, PathQuality: reason})
}

// observePathQuality confirms a new classification in two timer
// observations a round trip apart. Once published, that reason is
// authoritative until another classification is confirmed.
func (s *Session) observePathQuality(p *Pipe, reason PathQualityReason) {
	q := p.mp.quality
	switch reason {
	case q.advice:
		q.pending = 0
	case q.pending:
		if s.now >= q.pendingAt.Add(s.qualityHold(p)) {
			q.pending = 0
			s.reportPathQuality(p, reason)
		}
	default:
		q.pending, q.pendingAt = reason, s.now
	}
}

// qualityHold is the time between two observations of p that can differ.
func (s *Session) qualityHold(p *Pipe) Duration {
	x := p.path()
	c, _ := x.confirmation(s.now, 0)
	return max(pathQualityInterval, c+x.u)
}

// pathQualityTimers observes changes even when there are no placement calls.
// ACKs and carrier telemetry fill the existing measurements; PIPE_PING keeps
// idle observations fresh under the existing probe limiter.
func (s *Session) pathQualityTimers(now Time, apply bool) Time {
	if !s.feat.Multipath || s.state != StateActive && s.state != StateDraining {
		return Never
	}
	var refreshAt *Time
	switch {
	case len(s.pipes) > 1 && s.mp.additionalPipes != nil:
		refreshAt = &s.mp.qualityAt
	case s.cfg.PathAdvice && len(s.pipes) > 0 && s.pipes[0].mp.quality != nil:
		refreshAt = &s.pipes[0].mp.quality.refreshAt
	default:
		return Never
	}
	next := *refreshAt
	if next == 0 {
		next = s.start.Add(pathQualityInterval)
	}
	if !apply || now < next {
		return next
	}
	*refreshAt = now.Add(pathQualityInterval)
	for _, p := range s.pipes {
		if !s.cfg.PathAdvice || !qualityPeer(p) || p.mp.quality == nil {
			continue
		}
		q := p.mp.quality
		if !s.qualityBad(p) {
			q.pending = 0
			if q.advice == 0 {
				q.since = 0
				continue
			}
			if !s.qualityRestored(p) {
				q.recoverAt = 0
				continue
			}
			if q.recoverAt == 0 {
				q.recoverAt = now
			} else if now >= q.recoverAt.Add(s.qualityHold(p)) && q.rttAt > q.recoverAt {
				s.reportPathQuality(p, PathQualityRestored)
				q.pathAdvice = pathAdvice{}
			}
			continue
		}
		q.recoverAt = 0
		if q.since == 0 {
			q.since = now
		}
		reason := s.qualityReason(p)
		if (reason == PathQualityHealthySibling || reason == PathQualityLocalStall) && !s.qualityHasDemand(p) {
			reason = PathQualityUnknown
		}
		s.observePathQuality(p, reason)
	}
	if s.sched.mask != 0 {
		s.wakeAllWriters() // wake queued data as the age of its estimates changes
	}
	return *refreshAt
}
