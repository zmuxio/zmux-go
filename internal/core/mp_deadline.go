package core

import (
	"slices"

	"github.com/zmuxio/zmux-go/internal/wire"
)

type pathDeadlineKind int

const (
	pathHealth pathDeadlineKind = iota
	pathJoin
	pathStall
	pathReplace
	pathDrain
	pathRepairHold
	pathPlacement
	pathProbe
	pathUnilateral
	pathLinger
	pathSilence
	pathEpochRepeat
	pathProbationEnd
	pathProbationProbe
	pathDeadlineCount
)

type pathClock struct {
	due                      DeadlineQueue[*Pipe] // Order is the pathDeadlineKind
	rtts, ptos               DeadlineQueue[struct{}]
	inOnly, unilateral, ping pathControls
	inbound, activeOut       int
	live                     int
	nextProof                Time // earliest inbound interval still awaiting another pipe's record
	nextRelief               Time // earliest relievedFrom of the suspects
	relief                   relief
	ackWork                  int
	stallOrder               []*Pipe
	references               []*Pipe
	relativeAt               Time
	relativeDirty            bool
}

func (p *Pipe) availableForService() bool {
	a := p.mp
	return a.peerAttached(p.id) && !a.keepaliveOnly() && !a.gated()
}

// refreshPathTopology runs on membership or direction state changes. Those
// changes can advance another attachment's last-direction deadline.
func (s *Session) refreshPathTopology() {
	s.refreshDatagramCeiling()
	if s.mp == nil {
		return
	}
	s.scheduleJudgment()
	s.mp.control = controlOrder{}

	s.mp.invalidateCandidates()
	s.relativeStallChanged()
	c := &s.mp.clock
	if s.workProbe != nil {
		s.workProbe.pathScans++
	}
	for _, p := range s.pipes {
		s.settleStall(p, s.now)
	}
	c.inbound, c.activeOut, c.live = 0, 0, 0
	var latestIn, latestOut, newestStall Time
	var suspect bool
	clear(c.inOnly)
	clear(c.unilateral)
	c.inOnly = c.inOnly[:0]
	c.unilateral = c.unilateral[:0]
	for _, p := range s.pipes {
		a := p.mp
		if a == nil || a.retired {
			continue
		}
		if a.alive() {
			c.live++
		}
		if p.in != nil && (a.in == InOpen || a.in == InJoining) {
			c.inbound++
			if p.out == nil && a.in == InOpen {
				c.inOnly = append(c.inOnly, p)
			}
		}
		// A local Join can open both halves before peer attachment.
		// Only confirmed service shortens another pipe's deadline.
		if p.availableForService() {
			if p.out != nil && a.out == OutActive && !a.topologyOut {
				c.activeOut++
				latestOut = max(latestOut, a.ackedSent)
			} else if a.out == OutSuspect && !a.topologyOut {
				suspect = true
				newestStall = max(newestStall, a.stallStart)
			}
			if p.in != nil && a.in == InOpen && !a.topologyIn {
				if a.sawRecord {
					latestIn = max(latestIn, a.lastRecord)
				}
			}
		}
		if a.abandonAcked && !a.abandonRecv && !a.unilateral {
			c.unilateral = append(c.unilateral, p)
		}
		s.indexPathRTT(p)
	}
	stalled := func(a *attach) bool { return suspect && a.ackedSent <= newestStall }
	proven := slices.ContainsFunc(s.pipes, func(p *Pipe) bool {
		a := p.mp
		return a != nil && p.out != nil && a.out == OutActive && !a.penalized && !stalled(a) &&
			p.out.snd.cum >= a.returnEnd && p.availableForService() && maySend(p, false)
	})
	coverageChanged := false
	// Each suspect has its own evidence cutoff. The newest cutoff
	// determines which active paths can supply session-wide coverage.
	for _, p := range s.pipes {
		a := p.mp
		if a == nil || a.retired {
			continue
		}
		if a.out != OutSuspect || latestOut <= a.stallStart {
			a.altSince, a.relievedAt = 0, 0
			a.hasAlternative = false
		} else if !a.hasAlternative {
			a.hasAlternative = true
			a.altSince = s.now
			// Progress already observed by the suspicion cut means
			// continuous service. Preserve the original isolated deadline.
			if a.suspectAt == s.now {
				a.altSince = a.stallStart
			}
		}
		// A join that the peer has not shown to have gives no service yet.
		// Until a returned pipe has delivered all it held, a proven one
		// serves, if there is any, and repeats what it still holds.
		if returning := proven && a.out == OutActive && p.out.snd.cum < a.returnEnd; a.returning != returning {
			a.returning = returning
			if returning {
				s.reinjectPipe(p)
			} else {
				s.restoreRetained(p)
			}
		}
		wait := a.out == OutActive && a.peerAttached(p.id) && (stalled(a) || a.returning)
		if a.awaitingProof != wait {
			a.awaitingProof = wait
			if wait {
				a.unheard = true
			} else {
				s.askInput(p)
			}
			s.syncPipeHealth(p)
			coverageChanged = true
		}
	}
	if coverageChanged {
		s.wakeAllWriters()
	}
	s.retryKeepAlive()
	c.updateInboundProof(latestIn)
	s.updateRelief()
	for _, p := range s.pipes {
		s.refreshPathDeadlines(p)
	}
	s.updateDatagramReportLimit()
}

func (s *Session) indexPathRTT(p *Pipe) {
	a, c := p.mp, &s.mp.clock
	if a.retired || p.out == nil || !a.liveOut() {
		c.rtts.Cancel(&a.rttIndex)
		c.ptos.Cancel(&a.ptoIndex)
		return
	}
	c.rtts.Set(&a.rttIndex, -Time(a.rtt.smoothed))
	c.ptos.Set(&a.ptoIndex, -Time(s.pto(a)))
}

// pathRTTChanged publishes potentially earlier deadlines on other pipes
// before the acknowledgement transaction becomes visible to the driver.
func (s *Session) pathRTTChanged(p *Pipe, minimumChanged bool) {
	if p.mp == nil {
		return
	}
	s.relativeStallChanged()
	s.wakePrefix()
	if minimumChanged {
		s.mp.control.valid = false
	}
	s.refreshDatagramReports(p)
	s.armPathDeadline(p, pathProbationEnd)
	s.armPathDeadline(p, pathProbationProbe)
	c := &s.mp.clock
	if len(c.inOnly) == 0 && len(c.unilateral) == 0 {
		return
	}
	oldRTT, oldPTO := c.rtts.Next(), c.ptos.Next()
	s.indexPathRTT(p)
	if oldRTT != c.rtts.Next() || oldPTO != c.ptos.Next() {
		for _, q := range c.inOnly {
			s.armPathDeadline(q, pathSilence)
		}
	}
	if oldPTO != c.ptos.Next() {
		for _, q := range c.unilateral {
			s.armPathDeadline(q, pathUnilateral)
		}
	}
}

func (s *Session) refreshProbeDeadlines() {
	if s.mp == nil {
		return
	}
	for _, p := range s.pipes {
		s.armPathDeadline(p, pathProbe)
	}
}

func (s *Session) refreshPathDeadlines(p *Pipe) {
	if p.mp != nil {
		for kind := range pathDeadlineCount {
			s.armPathDeadline(p, kind)
		}
	}
}

func (s *Session) armPathDeadline(p *Pipe, kind pathDeadlineKind) {
	if s.mp == nil || p.mp == nil {
		return
	}
	if kind == pathStall {
		a, c := p.mp, &s.mp.clock
		watching := s.ackStall(p) && a.out == OutActive
		if a.ackWatching != watching {
			a.ackWatching = watching
			if watching {
				c.ackWork++
			} else {
				c.ackWork--
			}
		}
		s.relativeStallChanged()
		s.indexPathDeadline(p, pathReplace)
	}
	if kind == pathProbe {
		c := &s.mp.clock
		a := p.mp
		if a.needPing && !a.topologyOut && !a.retired && !a.gated() && p.out != nil && !p.out.failed {
			c.ping.add(p)
		} else {
			c.ping.remove(p)
		}
	}
	s.indexPathDeadline(p, kind)
}

func (s *Session) indexPathDeadline(p *Pipe, kind pathDeadlineKind) {
	at := s.pathDeadlineAt(p, kind)
	t := p.mp.deadlines[kind]
	if t == nil {
		if at == Never {
			return
		}
		t = &Deadline[*Pipe]{Value: p, Order: int(kind)}
		p.mp.deadlines[kind] = t
	}
	s.mp.clock.due.Set(t, at)
}

func (s *Session) removePathDeadlines(p *Pipe) {
	c := &s.mp.clock
	c.ping.remove(p)
	if p.mp.ackWatching {
		p.mp.ackWatching = false
		c.ackWork--
	}
	s.relativeStallChanged()
	for _, t := range p.mp.deadlines {
		if t != nil {
			c.due.Cancel(t)
		}
	}
	c.rtts.Cancel(&p.mp.rttIndex)
	c.ptos.Cancel(&p.mp.ptoIndex)
}

// TightenJoinDeadline advances a pending local Join's confirmation fence.
func (s *Session) TightenJoinDeadline(id uint64, deadline Time) {
	if p := s.pipe(id); p != nil && p.mp != nil && p.mp.joinerLocal &&
		p.mp.peer == peerPending && deadline < p.mp.joinDeadline {
		p.mp.joinDeadline = deadline
		s.armPathDeadline(p, pathJoin)
	}
}

func (c *pathClock) inboundInterval() Duration {
	return maxOneWayProbe + Duration(c.inbound)*Second/8
}

// A record on another path proves isolation only after this pipe missed
// its entire probe interval. Keep the first proof, not a sliding window.
func (c *pathClock) updateInboundProof(latest Time) {
	c.nextProof = Never
	for _, p := range c.inOnly {
		a := p.mp
		until := a.lastRecord.Add(c.inboundInterval())
		if latest <= until {
			a.inAltSince = 0
			c.nextProof = min(c.nextProof, until)
		} else if a.inAltSince == 0 {
			a.inAltSince = latest
		}
	}
}

// relief is the exchange that lets a suspect pipe go although it still brings
// input: an eliciting record arrives on another pipe, this end acknowledges it
// and the peer acknowledges that in turn. The peer then knows that the other
// pipe delivers, so it does not give that one up for the suspect at the same
// time, however long the records of both ends take to cross.
type relief struct {
	by    *Pipe   // heard at at, nil for no exchange
	lane  *inLane // the lane of by that brought the record
	pos   uint64  // its position after the record
	at    Time
	via   *Pipe    // took the PIPE_ACK for pos, nil until then
	acked *outLane // its lane
	end   uint64   // acked's position after that PIPE_ACK
}

// relievedFrom is when input stops keeping a suspect pipe that has an
// alternative: a relief that begins later fails it. It is Never for any other
// pipe. A pipe whose peer sends no eliciting record, as one that only
// acknowledges with its idle probes off, begins no relief.
func (s *Session) relievedFrom(p *Pipe) Time {
	a := p.mp
	if a.retired || a.out != OutSuspect || !a.hasAlternative || a.relievedAt != 0 || p.in == nil || a.in != InOpen || s.stallDeathOff(a) {
		return Never
	}
	return max(a.stallStart, a.heardAt).Add(max(s.tDead(p), s.suspectFail(p)))
}

// updateRelief drops a relief whose pipes stopped serving and finds the next
// relievedFrom.
func (s *Session) updateRelief() {
	c := &s.mp.clock
	if r := &c.relief; r.by != nil && (!s.relieves(r.by) || r.via != nil && !s.takesRelief(r.via)) {
		*r = relief{}
	}
	c.nextRelief = Never
	for _, p := range s.pipes {
		if p.mp != nil {
			c.nextRelief = min(c.nextRelief, s.relievedFrom(p))
		}
	}
}

// relieves reports whether input on p shows that the session can do without
// the input of a suspect pipe.
func (s *Session) relieves(p *Pipe) bool {
	if p.out != nil && p.mp.out != OutActive {
		return false
	}
	covered, _ := s.directionCoverage(p)
	return covered&DirectionReceive != 0
}

func (s *Session) takesRelief(p *Pipe) bool {
	return p.out != nil && p.mp.out == OutActive && p.availableForService()
}

// startRelief runs for an eliciting record on p that arrived on il.
func (s *Session) startRelief(p *Pipe, il *inLane) {
	c := &s.mp.clock
	if s.now <= c.nextRelief || c.relief.by != nil || !s.relieves(p) {
		return
	}
	c.relief = relief{by: p, lane: il, pos: il.pos, at: s.now}
}

// reliefSent runs when p took a batch with the PIPE_ACK of the relief. A probe
// behind it asks for the peer's acknowledgement.
func (s *Session) reliefSent(p *Pipe, ol *outLane) {
	r := &s.mp.clock.relief
	if r.by == nil || r.via != nil || !s.takesRelief(p) {
		return
	}
	r.via, r.acked, r.end = p, ol, ol.pos
	if a := p.mp; !a.needPing {
		a.needPing, a.pingSince = true, s.now
		s.armPathDeadline(p, pathProbe)
		s.wakePipe(p)
	}
}

// reliefAcked ends the relief whose PIPE_ACK the peer acknowledged on ol. It
// fails the suspects that were past their relievedFrom when it began, unless
// their alternative was interrupted since. An ACK that moved one in the
// meantime has moved its relievedFrom.
func (s *Session) reliefAcked(ol *outLane) {
	c := &s.mp.clock
	r := c.relief
	if r.acked != ol || ol.acked < r.end {
		return
	}
	c.relief = relief{}
	for _, p := range s.pipes {
		a := p.mp
		if a != nil && p != r.by && s.relievedFrom(p) < r.at && a.altSince <= r.at {
			a.relievedAt = s.now
			s.armPathDeadline(p, pathStall)
		}
	}
	s.updateRelief()
}

// receiveProgress is local liveness only. It proves neither outbound
// delivery nor peer attachment and does not reset session idle time.
func (s *Session) receiveProgress(p *Pipe) {
	a := p.mp
	candidate := s.replaceableAt(p) <= s.now
	if a.out == OutSuspect && s.inputPaused(p) {
		a.stallQuiet = true
	}
	s.heard(p)
	a.dataAt = s.now
	if !candidate {
		return // a registered check moves when it comes due
	}
	if s.replaceableAt(p) > s.now {
		s.NotifyCapacity() // no longer a candidate for automatic replacement
	}
	s.indexPathDeadline(p, pathReplace)
}

// inputPaused reports that a stalled pipe has received nothing for T_suspect.
func (s *Session) inputPaused(p *Pipe) bool {
	a := p.mp
	return s.now.Sub(max(a.dataAt, a.stallStart)) >= s.tSuspect(p)
}

// heard ends the doubt about the receive side: input arrived on p.
func (s *Session) heard(p *Pipe) {
	if p.mp.unheard {
		p.mp.unheard = false
		s.joinHoldChanged()
	}
}

// askInput probes a pipe that sends again according to ACKs on other pipes.
// They do not show that it still receives; the peer's answer on it does.
func (s *Session) askInput(p *Pipe) {
	a := p.mp
	if a.unheard && p.in != nil && a.out == OutActive && !a.needPing {
		a.needPing, a.pingSince = true, s.now
		s.armPathDeadline(p, pathProbe)
		s.wakePipe(p)
	}
}

// inboundRecord retains a one-way gap for one more interval of that length.
// Only complete records advance the window, so a burst cannot use it up.
func (s *Session) inboundRecord(p *Pipe) {
	a, c := p.mp, &s.mp.clock
	s.receiveProgress(p)
	gap := s.now.Sub(a.lastRecord)
	a.lastRecord = s.now
	if p.out == nil && a.inAltSince != 0 {
		a.inAltSince = 0
		c.nextProof = min(c.nextProof, s.now.Add(c.inboundInterval()))
	}
	// No scan on the ordinary record path. A first proof can advance
	// another pipe's deadline, even after a long common outage.
	if s.now > c.nextProof && p.availableForService() && !a.topologyIn && a.in == InOpen {
		c.updateInboundProof(s.now)
		for _, q := range c.inOnly {
			s.armPathDeadline(q, pathSilence)
		}
	}
	if p.out != nil {
		a.sawRecord = true
		return
	}
	if !a.sawRecord {
		a.sawRecord = true
		return
	}
	a.nextGap = maxD(a.nextGap, gap)
	if gap >= a.maxGap || s.now.Sub(a.gapAt) >= a.maxGap {
		old := a.maxGap
		a.maxGap, a.gapAt, a.nextGap = a.nextGap, s.now, 0
		if old > maxOneWayProbe+2*Second && a.maxGap < old {
			s.armPathDeadline(p, pathSilence)
		}
	}
}

func (s *Session) pathDeadlineAt(p *Pipe, kind pathDeadlineKind) Time {
	a, c := p.mp, &s.mp.clock
	if a.retired || a.hold.silent() || s.state == StateClosed {
		return Never
	}
	switch kind {
	case pathHealth:
		return s.healthDeadline(p)
	case pathJoin:
		if a.joinerLocal && a.peer == peerPending && a.joinDeadline != 0 {
			return a.joinDeadline
		}
	case pathStall:
		if p.out == nil || a.topologyOut || !a.liveOut() {
			return Never
		}
		if a.out == OutActive {
			return s.activeStallDeadline(p)
		}
		ws, _, writing := s.writeStall(p)
		hasAck := s.ackStall(p)
		if !hasAck && !writing {
			return Never
		}
		start := a.tref()
		if writing && (!hasAck || ws < start) {
			start = ws
		}
		switch a.out {
		case OutActive:
			return Never
		case OutSuspect:
			if s.stallDeathOff(a) {
				return Never
			}
			// Only the recovery allowance is capped. A carrier still
			// delivering input has not been quiet for a failure interval.
			quiet := max(start, a.dataAt)
			if a.hasAlternative {
				fail := s.suspectFail(p)
				gap := a.altSince.Sub(a.stallStart)
				retry := a.altSince.Add(gap).Add(gap / 2)
				limit := a.stallStart.Add(max(s.tDead(p), fail))
				recovery := min(max(a.altSince.Add(fail), retry), limit)
				at := max(quiet.Add(fail), recovery)
				if a.relievedAt != 0 {
					at = min(at, a.relievedAt)
				}
				return max(at, s.answerBy(p))
			}
			return max(quiet.Add(s.tDead(p)), s.answerBy(p))
		case OutDraining:
			if !a.drainSuspect {
				return start.Add(s.tSuspect(p))
			}
		case OutJoining, OutNone, OutFailed, OutClosed, OutRetired:
		}
	case pathReplace:
		// Suspicion itself announces a silent pipe.
		if a.out == OutSuspect && a.dataAt > a.stallStart {
			if at := s.replaceableAt(p); at != a.replaceSeen {
				return at
			}
		}
	case pathDrain:
		if a.out == OutDraining {
			return a.drainStart.Add(s.tFail(p))
		}
	case pathPlacement:
		if a.placementWait && a.out == OutActive && !a.topologyOut && a.unacked {
			return s.progressBy(p)
		}
	case pathRepairHold:
		if a.held1 {
			return a.holdUntil
		}
	case pathProbe:
		if p.out == nil || a.topologyOut || a.out != OutActive && a.out != OutSuspect || a.needPing {
			return Never
		}
		// During a complete stall, outstanding bytes must not suppress
		// the next probe. The original stall clock continues to run.
		if a.unacked && (a.out != OutSuspect || a.hasAlternative) {
			return Never
		}
		wait := s.probeWait(p)
		if a.keepaliveOnly() {
			// Held: probed every StandbyProbe, busy or not, whatever turns
			// probes off.
			if hp := s.heldProbe(); wait == 0 || hp < wait {
				wait = hp
			}
		} else if sp := s.cfg.StandbyProbe; sp > 0 && s.now < s.mp.busyUntil && s.backup(p) && (wait == 0 || sp < wait) {
			wait = sp
		}
		if wait > 0 {
			return max(a.liveAt, a.lastElicit).Add(wait)
		}
	case pathUnilateral:
		if a.abandonAcked && !a.abandonRecv && !a.unilateral {
			return a.ackedAbandonAt.Add(maxD(2*Second, 3*s.maxPTO()))
		}
	case pathLinger:
		if a.lingering && a.in == InOpen {
			return a.lingerUntil
		}
	case pathSilence:
		if p.out == nil && !a.topologyIn && a.in == InOpen {
			lim := c.inboundInterval() + max(2*Second, 2*s.srttMaxOut(), a.maxGap-maxOneWayProbe)
			quiet := max(a.lastRecord, a.dataAt)
			dead := max(lim, s.lastInDead(a))
			if a.inAltSince == 0 {
				return quiet.Add(dead)
			}
			floor, _ := s.deadParams(a)
			fail := failLimit(s.maxPTO(), floor)
			normal := quiet.Add(min(lim, 20*Second))
			recovery := min(a.inAltSince.Add(fail), a.lastRecord.Add(max(dead, fail)))
			return max(normal, recovery)
		}
	case pathEpochRepeat:
		if !s.isClosing() && s.mp.ep.frame != nil && a.epochSent && epochPipe(p) {
			return a.epochAt
		}
	case pathProbationEnd, pathProbationProbe:
		if p.out == nil {
			return Never
		}
		end, ok := s.probationEnd(p)
		if !ok {
			return Never
		}
		if kind == pathProbationEnd {
			return end
		}
		if end > s.now && a.liveOut() {
			if !a.prob.pinged {
				return s.now
			}
			return a.prob.ping.Add(maxD(a.rtt.smoothed, probationProbe))
		}
	case pathDeadlineCount:
	}
	return Never
}

// answerBy is when the probe of a suspect pipe can be answered. A timer that
// runs late finds the pipe suspect only then, and must not fail it at once,
// unless the settings leave no time between the two.
func (s *Session) answerBy(p *Pipe) Time {
	cost := s.stallCost(p)
	return p.mp.suspectAt.Add(min(cost, s.tDead(p)-max(s.heldFloor(p), MulD(cost, 2))))
}

func (s *Session) expirePathDeadlines(now Time) {
	q := &s.mp.clock.due
	for {
		s.refreshRelativeStalls(now)
		t := q.PopDue(now)
		if t == nil {
			return
		}
		if pathDeadlineKind(t.Order) == pathStall && t.Value.mp.out == OutActive {
			// The heap orders wakeups by time. At a cut, commit due active
			// stalls along the same cost order used to resolve references.
			for _, path := range s.mp.clock.stallOrder {
				candidate := path.mp.deadlines[pathStall]
				if candidate == t {
					break
				}
				if candidate != nil && candidate.index != 0 && candidate.at <= now {
					q.Set(t, t.at)
					q.Cancel(candidate)
					t = candidate
					break
				}
			}
		}
		p, kind := t.Value, pathDeadlineKind(t.Order)
		at := s.pathDeadlineAt(p, kind)
		if at != Never && at <= now {
			out := p.mp.out
			s.firePathDeadline(p, kind)
			if at == s.pathDeadlineAt(p, kind) && out == p.mp.out {
				panic("zmux: path deadline did not advance")
			}
		}
		s.indexPathDeadline(p, kind)
	}
}

func (s *Session) firePathDeadline(p *Pipe, kind pathDeadlineKind) {
	a := p.mp
	switch kind {
	case pathHealth:
		s.syncPipeHealth(p)
	case pathJoin:
		s.abortUnconfirmed(p, ErrJoinTimeout)
	case pathStall:
		switch a.out {
		case OutActive:
			a.health.reason = HealthAckStall
			if s.writeStallDeadline(p) < s.ackStallDeadline(p) {
				a.health.reason = HealthWriteStall
			}
			s.makeSuspect(p)
		case OutSuspect:
			s.failPipe(p, wire.PipeFailed, nil)
		case OutDraining:
			a.drainSuspect = true
			s.mp.control.valid = false
			s.reinjectPipe(p)
		case OutJoining, OutNone, OutFailed, OutClosed, OutRetired:
		}
	case pathReplace:
		a.replaceSeen = s.replaceableAt(p)
		s.joinHoldChanged()
	case pathDrain:
		s.failPipe(p, wire.PipeFailed, nil)
	case pathPlacement:
		s.wakeAllWriters()
	case pathRepairHold:
		a.held1 = false
		s.wakePrefix()
		s.wakeAllWriters()
	case pathProbe:
		a.needPing, a.pingSince = true, s.now
		s.wakePipe(p)
	case pathUnilateral:
		a.unilateral = true
		if p.out != nil && a.out != OutFailed {
			s.settleStall(p, s.now)
			a.out = OutClosed
		}
		s.keepaliveEnded(p)
		if p.in != nil {
			a.in = InEnded
		}
		s.maybeRetire(p)
		s.refreshPathTopology()
	case pathLinger:
		a.in = InEnded
		s.act(Action{Kind: ActClose, Pipe: p.id, Dir: DirIn})
		s.maybeRetire(p)
		s.refreshPathTopology()
	case pathSilence:
		a.health.reason = HealthInboundSilence
		s.failPipe(p, wire.PipeFailed, nil)
	case pathEpochRepeat:
		a.epochSent = false
		s.wakePipe(p)
	case pathProbationEnd:
		end, _ := s.probationEnd(p)
		s.endProbation(p, end)
		s.armPathDeadline(p, pathProbationProbe)
		s.syncPipeHealth(p)
		s.wakePrefix()
		s.checkTakeover()
		s.wakeAllWriters()
		s.capacityChanged()
	case pathProbationProbe:
		a.prob.ping, a.prob.pinged = s.now, true
		if !a.needPing {
			a.needPing, a.pingSince = true, s.now
			s.armPathDeadline(p, pathProbe)
		}
		s.wakePipe(p)
	case pathDeadlineCount:
	}
}
