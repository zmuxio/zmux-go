package core

import "github.com/zmuxio/zmux-go/internal/wire"

// ---- failure and removal ----

// failPipe fails an attachment: reinjection, carrier closed, PIPE_ABANDON
// (unless one was sent), then the last-pipe rule.
func (s *Session) failPipe(p *Pipe, code uint64, cause error) {
	s.failPipeWithEvidence(p, code, cause, nil)
}

func (s *Session) failPipeWithEvidence(p *Pipe, code uint64, cause error, fault *PhysicalFault) {
	a := p.mp
	if a == nil || a.carrierEnded {
		return
	}
	// A reset during inbound linger does not undo a completed drain.
	if a.out != OutClosed {
		a.failures = 1
		s.pathStats().PipeFailures++
	}
	if a.joinerLocal && a.joining() {
		s.mp.joinFailures++ // feeds the join retry backoff
	}
	wasDraining := a.out == OutDraining || a.draining
	if code == wire.PipeResourceLimit {
		a.health.reason = HealthCanceled
	} else if wasDraining {
		a.health.reason = HealthPlannedDrain
	}
	if p.out != nil && a.out != OutFailed && a.out != OutClosed {
		s.settleStall(p, s.now)
		a.out = OutFailed
		var sent uint64
		for _, l := range p.out.lanes {
			sent += l.pos
		}
		a.bytesLost = sent - min64(sent, p.out.snd.cum)
		p.out.failed = true
		p.out.forgetLaneBindings()
		s.dropDatagramCopies(p)
		if s.shp != nil {
			s.shapePipeDown(p)
		}
		s.probationFailed(p)
		s.unsettle(p)
		s.forgetCopies(p)
		s.reinjectPipe(p)
	}
	if p.in != nil && a.in != InEnded {
		a.in = InEnded
		p.in.ended = true
		s.cancelDatagramReports(p)
	}
	if a.failCause == nil {
		a.failCause, a.physicalFault = cause, fault
	}
	// A request lost with its pipe stops being outstanding (W4).
	if s.ping.outstanding != 0 && s.ping.pipe == p.id {
		s.pingExpired()
	}
	if !a.abandonSent && !s.mp.abandonQ.contains(p) {
		s.mp.abandonQ.add(p)
		a.abandonCode = code
	}
	s.keepaliveEnded(p)
	s.emitPipeState(p)
	s.endPipeCarrier(p)
	s.checkTakeover()
	if !wasDraining && code != wire.PipeResourceLimit && a.fate != 0 {
		s.fateGroupHit(p)
	}
	if a.hs && a.held || a.replace != 0 {
		// This provisional join never acquired a separate slot.
		// Release it even when there is no route for an abandon exchange.
		s.retire(p, true)
	} else {
		s.maybeRetire(p)
	}
	s.checkLastPipe(cause)
	s.checkLingerDone()
	s.wakeAllWriters()
}

// fateGroupHit marks the other attachments of the same joiner and fate
// group suspect or probes them.
func (s *Session) fateGroupHit(p *Pipe) {
	a := p.mp
	for _, q := range s.pipes {
		qa := q.mp
		if q == p || qa == nil || qa.retired || qa.fate != a.fate || qa.joinerLocal != a.joinerLocal {
			continue
		}
		if qa.draining || qa.abandonRecv && qa.abandonCodeRecv == wire.NoError {
			continue
		}
		if qa.out == OutActive {
			if qa.unacked {
				s.makeSuspect(q)
			} else {
				qa.needPing = true
				qa.pingSince = s.now
				s.armPathDeadline(q, pathProbe)
			}
		}
	}
}

// makeSuspect moves an outbound pipe to SUSPECT.
func (s *Session) makeSuspect(p *Pipe) {
	a := p.mp
	if a.out != OutActive {
		return
	}
	a.stallStart = a.tref()
	if ws, _, writing := s.writeStall(p); writing && (!s.ackStall(p) || ws < a.stallStart) {
		a.stallStart = ws
	}
	a.ackLags.expire(a.stallStart)
	a.out = OutSuspect
	a.suspects++
	a.suspectAt, a.unheard = s.now, true
	a.recoveryAcked, a.stallQuiet = false, false
	a.relievedAt = 0
	a.suspHeld = true
	a.suspFloor, a.suspDead = s.deadParams(a)
	a.noSampleAt, a.noSample, a.suspectEnd = s.now, true, p.out.snd.so
	s.probationSuspect(p)
	s.unsettle(p)
	s.checkTakeover()
	s.reinjectPipe(p)
	a.needPing, a.suspPing = true, true
	a.pingSince = s.now
	s.emitPipeState(p)
	// An idle sibling may share the outage. Probe through the normal
	// rate-limited queue without resetting an already queued probe.
	for _, q := range s.pipes {
		s.probeIdleSibling(q)
	}
	if s.mp.ackChanged && s.mp.ackSource == p.id {
		s.mp.redundantAt, s.mp.redundantPending = s.now, true
	}
}

func (s *Session) probeIdleSibling(q *Pipe) {
	b := q.mp
	if b != nil && q.out != nil && b.out == OutActive && !b.unacked && !b.needPing && !b.topologyOut && q.availableForService() {
		b.needPing, b.pingSince = true, s.now
		s.armPathDeadline(q, pathProbe)
		s.wakePipe(q)
	}
}

// RemovePipe removes an attachment gracefully (drain) or abruptly.
func (s *Session) RemovePipe(id uint64, graceful bool) error {
	if graceful {
		return s.DrainAttachments([]uint64{id})
	}
	return s.removePipe(id, false)
}

func (s *Session) removePipe(id uint64, graceful bool) error {
	if !s.multipathActive() {
		return ErrNotNegotiated
	}
	p := s.pipe(id)
	if p == nil || p.mp == nil || p.mp.retired {
		return ErrInvalid
	}
	if !graceful {
		s.failPipe(p, wire.PipeFailed, ErrPipeAborted)
		return nil
	}
	if id != 0 && p.mp.joinerLocal && p.mp.peer == peerPending {
		// No peer attachment has been observed. Close this carrier without
		// advertising a pipe the peer may never have installed.
		p.mp.peer = peerDiscarded
		s.unsettle(p)
		s.retire(p, true)
		s.checkTakeover()
		return nil
	}
	s.startDrain(p)
	return nil
}

// AbortUnconfirmed terminates the joining side's attempt, including the
// interval after ActivateJoin has opened its directions. Later ACKs may
// retire retained bytes but cannot establish peer attachment.
func (s *Session) AbortUnconfirmed(id uint64) {
	if p := s.pipe(id); p != nil {
		s.abortUnconfirmed(p, ErrPipeAborted)
	}
}

func (s *Session) abortUnconfirmed(p *Pipe, cause error) {
	if p.mp == nil || !p.mp.joinerLocal || p.id == 0 || p.mp.peer == peerDiscarded {
		return
	}
	a := p.mp
	a.peer = peerDiscarded
	// A protocol failure has already queued an abort of both directions.
	if a.abandonCode == wire.NoError && s.state != StateClosed {
		s.failPipe(p, wire.PipeFailed, cause)
	}
}

// startDrain begins a graceful removal.
func (s *Session) startDrain(p *Pipe) {
	a := p.mp
	if a.draining {
		return
	}
	if a.hs {
		// A graceful removal needs the carrier: this endpoint aborts it.
		s.failPipe(p, wire.PipeFailed, ErrPipeAborted)
		return
	}
	a.draining = true
	a.drainStart = s.now
	a.health.reason = HealthPlannedDrain // a stall before has been reported
	if p.out != nil && a.liveOut() {
		a.out = OutDraining
		s.checkLeaving()
	}
	s.unsettle(p)
	if !a.abandonSent && !s.mp.abandonQ.contains(p) {
		s.mp.abandonQ.add(p)
		a.abandonCode = wire.NoError
	}
	s.keepaliveEnded(p)
	s.emitPipeState(p)
	s.checkDrain(p)
	s.checkLastPipe(nil)
	s.wakeAllWriters()
}

// peerAbandon handles a received PIPE_ABANDON.
func (s *Session) peerAbandon(p *Pipe, code uint64) {
	a := p.mp
	if a == nil || a.retired || a.abandonRecv {
		return
	}
	a.abandonRecv = true
	s.mp.control.valid = false
	s.mp.clock.unilateral.remove(p)
	s.armPathDeadline(p, pathUnilateral)
	a.abandonRecvAt = s.now
	a.abandonCodeRecv = code
	if a.joinerLocal && code == wire.PipeResourceLimit {
		a.resLimited = true
		s.joinRefused(p)
	}
	if code == wire.NoError {
		if !a.draining {
			s.startDrain(p)
		}
		s.checkDrain(p)
	} else {
		if code != wire.PipeResourceLimit {
			code = wire.PipeFailed
		}
		if !a.carrierEnded {
			a.notified = p.id + 1
		}
		s.failPipe(p, code, nil)
		a.notified = 0
	}
	s.maybeRetire(p)
}

// joinRefused counts a refused local join and extends the refusal
// backoff. Joins under way together are refused for the same reason: one
// allowed to start before the latest backoff began does not extend it. Any
// other continues the series unless a join succeeded in between that the
// peer has not abandoned for its limits.
func (s *Session) joinRefused(p *Pipe) {
	s.pathStats().JoinRefusals++
	m := s.mp
	m.lastJoinRefused = true
	if m.backoffAt != 0 && p.mp.attachedAt <= m.backoffAt {
		return
	}
	if p.mp.endsBackoff {
		p.mp.endsBackoff = false
		m.backoffJoins--
	}
	if m.backoffJoins > 0 {
		m.backoffExp = 0
	}
	m.backoffJoins = 0
	m.backoffAt = s.now
	m.backoffExp++
	d := Second << min(m.backoffExp-1, 6)
	m.backoffUntil = s.now.Add(minD(d, 60*Second))
	s.NotifyCapacity()
}

// unackedStream reports stream data on the pipe not yet acknowledged.
func unackedStream(p *Pipe) bool {
	if p.out == nil {
		return false
	}
	for _, l := range p.out.lanes {
		for i := range l.log.n {
			e := l.log.at(i)
			if e.d.kind == dStream && !e.d.reinjected {
				return true
			}
		}
	}
	return false
}

// checkDrain completes a drain.
func (s *Session) checkDrain(p *Pipe) {
	a := p.mp
	if a.out != OutDraining || !a.abandonSent || !a.abandonRecv || unackedStream(p) {
		return
	}
	s.settleStall(p, s.now)
	a.out = OutClosed
	s.reinjectPipe(p)
	for _, l := range p.out.lanes {
		if !l.shut {
			l.shut = true
			s.act(Action{Kind: ActShutdown, Pipe: p.id, Lane: l.lane, Dir: DirOut})
		}
	}
	if p.in != nil && a.in == InOpen {
		a.lingerUntil = s.now.Add(s.lingerTimeout())
		a.lingering = true
	}
	s.emitPipeState(p)
	s.maybeRetire(p)
	s.checkLastPipe(nil)
}

// abandonHanded runs when an own PIPE_ABANDON was handed to a carrier.
func (s *Session) abandonHanded(p *Pipe) {
	s.checkDrain(p)
	s.maybeRetire(p)
}

// maybeRetire retires an attachment at the first moment every condition
// holds.
func (s *Session) maybeRetire(p *Pipe) {
	a := p.mp
	if a == nil || a.retired {
		return
	}
	if !a.abandonSent {
		return
	}
	if !a.abandonRecv && !a.unilateral {
		return
	}
	if p.out != nil && a.out != OutFailed && a.out != OutClosed {
		return
	}
	if p.in != nil && a.in != InEnded {
		return
	}
	// Neither direction needs the carrier while the peer acknowledges
	// our PIPE_ABANDON on a different attachment.
	s.endPipeCarrier(p)
	if a.abandonAcked {
		s.retire(p, false)
	}
}

// SetPipeFailure gives the cause of a pipe that ended without one.
func (s *Session) SetPipeFailure(id uint64, cause error) {
	if p := s.pipe(id); p != nil && p.mp != nil && p.mp.carrierEnded && p.mp.failCause == nil {
		p.mp.failCause = cause
	}
}

func (s *Session) endPipeCarrier(p *Pipe) {
	a := p.mp
	if a.carrierEnded {
		return
	}
	a.carrierEnded = true
	cause := a.failCause
	if a.failures != 0 {
		cause = pipeEndCause(cause)
	}
	s.act(Action{Kind: ActAbort, Pipe: p.id, Dir: DirBidi})
	s.emit(Event{Kind: EvPipeEnd, Pipe: p.id, Cause: cause})
}

// retire frees the attachment's state; its ID stays used. keepBackoff preserves
// refusal backoff when the peer's attachment was never established.
func (s *Session) retire(p *Pipe, keepBackoff bool) {
	s.settleStall(p, s.now)
	s.resetTrialPipe(p)
	a := p.mp
	// The pipe's end, whichever path led here: what it still retains is
	// owed again (once per frame, so an earlier reinjection is not
	// repeated), or a unilateral end would drop it with the log.
	s.forgetCopies(p)
	s.reinjectPipe(p)
	s.releaseHistory(p)
	s.releaseTiming(p)
	s.releaseAckStorage(p)
	s.dropDatagramCopies(p)
	s.retireDatagramPath(p)
	a.retired = true
	s.keepaliveEnded(p)
	s.forgetMemberPipe(p)
	s.cancelDatagramReports(p)
	if ps := p.sh; ps != nil {
		ps.stop(false)
	}
	s.endOut(p)
	s.removePathDeadlines(p)
	s.mp.abandonQ.remove(p)
	s.mp.statusQ.remove(p)
	s.mp.pairAcks.remove(p)
	if p.out != nil {
		if p.out.lo != nil && p.out.lo.pending != nil {
			s.laneTimers.Cancel(&p.out.lo.confirmTimer)
		}
		s.paceTimers.Cancel(&p.out.snd.pace)
		if q := p.out.q; q != nil {
			s.qualityTimers.Cancel(&q.timer)
		}
	}
	// A peer-parity ID stays used, pipe 0 of an initiator peer included:
	// its later PIPE_ACK entries are ignored.
	if !s.ownParity(p.id) {
		if p.id == 0 {
			s.mp.bootstrapRetired = true
		} else {
			s.prepareAdditional().bits[p.id] = true
		}
	}
	s.endPipeCarrier(p)
	for i, q := range s.pipes {
		if q == p {
			copy(s.pipes[i:], s.pipes[i+1:])
			s.pipes[len(s.pipes)-1] = nil
			s.pipes = s.pipes[:len(s.pipes)-1]
			break
		}
	}
	s.forgetPeerLossSequence(p)
	s.forgetCarrierLoss(p)
	if s.feedbackQueues == nil && !s.cfg.PathAdvice && len(s.pipes) == 1 {
		s.pipes[0].mp.quality = nil
	}
	s.mp.stateGen++
	s.NotifyCapacity()
	s.refreshPathTopology()
	s.joinHoldChanged() // one attachment fewer under the cap
	s.emit(Event{Kind: EvPipeState, Pipe: p.id, Dir: DirBidi, OutState: OutRetired, InState: InRetired,
		Carrier: p.carrier, Failed: a.failures > 0, Cause: a.failCause})
	s.checkLastPipe(nil)
	if a.joinerLocal && !a.resLimited && !keepBackoff && !a.hs {
		// Another attachment that the acceptor had attached retired: the
		// refusal backoff ends. A refused join, or one still in its
		// handshake (never attached), ends nothing.
		s.mp.backoffUntil = 0
		s.wakeAllWriters()
	}
}

// liveCounts returns the number of live outbound and inbound pipes.
func (s *Session) liveCounts() (out, in int) {
	for _, p := range s.pipes {
		a := p.mp
		if a == nil || a.retired {
			continue
		}
		if p.out != nil && a.liveOut() {
			out++
		}
		if p.in != nil && (a.in == InJoining || a.in == InOpen) {
			in++
		}
	}
	return out, in
}

// servingCounts returns the number of serving outbound and inbound
// pipes: live and not held.
func (s *Session) servingCounts() (out, in int) {
	for _, p := range s.pipes {
		a := p.mp
		if a == nil || a.retired || a.keepaliveOnly() {
			continue
		}
		if p.out != nil && a.liveOut() {
			out++
		}
		if p.in != nil && (a.in == InJoining || a.in == InOpen) {
			in++
		}
	}
	return out, in
}

// checkLastPipe handles the loss of the last serving pipe of a direction,
// by removal or by a hold: suspend with resume, else close, with
// CONNECTION_CLOSE on the live outbound pipes, held ones included. In a
// suspended session the loss of a stalled pipe can leave another one that no
// longer has to prove itself against it.
func (s *Session) checkLastPipe(cause error) {
	s.checkResumed()
	if s.state != StateActive && s.state != StateDraining {
		return
	}
	if out, in := s.servingCounts(); out > 0 && in > 0 {
		return
	}
	out, _ := s.liveCounts()
	if s.feat.Resume {
		s.suspend(cause)
		return
	}
	e := &SessionError{Kind: ClosePipesLost, Cause: cause}
	if out > 0 {
		s.closeWith(e, &closeFrame{code: wire.NoViablePath})
		return
	}
	s.closeWith(e, nil)
}

// mpInboundEnded handles the end of an inbound pipe.
func (s *Session) mpInboundEnded(p *Pipe, graceful bool, cause error, fault *PhysicalFault) {
	a := p.mp
	if a == nil || a.retired {
		return
	}
	expected := graceful && (a.abandonRecv || a.abandonSent && a.abandonCode == wire.NoError || a.draining)
	if expected {
		a.in = InEnded
		s.ack.immediate = true
		s.checkKeepaliveSettled(p) // the peer's outbound ended
		s.emitPipeState(p)
		s.maybeRetire(p)
		s.checkLastPipe(nil)
		s.wakeAllWriters()
		return
	}
	s.ack.immediate = true
	s.failPipeWithEvidence(p, wire.PipeFailed, cause, fault)
}

// mpOutboundFailed handles a failed write on an outbound pipe.
func (s *Session) mpOutboundFailed(id uint64, err error, fault *PhysicalFault) {
	if p := s.pipe(id); p != nil && p.mp != nil {
		s.failPipeWithEvidence(p, wire.PipeFailed, err, fault)
	}
}

// RemovesLast reports whether removing pipe id would leave a direction
// without a live pipe, the last pipe of a direction.
func (s *Session) RemovesLast(id uint64) bool {
	p := s.pipe(id)
	if s.mp == nil || p == nil || p.mp == nil || p.mp.retired {
		return false
	}
	out, in := s.liveDirectionsWithout(p)
	return !out || !in
}

// LiveDirectionsWithout reports the live directions ignoring an attachment.
// A host uses it while an unconfirmed replacement must not cover an outage.
func (s *Session) LiveDirectionsWithout(id uint64) (out, in bool) {
	p := s.pipe(id)
	if s.mp == nil || p == nil || p.mp == nil || p.mp.retired {
		return s.LiveDirections()
	}
	return s.liveDirectionsWithout(p)
}

func (s *Session) liveDirectionsWithout(p *Pipe) (outLive, inLive bool) {
	out, in := s.liveCounts()
	if p.out != nil && p.mp.liveOut() {
		out--
	}
	if p.in != nil && (p.mp.in == InJoining || p.mp.in == InOpen) {
		in--
	}
	return out > 0, in > 0
}
