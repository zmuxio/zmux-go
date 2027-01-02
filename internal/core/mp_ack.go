package core

import "github.com/zmuxio/zmux-go/internal/wire"

// mpAckEntry processes one PIPE_ACK entry of a multipath session.
func (s *Session) mpAckEntry(e wire.AckEntry, now Time, received *Pipe) *wire.Error {
	return s.mpAckLane(e, now, received, nil)
}

func (s *Session) mpAckLane(e wire.AckEntry, now Time, received *Pipe, group *laneAdvance) *wire.Error {
	m := s.mp
	if received != nil {
		s.heard(received) // before its entries can prove sending
	}
	p := s.pipe(e.PipeID)
	if p == nil {
		if s.ownParity(e.PipeID) && e.PipeID >= m.nextID {
			return wire.NewError(wire.ProtocolViolation, "PIPE_ACK for an untaken pipe ID", "pipe", e.PipeID)
		}
		if !s.ownParity(e.PipeID) && e.Position > 0 && !m.idRetired(e.PipeID) {
			return s.ackBeyondSent(e)
		}
		return nil
	}
	a := p.mp
	if a.retired || e.Position == 0 {
		return nil
	}
	var ol *outLane
	if p.out != nil {
		ol = p.out.lane(e.Lane)
	}
	if ol == nil {
		return s.ackBeyondSent(e)
	}
	if ol.refused {
		return nil
	}
	if e.Position > ol.pos {
		return s.ackBeyondSent(e)
	}
	if received == p {
		d := &a.health.receive
		if d.running && d.proof == HealthProofNone && d.probeEnd != 0 && e.Lane == 0 && e.Position >= d.probeEnd {
			s.healthProof(p, DirIn)
		}
	}
	if e.Position <= ol.acked {
		return nil
	}
	ol.acked = e.Position
	// Progress on any lane shows the pipe delivers. With a gap on another
	// lane or a full carrier it can stay suspect all the same.
	a.heardAt, a.relievedAt = now, 0
	if a.held1 {
		a.held1 = false
		s.armPathDeadline(p, pathRepairHold)
	}
	s.sawPeer(p)
	s.ackLog(ol, e.Position)
	s.ack.advanceLane(p, ol, e, now, group)
	return nil
}

// ackBeyondSent: the peer claims data never sent: a
// protocol violation, reported as a failed resume when resume is in use.
func (s *Session) ackBeyondSent(e wire.AckEntry) *wire.Error {
	code := wire.ProtocolViolation
	if s.feat.Resume {
		code = wire.ResumeFailed
	}
	return wire.NewError(code, "PIPE_ACK position beyond the bytes sent", "pipe", e.PipeID, "pos", e.Position)
}

// mpAdvanced runs when the pipe's cumulative acknowledgement point moved.
func (s *Session) mpAdvanced(p *Pipe, ol *outLane, ps *pipeSend, now Time, delivered bool) {
	a := p.mp
	if p.mp.generation != p.mp.judged.generation {
		s.resetTrialPipe(p)
	}
	s.scheduleJudgment()
	s.mp.control.valid = false
	a.lastAdvance = now
	s.acknowledged(p)
	if ps.samples.n == 0 && ps.cum >= ps.elicitEnd {
		a.unacked = false
	} else if ps.samples.n != 0 {
		a.unacked, a.oldestAt = true, ps.samples.at(0).sent
	}
	if a.placementWait {
		// A partial ACK can advance the oldest write without lifting pacing.
		if a.unacked {
			s.armPathDeadline(p, pathPlacement)
		} else {
			s.wakeAllWriters()
		}
	}
	if delivered && a.health.send.running {
		a.deliveryAt, a.deliveryGen, a.deliveryCost = now, a.health.send.generation, s.provenCost(p)
	}
	if a.out == OutSuspect {
		a.recoveryAcked = true
		s.tryRecoverPipe(p)
	}
	if a.awaitingProof && p.availableForService() && !a.topologyOut {
		// An ACK for a pre-stall write can leave this path idle
		// without proving service. Probe it as we would an idle sibling.
		s.refreshPathTopology()
		if a.awaitingProof {
			s.probeIdleSibling(p)
		}
		s.checkTakeover()
		s.checkResumed()
	}
	s.revalAcked(p)
	s.penaltyAcked(p)
	s.armPathDeadline(p, pathStall)
	s.armPathDeadline(p, pathDrain)
	s.armPathDeadline(p, pathProbe)
	s.mpLaneAdvanced(p, ol)
}

// tryRecoverPipe runs on both cumulative ACK progress and writer release.
// An idle control lane can refuse writes even when no bytes are waiting
// and the write stall clock is stopped.
func (s *Session) tryRecoverPipe(p *Pipe) {
	a := p.mp
	if a.out != OutSuspect || !a.recoveryAcked || p.out.lanes[0].stalled() {
		return
	}
	if _, _, stalled := s.writeStall(p); stalled {
		return
	}
	a.out = OutActive
	// Only a pipe that kept receiving proves its ACKs late. Otherwise the
	// stall was an outage and says nothing about the next one.
	if !a.stallQuiet && !s.inputPaused(p) {
		a.ackLags.add(ackLag{s.now.Sub(a.stallStart), s.now})
	}
	a.health.reason, a.returnEnd = HealthNone, p.out.snd.so
	s.askInput(p)
	s.startProbation(p)
	s.emitPipeState(p)
	if !a.returning {
		s.restoreRetained(p)
	}
	s.checkTakeover()
	s.checkResumed()
}

// mpLaneAdvanced runs after any lane of the pipe was acknowledged further.
func (s *Session) mpLaneAdvanced(p *Pipe, ol *outLane) {
	p.path().provenLow(s.now)
	if ol.lane == 0 {
		s.pingsAcked(p)
	}
	s.wakePrefix()
	if p.mp.out == OutDraining {
		s.checkDrain(p)
	}
	s.checkKeepaliveSettled(p)
}

// joinConfirmed runs when a local join becomes ACTIVE.
func (s *Session) joinConfirmed(p *Pipe) {
	a := p.mp
	a.liveAt = s.now
	s.drawProbe(a, p, false)
	s.mp.lastJoinRefused = false
	if a.attachedAt > s.mp.backoffAt {
		a.endsBackoff = true
		s.mp.backoffJoins++
	}
	s.startProbation(p)
	if len(a.statusQ) > 1 {
		// Only the latest request made while JOINING is sent.
		a.statusQ = append(a.statusQ[:0], a.statusQ[len(a.statusQ)-1])
	}
	s.checkTakeover()
	s.emitPipeState(p)
	s.checkResumed()
	s.keepaliveJoined(p)
}

// onPipeFrame processes PIPE_PING, PIPE_ABANDON and PIPE_STATUS.
func (s *Session) onPipeFrame(p *Pipe, f *wire.Frame) *wire.Error {
	m := s.mp
	switch f.Kind {
	case wire.KindPipePing:
		s.charge() // every PIPE_PING
		s.ack.immediate = true
		if p.mp != nil && s.answersOnPair(p) {
			if p.mp.replyAck != nil {
				p.mp.replyAck.again = true
			}
			m.pairAcks.add(p)
		} else {
			s.ack.pairless = true
		}
		s.wakeAllWriters()
	case wire.KindPipeAbandon:
		q := s.pipe(f.PipeID)
		if q == nil {
			if s.ownParity(f.PipeID) {
				if f.PipeID >= m.nextID {
					return wire.NewError(wire.ProtocolViolation, "PIPE_ABANDON for an untaken pipe ID", "pipe", f.PipeID)
				}
				return nil
			}
			if s.inReplayWindow(f.PipeID) && !m.idRetired(f.PipeID) {
				s.prepareAdditional().bits[f.PipeID] = true
				m.pendAbandon[f.PipeID] = pendingAbandon{code: wire.PipeFailed}
				s.wakeAllWriters()
			}
			return nil
		}
		if !s.Established() {
			// Losing the bootstrap pair cannot create a resumable session.
			s.closeWith(&SessionError{Kind: ClosePipesLost}, nil)
			return nil
		}
		s.peerAbandon(q, f.Code)
	case wire.KindPipeStatus:
		return s.onPipeStatus(f)
	case wire.KindPadding, wire.KindStream, wire.KindResetStream, wire.KindResetStreamAt,
		wire.KindStopSending, wire.KindMaxData, wire.KindMaxStreamData, wire.KindMaxStreams,
		wire.KindDataBlocked, wire.KindStreamDataBlocked, wire.KindStreamsBlocked, wire.KindClose,
		wire.KindDatagram, wire.KindDatagramAck, wire.KindTransportParams, wire.KindPing, wire.KindGoAway,
		wire.KindPriorityUpdate, wire.KindPipeAck, wire.KindPipeLane, wire.KindSessionEpoch, wire.KindPipeQuality:
		// Not a pipe frame; dispatch routes only the three above here.
	}
	return nil
}
