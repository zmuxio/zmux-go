package core

import "github.com/zmuxio/zmux-go/internal/wire"

// earlyState holds data sent under remembered plain QMux parameters.
type earlyState struct {
	assumed wire.Params
	sentAny bool // early STREAM frames were sent
	// carrier: the early streams travel in carrier early data (TLS 1.3 or
	// QUIC 0-RTT); every send stays provisional, and its data retained,
	// until the carrier accepted it or it was re-issued after the peer's
	// parameters.
	carrier bool
}

// holdSends reports whether sent stream data must be kept: carrier early
// data the carrier has not accepted yet.
func (s *Session) holdSends() bool { return s.early != nil && s.early.carrier || s.earlyHold != nil }

// earlyHold is a hold of the provisional sends once the early flight left
// s.early: waiting for the carrier's verdict, or (restart) for the peer's
// parameters after a rejected carrier restarted them, with the set they
// were made under when any went out.
type earlyHold struct {
	assumed wire.Params
	check   bool // a restart's: the re-issued sends took identifiers and preambles under assumed
}

// CarrierEarlyAccepted reports the carrier's verdict "accepted": the early
// sends are final.
func (s *Session) CarrierEarlyAccepted() {
	s.earlyHold, s.earlyAccepted = nil, true
	s.finishEarlyShape(true)
	if s.early != nil {
		s.early.carrier = false
	}
	s.releaseProvisional()
}

// releaseProvisional releases the data that provisional sends retained.
func (s *Session) releaseProvisional() {
	if s.holdSends() || s.feat.Multipath {
		return
	}
	for _, st := range s.streams {
		if !st.local || !st.hasS {
			continue
		}
		sp := &st.snd
		sp.q.release(min64(sp.sent, sp.q.end))
		s.syncUnsent(st)
		s.sendChanged(st)
		if sp.resetSent {
			s.sendTerminal(st, sendResetRecvd)
		} else if sp.finSent && sp.state == sendDataSent && !sp.reset {
			s.sendTerminal(st, sendDataRecvd)
		}
	}
}

// EarlyDiscarded records that the carrier discarded what pipe 0 wrote
// (a rejected first flight) when no restart follows: the parameters lead
// pipe 0's next record again, so that a CONNECTION_CLOSE written there is
// one the peer can read. Nothing changes once the peer's parameters
// arrived (the peer saw the flight).
func (s *Session) EarlyDiscarded() {
	s.finishEarlyShape(false)
	p := s.pipe(0)
	if p == nil || s.hasPeer() || p.out == nil {
		return
	}
	if l := p.out.lane(0); l != nil {
		s.exchange = awaitingBoth
		l.tpSent = false
		s.wakePipe(p)
	}
}

// RestartEarly restarts the bootstrap pipe after the carrier rejected its
// early data, on the byte stream the restart hook returned:
// QX_TRANSPORT_PARAMETERS first, and the early streams' data,
// FIN bits and resets after the peer's parameters. Nothing of the early
// carrier reached the peer. It reports false if establishment has ended
// or expired, the peer already sent parameters or pipe 0 is gone. The
// restart keeps the original handshake deadline.
func (s *Session) RestartEarly(info CarrierInfo, sig *WriteSignal, replaced bool, now Time) bool {
	s.SetNow(now)
	p := s.pipe(0)
	if s.state != StateEstablishing || s.expireHandshake() || p == nil || s.hasPeer() {
		return false
	}
	if replaced {
		p.conn, p.chSig = nil, nil
		s.expireDatagramPath(p)
		s.unbindDatagramChannel(p)
	} else if p.out != nil {
		if lane := p.out.lane(0); lane != nil {
			old := lane.info.CarrierIdentity
			if old != nil && info.CarrierIdentity != nil && old != info.CarrierIdentity {
				s.expireDatagramPath(p)
				s.unbindDatagramChannel(p)
			}
		}
	}
	// The restart continues the attachment's accounts: what the rejected
	// flight spent is not restored.
	s.exchange = awaitingBoth
	p.out = &outDir{lanes: []*outLane{{info: info, confirmed: true}}, sig: sig}
	p.out.offerLanes(info.Lanes)
	p.in = &inDir{lanes: []*inLane{{info: info.inbound(), expectTP: true}}}
	s.finishEarlyShape(false)
	s.conn.sent = 0
	for i := range s.loc {
		s.loc[i].announced = 0
	}
	// The early sends are re-issued after the peer's parameters, with the
	// identifiers and preambles they took under the assumed set.
	h := &earlyHold{}
	if e := s.early; e != nil && e.sentAny {
		h.assumed, h.check = e.assumed, true
	}
	s.earlyHold = h
	s.early = nil
	s.peer = wire.Params{}
	s.conn.sendMax = 0
	for _, st := range s.streams {
		if !st.local || !st.hasS {
			continue
		}
		sp := &st.snd
		sp.sent = 0
		sp.finSent = false
		sp.maxData = 0
		s.syncUnsent(st)
		if sp.state == sendDataSent {
			sp.state = sendSend
		}
		// Not opened any more: the re-issue carries the opening frame
		// again; queued control frames do not wait for it (ctlWaits).
		st.opened = false
		if sp.reset {
			sp.resetSent = false
			s.queueCtl(st, ctlReset)
		}
		if x := st.ext; x != nil && x.reqPrio {
			// A PRIORITY_UPDATE written on the early carrier goes again.
			s.queueCtl(st, ctlPrio)
		}
		if r := &st.rcv; st.hasR {
			// Nothing of the early carrier reached the peer: a
			// STOP_SENDING or window update in it goes again.
			if r.stopped && r.stopSent {
				r.stopSent = false
				s.queueCtl(st, ctlStop)
			}
			if r.adv > s.cfg.Local.MaxStreamDataBidiLoc {
				st.forceMSD = true
				s.queueCtl(st, ctlMaxStreamData)
			}
		}
		s.sched.ensure(st)
	}
	s.wakePipe(p)
	return true
}

// earlyAllowed: the role must not depend on the peer.
func (s *Session) earlyAllowed() bool {
	l := &s.cfg.Local
	return s.cfg.Role != RoleAuto && (l.Has&wire.HasRole == 0 || l.Role != wire.RoleAuto)
}

// startEarly installs the assumed set before establishment.
func (s *Session) startEarly(assumed wire.Params) {
	s.early = &earlyState{assumed: assumed, carrier: true}
	s.peer = assumed
	s.conn.sendMax = assumed.InitialMaxData
	s.loc[0].limit, s.loc[1].limit = assumed.MaxStreamsBidi, assumed.MaxStreamsUni
}

// earlyActive reports whether early data may be sent now.
func (s *Session) earlyActive() bool { return s.early != nil && !s.hasPeer() }

func (s *Session) earlyWants() bool { return s.dataPending(nil, nil, nil) }

// writeEarly writes the plain QMux STREAM data in a carrier's 0-RTT.
func (s *Session) writeEarly(w *recWriter) { s.writeScheduledData(w, nil, nil, nil, nil) }

// earlyOutcome decides the fate of early data when the peer's parameters
// arrive.
func (s *Session) earlyOutcome() *wire.Error {
	e := s.early
	p := &s.peer
	if h := s.earlyHold; e == nil && h != nil {
		// Re-issued after a rejection: what follows the peer's
		// parameters is final, once they admit what the sends assumed.
		s.earlyHold = nil
		if h.check && (p.IsZmux() || assumedBelow(&h.assumed, p)) {
			return wire.ErrParam("peer parameters below the assumed set")
		}
		s.earlyAdopt()
		return nil
	}
	if e == nil {
		return nil
	}
	if e.carrier {
		// Carrier early data: the carrier's verdict decides; the
		// remembered parameters only bound what was sent.
		e.carrier = false
		if !s.earlyAccepted {
			s.earlyHold = &earlyHold{} // the verdict still decides
		}
	}
	if !e.sentAny {
		s.early = nil
		s.earlyAdopt()
		return nil
	}
	if p.IsZmux() {
		return wire.ErrParam("plain QMux early data sent to a zmux peer")
	}
	s.early = nil
	if assumedBelow(&e.assumed, p) {
		return wire.ErrParam("peer parameters below the assumed set")
	}
	s.earlyAdopt()
	return nil
}

// assumedBelow reports whether the peer's parameters p admit less than the
// set a the early sends assumed.
func assumedBelow(a, p *wire.Params) bool {
	below := p.InitialMaxData < a.InitialMaxData || p.MaxStreamsBidi < a.MaxStreamsBidi ||
		p.MaxStreamDataBidiRem < a.MaxStreamDataBidiRem || p.MaxRecordSize < a.MaxRecordSize ||
		p.MaxStreamsUni < a.MaxStreamsUni || p.MaxStreamDataUni < a.MaxStreamDataUni
	if a.Has&wire.HasPreamble != 0 && (p.Has&wire.HasPreamble == 0 || p.Preamble < a.Preamble) {
		below = true
	}
	if a.Has&wire.HasPipeAck != 0 && p.Has&wire.HasPipeAck == 0 ||
		a.Has&wire.HasAckTime != 0 && p.Has&wire.HasAckTime == 0 ||
		a.Has&wire.HasResetAt != 0 && p.Has&wire.HasResetAt == 0 {
		below = true
	}
	return below
}

// earlyAdopt raises the early streams' credit to the peer's values.
func (s *Session) earlyAdopt() {
	for _, st := range s.streams {
		if st.local && st.hasS {
			v := s.peer.MaxStreamDataUni
			if st.bidi {
				v = s.peer.MaxStreamDataBidiRem
			}
			if v > st.snd.maxData {
				st.snd.maxData = v
				s.syncCredit(st)
				s.sched.ensure(st)
				s.sendChanged(st)
			}
		}
	}
}

// CarrierEarlyIn marks a server whose bootstrap carrier accepted carrier
// early data: streams the peer opens are replayable until the carrier's
// handshake completes (CarrierHandshakeDone). plainQMux is the carrier's
// evidence that it bound that early data to a plain QMux resumption
// context; without it the context is unknown.
func (s *Session) CarrierEarlyIn(plainQMux bool) {
	s.carrierEarlyIn, s.earlyPlainContext = true, plainQMux
}

// earlyFrameAllowed is the one rule for every frame of carrier early data:
// the handshake frames go as usual; an application
// frame needs the carrier's plain QMux evidence, a plain QMux peer, and
// must be STREAM.
func (s *Session) earlyFrameAllowed(k wire.Kind) bool {
	switch k {
	case wire.KindTransportParams, wire.KindPadding, wire.KindPing, wire.KindClose:
		return true
	case wire.KindStream:
		return s.earlyPlainContext && !s.peerZmux
	default:
		return false
	}
}

// CarrierHandshakeDone ends the replayable period: streams opened later
// are not replayable, while a stream that arrived in early data stays so
// (its request may have been repeated whatever followed).
func (s *Session) CarrierHandshakeDone() { s.carrierEarlyIn = false }

// CarrierHandshakeFailed ends a session whose bootstrap carrier failed its
// handshake before completion: the carrier is closed without CONNECTION_CLOSE and
// the session ends with the local reason HANDSHAKE_FAILED. It does nothing
// once the peer's parameters were processed, which needs a complete
// carrier.
func (s *Session) CarrierHandshakeFailed(now Time, cause error) {
	s.SetNow(now)
	if s.hasPeer() || s.state >= StateClosing {
		return
	}
	s.closeWith(&SessionError{Kind: CloseHandshakeFailed, Cause: cause}, nil)
}
