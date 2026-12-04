package core

import "github.com/zmuxio/zmux-go/internal/wire"

// The activation hold keeps a freshly attached inbound pipe without any
// I/O until the host's BeforeActive returns: a held Join pipe is neither
// sendable nor receivable for the scheduler, reinjection and the close
// (one predicate, gated), and its local timers do not run; a held bootstrap
// pipe writes only the record with the local transport parameters.

// gated reports an attachment that takes no records: its Join handshake
// runs or its activation is held.
func (a *attach) gated() bool { return a.hs || a.activeHeld }

// holdsActive reports whether p's output waits for ReleaseActive.
func (s *Session) holdsActive(p *Pipe) bool {
	if p.mp != nil && p.mp.activeHeld {
		return true
	}
	// CONNECTION_CLOSE is never held: a pending close lets the bootstrap
	// pipe write it after the parameters.
	if p.id != 0 || !s.bootHeld || p.out == nil || s.closeNow() {
		return false
	}
	l := p.out.lane(0)
	return l == nil || l.tpSent
}

// closeNow reports a CONNECTION_CLOSE that goes before any further output.
func (s *Session) closeNow() bool { return s.closeFr.pending && !s.closeFr.waitLanes }

// HoldBootstrap makes pipe 0 write only its transport parameters until
// ReleaseActive. Call it before the pipe's first poll.
func (s *Session) HoldBootstrap() { s.bootHeld = true }

// BootstrapActiveDue reports, once, that a held bootstrap pipe reached its
// activation point: the record with the local parameters was written and
// the peer's parameters were processed.
func (s *Session) BootstrapActiveDue() bool {
	if !s.bootHeld || s.bootDue || !s.bootSetup || !s.peerSeen || s.state >= StateClosing {
		return false
	}
	s.bootDue = true
	return true
}

// ReleaseActive ends the hold of pipe, starting its local timers from now
// and waking its writer. It reports false when the pipe is no longer held
// and attached.
func (s *Session) ReleaseActive(pipe uint64) bool {
	p := s.pipe(pipe)
	if pipe == 0 && s.bootHeld {
		s.bootHeld = false
		if p == nil || s.state >= StateClosing {
			return false
		}
		s.wakePipe(p)
		s.wakeAllWriters()
		return true
	}
	if p == nil || p.mp == nil || !p.mp.activeHeld {
		return false
	}
	a := p.mp
	a.activeHeld = false
	if a.retired || s.state >= StateClosing {
		return false
	}
	a.liveAt, a.lastAdvance, a.lastRecord = s.now, s.now, s.now
	if a.needPing {
		a.pingSince = s.now
	}
	if p.out != nil {
		s.startProbation(p)
		s.startReinjectHold(p)
	}
	s.refreshPathDeadlines(p)
	s.emitPipeState(p)
	if a.keepalivePeer {
		s.emit(Event{Kind: EvPipeHold, Pipe: p.id, Saturated: true, Code: uint64(a.heldBy())})
	}
	if p.out != nil {
		s.requestPoll(p.id, 0, p.out.sig)
	}
	s.wakeAllWriters()
	return true
}

// FailActive ends a held pipe as a local failure without writing on it:
// a Join pipe is retired, a held bootstrap ends the session.
func (s *Session) FailActive(pipe uint64, reason string) {
	if pipe == 0 && s.bootHeld {
		s.FailInternal(reason)
		return
	}
	if p := s.pipe(pipe); p != nil && p.mp != nil && p.mp.activeHeld && !p.mp.retired {
		s.failPipe(p, wire.PipeFailed, ErrPipeAborted)
	}
}

// BootParamsWritten reports that a held bootstrap pipe's record with the
// local transport parameters was written to its carrier.
func (s *Session) BootParamsWritten() bool { return s.bootSetup }

// BootParamsPending reports whether the held bootstrap record can still
// be written. A failed outbound half cannot finish the presentation.
func (s *Session) BootParamsPending() bool {
	p := s.pipe(0)
	return !s.bootSetup && s.state < StateClosing && p != nil && p.out != nil && !p.out.failed
}

// Discard ends a session that never started, at once and without a
// CONNECTION_CLOSE: a listener's session whose carrier turned out to be
// another session's (a Join or a lane), or whose CONNECTION_CLOSE was
// handed to the carrier. Its reservations and its shaper
// are released.
func (s *Session) Discard() {
	if s.state < StateClosing {
		s.closeSilently(&SessionError{Kind: CloseTransport, Code: wire.NoError}, false)
		return
	}
	s.finishClose()
}
