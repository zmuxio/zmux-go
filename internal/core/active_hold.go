package core

import "github.com/zmuxio/zmux-go/internal/wire"

// The activation hold keeps a freshly attached inbound pipe without any
// I/O until the host's BeforeActive returns: a held Join pipe is neither
// sendable nor receivable for the scheduler, reinjection and the close
// (one predicate, gated), and its local timers do not run; a held bootstrap
// pipe writes only the record with the local transport parameters.

// holdState is the state of an activation hold.
// Presenting → Activating → Released | Failed are the only
// transitions; Released and Failed end the hold.
type holdState uint8

const (
	holdNone       holdState = iota // no hold, or the presentation was released without a hook
	holdPresenting                  // bootstrap only: the parameters unit alone may be written
	holdActivating                  // the hook runs: no record at all, CONNECTION_CLOSE included
	holdReleased                    // the hook succeeded: ordinary output
	holdFailed                      // the hook failed: no record, ever
)

// silent reports a state in which the carrier takes no record at all.
func (h holdState) silent() bool { return h == holdActivating || h == holdFailed }

// gated reports an attachment that takes no records: its Join handshake
// runs or its activation is held.
func (a *attach) gated() bool { return a.hs || a.hold.silent() }

// holdsActive reports whether p's output waits for the hold: the single
// predicate the scheduler, reinjection and the close writer use.
func (s *Session) holdsActive(p *Pipe) bool {
	if p.mp != nil && p.mp.hold.silent() {
		return true
	}
	if p.id != 0 || p.out == nil {
		return false
	}
	switch s.bootPhase {
	case holdActivating, holdFailed:
		// A close that became pending while the hook runs waits for
		// Released; after Failed nothing is ever written.
		return true
	case holdPresenting:
		// Presenting: CONNECTION_CLOSE follows the parameters at once.
		if s.closeNow() {
			return false
		}
		l := p.out.lane(0)
		return l == nil || l.tpSent
	case holdNone, holdReleased:
	}
	return false
}

// setBootPhase moves the bootstrap hold.
func (s *Session) setBootPhase(h holdState) { s.bootPhase = h }

// bootHeld reports a bootstrap hold in force: the parameters unit alone,
// or nothing, may be written on pipe 0.
func (s *Session) bootHeld() bool { return s.bootPhase == holdPresenting || s.bootPhase.silent() }

// closeNow reports a CONNECTION_CLOSE that goes before any further output.
func (s *Session) closeNow() bool { return s.closeFr.pending && !s.closeFr.waitLanes }

// HoldBootstrap makes pipe 0 write only its transport parameters until
// ReleaseActive. Call it before the pipe's first poll.
func (s *Session) HoldBootstrap() {
	if s.bootPhase == holdNone {
		s.setBootPhase(holdPresenting)
	}
}

// BootstrapActiveDue reports, once, that a held bootstrap pipe reached its
// activation point: the record with the local parameters was written and
// the peer's parameters were processed. It is the one Presenting →
// Activating transition: it fails, and the hook is not called, while a
// close is pending or the session is Closing or Closed; the close then
// follows the parameters as in Presenting. The hold is Activating from
// then until ReleaseActive or FailActive.
func (s *Session) BootstrapActiveDue() bool {
	if s.bootPhase != holdPresenting || !s.Established() || s.state >= StateClosing || s.closeFr.pending {
		return false
	}
	s.setBootPhase(holdActivating)
	return true
}

// ReleaseActive ends the hold of pipe, starting its local timers from now
// and waking its writer. It reports false when the pipe is no longer held
// and attached. A bootstrap close that became pending while the hook ran is
// written now, through the ordinary close path.
func (s *Session) ReleaseActive(pipe uint64) bool {
	p := s.pipe(pipe)
	if pipe == 0 && (s.bootPhase == holdPresenting || s.bootPhase == holdActivating) {
		if s.bootPhase == holdActivating {
			s.setBootPhase(holdReleased)
		} else {
			s.setBootPhase(holdNone)
		}
		if p == nil || s.state == StateClosed {
			return false
		}
		s.wakePipe(p)
		s.wakeAllWriters()
		return s.state < StateClosing
	}
	if p == nil || p.mp == nil || p.mp.hold != holdActivating {
		return false
	}
	a := p.mp
	a.hold = holdReleased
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
	s.checkTakeover()
	s.checkResumed()
	if p.out != nil {
		s.requestPoll(p.id, 0, p.out.sig)
	}
	s.wakeAllWriters()
	return true
}

// FailActive ends a held pipe as a local failure without writing on it,
// CONNECTION_CLOSE included: a Join pipe is retired, a held bootstrap ends
// the session at once with reason and its carrier is closed without a
// record.
func (s *Session) FailActive(pipe uint64, reason string) {
	if pipe == 0 && s.bootHeld() {
		s.setBootPhase(holdFailed)
		s.EndInternal(reason)
		return
	}
	p := s.pipe(pipe)
	if p == nil || p.mp == nil || p.mp.hold != holdActivating {
		return
	}
	p.mp.hold = holdFailed
	if !p.mp.retired {
		s.failPipe(p, wire.PipeFailed, ErrPipeAborted)
	}
}

// BootParamsWritten reports that a held bootstrap pipe's record with the
// local transport parameters was written to its carrier.
func (s *Session) BootParamsWritten() bool {
	return s.exchange == awaitingPeer || s.exchange == exchanged
}

// BootParamsPending reports a submitted record awaiting a receipt. The
// caller has already withdrawn any standalone offer still in planning.
func (s *Session) BootParamsPending() bool {
	if s.BootParamsWritten() || s.state >= StateClosing {
		return false
	}
	if s.pendingParams != nil {
		return true
	}
	p := s.pipe(0)
	if p == nil || p.out == nil || p.out.failed {
		return false
	}
	lane := p.out.lane(0)
	return lane != nil && lane.writing
}

// Discard releases an unstarted session and its shaping state immediately.
// The listener has already attempted any required close.
func (s *Session) Discard() {
	if s.state < StateClosing {
		s.closeSilently(&SessionError{Kind: CloseTransport, Code: wire.NoError}, false)
		return
	}
	s.finishClose()
}
