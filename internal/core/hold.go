package core

import (
	"slices"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// Held attachments: an attachment held by
// either end stays joined and probed but carries only the frames of
// sendHeldAllowed (holdAdmits, the one gate). A held pipe is live but not
// serving: it counts for no coverage, tier, suspension exit
// or session liveness.

// HoldSource is the set of ends holding an attachment.
type HoldSource uint8

const (
	HoldLocal HoldSource = 1 << iota
	HoldPeer
)

// heldBy is the set of ends holding a.
func (a *attach) heldBy() HoldSource {
	var h HoldSource
	if a.keepaliveLocal {
		h |= HoldLocal
	}
	if a.keepalivePeer {
		h |= HoldPeer
	}
	return h
}

// heldProbe is the probe interval of a held outbound direction:
// StandbyProbe whether or not the session is busy, and its default when
// standby probing is turned off (a hold keeps its evidence).
func (s *Session) heldProbe() Duration {
	if sp := s.cfg.StandbyProbe; sp > 0 {
		return sp
	}
	return Second
}

// holdChanged follows a change of p's hold, given the values before it:
// placement, probing and session liveness are evaluated again in the
// owner step that applied the change.
func (s *Session) holdChanged(p *Pipe, wasHeld, wasLocal, wasPeer bool) {
	a := p.mp
	if a == nil || a.retired {
		return
	}
	held := a.keepaliveOnly()
	if held != wasHeld {
		s.pathChange()
	}
	if held && !wasHeld {
		s.dropCopies(p)
	}
	switch {
	case a.keepaliveLocal && !wasLocal:
		a.enterKeepalive()
	case !a.keepaliveLocal && wasLocal:
		s.unsettleKeepalive(p)
	}
	if held != wasHeld {
		s.mp.stateGen++
		s.refreshPathTopology()
		s.syncPipeHealth(p)
		// The hold changes the member's coverage even where it leaves the
		// pipe's health as it was, as on a receive-only pipe.
		s.memberHealthChanged(p.member, false, false, nil)
		s.capacityChanged()
		s.checkTakeover()
	}
	if a.keepaliveLocal != wasLocal || a.keepalivePeer != wasPeer {
		s.emit(Event{Kind: EvPipeHold, Pipe: p.id, Saturated: held, Code: uint64(a.heldBy())})
	}
	s.refreshPathDeadlines(p)
	s.refreshProbeDeadlines()
	s.checkLastPipe(nil)
	s.checkResumed()
	s.checkKeepaliveSettled(p)
	s.wakeAllWriters()
}

// Settled holds: the local hold of an attachment has settled once the peer
// applied it and every stream record sent on the pipe was acknowledged or
// reinjected (unackedStream); the peer then sends nothing new on it. The
// peer applied it when it acknowledged the PIPE_STATUS carrying it (or a
// later one), when a join held from its Hello was confirmed, or when the
// attachment has no inbound direction left (no peer outbound to stop).
// checkKeepaliveSettled is the one evaluation, run wherever an input
// changes. Nothing is reinjected for it: data in flight settles through
// the acknowledgements or the suspect and failure paths.

// enterKeepalive starts a new local hold: one more generation, carried by
// the latest PIPE_STATUS (or by the Hello of a join, statusSeq still 0).
func (a *attach) enterKeepalive() {
	a.keepaliveGen++
	a.keepaliveStatusSeq = a.statusSeq
	a.keepalivePeerApplied, a.keepaliveSettled = false, false
}

// unsettleKeepalive clears the settling of p's hold and wakes its
// waiters: the hold was released, or the attachment is going away.
func (s *Session) unsettleKeepalive(p *Pipe) {
	a := p.mp
	a.keepalivePeerApplied, a.keepaliveSettled = false, false
	s.wakeKeepalive(a)
}

func (s *Session) wakeKeepalive(a *attach) {
	for _, w := range a.keepaliveWaiters {
		s.wake(w)
	}
	a.keepaliveWaiters = nil
}

// keepaliveEnding reports an attachment on its way out, the one list
// of held attachments: retired, draining, its outbound half failed or
// ended (closed), an ABANDON sent, received or queued, or the peer's
// attachment discarded. Its hold settles no more.
func (s *Session) keepaliveEnding(p *Pipe) bool {
	a := p.mp
	return a.retired || a.draining || a.out == OutFailed || a.out == OutClosed || a.abandonSent || a.abandonRecv ||
		a.peer == peerDiscarded || s.mp.abandonQ.contains(p)
}

// checkKeepaliveSettled settles p's local hold once its conditions hold.
func (s *Session) checkKeepaliveSettled(p *Pipe) {
	a := p.mp
	if a == nil || !a.keepaliveLocal || a.keepaliveSettled || s.keepaliveEnding(p) {
		return
	}
	if p.in == nil || a.in == InEnded {
		a.keepalivePeerApplied = true
	}
	if !a.keepalivePeerApplied || unackedStream(p) {
		return
	}
	a.keepaliveSettled = true
	s.emit(Event{Kind: EvPipeHoldSettled, Pipe: p.id, Code: uint64(a.heldBy())})
	s.wakeKeepalive(a)
}

// keepaliveStatusAcked follows the acknowledgement of p's PIPE_STATUS seq:
// the peer applied the hold that status or an earlier one carried.
func (s *Session) keepaliveStatusAcked(p *Pipe, seq uint64) {
	a := p.mp
	if a == nil || !a.keepaliveLocal || seq < a.keepaliveStatusSeq {
		return
	}
	a.keepalivePeerApplied = true
	s.checkKeepaliveSettled(p)
}

// keepaliveJoined follows the confirmation of a local join: a hold its
// Hello carried is applied by the peer.
func (s *Session) keepaliveJoined(p *Pipe) {
	a := p.mp
	if a.keepaliveLocal && a.keepaliveStatusSeq == 0 {
		a.keepalivePeerApplied = true
	}
	s.checkKeepaliveSettled(p)
}

// keepaliveEnded clears the settling of an attachment going away and wakes
// its waiters.
func (s *Session) keepaliveEnded(p *Pipe) {
	if p.mp != nil {
		s.unsettleKeepalive(p)
	}
}

// keepaliveResumed evaluates every local hold again after a suspension
// ended, conclusions from before it not carried over: the peer applies
// the hold anew through a new PIPE_STATUS.
func (s *Session) keepaliveResumed() {
	for _, p := range s.pipes {
		a := p.mp
		if a == nil || !a.keepaliveLocal || s.keepaliveEnding(p) {
			continue
		}
		a.keepalivePeerApplied, a.keepaliveSettled = false, false
		if p.in != nil && a.in != InEnded {
			s.requestStatus(p)
			a.keepaliveStatusSeq = a.statusSeq
		}
		s.checkKeepaliveSettled(p)
	}
}

// HoldSettled reports whether the local hold of attachment id settled.
// gen is the generation of the hold the caller waits for, 0 on its first
// call; the result is the current one. A hold not in force, or of another
// generation, is ErrPipeNotHeld; an attachment that failed, is going away
// or is unknown, or a session that ended, is ErrPipeGone. While unsettled
// sig is registered and woken at the next change.
func (s *Session) HoldSettled(id, gen uint64, sig *Signal) (uint64, bool, error) {
	p := s.pipe(id)
	if s.err != nil || p == nil || p.mp != nil && s.keepaliveEnding(p) {
		return 0, false, ErrPipeGone
	}
	a := p.mp
	if a == nil || !a.keepaliveLocal || gen != 0 && gen != a.keepaliveGen {
		return 0, false, ErrPipeNotHeld
	}
	if a.keepaliveSettled {
		return a.keepaliveGen, true, nil
	}
	if sig != nil && !slices.Contains(a.keepaliveWaiters, sig) {
		a.keepaliveWaiters = append(a.keepaliveWaiters, sig)
	}
	return a.keepaliveGen, false, nil
}

// CancelHoldWait removes sig from the waiters of attachment id.
func (s *Session) CancelHoldWait(id uint64, sig *Signal) {
	if p := s.pipe(id); p != nil && p.mp != nil {
		p.mp.keepaliveWaiters = removeSig(p.mp.keepaliveWaiters, sig)
	}
}

// heldArrival counts a frame that arrived on a held attachment outside
// what a held direction carries: sent before the hold took effect at the
// peer, or in flight. It is processed as on any pipe.
func (s *Session) heldArrival(p *Pipe, f *wire.Frame) {
	if p == nil || p.mp == nil || !p.mp.keepaliveOnly() {
		return
	}
	if heldCarries(f, p.id) {
		return
	}
	s.pathStats().HeldArrivals++
}

// HeldAttachments counts the held attachments that are not retired.
func (s *Session) HeldAttachments() int {
	n := 0
	for _, p := range s.pipes {
		if p.mp != nil && !p.mp.retired && p.mp.keepaliveOnly() {
			n++
		}
	}
	return n
}

// heldCarries reports a frame a held direction of attachment id carries.
func heldCarries(f *wire.Frame, id uint64) bool {
	switch f.Kind {
	case wire.KindPadding, wire.KindPipePing, wire.KindPipeAck, wire.KindClose:
		return true
	case wire.KindPipeStatus, wire.KindPipeAbandon:
		return f.PipeID == id
	default:
		return false
	}
}
