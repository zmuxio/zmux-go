package core

import "github.com/zmuxio/zmux-go/internal/wire"

// Held attachments (MULTIPATH.md Section 9.1): an attachment held by
// either end stays joined and probed but carries only the frames of
// sendHeldAllowed (holdAdmits, the one gate). A held pipe is live but not
// serving (Section 8.5): it counts for no coverage, tier, suspension exit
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
	if held && !wasHeld {
		s.dropCopies(p)
	}
	if held != wasHeld {
		s.mp.stateGen++
		s.refreshPathTopology()
		s.syncPipeHealth(p)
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
	s.wakeAllWriters()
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
	s.stats.HeldArrivals++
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

// HoldNegotiated reports whether zmux_pipe_hold is negotiated.
func (s *Session) HoldNegotiated() bool { return s.feat.Hold }

// heldCarries reports a frame a held direction of attachment id carries
// (MULTIPATH.md Section 9.1).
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
