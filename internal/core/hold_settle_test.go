package core

import (
	"errors"
	"slices"
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// settledEvents counts and clears the EvPipeHoldSettled events of p.
func settledEvents(s *Session, p *Pipe) int {
	n := 0
	for e, ok := s.PollEvent(); ok; e, ok = s.PollEvent() {
		if e.Kind == EvPipeHoldSettled && e.Pipe == p.id {
			n++
		}
	}
	return n
}

// ackAll acknowledges everything sent on p's lane 0, the PIPE_ACK arriving
// on via.
func ackAll(t *testing.T, s *Session, p, via *Pipe) {
	t.Helper()
	ol := p.out.lanes[0]
	if err := s.mpAckEntry(wire.AckEntry{PipeID: p.id, Position: ol.pos}, s.now, via); err != nil {
		t.Fatal(err)
	}
}

func holdSettled(t *testing.T, s *Session, p *Pipe) bool {
	t.Helper()
	_, settled, err := s.HoldSettled(p.id, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	return settled
}

// A hold set at run time settles when the peer acknowledges its
// PIPE_STATUS, the acknowledgement arriving on another pipe; it is
// reported once, and waiters are woken.
func TestHoldSettlesOnStatusAck(t *testing.T) {
	s, a, p := heldPipes(t)
	hold(t, s, p, true)
	sig := NewSignal()
	if _, settled, err := s.HoldSettled(p.id, 0, sig); err != nil || settled {
		t.Fatalf("before the acknowledgement: settled %v, %v", settled, err)
	}
	kinds, _ := pollAll(t, s, p)
	if !slices.Contains(kinds, wire.KindPipeStatus) {
		t.Fatalf("no PIPE_STATUS on the held pipe: %v", kinds)
	}
	if holdSettled(t, s, p) {
		t.Fatal("settled before the peer acknowledged")
	}
	ackAll(t, s, p, a)
	if !holdSettled(t, s, p) {
		t.Fatal("not settled after the acknowledgement")
	}
	if !sig.queued {
		t.Fatal("the waiter was not woken")
	}
	if n := settledEvents(s, p); n != 1 {
		t.Fatalf("%d EvPipeHoldSettled, want 1", n)
	}
	if pi, _ := s.PipeInfo(p.id); !pi.HoldSettled {
		t.Fatal("PipeInfo.HoldSettled false")
	}
	// Another acknowledgement changes nothing.
	ackAll(t, s, p, a)
	if n := settledEvents(s, p); n != 0 {
		t.Fatalf("%d more EvPipeHoldSettled", n)
	}
}

// Stream data in flight on the pipe holds the settling back until it is
// acknowledged, or reinjected.
func TestHoldSettlesAfterInFlightData(t *testing.T) {
	for _, reinject := range []bool{false, true} {
		s, a, p := heldPipes(t)
		ol := p.out.lanes[0]
		ol.pos += 100
		ol.log = append(ol.log, retained{end: ol.pos, d: frameDesc{kind: dStream, id: 1, n: 100}})
		hold(t, s, p, true)
		// The PIPE_STATUS goes on the serving pipe, which the peer
		// acknowledges.
		if kinds, _ := pollAll(t, s, a); !slices.Contains(kinds, wire.KindPipeStatus) {
			t.Fatalf("no PIPE_STATUS on the serving pipe: %v", kinds)
		}
		ackAll(t, s, a, a)
		if p.mp.keepaliveSettled || !p.mp.keepalivePeerApplied {
			t.Fatalf("reinject %v: data in flight: settled %v, applied %v", reinject, p.mp.keepaliveSettled, p.mp.keepalivePeerApplied)
		}
		if reinject {
			s.reinjectPipe(p)
		} else {
			ackAll(t, s, p, a)
		}
		if !p.mp.keepaliveSettled {
			t.Fatalf("reinject %v: not settled", reinject)
		}
	}
}

// Without an inbound direction, or with it ended, the peer has nothing to
// stop: the hold settles at once.
func TestHoldSettlesWithoutPeerOutbound(t *testing.T) {
	s, _, p := heldPipes(t)
	p.in = nil
	hold(t, s, p, true)
	if !holdSettled(t, s, p) || settledEvents(s, p) != 1 {
		t.Fatal("a hold without inbound did not settle at once")
	}

	s, _, p = heldPipes(t)
	hold(t, s, p, true)
	if holdSettled(t, s, p) {
		t.Fatal("settled without the peer")
	}
	p.mp.in = InEnded
	s.checkKeepaliveSettled(p)
	if !holdSettled(t, s, p) {
		t.Fatal("a hold whose inbound ended did not settle")
	}
}

// A join held from its Hello settles when it is confirmed; a hold set while
// joining after the Hello waits for its PIPE_STATUS.
func TestHoldSettlesOnHeldJoin(t *testing.T) {
	s, _, p := heldPipes(t)
	a := p.mp
	a.keepaliveLocal = true
	a.enterKeepalive()
	a.hs = true
	s.joinConfirmed(p)
	if !a.keepaliveSettled {
		t.Fatal("a confirmed held join did not settle")
	}

	s, _, p = heldPipes(t)
	a = p.mp
	a.hs = true
	hold(t, s, p, true)
	a.hs = false
	s.joinConfirmed(p)
	if a.keepaliveSettled || a.keepalivePeerApplied {
		t.Fatal("a hold set while joining settled on the confirmation")
	}
}

// Only the local hold settles; the peer's alone is no local hold.
func TestHoldPeerOnlyNotSettled(t *testing.T) {
	s, _, p := heldPipes(t)
	p.in = nil
	peerStatus(t, s, p, 1, wire.PipeStatusHeld, 0)
	if _, _, err := s.HoldSettled(p.id, 0, nil); !errors.Is(err, ErrPipeNotHeld) {
		t.Fatalf("peer hold only: %v", err)
	}
	if p.mp.keepaliveSettled || settledEvents(s, p) != 0 {
		t.Fatal("the peer's hold settled locally")
	}
}

// A release, even followed by a new hold, ends the wait of the earlier
// generation with ErrPipeNotHeld; the new hold settles anew.
func TestHoldReleaseEndsWait(t *testing.T) {
	s, _, p := heldPipes(t)
	hold(t, s, p, true)
	sig := NewSignal()
	gen, _, err := s.HoldSettled(p.id, 0, sig)
	if err != nil {
		t.Fatal(err)
	}
	hold(t, s, p, false)
	if !sig.queued {
		t.Fatal("the release woke no waiter")
	}
	hold(t, s, p, true)
	if _, _, err := s.HoldSettled(p.id, gen, nil); !errors.Is(err, ErrPipeNotHeld) {
		t.Fatalf("after release and hold: %v", err)
	}
	// An acknowledgement of the first hold's PIPE_STATUS does not settle the
	// second one.
	p.mp.statusQ = nil
	s.keepaliveStatusAcked(p, p.mp.keepaliveStatusSeq-1)
	if p.mp.keepalivePeerApplied {
		t.Fatal("an older PIPE_STATUS applied the new hold")
	}
	s.keepaliveStatusAcked(p, p.mp.keepaliveStatusSeq)
	if !p.mp.keepaliveSettled {
		t.Fatal("the new hold did not settle")
	}
	hold(t, s, p, false)
	if p.mp.keepaliveSettled {
		t.Fatal("a released hold stays settled")
	}
	if _, _, err := s.HoldSettled(p.id, 0, nil); !errors.Is(err, ErrPipeNotHeld) {
		t.Fatalf("released: %v", err)
	}
}

// A failure ends the wait with ErrPipeGone and clears the settled state.
func TestHoldFailureEndsWait(t *testing.T) {
	s, _, p := heldPipes(t)
	p.in = nil
	hold(t, s, p, true)
	sig := NewSignal()
	gen, settled, err := s.HoldSettled(p.id, 0, sig)
	if err != nil || !settled {
		t.Fatalf("settled %v, %v", settled, err)
	}
	s.failPipe(p, wire.PipeFailed, nil)
	if p.mp.keepaliveSettled {
		t.Fatal("a failed pipe stays settled")
	}
	if _, _, err := s.HoldSettled(p.id, gen, nil); !errors.Is(err, ErrPipeGone) {
		t.Fatalf("failed: %v", err)
	}

	// The waiter of an unsettled hold is woken by the failure.
	s, _, p = heldPipes(t)
	hold(t, s, p, true)
	sig = NewSignal()
	if _, _, err := s.HoldSettled(p.id, 0, sig); err != nil {
		t.Fatal(err)
	}
	s.failPipe(p, wire.PipeFailed, nil)
	if !sig.queued || settledEvents(s, p) != 0 {
		t.Fatal("failure: waiter not woken, or a settled event")
	}
}

// A hold persists through a suspension; after the resumption it settles
// only once the peer has applied it again.
func TestHoldResettlesAfterResume(t *testing.T) {
	s, a, p := heldPipes(t)
	s.feat.Resume = true
	hold(t, s, p, true)
	pollAll(t, s, p)
	ackAll(t, s, p, p)
	if !p.mp.keepaliveSettled {
		t.Fatal("not settled before the suspension")
	}
	seq := p.mp.statusSeq
	hold(t, s, a, true)
	if s.state != StateSuspended {
		t.Fatalf("state %v, want suspended", s.state)
	}
	if !p.mp.keepaliveSettled {
		t.Fatal("the suspension cleared the settled hold")
	}
	settledEvents(s, p)
	hold(t, s, a, false)
	if s.state != StateActive {
		t.Fatalf("state %v after the release", s.state)
	}
	if p.mp.keepaliveSettled || p.mp.keepalivePeerApplied || p.mp.statusSeq == seq || p.mp.keepaliveStatusSeq != p.mp.statusSeq {
		t.Fatalf("after resume: settled %v, applied %v, status %d (was %d)", p.mp.keepaliveSettled, p.mp.keepalivePeerApplied, p.mp.statusSeq, seq)
	}
	pollAll(t, s, p)
	ackAll(t, s, p, p)
	if !p.mp.keepaliveSettled || settledEvents(s, p) != 1 {
		t.Fatal("not settled again after the resumption")
	}
}

// Every entry of the "on its way out" list fails the settled wait and
// wakes its waiters, a closed outbound half and a discarded peer
// attachment included.
func TestHoldSettleEndingList(t *testing.T) {
	for name, end := range map[string]func(s *Session, p *Pipe){
		"closed":        func(_ *Session, p *Pipe) { p.mp.out = OutClosed },
		"peerDiscarded": func(_ *Session, p *Pipe) { p.mp.peer = peerDiscarded },
	} {
		t.Run(name, func(t *testing.T) {
			s, a, p := heldPipes(t)
			hold(t, s, p, true)
			pollAll(t, s, p)
			ackAll(t, s, p, a)
			if !holdSettled(t, s, p) {
				t.Fatal("not settled")
			}
			end(s, p)
			if _, _, err := s.HoldSettled(p.id, 0, nil); !errors.Is(err, ErrPipeGone) {
				t.Fatalf("HoldSettled after %s: %v, want ErrPipeGone", name, err)
			}
		})
	}
}
