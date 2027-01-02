package core

import (
	"fmt"
	"testing"

	"github.com/zmuxio/zmux-go/internal/join"
	"github.com/zmuxio/zmux-go/internal/wire"
)

func blockedJoinPair(t *testing.T, count int, resume bool) *cwSim {
	t.Helper()
	m := quietPair(t, count, resume, 0)
	for _, p := range m.end[0].pipes {
		m.link(0, p.id, 0).silent = true
		m.outageProbe(0, p.id)
	}
	m.run(500*Millisecond, func() bool { return false })
	return m
}

func startSlotJoin(t *testing.T, m *cwSim, mode join.Mode, refuse bool, named ...uint64) (uint64, *PeerJoin, []byte) {
	t.Helper()
	a, b := m.end[0], m.end[1]
	var binding []byte
	if mode == join.Bound {
		binding = make([]byte, join.BindingLen)
	}
	id, _, err := a.AddPipe(JoinOptions{Dir: 2, Mode: mode, Binding: binding, In: m.info, Out: m.info})
	if err != nil {
		t.Fatal(err)
	}
	if _, ready, err := a.JoinPrepare(id, nil); err != nil || !ready {
		t.Fatalf("prepare: %t, %v", ready, err)
	}
	hello, _, err := a.JoinHello(id, m.info.Framing, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	h, _, err := join.ParseHelloExact(hello, join.Message)
	if err != nil {
		t.Fatal(err)
	}
	pj, status := b.OpenHello(h, m.info.Framing, binding)
	if pj == nil || status != JoinAccepted {
		t.Fatal(status)
	}
	if len(named) > 0 {
		pj.pl.Replaces = named[0] + 1
	}
	reply, status, _ := b.ClaimHello(pj, Carrier{HasIn: true, HasOut: true, Refuse: refuse}, 0, len(hello), nil)
	if status != JoinRefused && status != JoinAccepted {
		t.Fatal(status)
	}
	return id, pj, reply
}

func TestReplacementRollback(t *testing.T) {
	for _, resume := range []bool{false, true} {
		for _, failure := range []string{"refuse", "lost-reply", "after-hello"} {
			t.Run(fmt.Sprintf("%s/resume=%t", failure, resume), func(t *testing.T) {
				m := blockedJoinPair(t, 1, resume)
				a, b := m.end[0], m.end[1]
				id, pj, reply := startSlotJoin(t, m, join.Sealed, failure == "refuse")
				switch failure {
				case "refuse":
					if r := a.VerifyReply(id, reply, m.now); r.Status != JoinDeclined {
						t.Fatal(r.Status)
					}
				case "lost-reply":
					a.mpHandleTimeout(a.pipe(id).mp.joinDeadline)
					m.now = a.Now()
					b.SetNow(m.now)
					b.DropPeerJoin(pj)
				case "after-hello":
					b.DropPeerJoin(pj)
					a.AbortUnconfirmed(id)
				}
				if a.ownGoing() != 1 || a.pipe(0) == nil || a.pipe(id) != nil || b.peerAttachments() != 1 || len(b.pendingPeers) != 0 {
					t.Errorf("reservation leaked or original evicted: own=%d peer=%d", a.ownGoing(), b.peerAttachments())
				}
				m.link(0, 0, 0).silent = false
				m.run(Second, func() bool { return false })
				for i, s := range m.end {
					if s.state != StateActive || s.pathStats().Suspensions != 0 || s.pipe(0) == nil || s.pipe(0).mp.out != OutActive {
						t.Fatalf("end %d: state %v, original did not recover", i, s.state)
					}
				}
			})
		}
	}
}

func TestReplacementSerializesHandshakes(t *testing.T) {
	m := blockedJoinPair(t, 1, false)
	a, b := m.end[0], m.end[1]
	id, pj, _ := startSlotJoin(t, m, join.Sealed, false)
	next, _, err := a.AddPipe(JoinOptions{Dir: 2, Mode: join.Sealed, In: m.info, Out: m.info})
	if err != nil {
		t.Fatal(err)
	}
	sig := NewSignal()
	defer sig.Leave()
	if _, ok, err := a.JoinPrepare(next, sig); ok || err != nil || a.pipe(id) == nil {
		t.Fatal("second attempt displaced an unconfirmed join")
	}
	b.DropPeerJoin(pj)
	a.FailJoin(id, errCWDead)
	if !sig.queued {
		t.Error("waiter not woken")
	}
	if _, ok, err := a.JoinPrepare(next, sig); !ok || err != nil {
		t.Fatal("slot not released")
	}
	a.FailJoin(next, errCWDead)
	if a.pipe(0) == nil || a.ownGoing() != 1 {
		t.Fatal("lost old pipe")
	}
}

func TestReplacementCommit(t *testing.T) {
	for _, mode := range []join.Mode{join.Sealed, join.Bound} {
		t.Run(fmt.Sprintf("mode=%d", mode), func(t *testing.T) {
			m := blockedJoinPair(t, 1, false)
			a := m.end[0]
			id, pj, reply := startSlotJoin(t, m, mode, false)
			defer m.end[1].DropPeerJoin(pj)
			if a.VerifyReply(id, reply, m.now).Status != JoinProven || a.pipe(0) == nil {
				t.Fatal("displaced before confirm")
			}
			if _, _, err := a.JoinConfirm(id, 0, nil); err != nil {
				t.Fatal(err)
			}
			if a.pipe(0) == nil || pj.pl.Replaces != 1 {
				t.Fatal("wrong commit phase")
			}
			if a.ActivateJoin(id, HandshakePayment{}) != JoinAccepted || a.pipe(0) == nil || a.ownGoing() != 1 {
				t.Fatal("old attachment lost before peer evidence")
			}
		})
	}
}

// A replacement covers both directions as soon as the peer shows that it
// has it, also when that news comes in on the old pipe.
func TestReplacementServesAtOnce(t *testing.T) {
	m := blockedJoinPair(t, 1, false)
	a := m.end[0]
	id, pj, reply := startSlotJoin(t, m, join.Sealed, false)
	confirmSlotPeer(t, m, id, pj, reply, JoinAccepted)
	if a.ActivateJoin(id, HandshakePayment{}) != JoinAccepted {
		t.Fatal("not activated")
	}
	if covered, _ := a.Coverage(nil); covered != DirectionReceive {
		t.Fatalf("covered %v before peer evidence", covered)
	}
	p := a.pipe(id)
	a.sawPeer(p)
	if covered, _ := a.directionCoverage(p); covered != DirectionBoth || a.pipe(0) != nil {
		t.Fatalf("covered %v, old pipe kept %t", covered, a.pipe(0) != nil)
	}
}

func TestReplacementRecheck(t *testing.T) {
	for _, failed := range []bool{false, true} {
		t.Run(fmt.Sprintf("failed=%t", failed), func(t *testing.T) {
			m := blockedJoinPair(t, 2, true)
			a, b := m.end[0], m.end[1]
			original, other := b.pipes[0], b.pipes[1]
			other.mp.lastRecord = m.now
			id, pj, reply := startSlotJoin(t, m, join.Sealed, false)
			if pj.pl.Replaces != original.id+1 {
				t.Fatal("unexpected target")
			}
			if a.VerifyReply(id, reply, m.now).Status != JoinProven {
				t.Fatal("reply")
			}
			confirm, _, err := a.JoinConfirm(id, 0, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, ok, err := pj.ReadConfirm(confirm); !ok || err != nil {
				t.Fatal(err)
			}
			original.mp.lastRecord = m.now.Add(Millisecond)
			victim, survivor := original, other
			if failed {
				b.failPipe(other, wire.PipeFailed, errCWDead)
				victim, survivor = other, original
			}
			if b.ConfirmJoin(pj, Carrier{HasIn: true, HasOut: true, In: m.info, Out: m.info}) != JoinAccepted || b.pipe(victim.id) == nil || b.pipe(id).mp.replace != victim.id+1 {
				t.Fatal("wrong or prematurely committed target")
			}
			b.sawPeer(b.pipe(id))
			if b.pipe(victim.id) != nil || b.pipe(survivor.id) == nil {
				t.Fatal("lost replacement eligibility or evicted wrong pipe")
			}
		})
	}
}

func TestDelayedAckBeforeStall(t *testing.T) {
	for _, earlier := range []bool{true, false} {
		t.Run(fmt.Sprintf("earlier=%t", earlier), func(t *testing.T) {
			m := quietPair(t, 2, false, 0)
			s := m.end[0]
			p, q := s.pipes[0], s.pipes[1]
			m.link(0, q.id, 0).silent = true
			m.outageProbe(0, q.id)
			old := q.out.lanes[0].pos
			if earlier {
				m.step()
			}
			m.link(0, p.id, 0).silent = true
			m.outageProbe(0, p.id)
			m.run(300*Millisecond, func() bool { return false })
			if err := s.mpAckEntry(wire.AckEntry{PipeID: q.id, Position: old}, m.now, q); err != nil {
				t.Fatal(err)
			}
			if p.mp.hasAlternative || q.effectiveOut() {
				t.Fatal("old record supplied evidence for a later stall")
			}
			m.link(0, q.id, 0).silent = false
			if !m.run(Second, func() bool { return p.mp.hasAlternative && q.effectiveOut() }) {
				t.Fatal("new record failed to establish proof")
			}
		})
	}
}

func TestOrdinaryHandshakeCannotBeDisplaced(t *testing.T) {
	m := quietPair(t, 1, false, 0)
	s := m.end[0]
	s.policy.Limits.SteadyAttachments = 2
	id, _, err := s.AddPipe(JoinOptions{Dir: 2, Mode: join.Sealed, In: m.info, Out: m.info})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, err := s.JoinPrepare(id, nil); !ok || err != nil {
		t.Fatal("free slot unavailable")
	}
	// The only established path owns receive. The waiting send-only
	// attempt cannot use its slot and must not take the pending bidi slot.
	next, _, err := s.AddPipe(JoinOptions{Dir: 0, Mode: join.Sealed, Out: m.info})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, err := s.JoinPrepare(next, nil); ok || err != nil || s.pipe(id) == nil {
		t.Fatal("displaced ordinary handshake")
	}
}

func TestReplacementDuringConfirm(t *testing.T) {
	for _, fail := range []bool{false, true} {
		m := blockedJoinPair(t, 1, true)
		a, b := m.end[0], m.end[1]
		id, pj, reply := startSlotJoin(t, m, join.Sealed, false)
		if a.VerifyReply(id, reply, m.now).Status != JoinProven {
			t.Fatal("reply")
		}
		if fail {
			for _, s := range m.end {
				s.failPipe(s.pipe(0), wire.PipeFailed, errCWDead)
			}
		} else {
			m.link(0, 0, 0).silent = false
			m.run(100*Millisecond, func() bool { return false })
			if nonNil(a.pipe(0)).mp.out != OutActive {
				t.Fatal("old pipe did not recover")
			}
		}
		confirm, _, err := a.JoinConfirm(id, 0, nil)
		if err != nil || a.ActivateJoin(id, HandshakePayment{}) != JoinAccepted {
			t.Fatal("activation", err)
		}
		if _, _, ok, err := pj.ReadConfirm(confirm); !ok || err != nil {
			t.Fatal(err)
		}
		if b.ConfirmJoin(pj, Carrier{HasIn: true, HasOut: true, In: m.info, Out: m.info}) != JoinAccepted {
			t.Fatal("confirm")
		}
		m.run(100*Millisecond, func() bool { return false })
		for _, s := range m.end {
			if s.pipe(id) == nil || s.pipe(0) != nil || s.state != StateActive {
				t.Fatal("replacement did not commit")
			}
		}
	}
}

func TestUnequalJoinCaps(t *testing.T) {
	m := quietPair(t, 1, false, 0)
	a, b := m.end[0], m.end[1]
	a.policy.Limits.SteadyAttachments = 40
	b.policy.Limits.SteadyAttachments = 9
	for range 8 {
		m.join()
		m.run(100*Millisecond, func() bool { return false })
	}
	for range 2 {
		id, pj, reply := startSlotJoin(t, m, join.Sealed, false)
		b.DropPeerJoin(pj)
		if a.VerifyReply(id, reply, m.now).Status != JoinDeclined || a.mp.backoffUntil <= m.now {
			t.Fatal("healthy peer silently replaces at cap without refusal backoff")
		}
		m.run(a.mp.backoffUntil.Sub(m.now)+Millisecond, func() bool { return false })
		if b.peerAttachments() != 9 || a.ownGoing() != 9 || b.pipe(0) == nil || b.pathStats().PipeFailures != 0 {
			t.Fatal("healthy attachment lost")
		}
	}
}

func TestReplacementAfterActivationFailure(t *testing.T) {
	m := blockedJoinPair(t, 1, false)
	a, b := m.end[0], m.end[1]
	id, pj, reply := startSlotJoin(t, m, join.Sealed, false)
	defer b.DropPeerJoin(pj)
	if a.VerifyReply(id, reply, m.now).Status != JoinProven {
		t.Fatal("reply")
	}
	if _, _, err := a.JoinConfirm(id, 0, nil); err != nil {
		t.Fatal(err)
	}
	if a.ActivateJoin(id, HandshakePayment{}) != JoinAccepted {
		t.Fatal("activate")
	}
	a.AbortUnconfirmed(id)
	if a.pipe(0) == nil || a.pipe(id) != nil || a.ownGoing() != 1 || a.state != StateActive {
		t.Fatal("lost original before peer attachment")
	}
}

func TestOverCapReplacement(t *testing.T) {
	m := blockedJoinPair(t, 2, false)
	for _, s := range m.end {
		s.policy.Limits.SteadyAttachments = 1
	}
	a := m.end[0]
	if !a.JoinReady() || a.allowCapacityBatch(1, DirectionBoth, 0, DirectionSend) != nil {
		t.Fatal("recovery blocked by lower limit")
	}
	id := m.join()
	m.run(100*Millisecond, func() bool { return false })
	for _, s := range m.end {
		if len(s.pipes) != 2 || s.pipe(id) == nil {
			t.Fatal("replacement changed count")
		}
	}
}

// With a free slot a join adds a pipe even while coverage is missing. The
// acceptor still honors a named target.
func TestJoinWithRoomNamesNoPipe(t *testing.T) {
	for _, named := range []bool{false, true} {
		t.Run(fmt.Sprintf("named=%t", named), func(t *testing.T) {
			m := blockedJoinPair(t, 1, false)
			for _, s := range m.end {
				s.policy.Limits.SteadyAttachments = 2
			}
			a, b := m.end[0], m.end[1]
			if c, _ := a.Coverage(nil); c&DirectionSend != 0 {
				t.Fatal("expected missing coverage")
			}
			var target []uint64
			if named {
				target = []uint64{0}
			}
			id, pj, reply := startSlotJoin(t, m, join.Sealed, false, target...)
			if a.pipe(id).mp.replace != 0 || !named && pj.pl.Replaces != 0 {
				t.Fatal("named a pipe despite a free slot")
			}
			confirmSlotPeer(t, m, id, pj, reply, JoinAccepted)
			if a.ActivateJoin(id, HandshakePayment{}) != JoinAccepted {
				t.Fatal("activation")
			}
			m.run(100*Millisecond, func() bool { return false })
			if a.pipe(0) == nil || a.pipe(id) == nil || b.pipe(id) == nil || (b.pipe(0) == nil) != named {
				t.Fatal("wrong attachments")
			}
		})
	}
}

// The peer's limit is not announced. Its refusal shows that no slot is
// free there, so the next repair names a pipe although this end has room.
func TestRefusedRepairNamesPipe(t *testing.T) {
	m := blockedJoinPair(t, 1, false)
	a, b := m.end[0], m.end[1]
	a.policy.Limits.SteadyAttachments = 4
	id, pj, reply := startSlotJoin(t, m, join.Sealed, false)
	b.DropPeerJoin(pj)
	if pj.pl.Replaces != 0 || a.VerifyReply(id, reply, m.now).Status != JoinDeclined {
		t.Fatal("expected an unnamed join and a refusal")
	}
	m.run(a.mp.backoffUntil.Sub(m.now)+Millisecond, func() bool { return false })
	id = m.join()
	m.run(100*Millisecond, func() bool { return false })
	for _, s := range m.end {
		if s.pipe(0) != nil || s.pipe(id) == nil || s.state != StateActive {
			t.Fatal("repair did not take the slot of the stalled pipe")
		}
	}
}

func TestNamedPeerSlot(t *testing.T) {
	for _, tc := range []string{"other", "handshake", "missing", "no-name", "same", "free"} {
		t.Run(tc, func(t *testing.T) {
			m := quietPair(t, 1, false, 0)
			a, b := m.end[0], m.end[1]
			a.policy.Limits.SteadyAttachments = 3
			id, pj, reply := startSlotJoin(t, m, join.Sealed, false, 0)
			defer b.DropPeerJoin(pj)
			target := b.pipe(0)
			pj.pl.Replaces = 1
			switch tc {
			case "other":
				target.mp.joinerLocal = true
				b.policy.Limits.SteadyAttachments = 0
			case "handshake":
				target.mp.hs = true
			case "missing":
				pj.pl.Replaces = 99
			case "no-name":
				pj.pl.Replaces = 0
			case "same", "free":
				id2, pj2, reply2 := startSlotJoin(t, m, join.Sealed, false, 0)
				defer b.DropPeerJoin(pj2)
				pj2.pl.Replaces = 1
				confirmSlotPeer(t, m, id2, pj2, reply2, JoinAccepted)
				if tc == "free" {
					b.policy.Limits.SteadyAttachments = 2
				}
				target = b.pipe(id2)
			}
			want := JoinRefused
			if tc == "free" {
				want = JoinAccepted
			}
			confirmSlotPeer(t, m, id, pj, reply, want)
			if target == nil || b.pipe(target.id) != target {
				t.Fatal("evicted another attachment")
			}
		})
	}
}

func confirmSlotPeer(t *testing.T, m *cwSim, id uint64, pj *PeerJoin, reply []byte, want JoinResult) {
	t.Helper()
	a, b := m.end[0], m.end[1]
	if a.VerifyReply(id, reply, m.now).Status != JoinProven {
		t.Fatal("reply")
	}
	confirm, _, err := a.JoinConfirm(id, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, ok, err := pj.ReadConfirm(confirm); !ok || err != nil {
		t.Fatal(err)
	}
	if got := b.ConfirmJoin(pj, Carrier{HasIn: true, HasOut: true, In: m.info, Out: m.info}); got != want {
		t.Fatalf("got %d want %d", got, want)
	}
}

func TestBothJoinersNameOwnAttachment(t *testing.T) {
	m, peer := crossPair(t)
	swap := func() { m.end[0], m.end[1] = m.end[1], m.end[0] }
	for i := range 2 {
		for _, id := range []uint64{0, peer} {
			m.link(i, id, 0).silent = true
			m.outageProbe(i, id)
		}
	}
	m.run(500*Millisecond, func() bool { return false })
	id, pj, reply := startSlotJoin(t, m, join.Sealed, false)
	swap()
	id2, pj2, reply2 := startSlotJoin(t, m, join.Sealed, false)
	if pj.pl.Replaces != 1 || pj2.pl.Replaces != peer+1 {
		t.Fatalf("targets %d/%d", pj.pl.Replaces, pj2.pl.Replaces)
	}
	confirmSlotPeer(t, m, id2, pj2, reply2, JoinAccepted)
	if m.end[0].ActivateJoin(id2, HandshakePayment{}) != JoinAccepted {
		t.Fatal("activation")
	}
	swap()
	confirmSlotPeer(t, m, id, pj, reply, JoinAccepted)
	if m.end[0].ActivateJoin(id, HandshakePayment{}) != JoinAccepted {
		t.Fatal("activation")
	}
	m.run(100*Millisecond, func() bool { return false })
	for _, s := range m.end {
		if s.ownGoing() != 1 || s.peerAttachments() != 1 || s.pipe(id) == nil || s.pipe(id2) == nil {
			t.Fatal("crossed claims")
		}
	}
}

func TestReplacementReservationsFollowAvailableTargets(t *testing.T) {
	m := blockedJoinPair(t, 2, false)
	a := m.end[0]
	a.policy.Limits.SteadyAttachments = 1
	if err := a.allowCapacityBatch(2, DirectionBoth, 0, DirectionSend); err != nil {
		t.Fatal(err)
	}
	r := a.reserveJoins(1)
	defer a.ReleaseJoins(r)
	if !a.JoinReady() || a.allowCapacityBatch(1, DirectionBoth, 0, DirectionSend) != nil || a.allowCapacityBatch(2, DirectionBoth, 0, DirectionSend) == nil {
		t.Fatal("reservation did not leave exactly one target")
	}
}

func TestConcurrentRepairsPreserveReceive(t *testing.T) {
	m := blockedJoinPair(t, 2, false)
	a := m.end[0]
	for i := range 2 {
		next, _, err := a.AddPipe(JoinOptions{Dir: 0, Mode: join.Sealed, Out: m.info})
		if err != nil {
			t.Fatal(err)
		}
		if _, ok, err := a.JoinPrepare(next, nil); err != nil || ok != (i == 0) {
			t.Fatal("lost the last receive direction")
		}
	}
}

func TestReplacementActivationGate(t *testing.T) {
	for _, success := range []bool{false, true} {
		m := blockedJoinPair(t, 1, false)
		a, b := m.end[0], m.end[1]
		id, pj, reply := startSlotJoin(t, m, join.Sealed, false)
		if a.VerifyReply(id, reply, m.now).Status != JoinProven {
			t.Fatal("reply")
		}
		confirm, _, err := a.JoinConfirm(id, 0, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, ok, err := pj.ReadConfirm(confirm); !ok || err != nil {
			t.Fatal(err)
		}
		if b.ConfirmJoin(pj, Carrier{HasIn: true, HasOut: true, In: m.info, Out: m.info, HoldActive: true}) != JoinAccepted {
			t.Fatal("confirm")
		}
		if b.pipe(0) == nil || b.peerAttachments() != 1 {
			t.Fatal("lost original during BeforeActive")
		}
		if _, ok := b.peerJoinSlot(1); ok {
			t.Fatal("named slot reused before activation")
		}
		if success {
			if !b.ReleaseActive(id) || b.pipe(0) == nil || b.pipe(id) == nil {
				t.Fatal("activation alone is not peer evidence")
			}
			b.sawPeer(b.pipe(id))
			if b.pipe(0) != nil || b.pipe(id) == nil {
				t.Fatal("replacement missing")
			}
		} else {
			b.FailActive(id, "activation failed")
			if b.pipe(0) == nil || b.pipe(id) != nil || b.state != StateActive {
				t.Fatal("old pipe lost on activation error")
			}
		}
	}
}

// Bound has no Confirm. Even a valid Confirm on other carriers does not
// prove that the joiner will keep the new pipe open.
func TestReplacementLostBeforePeerEvidence(t *testing.T) {
	for _, resume := range []bool{false, true} {
		for _, mode := range []join.Mode{join.Bound, join.Sealed} {
			t.Run(fmt.Sprintf("mode=%d/resume=%t", mode, resume), func(t *testing.T) {
				m := blockedJoinPair(t, 1, resume)
				a, b := m.end[0], m.end[1]
				id, pj, reply := startSlotJoin(t, m, mode, false)
				if mode == join.Bound {
					// Reply was written successfully, but never reaches the joiner.
					if b.ConfirmJoin(pj, Carrier{HasIn: true, HasOut: true, In: m.info, Out: m.info}) != JoinAccepted {
						t.Fatal("bound acceptance")
					}
				} else {
					confirmSlotPeer(t, m, id, pj, reply, JoinAccepted)
					if a.ActivateJoin(id, HandshakePayment{}) != JoinAccepted {
						t.Fatal("activation")
					}
				}
				if b.peerAttachments() != 1 || b.pipe(0) == nil || b.pipe(id) == nil {
					t.Error("new and old must share one slot pending evidence")
				}
				a.AbortUnconfirmed(id)
				b.failPipe(b.pipe(id), wire.PipeFailed, errCWDead)
				m.link(0, 0, 0).silent = false
				m.run(Second, func() bool { return false })
				for i, s := range m.end {
					if s.state != StateActive || s.pathStats().Suspensions != 0 || s.pipe(0) == nil || s.pipe(0).mp.out != OutActive || s.pipe(id) != nil {
						t.Fatalf("end %d: original lost or slot leaked, state %v", i, s.state)
					}
					m.outageProbe(i, 0)
				}
				m.run(Second, func() bool { return false })
				for _, s := range m.end {
					if s.pipe(0).mp.unacked {
						t.Fatal("original no longer carries acknowledged records")
					}
				}
			})
		}
	}
}
