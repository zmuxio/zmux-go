package core

import (
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

func targetSession() *Session {
	cfg := DefaultConfig()
	cfg.SessionPolicy.Limits.SteadyAttachments, cfg.SessionPolicy.Limits.JoinHeadroom = 2, 8
	s := New(cfg, 0)
	s.exchange, s.state = exchanged, StateActive
	s.mp = &multiPath{}
	s.pipes = append(s.pipes, &Pipe{mp: &attach{joinerLocal: true, out: OutActive, in: InOpen}})
	return s
}

// A refused join keeps the refusal backoff whatever its handshake state;
// the retirement of an attachment the acceptor had attached ends it.
func TestRetireRefusedKeepsBackoff(t *testing.T) {
	s, _ := statsMP()
	ref, att := capacityExtra(s), capacityExtra(s)
	ref.mp.joinerLocal, att.mp.joinerLocal = true, true
	s.mp.backoffUntil = Time(5 * Second)
	s.retire(ref, true)
	if s.mp.backoffUntil == 0 {
		t.Fatal("a refused join ended the refusal backoff")
	}
	s.retire(att, false)
	if s.mp.backoffUntil != 0 {
		t.Fatal("an attached pipe's retirement kept the backoff")
	}
}

// The writer's decision keeps its own gate: building the gate for
// another reader, or anyStreamOn's decision, leaves it as it was.
func TestDecisionOwnsGate(t *testing.T) {
	s, p := statsMP()
	d := s.mp.writerDecision()
	s.newDecision(d, p, nil)
	if d.g == nil {
		t.Fatal("no usable pipe")
	}
	tiers := len(d.g.tiers)
	pipes := append([]*Pipe(nil), d.g.pipes...)
	capacityExtra(s).mp.peerPrio = 7 // a new tier for the other readers
	s.mp.stateGen++
	g := s.buildGate(&s.mp.gateBuf)
	if g == nil {
		t.Fatal("no scratch gate")
	}
	if g == d.g || len(g.tiers) == tiers {
		t.Fatalf("scratch gate %p, decision gate %p, tiers %d", g, d.g, len(g.tiers))
	}
	s.anyStreamOn(p, p.out.lanes[0])
	if d.g != &d.gb || len(d.g.tiers) != tiers || len(d.g.pipes) != len(pipes) {
		t.Fatalf("decision gate changed: %d tiers, %d pipes", len(d.g.tiers), len(d.g.pipes))
	}
}

// The control order: state, standby, priority, OWD, then ID.
func TestPrimaryControlOrder(t *testing.T) {
	s, _ := mpBenchSession(5)
	ps := s.pipes
	ps[0].mp.out = OutSuspect           // after every active one
	ps[1].mp.peerStandby = true         // after the non-standby ones
	ps[2].mp.rtt.min = 50 * Millisecond // the largest OWD of the rest
	if a, b := s.primary(); a == nil || b == nil {
		t.Fatal("no primary pair")
	} else if a != ps[3] || b != ps[4] {
		t.Fatalf("primary %v %v, want pipes %d %d", a.id, b.id, ps[3].id, ps[4].id)
	}
	ps[4].mp.rtt.min = ps[3].mp.rtt.min // equal OWD: the lower ID first
	s.pathRTTChanged(ps[4], true)
	if a, b := s.primary(); a == nil || b == nil {
		t.Fatal("no primary pair")
	} else if a != ps[3] || b != ps[4] {
		t.Fatalf("on a tie %v %v", a.id, b.id)
	}
	ps[3].mp.out, ps[4].mp.out = OutSuspect, OutSuspect
	s.refreshPathTopology()
	if a, b := s.primary(); a == nil || b == nil {
		t.Fatal("no primary pair")
	} else if a != ps[2] || b != ps[1] {
		t.Fatalf("with two suspects %v %v", a.id, b.id)
	}
}

func TestJoinReadyUsesMaintenanceTarget(t *testing.T) {
	s := targetSession()
	// The bootstrap already covers both directions, so this is
	// maintenance, even when the physical cap fills with failed pipes.
	boot := s.pipes[0]
	boot.in, boot.out = &inDir{}, &outDir{}
	s.syncPipeHealth(boot)
	if !s.JoinReady() {
		t.Fatal("bootstrap leaves one target slot")
	}
	p := &Pipe{mp: &attach{joinerLocal: true, out: OutActive, in: InOpen}}
	s.pipes = append(s.pipes, p)
	if !s.joinAllowed() {
		t.Fatal("explicit join still has physical headroom")
	}
	if s.JoinReady() {
		t.Fatal("maintenance target is full")
	}
	p.mp.out = OutDraining
	if s.JoinReady() {
		t.Fatal("draining still counts toward target")
	}
	p.mp.out = OutFailed
	if !s.JoinReady() {
		t.Fatal("failed pipe must free the maintenance slot")
	}
	s.mp.backoffUntil = 1
	if s.JoinReady() {
		t.Fatal("refusal backoff must block dialing")
	}
	s.mp.backoffUntil = 0
	for len(s.pipes) < s.joinCap(true) {
		s.pipes = append(s.pipes, &Pipe{mp: &attach{joinerLocal: true, out: OutFailed}})
	}
	if !s.JoinReady() {
		t.Fatal("a failed slot is reclaimable at the cap")
	}
}

func TestJoinReadyIgnoresPeerJoinsAndEndedReceiveOnly(t *testing.T) {
	s := targetSession()
	s.pipes = append(s.pipes, &Pipe{mp: &attach{out: OutActive, in: InOpen}})
	if !s.JoinReady() {
		t.Fatal("peer joins cannot consume our target")
	}
	p := &Pipe{mp: &attach{joinerLocal: true, out: OutNone, in: InOpen}}
	s.pipes = append(s.pipes, p)
	if s.JoinReady() {
		t.Fatal("live receive-only join counts")
	}
	p.mp.in = InEnded
	if !s.JoinReady() {
		t.Fatal("ended receive-only join must free target")
	}
	s.state = StateClosing
	if s.JoinReady() {
		t.Fatal("closing session cannot invite dialing")
	}
}

func TestJoinReadyAllowsCapacityRecoveryWithoutMutating(t *testing.T) {
	s := targetSession()
	s.pipes[0].mp.out, s.pipes[0].mp.in = OutFailed, InEnded
	for len(s.pipes) < s.joinCap(true) {
		s.pipes = append(s.pipes, &Pipe{mp: &attach{joinerLocal: true, out: OutFailed, in: InEnded}})
	}
	if !s.JoinReady() {
		t.Fatal("missing coverage permits recovery before suspension")
	}
	s.state = StateSuspended
	if !s.JoinReady() {
		t.Fatal("suspended join must reach AddPipe's recovery displacement")
	}
	if s.ownAttachments() != s.joinCap(true) {
		t.Fatal("readiness query mutated attachments")
	}
	s.mp.backoffUntil = 1
	if s.JoinReady() {
		t.Fatal("resume must still obey refusal backoff")
	}
}

// TestRoomCandidateOrder checks the order in which a suspended endpoint's
// cap displaces attachments: the oldest failed one whose PIPE_ABANDON was
// acknowledged, then the oldest failed one still pending, and a live one
// only when it is suspect and safe to replace.
// Joins the cap holds back are never displaced.
func TestRoomCandidateOrder(t *testing.T) {
	s := targetSession()
	s.state = StateSuspended
	s.pipes = nil
	add := func(at Time, out OutState, in InState, acked, held bool) *Pipe {
		p := &Pipe{mp: &attach{joinerLocal: true, out: out, in: in, attachedAt: at, lastAdvance: at, abandonAcked: acked, held: held}}
		s.pipes = append(s.pipes, p)
		return p
	}
	live := add(1, OutActive, InNone, false, false)
	live.out = &outDir{}
	s.syncPipeHealth(live)
	add(0, OutJoining, InJoining, false, true) // held: never displaced
	pending := add(2, OutFailed, InEnded, false, false)
	acked := add(3, OutFailed, InEnded, true, false)
	if got, _ := s.replacementSlots(true, DirectionSend); got != acked {
		t.Fatal("failed slot should be usable at the cap even with send coverage")
	}
	if got, _ := s.replacementSlots(true, DirectionBoth); got != acked {
		t.Fatal("an acknowledged failed attachment is displaced first")
	}
	acked.mp.retired = true
	if got, _ := s.replacementSlots(true, DirectionBoth); got != pending {
		t.Fatal("a failed attachment still pending is displaced before a live one")
	}
	pending.mp.retired = true
	if got, _ := s.replacementSlots(true, DirectionSend); got != nil {
		t.Fatal("a live attachment is displaced for a join that provides no missing direction")
	}
	if got, _ := s.replacementSlots(true, DirectionReceive); got != nil {
		t.Fatal("recovery displaced the last usable outbound attachment")
	}
	backup := add(4, OutActive, InNone, false, false)
	backup.id = 8
	backup.out = &outDir{}
	backup.mp.peer = peerObserved
	s.syncPipeHealth(backup)
	if got, _ := s.replacementSlots(true, DirectionReceive); got != nil {
		t.Fatal("a healthy redundant pipe was reclaimable")
	}
}

// TestHeldJoinDisplacesForMissingDirection lets a held join of a
// suspended endpoint at its cap displace a failed attachment when it
// provides a direction no live attachment has, though the held join's own
// direction is set up already. Other joins can claim distinct failed slots.
func TestHeldJoinDisplacesForMissingDirection(t *testing.T) {
	s := targetSession()
	s.state = StateSuspended
	s.pipes = nil
	// A live send-only attachment: the session lacks only its inbound.
	send := &Pipe{out: &outDir{lanes: []*outLane{{}}}, mp: &attach{joinerLocal: true, out: OutActive, in: InNone}}
	s.pipes = append(s.pipes, send)
	s.syncPipeHealth(send)
	for len(s.pipes) < s.joinCap(true) {
		s.pipes = append(s.pipes, &Pipe{id: uint64(len(s.pipes) * 2), mp: &attach{joinerLocal: true, out: OutFailed, in: InEnded}})
	}
	sendOnly := &Pipe{id: 32, out: &outDir{lanes: []*outLane{{}}}, mp: &attach{joinerLocal: true, out: OutJoining, in: InNone, held: true}}
	recv := &Pipe{id: 34, in: &inDir{}, mp: &attach{joinerLocal: true, out: OutNone, in: InJoining, held: true}}
	s.pipes = append(s.pipes, sendOnly, recv)
	if !s.joinAllowedFor(sendOnly) {
		t.Fatal("failed slots are available to a full joiner")
	}
	if !s.joinAllowedFor(recv) {
		t.Fatal("a join that provides the missing inbound direction stays held")
	}
	if s.ownGoing() != s.joinCap(true) {
		t.Fatalf("%d attachments going, cap %d", s.ownGoing(), s.joinCap(true))
	}
}

// A locally opened direction can have ACK evidence queued in the critical
// section where the API observes the caller's expired deadline. A later
// ACK still advances the retained log without republishing attachment.
func TestJoinAbortRejectsLatePipeAck(t *testing.T) {
	for _, queued := range []bool{false, true} {
		s, _ := probeSession(DefaultConfig())
		s.ack = newAckState(s)
		lane := &outLane{pos: 2}
		p := &Pipe{id: 2, out: &outDir{lanes: []*outLane{lane}}, mp: &attach{joinerLocal: true, out: OutActive, in: InNone}}
		s.pipes = append(s.pipes, p)
		ack := func(pos uint64) {
			if err := s.mpAckEntry(wire.AckEntry{PipeID: p.id, Position: pos}, s.now, nil); err != nil {
				t.Fatal(err)
			}
		}
		if queued {
			ack(1)
		}
		s.AbortUnconfirmed(p.id)
		for {
			if _, ok := s.PollEvent(); !ok {
				break
			}
		}
		ack(2)
		if p.mp.peerAttached(p.id) || p.mp.out != OutFailed || lane.acked != 2 {
			t.Fatalf("ACK after failure: attached %t, state %v, ack %d", p.mp.peerAttached(p.id), p.mp.out, lane.acked)
		}
		for {
			ev, ok := s.PollEvent()
			if !ok {
				break
			}
			if ev.Kind == EvPipeAttached {
				t.Fatal("late ACK published attachment")
			}
		}
	}
}

func TestCloseUnconfirmedPipeSkipsAbandon(t *testing.T) {
	s, bootstrap := probeSession(DefaultConfig())
	s.syncPipeHealth(bootstrap)
	p := &Pipe{id: 2, out: &outDir{lanes: []*outLane{{}}}, mp: &attach{joinerLocal: true, out: OutActive}}
	s.pipes = append(s.pipes, p)
	if err := s.RemovePipe(p.id, true); err != nil {
		t.Fatal(err)
	}
	if !p.mp.retired || p.mp.peer != peerDiscarded || s.mp.abandonQ.contains(p) || p.mp.abandonSent {
		t.Fatalf("unconfirmed close: retired=%t, peer=%v, abandon queued=%t, sent=%t",
			p.mp.retired, p.mp.peer, s.mp.abandonQ.contains(p), p.mp.abandonSent)
	}
}
