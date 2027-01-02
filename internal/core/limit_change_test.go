package core

import (
	"fmt"
	"math/rand/v2"
	"strconv"
	"testing"

	"github.com/zmuxio/zmux-go/internal/join"
	"github.com/zmuxio/zmux-go/internal/wire"
)

func setLimit(t *testing.T, s *Session, steady, headroom int) {
	t.Helper()
	p := s.SessionPolicy()
	p.Revision++
	p.Limits.SteadyAttachments, p.Limits.JoinHeadroom = steady, headroom
	if err := s.SetSessionPolicy(p, false); err != nil {
		t.Fatalf("attachment limit %d + %d: %v", steady, headroom, err)
	}
}

func never() bool { return false }

func (m *cwSim) joinTo(n int) {
	m.t.Helper()
	for m.end[0].ownAttachments() < n {
		m.join()
		m.run(20*Millisecond, never)
	}
	for i, s := range m.end {
		if got := len(s.pipes); got != n {
			m.t.Fatalf("end %d has %d pipes, want %d", i, got, n)
		}
	}
}

// joinHeld starts a join that has to wait for a slot.
func (m *cwSim) joinHeld() (uint64, *Signal) {
	m.t.Helper()
	w := NewSignal()
	id, _, err := m.end[0].AddPipe(JoinOptions{In: m.info, Out: m.info, Dir: 2, Mode: join.Sealed})
	if err != nil {
		m.t.Fatal(err)
	}
	if _, ready, err := m.end[0].JoinPrepare(id, w); err != nil || ready {
		m.t.Fatalf("join at the limit: ready=%t err=%v", ready, err)
	}
	return id, w
}

func (m *cwSim) joinRefusedByPeer() {
	m.t.Helper()
	a, b := m.end[0], m.end[1]
	before := len(b.pipes)
	id, pj, reply := startSlotJoin(m.t, m, join.Sealed, false)
	b.DropPeerJoin(pj)
	if a.VerifyReply(id, reply, m.now).Status != JoinDeclined || a.JoinBackoffLeft(m.now) == 0 {
		m.t.Fatal("expected a refusal and its backoff")
	}
	m.run(20*Millisecond, never)
	if len(b.pipes) != before || len(a.pipes) != before {
		m.t.Fatal("a refused join changed the attachments")
	}
}

func TestRaiseAttachmentLimit(t *testing.T) {
	m := quietPair(t, 9, false, 0)
	a, b := m.end[0], m.end[1]
	m.joinTo(9)
	id, w := m.joinHeld()
	setLimit(t, b, 32, 8)
	setLimit(t, a, 32, 8)
	if len(a.mp.joinW) != 0 {
		t.Fatal("raising the limit did not wake the waiting join")
	}
	if _, ready, err := a.JoinPrepare(id, w); err != nil || !ready {
		t.Fatalf("waiting join after the raise: %t %v", ready, err)
	}
	a.FailJoin(id, errCWDead)
	m.run(20*Millisecond, never)
	m.joinTo(40)
	if a.CarrierLimit() != 80 {
		t.Fatalf("automatic carrier limit %d", a.CarrierLimit())
	}
	for a.TryReserveOpener() {
	}
	if a.Openers() != 40 {
		t.Fatalf("%d openers admitted", a.Openers())
	}
	id, _ = m.joinHeld()
	a.FailJoin(id, errCWDead)
	m.run(20*Millisecond, never)
	// The acceptor keeps its own limit whatever the joiner does.
	setLimit(t, a, 41, 8)
	m.joinRefusedByPeer()
	if b.pathStats().PipeFailures != 0 {
		t.Fatal("a refused join displaced an attachment")
	}
}

// Whichever end raises its limit first, the session grows once both did.
// A joiner refused before the acceptor raised waits out its backoff.
func TestRaiseOrder(t *testing.T) {
	for _, joinerFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("joinerFirst=%t", joinerFirst), func(t *testing.T) {
			m := quietPair(t, 3, false, 0)
			a, b := m.end[0], m.end[1]
			m.joinTo(3)
			if joinerFirst {
				setLimit(t, a, 6, 0)
				m.joinRefusedByPeer()
				left := a.JoinBackoffLeft(m.now)
				setLimit(t, b, 6, 0)
				setLimit(t, a, 7, 0)
				if a.JoinReady() || a.JoinBackoffLeft(m.now) != left {
					t.Fatal("a policy change ended the refusal backoff")
				}
				m.run(left+Millisecond, never)
			} else {
				setLimit(t, b, 6, 0)
				m.joinHeld()
				setLimit(t, a, 6, 0)
				for _, p := range a.pipes {
					if p.mp.joining() || p.mp.held {
						a.FailJoin(p.id, errCWDead)
						break
					}
				}
				m.run(20*Millisecond, never)
			}
			if !a.JoinReady() {
				t.Fatal("no room after both limits were raised")
			}
			m.joinTo(6)
		})
	}
}

func TestLowerAttachmentLimit(t *testing.T) {
	m := quietPair(t, 17, false, 0)
	a, b := m.end[0], m.end[1]
	m.joinTo(16)
	setLimit(t, b, 4, 0)
	m.run(Second, never)
	if len(a.pipes) != 16 || len(b.pipes) != 16 || b.CarrierLimit() != 32 {
		t.Fatalf("lowering kept %d and %d attachments, %d carriers", len(a.pipes), len(b.pipes), b.CarrierLimit())
	}
	m.joinRefusedByPeer()
	setLimit(t, a, 4, 0)
	m.run(2*Second, never)
	if len(a.pipes) != 16 || len(b.pipes) != 16 || a.JoinSlots() != 0 {
		t.Fatal("lowering the joiner's limit closed or opened attachments")
	}
	drain := func(n int) {
		t.Helper()
		var ids []uint64
		for _, p := range a.pipes[:n] {
			ids = append(ids, p.id)
		}
		if err := a.DrainAttachments(ids); err != nil {
			t.Fatal(err)
		}
		left := len(a.pipes) - n
		if !m.run(20*Second, func() bool { return len(a.pipes) == left && len(b.pipes) == left }) {
			t.Fatal("drain did not finish")
		}
	}
	drain(12)
	id, _ := m.joinHeld()
	a.FailJoin(id, errCWDead)
	m.run(20*Millisecond, never)
	if b.CarrierLimit() != 8 {
		t.Fatalf("automatic carrier limit %d after the drain", b.CarrierLimit())
	}
	drain(1)
	m.joinTo(4)
	setLimit(t, b, 20, 0)
	setLimit(t, a, 20, 0)
	m.joinTo(20)
}

// The limit in force at Confirmed decides, in either direction.
func TestLimitChangeBeforeConfirm(t *testing.T) {
	for _, raise := range []bool{false, true} {
		t.Run(fmt.Sprintf("raise=%t", raise), func(t *testing.T) {
			m := quietPair(t, 4, false, 0)
			a, b := m.end[0], m.end[1]
			m.joinTo(3)
			id, pj, reply := startSlotJoin(t, m, join.Sealed, false)
			second, pj2, reply2 := startSlotJoinAt(t, m, raise)
			want := JoinRefused
			if raise {
				setLimit(t, b, 5, 0)
				want = JoinAccepted
			} else {
				setLimit(t, b, 3, 0)
			}
			confirmSlotPeer(t, m, id, pj, reply, want)
			if a.ActivateJoin(id, HandshakePayment{}) != JoinAccepted {
				t.Fatal("activation")
			}
			if raise {
				confirmSlotPeer(t, m, second, pj2, reply2, want)
				if a.ActivateJoin(second, HandshakePayment{}) != JoinAccepted {
					t.Fatal("activation")
				}
			}
			m.run(200*Millisecond, never)
			n := 3
			if raise {
				n = 5
			}
			if len(a.pipes) != n || len(b.pipes) != n || (a.JoinBackoffLeft(m.now) != 0) == raise {
				t.Fatalf("%d and %d attachments, want %d", len(a.pipes), len(b.pipes), n)
			}
		})
	}
}

func startSlotJoinAt(t *testing.T, m *cwSim, start bool) (uint64, *PeerJoin, []byte) {
	t.Helper()
	if !start {
		return 0, nil, nil
	}
	setLimit(t, m.end[0], 5, 0)
	return startSlotJoin(t, m, join.Sealed, false)
}

// An outage of every attachment is repaired one for one above the limit.
// Limits changed while the session is down apply and survive its return.
func TestLimitChangeDuringOutage(t *testing.T) {
	for _, resume := range []bool{false, true} {
		for _, change := range []string{"lower-before", "lower-during", "raise-during"} {
			t.Run(fmt.Sprintf("%s/resume=%t", change, resume), func(t *testing.T) {
				m := quietPair(t, 16, resume, 0)
				m.joinTo(16)
				a, b := m.end[0], m.end[1]
				limit := 4
				if change == "raise-during" {
					limit = 20
				}
				if change == "lower-before" {
					setLimit(t, a, limit, 0)
					setLimit(t, b, limit, 0)
				}
				for _, p := range a.pipes {
					m.link(0, p.id, 0).silent, m.link(1, p.id, 0).silent = true, true
				}
				for _, p := range a.pipes {
					p.mp.needPing, p.mp.pingSince = true, m.now
					a.armPathDeadline(p, pathProbe)
				}
				wait := 3 * Second
				if resume {
					wait = 6 * Second
				}
				m.run(wait, never)
				if c, _ := a.Coverage(nil); c&DirectionSend != 0 {
					t.Fatal("expected an outage")
				}
				if change != "lower-before" {
					setLimit(t, a, limit, 0)
					setLimit(t, b, limit, 0)
				}
				before := b.peerAttachments()
				if !a.JoinReady() {
					t.Fatal("repair blocked")
				}
				if k := (CarrierKeys{new(int)}); !a.CanAcquireCarriers(k) {
					t.Fatal("repair has no carrier")
				}
				id := m.join()
				// The new pipe does not wait behind the probes of the lost ones.
				if !m.run(100*Millisecond, func() bool {
					x, _ := a.Coverage(nil)
					y, _ := b.Coverage(nil)
					return x&y == DirectionBoth
				}) {
					t.Fatal("service did not return")
				}
				m.run(200*Millisecond, never)
				if a.pipe(id) == nil || b.pipe(id) == nil || a.state != StateActive || b.state != StateActive {
					t.Fatalf("no repair: %v %v", a.state, b.state)
				}
				if limit == 4 && b.peerAttachments() > max(before, limit) {
					t.Fatalf("%d attachments after the repair, %d before", b.peerAttachments(), before)
				}
				for _, s := range m.end {
					if s.SessionPolicy().Limits.AttachmentLimit() != limit {
						t.Fatal("the limit did not survive the outage")
					}
				}
			})
		}
	}
}

// Replay protection under limit changes, against a model that remembers
// every used ID: none is ever admitted again, and an unused one is refused
// only below the highest floor the window ever had.
func TestReplayFloorUnderLimitChanges(t *testing.T) {
	skipUnderRace(t)
	suite, _ := join.LookupSuite(join.SuiteAES)
	for _, role := range []Role{RoleInitiator, RoleResponder} {
		for seed := range uint64(8) {
			t.Run(fmt.Sprintf("role=%d/seed=%d", role, seed), func(t *testing.T) {
				r := rand.New(rand.NewPCG(seed, 42))
				s, _ := statsMP()
				s.pipes = s.pipes[:1]
				s.role, s.roleKnown = role, true
				s.exchange = exchanged
				psk := make([]byte, 32)
				setTestKeys(s, suite.ID, psk)
				var high, floor uint64
				parity := uint64(1)
				if role == RoleResponder {
					parity = 0
				}
				used := map[uint64][]byte{}
				var ids []uint64
				reach := func() uint64 { return 2 * uint64(max(64, 2*s.policy.Limits.AttachmentLimit())) }
				open := func(hello []byte) (*PeerJoin, JoinResult) {
					t.Helper()
					h, _, err := join.ParseHello(hello, join.Stream)
					if err != nil {
						t.Fatal(err)
					}
					return s.OpenHello(h, FramingBytes, nil)
				}
				hello := func(id uint64) []byte {
					t.Helper()
					j, err := join.NewJoiner(join.JoinerConfig{Suite: suite, Group: testJoinGroup, Mode: join.Trusted, Framing: join.Stream, Locator: []byte("L"), PSK: psk})
					if err != nil {
						t.Fatal(err)
					}
					b, err := j.WriteHello(nil, join.HelloPayload{Pipe: join.Pipe{ID: id, Direction: 2}})
					if err != nil {
						t.Fatal(err)
					}
					return b
				}
				pick := func() uint64 {
					switch w := reach(); r.IntN(12) {
					case 0:
						return high + 2*r.Uint64N(w)
					case 1:
						return high + w + 2*r.Uint64N(3)
					case 2, 3:
						return floor + 2*r.Uint64N(4)
					case 4, 5:
						return max(high, 3*w) - r.Uint64N(3*w)
					default:
						return high + 2*r.Uint64N(6)
					}
				}
				for range 1500 {
					id := pick()&^1 | parity
					if id == 0 {
						id = 2
					}
					switch op := r.IntN(10); {
					case op < 5:
						b := hello(id)
						pj, res := open(b)
						_, seen := used[id]
						if want := !seen && id >= floor; (res == JoinAccepted) != want {
							t.Fatalf("ID %d: %v; used=%t floor=%d high=%d limit=%d", id, res, seen, floor, high, s.policy.Limits.AttachmentLimit())
						}
						if res != JoinAccepted {
							break
						}
						if _, res, _ := s.ClaimHello(pj, Carrier{HasIn: true, HasOut: true}, 0, len(b), &JoinWrite{}); res != JoinAccepted && res != JoinRefused {
							t.Fatal(res)
						}
						s.DropPeerJoin(pj)
						used[id], ids = b, append(ids, id)
						if id > high {
							high = id
							if w := reach(); high > w {
								floor = max(floor, high-w)
							}
						}
					case op < 7 && len(ids) != 0:
						old := ids[r.IntN(len(ids))]
						b := used[old]
						if b == nil {
							b = hello(old)
						}
						if _, res := open(b); res == JoinAccepted {
							t.Fatalf("replayed ID %d admitted: high=%d limit=%d", old, high, s.policy.Limits.AttachmentLimit())
						}
					case op < 8:
						if err := s.onPipeFrame(s.pipes[0], &wire.Frame{Kind: wire.KindPipeAbandon, PipeID: id}); err != nil {
							t.Fatal(err)
						}
						if _, seen := used[id]; !seen && id >= floor && id <= high+reach() {
							used[id], ids = nil, append(ids, id)
						}
					default:
						setLimit(t, s, 1+r.IntN(1<<r.IntN(9)), r.IntN(9))
					}
				}
				for _, id := range ids {
					if !s.mp.idRetired(id) {
						t.Fatalf("used ID %d forgotten", id)
					}
				}
				for id := range s.mp.bits {
					if id < floor {
						t.Fatalf("ID %d kept below the floor %d", id, floor)
					}
				}
			})
		}
	}
}

// Joins, lost handshake messages and limit changes in any order never let
// a count grow past the limit in force, and the session keeps serving.
func TestLimitChurn(t *testing.T) {
	skipUnderRace(t)
	for seed := range uint64(12) {
		t.Run(strconv.FormatUint(seed, 10), func(t *testing.T) {
			r := rand.New(rand.NewPCG(seed, 7))
			m := quietPair(t, 4, false, 5*Second)
			a, b := m.end[0], m.end[1]
			type pending struct {
				id    uint64
				pj    *PeerJoin
				reply []byte
			}
			var open []pending
			for range 120 {
				switch op := r.IntN(10); {
				case op < 3:
					setLimit(t, m.end[r.IntN(2)], 1+r.IntN(12), r.IntN(4))
				case op < 6:
					if a.JoinSlots() == 0 || len(open) >= b.PeerJoinLimit() {
						break
					}
					id, pj, reply := startSlotJoin(t, m, join.Sealed, false)
					if r.IntN(6) == 0 { // the Reply is lost
						b.DropPeerJoin(pj)
						a.FailJoin(id, errCWDead)
						break
					}
					open = append(open, pending{id, pj, reply})
				case op < 9 && len(open) != 0:
					i := r.IntN(len(open))
					x := open[i]
					open = append(open[:i], open[i+1:]...)
					if a.pipe(x.id) == nil {
						b.DropPeerJoin(x.pj)
						break
					}
					if st := a.VerifyReply(x.id, x.reply, m.now).Status; st != JoinProven {
						b.DropPeerJoin(x.pj)
						if st != JoinDeclined {
							t.Fatal(st)
						}
						break
					}
					confirm, _, err := a.JoinConfirm(x.id, 0, nil)
					if err != nil || a.ActivateJoin(x.id, HandshakePayment{}) != JoinAccepted {
						t.Fatal("activation", err)
					}
					if r.IntN(6) == 0 { // the Confirm is lost with its carrier
						b.DropPeerJoin(x.pj)
						a.AbortUnconfirmed(x.id)
						break
					}
					if _, _, ok, err := x.pj.ReadConfirm(confirm); !ok || err != nil {
						t.Fatal(err)
					}
					before, limit := b.peerAttachments(), b.policy.Limits.AttachmentLimit()
					res := b.ConfirmJoin(x.pj, Carrier{HasIn: true, HasOut: true, In: m.info, Out: m.info})
					if (res == JoinAccepted) != (before < limit) || b.peerAttachments() > max(before, limit) {
						t.Fatalf("confirm %v: %d attachments, then %d, limit %d", res, before, b.peerAttachments(), limit)
					}
				default:
					m.run(Duration(r.IntN(400))*Millisecond, never)
				}
				for i, s := range m.end {
					if s.state != StateActive {
						t.Fatalf("end %d: %v", i, s.err)
					}
					if s.mp.reservedJoins != 0 || s.CarrierLimit() < 2*len(s.pipes) {
						t.Fatalf("end %d: %d reserved, %d carriers for %d pipes", i, s.mp.reservedJoins, s.CarrierLimit(), len(s.pipes))
					}
				}
			}
			for _, x := range open {
				b.DropPeerJoin(x.pj)
				a.FailJoin(x.id, errCWDead)
			}
			setLimit(t, b, 20, 0)
			setLimit(t, a, 20, 0)
			m.run(70*Second, never)
			m.joinTo(20)
		})
	}
}

// An authenticated peer that ignores every limit costs refusals only.
func TestPeerIgnoresLimit(t *testing.T) {
	s, _ := statsMP()
	s.role, s.roleKnown, s.exchange = RoleInitiator, true, exchanged
	s.pipes = s.pipes[:1]
	s.pipes[0].mp.joinerLocal = true
	id := uint64(1)
	for _, limit := range []int{4, 9, 2, 6} {
		setLimit(t, s, limit, 0)
		for range 3 * limit {
			before := s.peerAttachments()
			if got := acceptJoinForTest(t, s, id); got != (before < limit) {
				t.Fatalf("join %d with %d of %d attachments: %t", id, before, limit, got)
			}
			id += 2
		}
		for i := range uint64(2000) {
			if err := s.onPipeFrame(s.pipes[0], &wire.Frame{Kind: wire.KindPipeAbandon, PipeID: id + 2*i}); err != nil {
				t.Fatal(err)
			}
		}
		if len(s.mp.bits) > 200 || len(s.mp.pendAbandon) > 200 {
			t.Fatalf("%d bits and %d answers kept", len(s.mp.bits), len(s.mp.pendAbandon))
		}
		id += 1 << 40
	}
	if len(s.pipes) != 1+9 || s.isClosing() {
		t.Fatalf("%d pipes, closing %t", len(s.pipes), s.isClosing())
	}
}

func TestCapacityBatchAfterLowering(t *testing.T) {
	s := replacementSession(6, 2)
	old := replacementMember(s, true)
	b, err := s.BeginCapacityBatch(s.policy.Revision, 0, Time(Second), []ChangeMember{{Candidate: "c", Directions: DirectionBoth, Attachments: 4}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	setLimit(t, s, 2, 0)
	if s.mp.reservedJoins != 0 || b.Valid() == nil {
		t.Fatalf("%d slots stay reserved above the limit", s.mp.reservedJoins)
	}
	b.Cancel()
	setLimit(t, s, 16, 8)
	if got := s.JoinSlots(); got != 15 {
		t.Fatalf("%d slots after the raise", got)
	}
	if got := s.ReplacementJoinRoom([]MemberID{old}); got != 16 {
		t.Fatalf("replacement room %d", got)
	}
}

// Entering and ending a refusal backoff are capacity changes.
func TestBackoffNotifiesCapacity(t *testing.T) {
	m := quietPair(t, 2, false, 0)
	a := m.end[0]
	changed := func(what string, f func()) {
		t.Helper()
		c := a.WatchCapacity()
		f()
		select {
		case <-c:
		default:
			t.Fatal(what)
		}
	}
	changed("refusal", func() { a.joinRefused(a.pipes[1]) })
	left := a.JoinBackoffLeft(m.now)
	m.run(left-10*Millisecond, never)
	changed("expiry", func() { m.run(20*Millisecond, never) })
	if a.JoinBackoffLeft(m.now) != 0 {
		t.Fatal("backoff outlived its deadline")
	}
}

// Joins under way together that the peer refuses make one round: the wait
// doubles once per round, however many it refused.
func TestConcurrentRefusalsBackOffOnce(t *testing.T) {
	m := quietPair(t, 2, false, 0)
	a, b := m.end[0], m.end[1]
	setLimit(t, a, 9, 0)
	type attempt struct {
		id    uint64
		pj    *PeerJoin
		reply []byte
	}
	for round := range 3 {
		var all []attempt
		for a.JoinReady() {
			id, pj, reply := startSlotJoin(t, m, join.Sealed, false)
			all = append(all, attempt{id, pj, reply})
			m.run(Millisecond, never)
		}
		if len(all) != 7 {
			t.Fatalf("round %d: %d joins", round, len(all))
		}
		until := Time(0)
		for i, j := range all {
			b.DropPeerJoin(j.pj)
			if a.VerifyReply(j.id, j.reply, m.now).Status != JoinDeclined {
				t.Fatal("expected a refusal")
			}
			if i == 0 {
				until = m.now.Add(Second << round)
			}
			if a.mp.backoffUntil != until {
				t.Fatalf("round %d, refusal %d: retry at %v, want %v", round, i, a.mp.backoffUntil, until)
			}
			m.run(20*Millisecond, never)
		}
		if a.JoinReady() {
			t.Fatal("joined during the backoff")
		}
		m.run(until.Sub(m.now), never)
	}
	if n := a.pathStats().JoinRefusals; n != 21 {
		t.Fatalf("%d refusals counted", n)
	}
}

// A join the peer accepts and then abandons for its limits counts with the
// refusals before it: the wait goes on doubling. A join that stays starts
// the series again, one of the refused round does not.
func TestAbandonedJoinKeepsBackoff(t *testing.T) {
	m := quietPair(t, 2, false, 0)
	a, b := m.end[0], m.end[1]
	setLimit(t, a, 9, 0)
	setLimit(t, b, 9, 0)
	abandoned := func(want Duration) {
		t.Helper()
		m.join()
		p := a.pipes[len(a.pipes)-1]
		m.run(100*Millisecond, never)
		if p.mp.out != OutActive {
			t.Fatal("the join did not succeed")
		}
		a.peerAbandon(p, wire.PipeResourceLimit)
		if left := a.JoinBackoffLeft(m.now); left != want {
			t.Fatalf("waits %v, want %v", left, want)
		}
		m.run(want, never)
	}
	for _, want := range []Duration{Second, 2 * Second, 4 * Second} {
		abandoned(want)
	}
	m.join()
	m.run(100*Millisecond, never)
	abandoned(Second)

	refused, pj, reply := startSlotJoin(t, m, join.Sealed, true)
	m.join() // under way together with the refused one
	b.DropPeerJoin(pj)
	if a.VerifyReply(refused, reply, m.now).Status != JoinDeclined {
		t.Fatal("expected a refusal")
	}
	m.run(a.JoinBackoffLeft(m.now), never)
	abandoned(2 * Second)
}

// A refusal that arrives after the backoff of its round has passed starts
// no further wait.
func TestLateRefusalOfEarlierRound(t *testing.T) {
	m := quietPair(t, 2, false, 0)
	a, b := m.end[0], m.end[1]
	setLimit(t, a, 9, 0)
	first, pj1, reply1 := startSlotJoin(t, m, join.Sealed, false)
	late, pj2, reply2 := startSlotJoin(t, m, join.Sealed, false)
	b.DropPeerJoin(pj1)
	b.DropPeerJoin(pj2)
	m.run(Millisecond, never)
	a.VerifyReply(first, reply1, m.now)
	m.run(a.JoinBackoffLeft(m.now), never)
	a.VerifyReply(late, reply2, m.now)
	if !a.JoinReady() || a.JoinBackoffLeft(m.now) != 0 {
		t.Fatal("an earlier round extended the backoff")
	}
	id, pj, reply := startSlotJoin(t, m, join.Sealed, false)
	b.DropPeerJoin(pj)
	m.run(Millisecond, never)
	a.VerifyReply(id, reply, m.now)
	if left := a.JoinBackoffLeft(m.now); left != 2*Second {
		t.Fatalf("second round waits %v", left)
	}
}

// The first PIPE_PINGs of joined pipes have room of their own: they neither
// wait behind the probes of other pipes nor take their place. At no time
// does a session exceed both allowances.
func TestJoinPingAllowance(t *testing.T) {
	s := &Session{now: Time(Second), mp: &multiPath{}}
	pipes := make([]*Pipe, 20)
	for i := range pipes {
		p := &Pipe{id: uint64(2 * (i + 1)), mp: &attach{needPing: true, pingSince: s.now}, out: &outDir{lanes: []*outLane{{}}}}
		if i < 10 {
			p.mp.pingsSent = 1 // a lost pipe, waiting longer
			p.mp.pingSince--
		}
		pipes[i] = p
		s.mp.clock.ping.add(p)
	}
	var sent []Time
	send := func() (old, joined int) {
		for _, p := range pipes {
			if !p.mp.needPing || !s.pingTurn(p) {
				continue
			}
			if p.mp.pingsSent == 0 {
				joined++
			} else {
				old++
			}
			s.pingSent(p)
			p.mp.needPing = false
			p.mp.pingsSent++
			s.mp.clock.ping.remove(p)
			sent = append(sent, s.now)
		}
		return old, joined
	}
	for _, want := range [][2]int{{8, 4}, {2, 6}} {
		if old, joined := send(); old != want[0] || joined != want[1] {
			t.Fatalf("at %v: %d probes and %d first PIPE_PINGs, want %v", s.now, old, joined, want)
		}
		if old, joined := send(); old+joined != 0 {
			t.Fatal("sent beyond the limit")
		}
		if next := s.pingNext(); len(s.mp.clock.ping) != 0 && next != s.now.Add(Second) {
			t.Fatalf("next PIPE_PING at %v", next)
		}
		s.now = s.now.Add(Second)
	}
	if len(sent) != len(pipes) {
		t.Fatalf("%d of %d sent", len(sent), len(pipes))
	}
}
