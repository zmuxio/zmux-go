package core

import (
	"errors"
	"fmt"
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// packetSession is a session whose output never runs: a stream's committed
// bytes stay unsent, so the capsule queue holds everything after the first.
func packetSession(t *testing.T, budget uint64) (*Session, *Stream) {
	t.Helper()
	s, _ := channelSession(t, nil, false)
	s.peer.MaxStreamDataBidiRem = 1 << 20
	s.loc[0].limit = 10
	s.conn.sendMax = 1 << 20
	s.cfg.DgramStreamSize = budget
	st, err := s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	s.EnablePacketStream(st, 1000)
	return s, st
}

func tryPacket(t *testing.T, s *Session, st *Stream, rep DatagramRepresentation, n int) PacketForm {
	t.Helper()
	f, w, err := s.SendPacket(DatagramRequest{Stream: st, Payload: make([]byte, n), At: s.now, Representation: rep}, false)
	if err != nil || w != nil {
		t.Fatalf("try write: %v, %v", err, w)
	}
	s.DispatchCapsules()
	return f
}

// Z3-T1, Z3-T4: try writes never wait; the stream's charge stays within
// the budget plus one packet and its unsent capsule bytes within one
// largest capsule; a lone packet above the budget is kept.
func TestPacketQueueBoundedWithoutWaiting(t *testing.T) {
	budget := sendCharge(10, 10_000)
	s, st := packetSession(t, uint64(budget))
	capCap := uint64(wire.MaxCapsuleLen(1000))
	immediate := 0
	for i := range 100 {
		switch f := tryPacket(t, s, st, CapsuleOnly, 1000); f {
		case PacketCapsule:
			immediate++
		case PacketCapsuleQueued:
		default:
			t.Fatalf("packet %d: form %d", i, f)
		}
		if c := s.streamSendCharge(st); c > budget+sendCharge(1, 1000) {
			t.Fatalf("packet %d: charge %d", i, c)
		}
		if u := st.unsent(); u > capCap {
			t.Fatalf("packet %d: %d unsent bytes", i, u)
		}
	}
	ps := s.PacketStats(st)
	if immediate != 1 || ps.SentCapsules != 1 || ps.QueuedCapsules != 99 || ps.DroppedOverflow != 100-1-9 {
		t.Fatalf("immediate %d, %+v", immediate, ps)
	}
	if ps.PendingCapsuleBytes != 10_000 || s.stats.CapsulesDroppedSend.QueueOverflow != ps.DroppedOverflow ||
		s.stats.DatagramsDroppedSend != 0 {
		t.Fatalf("pending %d, session %+v / %d", ps.PendingCapsuleBytes, s.stats.CapsulesDroppedSend, s.stats.DatagramsDroppedSend)
	}

	// Z3-T4: alone above the budget.
	s, st = packetSession(t, 500)
	if f := tryPacket(t, s, st, CapsuleOnly, 1000); f != PacketCapsule {
		t.Fatalf("oversized first: %d", f)
	}
	if f := tryPacket(t, s, st, CapsuleOnly, 1000); f != PacketCapsuleQueued {
		t.Fatalf("oversized queued: %d", f)
	}
}

// Z3-T3, Z3-T11: datagrams and try capsules share the budget and are
// evicted in admission order; blocking entries are never evicted; an
// evicted datagram counts in the session's DatagramsDroppedSend and the
// stream's DroppedOverflow, an evicted capsule only in CapsulesDroppedSend.
func TestPacketQueueSharesBudgetWithDatagrams(t *testing.T) {
	s, st := packetSession(t, uint64(sendCharge(4, 3000)))
	tryPacket(t, s, st, CapsuleOnly, 1000) // committed, unsent: charged, never evicted
	f, w, err := s.SendPacket(DatagramRequest{Stream: st, Payload: make([]byte, 1000), At: s.now, Representation: CapsuleOnly}, true)
	if err != nil || f != PacketCapsuleQueued || w == nil {
		t.Fatalf("blocking: %d, %v, %v", f, w, err)
	}
	if err := s.TrySendDatagram(st, 0, make([]byte, 500), DatagramOptions{}, s.Now()); err != nil { // admission 3
		t.Fatal(err)
	}
	tryPacket(t, s, st, CapsuleOnly, 500) // admission 4: the whole budget
	if s.streamSendCharge(st) != sendCharge(4, 3000) {
		t.Fatalf("charge %d", s.streamSendCharge(st))
	}
	tryPacket(t, s, st, DatagramOrCapsule, 400) // a datagram: evicts the older datagram first
	ps := s.PacketStats(st)
	if ps.DroppedOverflow != 1 || s.stats.DatagramsDroppedSend != 1 || s.stats.CapsulesDroppedSend.QueueOverflow != 0 {
		t.Fatalf("first eviction: %+v, %d, %+v", ps, s.stats.DatagramsDroppedSend, s.stats.CapsulesDroppedSend)
	}
	tryPacket(t, s, st, CapsuleOnly, 500) // evicts the queued try capsule (admission 4)
	ps = s.PacketStats(st)
	if ps.DroppedOverflow != 2 || s.stats.DatagramsDroppedSend != 1 || s.stats.CapsulesDroppedSend.QueueOverflow != 1 {
		t.Fatalf("second eviction: %+v, %d, %+v", ps, s.stats.DatagramsDroppedSend, s.stats.CapsulesDroppedSend)
	}
	if done, _ := w.Done(); done || st.optional().pkt.q.n != 2 || st.optional().pkt.q.at(0).wait != w {
		t.Fatalf("blocking entry moved: %v, %d", done, st.optional().pkt.q.n)
	}
	// Z3-T10 (core): a cancelled blocking entry is removed and never sent.
	if !s.CancelCapsule(st, w) || st.optional().pkt.q.n != 1 || s.CancelCapsule(st, w) {
		t.Fatal("cancel")
	}
}

// Z3-T7, Z3-T8: an expired entry drops as deadline at dispatch; ending the
// sending part drops every queued try entry as flow_closed, fails a
// blocking writer and returns the memory.
func TestPacketQueueDeadlineAndClose(t *testing.T) {
	s, st := packetSession(t, 100_000)
	before := s.sendMemory.charged()
	tryPacket(t, s, st, CapsuleOnly, 1000)
	ttl := DatagramOptions{DeadlineMode: DatagramDeadlineAfter, TTL: Millisecond}
	if f, _, err := s.SendPacket(DatagramRequest{Stream: st, Payload: make([]byte, 1000), At: s.now, Representation: CapsuleOnly, Options: ttl}, false); err != nil || f != PacketCapsuleQueued {
		t.Fatalf("ttl: %d, %v", f, err)
	}
	for range 3 {
		tryPacket(t, s, st, CapsuleOnly, 1000)
	}
	_, w, _ := s.SendPacket(DatagramRequest{Stream: st, Payload: make([]byte, 1000), At: s.now, Representation: CapsuleOnly}, true)
	s.SetNow(s.now.Add(2 * Millisecond))
	st.snd.sent = st.snd.q.end // the committed capsule was written
	s.syncUnsent(st)
	s.DispatchCapsules()
	ps := s.PacketStats(st)
	if ps.DroppedDeadline != 1 || ps.SentCapsules != 2 || s.stats.CapsulesDroppedSend.Deadline != 1 {
		t.Fatalf("deadline: %+v", ps)
	}
	s.Reset(st, 0)
	s.DispatchCapsules()
	ps = s.PacketStats(st)
	if done, err := w.Done(); ps.DroppedClosed != 2 || !done || err == nil || s.stats.CapsulesDroppedSend.FlowClosed != 2 {
		t.Fatalf("close: %+v, %v %v", ps, done, err)
	}
	if ps.PendingCapsuleBytes != 0 || st.optional().pkt.q.n != 0 || s.stats.DatagramsDroppedSend != 0 {
		t.Fatalf("left: %+v", ps)
	}
	if u := s.sendMemory.charged(); u > before {
		t.Fatalf("send memory %d -> %d", before, u)
	}
	if _, _, err := s.SendPacket(DatagramRequest{Stream: st, Payload: []byte{1}, At: s.now, Representation: CapsuleOnly}, false); err == nil ||
		errors.Is(err, ErrInvalid) {
		t.Fatalf("after reset: %v", err)
	}
}

// Z3-T8 (session close): closing the session drops every queued entry
// once as flow_closed, fails a blocking writer and returns the memory.
func TestPacketQueueSessionClose(t *testing.T) {
	s, st := packetSession(t, 100_000)
	before := s.sendMemory.charged()
	tryPacket(t, s, st, CapsuleOnly, 1000) // committed
	for range 3 {
		tryPacket(t, s, st, CapsuleOnly, 1000)
	}
	_, w, _ := s.SendPacket(DatagramRequest{Stream: st, Payload: make([]byte, 1000), At: s.now, Representation: CapsuleOnly}, true)
	s.releaseAll()
	s.DispatchCapsules()
	s.releaseAll()
	ps := s.PacketStats(st)
	if done, err := w.Done(); !done || err == nil || ps.DroppedClosed != 3 || s.stats.CapsulesDroppedSend.FlowClosed != 3 {
		t.Fatalf("%v %v, %+v, %+v", done, err, ps, s.stats.CapsulesDroppedSend)
	}
	if ps.PendingCapsuleBytes != 0 || len(s.pkts) != 0 || s.sendMemory.charged() > before {
		t.Fatalf("left %+v, %d queues, memory %d -> %d", ps, len(s.pkts), before, s.sendMemory.charged())
	}
}

func TestCapsulePrefixAtSmallStreamLimit(t *testing.T) {
	s, st := packetSession(t, 100000)
	const n = 48000
	st.optional().pkt.maxPacket = n
	st.optional().pkt.capCap = wire.MaxCapsuleLen(n)
	s.SetSendBuffer(st, 16<<10)
	if form := tryPacket(t, s, st, CapsuleOnly, n); form != PacketCapsule {
		t.Fatalf("form %v", form)
	}
	if st.unsent() != 16384 || st.optional().pkt.suffix == nil || s.PacketStats(st).PendingCapsuleBytes != n {
		t.Fatal("not staged")
	}
	if took, err := s.Write(st, []byte{1}, false); took != 0 || err != nil {
		t.Fatal("interleaved")
	}
	if err := s.Finish(st); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		sp := &st.snd
		if st.unsent() > 16384 {
			t.Fatal("limit exceeded")
		}
		s.advanceFlight(st, sp.q.end)
		s.DispatchCapsules()
	}
	if !st.snd.finWr || st.optional().pkt.suffix != nil || s.PacketStats(st).PendingCapsuleBytes != 0 || s.dg.capsuleBytes != 0 || st.snd.appWritten != uint64(n+wire.CapsuleHeaderLen(wire.CapsuleDatagram, 0, n)) {
		t.Fatal("incorrect end of capsule")
	}
	st.snd.q.drop()
}

func TestSpliceCapsulesWaitForWholeGroup(t *testing.T) {
	cfg := DefaultConfig()
	b := NewBudget(8 << 20)
	cfg.Budget = b
	if err := cfg.ReserveReceive(); err != nil {
		t.Fatal(err)
	}
	s, _ := channelSessionWithConfig(t, cfg, nil, false)
	defer s.finishClose()
	s.loc[0].limit = 2
	s.peer.MaxStreamDataBidiRem = 1 << 20
	s.conn.sendMax = 1 << 20
	st, err := s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	s.EnablePacketStream(st, 1000)
	if !s.sendMemory.adjust(sendWorkingSpace) {
		t.Fatal("workspace")
	}
	defer s.sendMemory.adjust(-sendWorkingSpace)
	start := b.Used()
	b.SetLimit(start + 4096)
	var wait *BudgetWait
	r := DatagramRequest{Stream: st, Representation: CapsuleOnly, PacketMax: 1000, Funding: &wait}
	members := []SpliceCapsuleMember{{Payload: []byte("a")}, {Payload: []byte("b")}}
	single := uint64(capsuleCost) + uint64(wire.CapsuleHeaderLen(wire.CapsuleDatagram, 0, 1)) + 1
	if !b.TryCharge(4096 - single) {
		t.Fatal("reserve")
	}
	attempt := func() error { return s.StageSpliceCapsules(r, PacketEgressSelection{}, Never, members) }
	if err := attempt(); !errors.Is(err, ErrMemoryBudget) || wait == nil || budgetReleased(wait.Done()) || b.Used() != start+4096-single || st.optional().pkt.q.n != 0 {
		t.Fatal(err, b.Used(), wait)
	}
	b.Release(single - 1)
	if budgetReleased(wait.Done()) {
		t.Fatal("partial funding woke group")
	}
	b.Release(1)
	if !budgetReleased(wait.Done()) {
		t.Fatal("missed full grant")
	}
	if !wait.Claim() {
		t.Fatal("claim")
	}
	defer wait.Cancel()
	wait = nil
	if err := attempt(); err != nil || b.Used() != start+4096 || wait != nil {
		t.Fatal(err, b.Used())
	}
}

// The session lists a packet stream only while it holds capsules: idle and
// ended streams leave no reference, however the stream ends.
func TestPacketQueueListedWhileHolding(t *testing.T) {
	ends := map[string]func(*Session, *Stream){
		"reset":   func(s *Session, st *Stream) { s.Reset(st, 1) },
		"stopped": func(s *Session, st *Stream) { s.onStopSending(st, 1) },
		"delivered": func(s *Session, st *Stream) {
			if err := s.Finish(st); err != nil {
				t.Error(err)
			}
			s.DispatchCapsules()
			s.sendTerminal(st, sendDataRecvd)
		},
	}
	for name, end := range ends {
		for _, packets := range []int{0, 1, 3} {
			t.Run(fmt.Sprintf("%s/%d", name, packets), func(t *testing.T) {
				s, st := packetSession(t, 100_000)
				other, err := s.TryOpen(true, nil, nil)
				if err != nil {
					t.Fatal(err)
				}
				s.EnablePacketStream(other, 1000)
				if len(s.pkts) != 0 {
					t.Fatalf("%d idle streams listed", len(s.pkts))
				}
				for range packets {
					tryPacket(t, s, st, CapsuleOnly, 1000)
				}
				tryPacket(t, s, other, CapsuleOnly, 1000)
				end(s, st)
				s.DispatchCapsules()
				if name == "stopped" || name == "reset" {
					s.sendTerminal(st, sendResetRecvd)
				}
				s.EnablePacketStream(st, 1000)
				if len(s.pkts) != 1 || s.pkts[0].st != other || s.dg.capsuleCount != 1 {
					t.Fatalf("%d streams listed, %d capsules", len(s.pkts), s.dg.capsuleCount)
				}
				s.releaseAll()
				for _, pq := range s.pkts[:cap(s.pkts)] {
					if pq != nil {
						t.Fatal("an unlisted stream is still referenced")
					}
				}
				if s.dg.capsuleCount != 0 || s.dg.capsuleBytes != 0 {
					t.Fatalf("left %d capsules, %d bytes", s.dg.capsuleCount, s.dg.capsuleBytes)
				}
			})
		}
	}
}
