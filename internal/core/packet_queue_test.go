package core

import (
	"errors"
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
	st, err := s.OpenStream(true)
	if err != nil {
		t.Fatal(err)
	}
	s.EnablePacketStream(st, 1000)
	return s, st
}

func tryPacket(t *testing.T, s *Session, st *Stream, rep DatagramRepresentation, n int) PacketForm {
	t.Helper()
	f, w, err := s.WritePacket(DatagramRequest{Stream: st, Payload: make([]byte, n), At: s.now, Representation: rep}, false)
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
	s, st := packetSession(t, 10_000)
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
		if c := s.streamSendCharge(st); c > 10_000+1000 {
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
	s, st := packetSession(t, 3000)
	tryPacket(t, s, st, CapsuleOnly, 1000) // committed, unsent: charged, never evicted
	f, w, err := s.WritePacket(DatagramRequest{Stream: st, Payload: make([]byte, 1000), At: s.now, Representation: CapsuleOnly}, true)
	if err != nil || f != PacketCapsuleQueued || w == nil {
		t.Fatalf("blocking: %d, %v, %v", f, w, err)
	}
	if err := s.SendDatagram(st, 0, make([]byte, 500)); err != nil { // admission 3
		t.Fatal(err)
	}
	tryPacket(t, s, st, CapsuleOnly, 500) // admission 4: charge 3000
	if s.streamSendCharge(st) != 3000 {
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
	if done, _ := w.Done(); done || len(st.pkt.q) != 2 || st.pkt.q[0].wait != w {
		t.Fatalf("blocking entry moved: %v, %d", done, len(st.pkt.q))
	}
	// Z3-T10 (core): a cancelled blocking entry is removed and never sent.
	if !s.CancelCapsule(st, w) || len(st.pkt.q) != 1 || s.CancelCapsule(st, w) {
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
	if f, _, err := s.WritePacket(DatagramRequest{Stream: st, Payload: make([]byte, 1000), At: s.now, Representation: CapsuleOnly, Options: ttl}, false); err != nil || f != PacketCapsuleQueued {
		t.Fatalf("ttl: %d, %v", f, err)
	}
	for range 3 {
		tryPacket(t, s, st, CapsuleOnly, 1000)
	}
	_, w, _ := s.WritePacket(DatagramRequest{Stream: st, Payload: make([]byte, 1000), At: s.now, Representation: CapsuleOnly}, true)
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
	if ps.PendingCapsuleBytes != 0 || len(st.pkt.q) != 0 || s.stats.DatagramsDroppedSend != 0 {
		t.Fatalf("left: %+v", ps)
	}
	s.ReleaseSend(st)
	if u := s.sendMemory.charged(); u > before {
		t.Fatalf("send memory %d -> %d", before, u)
	}
	if _, _, err := s.WritePacket(DatagramRequest{Stream: st, Payload: []byte{1}, At: s.now, Representation: CapsuleOnly}, false); err == nil ||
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
	_, w, _ := s.WritePacket(DatagramRequest{Stream: st, Payload: make([]byte, 1000), At: s.now, Representation: CapsuleOnly}, true)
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
