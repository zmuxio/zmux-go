package core

import (
	"testing"
)

// stream_queue is the one per-stream send count: datagrams and capsules,
// committed unsent ones included, one entry each. A datagram over it
// drops the oldest evictable entries, never itself.
func TestStreamQueueCountsDatagramsAndCapsules(t *testing.T) {
	s, st := packetSession(t, 1<<20)
	s.cfg.DgramStreamQ = 4
	tryPacket(t, s, st, CapsuleOnly, 10) // committed, unsent: one entry
	for range 4 {
		if err := s.TrySendDatagram(st, 0, make([]byte, 10), DatagramOptions{}, s.Now()); err != nil {
			t.Fatal(err)
		}
	}
	f := s.dg.flows[st]
	if s.streamSendEntries(st) != 4 || len(f.queue) != 3 || s.stats.DatagramSendDrops.QueueOverflow != 1 {
		t.Fatalf("entries %d, queued datagrams %d, overflow %d", s.streamSendEntries(st), len(f.queue), s.stats.DatagramSendDrops.QueueOverflow)
	}
}

// With no evictable entry left the new datagram is still admitted.
func TestStreamQueueKeepsNewDatagram(t *testing.T) {
	s, st := packetSession(t, 1<<20)
	s.cfg.DgramStreamQ = 1
	tryPacket(t, s, st, CapsuleOnly, 1000) // committed: not evictable
	f, w, err := s.SendPacket(DatagramRequest{Stream: st, Payload: make([]byte, 1000), At: s.now, Representation: CapsuleOnly}, true)
	if err != nil || f != PacketCapsuleQueued || w == nil {
		t.Fatalf("blocking: %d, %v, %v", f, w, err)
	}
	if err := s.TrySendDatagram(st, 0, make([]byte, 10), DatagramOptions{}, s.Now()); err != nil {
		t.Fatal(err)
	}
	if q := s.dg.flows[st]; q == nil || len(q.queue) != 1 || s.stats.DatagramsDroppedSend != 0 {
		t.Fatalf("new datagram not kept: dropped %d", s.stats.DatagramsDroppedSend)
	}
}

// CoDel's sojourn excludes the time the shaping engine held a datagram on
// purpose; a drop it makes counts under CoDel.
func TestDatagramCoDelExcludesShapingHold(t *testing.T) {
	s, _ := channelSession(t, nil, false)
	s.cfg.DgramTarget = 20 * Millisecond
	for range 3 {
		if err := s.TrySendDatagram(nil, 0, []byte("x"), DatagramOptions{}, s.Now()); err != nil {
			t.Fatal(err)
		}
	}
	f := s.dg.flows[nil]
	s.SetNow(s.now.Add(Second))
	for i := range f.queue {
		f.queue[i].delay.spent = Second // held by shaping the whole time
	}
	for range 2 {
		s.SetNow(s.now.Add(200 * Millisecond))
		for i := range f.queue {
			f.queue[i].delay.spent += 200 * Millisecond
		}
		if s.datagramCoDel(f) {
			t.Fatal("CoDel dropped a datagram that only waited for shaping")
		}
	}
	for i := range f.queue {
		f.queue[i].delay.spent = 0
	}
	dropped := false
	for range 3 {
		s.SetNow(s.now.Add(200 * Millisecond))
		dropped = dropped || s.datagramCoDel(f)
	}
	if !dropped || s.stats.DatagramSendDrops.CoDel == 0 || s.stats.DatagramSendDrops.CoDel != s.stats.DatagramsDroppedSend {
		t.Fatalf("CoDel drops %d of %d", s.stats.DatagramSendDrops.CoDel, s.stats.DatagramsDroppedSend)
	}
}

// A negative stream_queue sets no per-stream count in either direction:
// only the session bounds apply.
func TestStreamQueueNegativeUnbounded(t *testing.T) {
	s, st := packetSession(t, 1<<20)
	s.cfg.DgramStreamQ = -1
	for range 40 {
		if err := s.TrySendDatagram(st, 0, make([]byte, 10), DatagramOptions{}, s.Now()); err != nil {
			t.Fatal(err)
		}
	}
	if f := s.dg.flows[st]; len(f.queue) != 40 || s.stats.DatagramsDroppedSend != 0 {
		t.Fatalf("send: queued %d, dropped %d", len(f.queue), s.stats.DatagramsDroppedSend)
	}
	r := capacitySession()
	r.cfg.DgramStreamQ = -1
	rs := r.newStream(true, false)
	rs.id, rs.idSet = 1, true
	for range 40 {
		r.queueDatagram(rs, receivedDgram{data: []byte("x")})
	}
	if len(rs.dg.q) != 40 || r.stats.DatagramsDroppedRecv != 0 {
		t.Fatalf("receive: queued %d, dropped %d", len(rs.dg.q), r.stats.DatagramsDroppedRecv)
	}
}
