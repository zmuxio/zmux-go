package core

import (
	"errors"
	"testing"
)

// The per-stream send byte budget is DgramStreamSize, whether or not the
// peer negotiated anything beyond datagrams: queued stream datagrams drop
// the oldest until the newest fits, and a single datagram above the budget
// is kept alone.
func TestStreamSendBudgetIsDgramStreamSize(t *testing.T) {
	s, _ := channelSession(t, nil, false)
	s.peer.MaxStreamDataBidiRem = 1 << 20
	s.loc[0].limit = 10
	s.cfg.DgramStreamSize = uint64(sendCharge(2, 10))
	st, err := s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if err := s.TrySendDatagram(st, 0, []byte("abcd"), DatagramOptions{}, s.Now()); err != nil {
			t.Fatal(err)
		}
	}
	f := s.dg.flows[st]
	if len(f.queue) != 2 || f.bytes != 8 || s.stats.DatagramsDroppedSend != 1 {
		t.Fatalf("queue %d, bytes %d, dropped %d", len(f.queue), f.bytes, s.stats.DatagramsDroppedSend)
	}
	if err := s.TrySendDatagram(st, 0, make([]byte, 2000), DatagramOptions{}, s.Now()); err != nil {
		t.Fatal(err)
	}
	f = s.dg.flows[st]
	if len(f.queue) != 1 || f.bytes != 2000 || s.stats.DatagramsDroppedSend != 3 {
		t.Fatalf("oversized alone: queue %d, bytes %d, dropped %d", len(f.queue), f.bytes, s.stats.DatagramsDroppedSend)
	}
	// Session datagrams are bound only by the session limits.
	for range 3 {
		if err := s.TrySendDatagram(nil, 0, []byte("abcd"), DatagramOptions{}, s.Now()); err != nil && !errors.Is(err, ErrNotNegotiated) {
			t.Fatal(err)
		}
	}
	if g := s.dg.flows[nil]; g != nil && len(g.queue) != 3 {
		t.Fatalf("session flow trimmed to %d", len(g.queue))
	}
}
