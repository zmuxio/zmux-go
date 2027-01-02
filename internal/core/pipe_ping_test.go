package core

import (
	"errors"
	"slices"
	"testing"
)

// Requests made while one is under way share it; the next one is a new
// PIPE_PING. A changed path starts it again.
func TestPingPipe(t *testing.T) {
	s, p, q := quietWriterPipes()
	s.feat.Multipath = true
	s.SetNow(Time(Second))
	ticket := func(want uint64) {
		t.Helper()
		if got, err := s.PingPipe(q.id, NewSignal()); got != want || err != nil {
			t.Fatalf("ticket %d, %v; want %d", got, err, want)
		}
	}
	x := &q.mp.ping
	ticket(1)
	ticket(1)
	if !q.mp.needPing || p.mp.needPing || q.mp.reval {
		t.Fatal("wrong pipe asked, or doubted")
	}
	x.sent(100, s.now)
	ticket(1)
	s.SetNow(s.now.Add(30 * Millisecond))
	x.acked(s, 99)
	if done, _ := s.PipePingDone(q.id, 1); done {
		t.Fatal("done before its acknowledgement")
	}
	q.mp.needPing = false
	s.PipeNetworkChanged(q.id, s.now)
	x.acked(s, 100)
	if done, _ := s.PipePingDone(q.id, 1); done || !q.mp.needPing {
		t.Fatal("the answer of the old path counted")
	}
	x.sent(200, s.now)
	s.SetNow(s.now.Add(20 * Millisecond))
	x.acked(s, 200)
	if done, rtt := s.PipePingDone(q.id, 1); !done || rtt != 20*Millisecond || x.waiters != nil {
		t.Fatalf("done %v after %v", done, rtt)
	}
	ticket(2)
	q.out = nil
	if _, err := s.PingPipe(q.id, nil); !errors.Is(err, ErrPipeDirection) {
		t.Fatalf("receive-only pipe: %v", err)
	}
	if _, err := s.PingPipe(99, nil); !errors.Is(err, ErrPipeGone) {
		t.Fatalf("unknown pipe: %v", err)
	}
}

// A probe of the session's own that is on its way answers a request too, and
// one that nobody waits for is not sent again when the path changes.
func TestPingPipeJoinsProbe(t *testing.T) {
	s, _, q := quietWriterPipes()
	s.feat.Multipath = true
	s.SetNow(Time(Second))
	x := &q.mp.ping
	x.sent(100, s.now)
	s.SetNow(s.now.Add(10 * Millisecond))
	sig := NewSignal()
	if got, err := s.PingPipe(q.id, sig); got != 1 || err != nil || q.mp.needPing {
		t.Fatalf("ticket %d, %v, another probe owed: %v", got, err, q.mp.needPing)
	}
	s.SetNow(s.now.Add(10 * Millisecond))
	x.acked(s, 100)
	if done, rtt := s.PipePingDone(q.id, 1); !done || rtt != 20*Millisecond || !slices.Contains(s.wakes, sig) {
		t.Fatalf("done %v after %v", done, rtt)
	}
	x.sent(200, s.now)
	s.restartPing(q)
	if q.mp.needPing || x.end != 0 {
		t.Fatal("a probe nobody waits for was sent again")
	}
	if got, err := s.PingPipe(q.id, nil); got != 2 || err != nil || !q.mp.needPing {
		t.Fatalf("ticket %d, %v, a probe owed: %v", got, err, q.mp.needPing)
	}
}

// The start of closing ends every wait, as it does for Ping of the session.
func TestPingPipeClosing(t *testing.T) {
	s, _, q := quietWriterPipes()
	s.feat.Multipath = true
	s.SetNow(Time(Second))
	sig := NewSignal()
	if _, err := s.PingPipe(q.id, sig); err != nil {
		t.Fatal(err)
	}
	s.Close(0, nil)
	if !s.isClosing() || q.mp.ping.waiters != nil || !slices.Contains(s.wakes, sig) {
		t.Fatalf("closing %v, %d waiters left", s.isClosing(), len(q.mp.ping.waiters))
	}
	if _, err := s.PingPipe(q.id, sig); err == nil || q.mp.ping.waiters != nil {
		t.Fatalf("a ping while closing: %v", err)
	}
}
