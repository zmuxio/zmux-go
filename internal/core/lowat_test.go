package core

import "testing"

// TestNotsentLowat: the carrier's low-water mark is max(floor, R_p x
// RTT_min_p / 8), the floor before a measured rate.
func TestNotsentLowat(t *testing.T) {
	s, _ := statsMP()
	s.feat.Multipath, s.ack = true, newAckState(s)
	p := s.pipes[0]
	const floor = 32 << 10
	if got := s.NotsentLowat(p.id, floor); got != floor {
		t.Fatalf("before a sample: %d, want the floor", got)
	}
	setPathTime(s, Second)
	p.mp.rtt.update(80*Millisecond, 0, 0, s.now, false)
	p.out.snd.re.sample(100e6, false, true, 0, s.now, nil)
	if !p.out.snd.re.measured {
		t.Fatal("rate sample not measured")
	}
	want := uint64(p.out.snd.re.value() * 0.080 / 8)
	if got := s.NotsentLowat(p.id, floor); got != want || got <= floor {
		t.Fatalf("mark %d, want %d", got, want)
	}
	// A slow path keeps the floor.
	q := s.pipes[1]
	q.mp.rtt.update(10*Millisecond, 0, 0, s.now, false)
	q.out.snd.re.sample(1e6, false, true, 0, s.now, nil)
	if got := s.NotsentLowat(q.id, floor); got != floor {
		t.Fatalf("slow path mark %d, want the floor", got)
	}
}

// TestBacklogBoundCarrier: a carrier that reports its unsent bytes but has
// no low-water mark is not paced; the core hands it at most the mark
// beyond what it holds, and a full carrier is gated until a re-check that
// wakes the writer to read the count again.
func TestBacklogBoundCarrier(t *testing.T) {
	s, _ := statsMP()
	s.feat.Multipath, s.ack = true, newAckState(s)
	p := s.pipes[0]
	p.out.lanes[0].info.Backlog = true
	setPathTime(s, Second)
	if s.paced(p) {
		t.Fatal("a backlog-bound carrier is paced")
	}
	mark := s.NotsentLowat(p.id, s.lowWaterFloor())
	if got := s.paceRoom(p); got != int64(mark) {
		t.Fatalf("empty carrier: room %d, want the mark %d", got, mark)
	}
	s.SetCarrierUnsent(p.id, 0, mark-1000, s.now)
	if got := s.paceRoom(p); got != 1000 {
		t.Fatalf("room %d, want 1000", got)
	}
	s.SetCarrierUnsent(p.id, 0, mark+1, s.now)
	if got := s.paceRoom(p); got != 0 || !s.limHeld(p) {
		t.Fatalf("full carrier: room %d, held %v", got, s.limHeld(p))
	}
	at := s.paceTimers.Next()
	if at < s.now.Add(Millisecond) || at > s.now.Add(20*Millisecond) {
		t.Fatalf("re-check at %v, want 1 to 20 ms after %v", at, s.now)
	}
	s.SetCarrierUnsent(p.id, 0, 0, s.now)
	s.SetNow(at)
	s.paceTimeout(at)
	if s.limHeld(p) {
		t.Fatal("still gated after the re-check")
	}
	if got := s.paceRoom(p); got != int64(mark) {
		t.Fatalf("drained carrier: room %d, want %d", got, mark)
	}
}
