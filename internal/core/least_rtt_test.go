package core

import "testing"

// A loaded pipe never turns its queue into the base: the base expires instead.
func TestLeastRTT(t *testing.T) {
	const life = 90 * Second
	var l leastRTT
	if l.reading(0, life).Has {
		t.Fatal("a value before the first round trip")
	}
	for _, x := range []struct {
		at       Duration // in seconds
		rtt      Duration // in milliseconds, 0: none
		unqueued bool
		want     Duration
		current  bool
	}{
		{at: 1, rtt: 50, unqueued: true, want: 50, current: true},
		{at: 60, rtt: 300, want: 50, current: true},
		{at: 90, rtt: 300, want: 50, current: true},
		{at: 91, rtt: 300, want: 50},
		{at: 100, rtt: 60, unqueued: true, want: 60, current: true},
		{at: 101, rtt: 40, want: 40, current: true}, // smaller than the least: no queue made it
		{at: 150, rtt: 70, unqueued: true, want: 40, current: true},
		{at: 191, want: 70, current: true}, // the next one takes over
		{at: 192, rtt: 500, want: 70, current: true},
		{at: 240, want: 70},
	} {
		now := Time(x.at * Second)
		if x.rtt != 0 {
			l.observe(x.rtt*Millisecond, now, x.unqueued, life)
		}
		if r := l.reading(now, life); r.Value != x.want*Millisecond || r.Current(now) != x.current {
			t.Fatalf("at %d s: %v, current %t; want %d ms, %t", x.at, r.Value, r.Current(now), x.want, x.current)
		}
	}
}

// acked lets an acknowledgement with the given round trip arrive on p.
func acked(s *Session, p *Pipe, rtt Duration, under uint64) {
	p.path().observeRTT(rtt, 0, s.now, false)
	d := &p.out.snd
	p.least.sent, p.least.alone = s.now.Add(-rtt), d.cum == d.elicitEnd
	d.cum = d.elicitEnd
	d.elicitEnd += under
	s.acknowledged(p)
}

func TestBaseRTTUnderLoad(t *testing.T) {
	s := capacitySession()
	p := s.pipes[0]
	s.now = Time(Second)
	acked(s, p, 20*Millisecond, 1000)
	for range 200 {
		s.now = s.now.Add(Second)
		acked(s, p, 400*Millisecond, 1000)
		if x := snapshotOf(t, s, 0); x.BaseRTT.Value != 20*Millisecond {
			t.Fatalf("at %v the queue is the base: %v", s.now, x.BaseRTT.Value)
		}
	}
	if x := snapshotOf(t, s, 0); x.BaseRTT.Current(s.now) || !x.RTT.Current(s.now) {
		t.Fatalf("after 200 s of load: base %+v, smoothed %+v", x.BaseRTT, x.RTT)
	}
	acked(s, p, 30*Millisecond, 0) // the last data: the pipe runs empty
	s.now = s.now.Add(Second)
	acked(s, p, 30*Millisecond, 0)
	if x := snapshotOf(t, s, 0); !x.BaseRTT.Current(s.now) || x.BaseRTT.Value != 30*Millisecond {
		t.Fatalf("idle again: base %+v", x.BaseRTT)
	}
	// What the kernel sees can end at a proxy. It is no base.
	s.SetPipeCarrierMinRTT(0, Millisecond)
	if x := snapshotOf(t, s, 0); x.BaseRTT.Value != 30*Millisecond || x.CarrierRTT.Value != Millisecond {
		t.Fatalf("base %v, carrier %v", x.BaseRTT.Value, x.CarrierRTT.Value)
	}
}

// During a download nothing of this endpoint is under way, but what the peer
// acknowledges waits behind its own data.
func TestBaseRTTUnderDownload(t *testing.T) {
	s := capacitySession()
	p := s.pipes[0]
	s.now = Time(Second)
	acked(s, p, 20*Millisecond, 0)
	for range 200 {
		p.trafficIn = s.now.Add(990 * Millisecond)
		s.now = s.now.Add(Second)
		acked(s, p, 400*Millisecond, 0)
	}
	if x := snapshotOf(t, s, 0); x.BaseRTT.Value != 20*Millisecond || x.BaseRTT.Current(s.now) {
		t.Fatalf("the queue of the download is the base: %+v", x.BaseRTT)
	}
	s.now = s.now.Add(Second)
	acked(s, p, 30*Millisecond, 0)
	if x := snapshotOf(t, s, 0); x.BaseRTT.Value != 30*Millisecond {
		t.Fatalf("idle again: %+v", x.BaseRTT)
	}
}
