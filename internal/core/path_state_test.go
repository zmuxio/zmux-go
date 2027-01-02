package core

import "testing"

func TestPathEvidenceGeneration(t *testing.T) {
	s := capacitySession()
	p := s.pipes[0]
	s.ack = newAckState(s)
	now := Time(Second)
	s.SetNow(now)
	s.SetCarrierConn(p.id, 1)
	x := p.path()
	x.observeRTT(10*Millisecond, 0, now, false)
	x.roundTrip(now, 10*Millisecond, 10000, true)
	if b, m := x.baseReading(now); b != 10*Millisecond || m.at != now || m.source != "ack" || !m.known || !m.timed || m.forward != 10000 {
		t.Fatalf("base %d %+v", b, m)
	}
	// A longer sample raises nothing by itself.
	x.roundTrip(now, 40*Millisecond, 25000, true)
	if b, _ := x.base(now); b != 10*Millisecond || x.generation != 0 {
		t.Fatalf("base %d generation %d", b, x.generation)
	}
	x.setRate(now, 1e6, true)
	x.setBase(now, 40*Millisecond)
	if b, _ := x.base(now); b != 40*Millisecond || x.generation != 1 || x.rtt.min != 40*Millisecond || !x.re.fresh(now) {
		t.Fatalf("base %d generation %d minimum %d", b, x.generation, x.rtt.min)
	}
	s.SetCarrierConn(p.id, 2)
	s.SetCarrierConn(p.id, 2)
	if _, ok := x.latest(now); ok || x.generation != 2 || x.baseHas || x.re.fresh(now) || x.last.size != 0 {
		t.Fatal("measurement survived migration")
	}
}

func TestPathSampleMetadata(t *testing.T) {
	s := capacitySession()
	x := s.pipes[0].path()
	now := Time(Second)
	s.SetNow(now)
	s.tunePingSample(10 * Millisecond)
	s.pacePing(10 * Millisecond)
	if d, m := x.latestReading(now); d != 10*Millisecond || m.source != "ping" || m.at != now || !m.known {
		t.Fatalf("ping %d %+v", d, m)
	}
	s.SetCarrierMinRTT(0)
	if d, m := x.minimumReading(now); d != 0 || m.source != "kernel" || m.at != now || !m.known {
		t.Fatalf("kernel %d %+v", d, m)
	}
	now = now.Add(Millisecond)
	x.observeRTT(20*Millisecond, 2*Millisecond, now, false)
	if _, m := x.latestReading(now); m.source != "ack" || m.at != now || !m.known {
		t.Fatalf("ack %+v", m)
	}
	if _, known := x.latest(now.Add(testLapse)); known {
		t.Fatal("stale RTT")
	}
	x.setRate(now, 1e7, true)
	if v, m := slopeReading(x, now); v != 1e7 || m.at != now || !m.known {
		t.Fatal(v, m)
	}
	if v, m := slopeReading(x, now.Add(testLapse)); m.known || v != 0 {
		t.Fatal("expired", v, m)
	}
	n := testing.AllocsPerRun(100, func() {
		x.baseReading(now)
		x.latestReading(now)
		x.minimumReading(now)
		x.service(now)
		x.arrivalError()
		x.confirmation(now, 65536)
	})
	if n != 0 {
		t.Fatalf("%g allocations per read", n)
	}
}

// The minimum moves up once samples of two separate round trips say so.
func TestPathIndependentMinimum(t *testing.T) {
	var x pathState
	start := Time(Second)
	x.observeRTT(10*Millisecond, 0, start+1, false)
	at := start.Add(testLapse) + 1
	x.observeRTT(100*Millisecond, 0, at, false)
	x.observeRTT(80*Millisecond, 0, at+1, false)
	if d, ok := x.recentMin(at + 1); ok || d != 0 {
		t.Fatal("one ACK burst renewed the minimum", d)
	}
	at = at.Add(120 * Millisecond)
	x.observeRTT(110*Millisecond, 0, at, false)
	if d, ok := x.recentMin(at); !ok || d != 80*Millisecond {
		t.Fatal("minimum across independent RTTs", d)
	}
	x.observeRTT(5*Millisecond, 0, at+1, false)
	if d, ok := x.recentMin(at + 1); !ok || d != 5*Millisecond {
		t.Fatal("lower sample", d)
	}
}

func TestPathLaneDeliverySnapshot(t *testing.T) {
	s, p := laneSession(t, 2)
	s.ack = newAckState(s)
	s.now = Time(Second)
	a, b := p.out.lanes[1], p.out.lanes[2]
	limiterLaneSend(s, p, a, 1000)
	limiterLaneSend(s, p, a, 2000)
	limiterLaneSend(s, p, b, 3000)
	s.now = s.now.Add(10 * Millisecond)
	limiterLaneAck(s, p, b, b.pos)
	limiterLaneAck(s, p, a, 1000)
	limiterLaneSend(s, p, b, 4000)
	ps := &p.out.snd
	last := ps.samples.at(ps.samples.n - 1)
	if ps.cum+ps.deliveredHeld != 4000 || last.backlog != 2000 {
		t.Fatalf("delivered %d backlog %d", ps.cum+ps.deliveredHeld, last.backlog)
	}
	s.now = s.now.Add(10 * Millisecond)
	limiterLaneAck(s, p, a, a.pos)
	if ps.cum != 6000 || ps.deliveredHeld != 0 {
		t.Fatalf("gap fill cum %d held %d", ps.cum, ps.deliveredHeld)
	}
}
