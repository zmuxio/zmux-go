package core

import "testing"

// TestNotsentLowat: the carrier's low-water mark is max(floor, R_p x
// RTT_min_p / 8), the floor before a measured rate.
func TestNotsentLowat(t *testing.T) {
	s, _ := statsMP()
	s.refreshPathTopology()
	s.feat.Multipath, s.ack = true, newAckState(s)
	p := s.pipes[0]
	const floor = 32 << 10
	if got := s.NotsentLowat(p.id); got != floor {
		t.Fatalf("before a sample: %d, want the floor", got)
	}
	setPathTime(s, Second)
	p.mp.rtt.update(80*Millisecond, 0, 0, s.now, false, 0, testLapse)
	p.path().setRate(s.now, 100e6, true)
	if !p.path().re.measured {
		t.Fatal("rate sample not measured")
	}
	want := uint64(p.path().re.value() * 0.080 / 8)
	if got := s.NotsentLowat(p.id); got != want || got <= floor {
		t.Fatalf("mark %d, want %d", got, want)
	}
	// A slow path keeps the floor.
	q := s.pipes[1]
	q.mp.rtt.update(10*Millisecond, 0, 0, s.now, false, 0, testLapse)
	q.path().setRate(s.now, 1e6, true)
	if got := s.NotsentLowat(q.id); got != floor {
		t.Fatalf("slow path mark %d, want the floor", got)
	}
}

// TestBacklogBoundCarrier: a carrier that reports its unsent bytes but has
// no low-water mark is not paced; the core hands it at most the mark
// beyond what it holds, and a full carrier is gated until a re-check that
// wakes the writer to read the count again.
func TestBacklogBoundCarrier(t *testing.T) {
	s, _ := statsMP()
	s.refreshPathTopology()
	s.feat.Multipath, s.ack = true, newAckState(s)
	p := s.pipes[0]
	setPathTime(s, Second)
	s.SetCarrierUnsent(p.id, 0, 0, s.now) // the first count declares the capability
	if s.blind(p) {
		t.Fatal("a backlog-bound carrier is paced")
	}
	mark := s.NotsentLowat(p.id)
	if got := s.paceRoom(p); got != int64(mark) {
		t.Fatalf("empty carrier: room %d, want the mark %d", got, mark)
	}
	s.SetCarrierUnsent(p.id, 0, mark-packetBytes, s.now)
	if got := s.paceRoom(p); got != packetBytes {
		t.Fatalf("room %d, want %d", got, packetBytes)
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

// Data that waited for a pipe goes to the others once its carrier is full.
func TestBacklogGatePassesOn(t *testing.T) {
	s, _ := statsMP()
	s.refreshPathTopology()
	s.feat.Multipath, s.ack = true, newAckState(s)
	p, q := s.pipes[0], s.pipes[1]
	setPathTime(s, Second)
	q.mp.passed = true
	s.SetCarrierUnsent(p.id, 0, 0, s.now)
	s.paceRoom(p)
	if !q.mp.passed {
		t.Fatal("a pipe with room passed its data on")
	}
	s.SetCarrierUnsent(p.id, 0, s.NotsentLowat(p.id)+1, s.now)
	s.paceRoom(p)
	if q.mp.passed {
		t.Fatal("the other pipe was not asked")
	}
}

// An acknowledgement on a gated backlog-bound carrier keeps the gate's
// re-check: the limiter uses the same deadline, and dropping it would leave
// the gate shut with data waiting and no writer to wake.
func TestBacklogGateSurvivesAck(t *testing.T) {
	s, _ := statsMP()
	s.refreshPathTopology()
	s.feat.Multipath, s.ack = true, newAckState(s)
	p := s.pipes[0]
	setPathTime(s, Second)
	s.SetCarrierUnsent(p.id, 0, 0, s.now) // the first count declares the capability
	mark := s.NotsentLowat(p.id)
	s.SetCarrierUnsent(p.id, 0, mark+1, s.now)
	if got := s.paceRoom(p); got != 0 || !s.limHeld(p) {
		t.Fatalf("full carrier: room %d, held %v", got, s.limHeld(p))
	}
	at := s.paceTimers.Next()
	s.paceAck(p, s.now, &limAck{}) // the ack path asks for p's limiter
	if s.paceTimers.Next() != at {
		t.Fatal("the gate's re-check was cancelled")
	}
	s.SetCarrierUnsent(p.id, 0, 0, s.now)
	s.SetNow(at)
	s.paceTimeout(at)
	if s.limHeld(p) {
		t.Fatal("still gated after the re-check")
	}
}

// TestLowWaterCarrierIsNeverPaced: the mark of the carrier bounds what it
// holds unsent, with or without a count of it. With acknowledgements a window
// bounds the flight, which the hops behind it hold. Nothing paces it.
func TestLowWaterCarrierIsNeverPaced(t *testing.T) {
	for _, backlog := range []bool{false, true} {
		for _, acked := range []bool{false, true} {
			s, _ := statsMP()
			s.refreshPathTopology()
			if acked {
				s.feat.Multipath, s.ack = true, newAckState(s)
			} else {
				s.ack = nil
			}
			p := s.pipes[0]
			p.out.lanes[0].info.LowWater = true
			if backlog {
				s.SetCarrierUnsent(p.id, 0, 1<<30, s.now)
			}
			room, l := s.paceRoom(p), p.out.snd.lim
			if s.blind(p) || s.limHeld(p) || (l != nil) != acked || l == nil && room != -1 || l != nil && (!l.unpaced || room <= 0) {
				t.Fatalf("backlog %v acked %v: a low-water pipe is paced, or only its mark bounds it", backlog, acked)
			}
		}
	}
}

// A gate shut for lack of a packet of room stays shut, and wakes nobody,
// while the count shows no more room than that.
func TestBacklogGateWakesForRoomOnly(t *testing.T) {
	s := capacitySession()
	s.ack = newAckState(s)
	s.now = Time(Second)
	p := s.pipes[0]
	ol := p.out.lanes[0]
	p.out.sig, ol.confirmed, ol.tpSent, s.peerMaxRecord = &WriteSignal{}, true, true, 65535
	s.loc[0].limit, s.peer.MaxStreamDataBidiRem, s.conn.sendMax = 10, 1<<20, 1<<20
	laneStream(t, s, 256<<10)
	s.SetCarrierUnsent(p.id, 0, 0, s.now)
	mark := s.NotsentLowat(p.id)
	for _, room := range []uint64{packetBytes - 1, 1} {
		s.SetCarrierUnsent(p.id, 0, mark-room, s.now)
		if s.paceRoom(p) != 0 || !s.limHeld(p) {
			t.Fatalf("%d bytes of room do not shut the gate", room)
		}
		at := s.paceTimers.Next()
		p.out.sig.Ready.Store(false)
		for range 10 {
			s.SetCarrierUnsent(p.id, 0, mark-room, s.now)
			if p.out.sig.Ready.Load() || !s.limHeld(p) || s.paceTimers.Next() != at {
				t.Fatalf("the same %d bytes of room wake the writers", room)
			}
		}
	}
	s.SetCarrierUnsent(p.id, 0, mark-packetBytes, s.now)
	if s.limHeld(p) || !p.out.sig.Ready.Load() {
		t.Fatal("a packet of room does not open the gate")
	}
}

// A full window of a low-water carrier holds the pipe until the next report,
// which wakes the writer.
func TestLowWaterWindowWakes(t *testing.T) {
	s := capacitySession()
	s.ack = newAckState(s)
	s.now = Time(Second)
	p := s.pipes[0]
	ol := p.out.lanes[0]
	p.out.sig, ol.confirmed, ol.tpSent, s.peerMaxRecord = &WriteSignal{}, true, true, 65535
	ol.info.LowWater = true
	s.loc[0].limit, s.peer.MaxStreamDataBidiRem, s.conn.sendMax = 10, 1<<20, 1<<20
	laneStream(t, s, 256<<10)
	for room := s.paceRoom(p); room > 0; room = s.paceRoom(p) {
		limiterLaneSend(s, p, ol, uint64(room))
	}
	if n := s.limInFlight(p); n != startWindow || !s.limHeld(p) || s.paceTimers.Next() != Never {
		t.Fatalf("%d bytes in flight, held %t, deadline %v", n, s.limHeld(p), s.paceTimers.Next())
	}
	p.out.sig.Ready.Store(false)
	s.now = s.now.Add(50 * Millisecond)
	limiterLaneAck(s, p, ol, ol.pos/2)
	if s.limHeld(p) || !p.out.sig.Ready.Load() || s.paceRoom(p) <= 0 {
		t.Fatal("the report does not release the writer")
	}
}

func TestBacklogFailurePreservesFlight(t *testing.T) {
	s, p, _ := qualityTestSession()
	ps := &p.out.snd
	s.SetCarrierUnsent(p.id, 0, 1<<30, s.now)
	if s.paceRoom(p) != 0 {
		t.Fatal("high backlog did not gate")
	}
	ps.elicitEnd, ps.so = 1<<30, 1<<30
	p.out.lanes[0].handed = 1024
	s.SetNow(s.now.Add(60 * Second))
	if s.paceRoom(p) != 0 {
		t.Fatal("age released the gate")
	}
	s.CarrierUnsentUnavailable(p.id, 0, s.now)
	if _, known := s.carrierUnsent(p); known || s.queuedOn(p) != 1024 || !s.blind(p) || ps.gated || s.paceTimers.Next() != Never {
		t.Fatal("failed query retained the gate or discarded handed bytes")
	}
	if s.paceRoom(p) != 0 || s.limInFlight(p) != 1<<30 {
		t.Fatal("fallback ignored outstanding data")
	}
	ps.cum = ps.elicitEnd
	if room := s.paceRoom(p); room <= 0 {
		t.Fatalf("acknowledged flight: room %d", room)
	}
	s.SetCarrierUnsent(p.id, 0, 1<<30, s.now)
	if s.blind(p) || s.paceRoom(p) != 0 {
		t.Fatal("valid count did not restore bound")
	}
}

func TestBacklogPartialLaneCoverage(t *testing.T) {
	s, p, _ := qualityTestSession()
	p.out.lanes = append(p.out.lanes, &outLane{lane: 1, confirmed: true})
	s.SetCarrierUnsent(p.id, 0, 100, s.now)
	if !s.blind(p) {
		t.Fatal("partial coverage disabled pacing")
	}
	s.SetCarrierUnsent(p.id, 1, 200, s.now)
	if s.blind(p) {
		t.Fatal("full coverage still paced")
	}
	s.CarrierUnsentUnavailable(p.id, 1, s.now)
	if !s.blind(p) || s.queuedOn(p) != 100 {
		t.Fatal("lost sibling count or pacing")
	}
	s.SetCarrierUnsent(p.id, 1, 0, s.now)
	if s.blind(p) {
		t.Fatal("valid zero did not recover coverage")
	}
}

func TestBacklogRecoveryAllocations(t *testing.T) {
	s, p, _ := qualityTestSession()
	n := testing.AllocsPerRun(100, func() {
		s.SetCarrierUnsent(p.id, 0, 0, s.now)
		s.CarrierUnsentUnavailable(p.id, 0, s.now)
	})
	if n != 0 {
		t.Fatalf("capability changes allocated %v", n)
	}
}
