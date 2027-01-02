package core

import (
	"testing"
	"time"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// A path that became four times as fast is full again within the rounds that
// the gain needs for it, and one that stays as it is keeps its queue.
func TestLimiterFollowsFasterPath(t *testing.T) {
	p := newPathSim(2.5e6, 100*Millisecond)
	p.coalesce, p.timed = true, true
	p.run(10 * Second)
	p.change(10e6, 0)
	// Seven rounds of 25 %, each seen a round later, after a gain cycle.
	if !p.recovers((2*7 + 2*Duration(len(gainCycle))) * p.delay) {
		t.Fatalf("%.1f of 10 MB/s", p.lim.re.value()/1e6)
	}
	var peak Duration
	for range 10000 {
		p.step()
		peak = max(peak, p.queue())
	}
	if peak > p.delay {
		t.Errorf("queue %v", time.Duration(peak))
	}
}

// The round trip of a slow pipe holds the time of our own bytes, which is no
// propagation. A rate that grew shows that the path did get longer.
func TestLimiterOwnTimeIsNoBase(t *testing.T) {
	for _, own := range []uint64{0, 16 << 10, 1 << 20} {
		x := new(pathState)
		now := Time(Second)
		l := x.newLimiter(now)
		x.setRate(now, 256<<10, true)
		x.setBase(now, 100*Millisecond)
		l.mode, l.before, l.own = limRise, 10*Millisecond, own
		l.endRise(now)
		if want := max(10*Millisecond, 100*Millisecond-timeAt(own, 256<<10)); l.baseD != want || l.mode != limCruise {
			t.Errorf("%d bytes: base %v, want %v", own, time.Duration(l.baseD), time.Duration(want))
		}
	}
}

func TestLimiterFrameSample(t *testing.T) {
	for _, multi := range []bool{false, true} {
		s, p := laneSession(t, 4)
		if multi {
			s.mp = &multiPath{}
			s.feat.Multipath = true
			p.mp = &attach{out: OutActive, in: InOpen, probOpt: -1, weight: 1}
			s.enablePathQuality(p)
		}
		s.ack = newAckState(s)
		s.now = Time(Second)
		l := nonNil(s.limiterOf(p))
		for round := range 16 {
			latest := round%4 + 1
			for j := 1; j <= 4; j++ {
				s.now = s.now.Add(Millisecond)
				limiterLaneSend(s, p, p.out.lanes[1+(latest+j-1)%4], 1000)
			}
			var f wire.Frame
			for i, ol := range p.out.lanes[1:] {
				delay := uint64(2000)
				if i+1 == latest {
					delay = 1000
				}
				f.Entries = wire.AppendAckEntry(f.Entries, wire.AckEntry{Lane: ol.lane, Position: ol.pos, Delay: delay})
				f.Count++
			}
			s.now = s.now.Add(11 * Millisecond)
			if err := s.ack.onPipeAck(&f, s.now, p); err != nil {
				t.Fatal(err)
			}
			if l.rtt.latestAt != s.now || p.path().re.round != uint64(round+1) {
				t.Fatalf("multi %t newest %d: sample %d want %d, round %d", multi, latest, l.rtt.latestAt, s.now, p.path().re.round)
			}
		}
	}
}

// Control on one lane holds the cumulative point but none of the window.
func TestLimiterControlHole(t *testing.T) {
	s, p := laneSession(t, 2)
	s.ack = newAckState(s)
	s.now = Time(Second)
	ctl, data := p.out.lanes[0], p.out.lanes[1]
	ctl.pos = 20
	s.ack.onSent(p, ctl, 0, &recWriter{}, s.now, 0)
	limiterLaneSend(s, p, data, 1000)
	s.now = s.now.Add(20 * Millisecond)
	limiterLaneAck(s, p, data, data.pos)
	if p.out.snd.cum != 0 || s.limHeld(p) || s.paceRoom(p) == 0 || s.limInFlight(p) != 0 {
		t.Errorf("cumulative %d flight %d held %t", p.out.snd.cum, s.limInFlight(p), s.limHeld(p))
	}
}

func TestLimiterEarlyUnsentReport(t *testing.T) {
	s, p := statsMP()
	s.ack = newAckState(s)
	s.now = Time(Second)
	s.SetCarrierUnsent(p.id, 0, s.lowWaterFloor(), s.now)
	if s.paceRoom(p) != 0 || s.paceTimers.Next() == Never {
		t.Fatal("missing recheck")
	}
	s.SetCarrierUnsent(p.id, 0, 0, s.now)
	if s.limHeld(p) || s.paceTimers.Next() != Never {
		t.Fatal("empty report did not release the writer")
	}
}

// Our own queue fills the time that a base from a longer path leaves, so every
// round trip seems to confirm it. Two spans find the shorter path.
func TestLimiterBaseIsNotHeldUp(t *testing.T) {
	skipUnderRace(t)
	for _, timed := range []bool{false, true} {
		for hold := Duration(5); hold < 25; hold++ {
			p := newPathSim(25e6, 5*Millisecond)
			p.timed, p.coalesce = timed, true
			p.run(3 * Second)
			p.delay = 150 * Millisecond
			p.run(hold * Second)
			p.delay = 5 * Millisecond
			p.run(2 * baseSpan)
			if p.lim.baseD > 2*p.delay+2*Millisecond {
				t.Errorf("timed %t after %d s: base %v, queue %v", timed, hold, time.Duration(p.lim.baseD), time.Duration(p.queue()))
			}
		}
	}
}

// A base that is right costs half a round trip a span: 1.5 % at 300 ms. Whole
// chunks on a slow path add to that.
func TestLimiterBaseCheckCost(t *testing.T) {
	skipUnderRace(t)
	for _, rate := range []float64{1.25e6, 25e6, 125e6} {
		for _, ms := range []Duration{5, 30, 150, 300} {
			p := newPathSim(rate, ms*Millisecond)
			p.timed, p.coalesce = true, true
			p.run(20 * Second)
			if got := float64(p.run(60*Second)) / (60 * rate); got < 0.975 {
				t.Errorf("%.0f Mbit/s, %d ms: %.2f%%", rate/125000, ms, 100*got)
			}
		}
	}
}

// A flow with pauses of its own shows the path without a check.
func TestLimiterNoCheckWithPauses(t *testing.T) {
	p := newPathSim(25e6, 30*Millisecond)
	p.timed, p.coalesce = true, true
	p.run(3 * Second)
	for range 60 {
		p.paused = true
		p.run(200 * Millisecond)
		p.paused = false
		for range 300 {
			p.step()
			if p.lim.mode == limProbe && p.lim.pr.half {
				t.Fatal("checked a base that pauses had shown")
			}
		}
	}
}
