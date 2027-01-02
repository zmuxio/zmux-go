package core

import "testing"

// On a network that became slower for good, every record of a sender that
// pauses takes longer than the old service allows. Two of them show the new.
func TestPausedSenderLearnsSlowerService(t *testing.T) {
	for _, c := range []struct {
		name  string
		size  int
		after float64
		pipes int
	}{
		{"4K", 4 << 10, 8 << 10, 1},
		{"16K", 16 << 10, 32 << 10, 1},
		{"4K two pipes", 4 << 10, 8 << 10, 2},
		{"16K two pipes", 16 << 10, 32 << 10, 2},
	} {
		t.Run(c.name, func(t *testing.T) {
			rates := make([]func(Duration) float64, c.pipes)
			for i := range rates {
				rates[i] = steadyRate(1.25e6)
			}
			x := newSlowSim(t, Millisecond, PolicyAffinity, rates...)
			x.send(4<<20, 60*Second)
			x.until(Second, func() bool { return false })
			for i := range x.rate {
				x.rate[i] = steadyRate(c.after)
			}
			n, last, moves, bound := x.suspicions(), 0, 0, uint64(0)
			for i := range 80 {
				before := x.suspicions()
				x.send(c.size, 60*Second)
				if m := x.stream.snd.mps; m != nil && m.bind.set {
					if i > 0 && m.bind.pipe != bound {
						moves++
					}
					bound = m.bind.pipe
				}
				x.until(300*Millisecond, func() bool { return false })
				if x.suspicions() != before {
					last = i + 1
				}
			}
			n = x.suspicions() - n
			t.Logf("%d suspicions, the last at message %d; %d moves, %d bytes sent again", n, last, moves, x.end[0].SessionStats().BytesReinjected)
			if most := 3 * c.pipes; n > most {
				t.Errorf("%d suspicions, want at most %d", n, most)
			}
		})
	}
}

// An outage says nothing about the service: what the path had proven before
// still judges the next stall, and a dead pipe is found as soon.
func TestOutageKeepsProvenService(t *testing.T) {
	found := func(outages int) Duration {
		x := newSlowSim(t, 25*Millisecond, PolicyAffinity, steadyRate(1.25e6))
		x.send(4<<20, 60*Second)
		p := x.pipes[0]
		for range outages {
			x.until(Second, func() bool { return false })
			at, proven, n := x.now.Sub(x.start), p.path().proven, x.suspicions()
			x.out = append(x.out, outage{0, at, at + 4*Second})
			x.send(16<<10, 60*Second)
			if x.suspicions() == n {
				t.Fatal("the outage went unnoticed")
			}
			if got := p.path().proven; got < proven/2 {
				t.Errorf("proven %.0f B/s after an outage, %.0f before", got, proven)
			}
			x.send(64<<10, 60*Second)
		}
		x.until(Second, func() bool { return false })
		x.pending = cwPayload(64<<10, 5)
		x.until(3*Millisecond, func() bool { return false })
		suspect, _ := x.kill()
		return suspect
	}
	alone := found(0)
	for _, n := range []int{1, 2} {
		got := found(n)
		t.Logf("suspect after %d ms, %d without an outage", got/Millisecond, alone/Millisecond)
		if got > alone*5/4 {
			t.Errorf("%d outages: suspect after %d ms, %d without", n, got/Millisecond, alone/Millisecond)
		}
	}
}

// jointPing lets the PIPE_PING of each suspicion leave 100 ms after it, as
// behind a carrier that takes nothing sooner, and arrive together with what was under way before it.
func (x *slowSim) jointPing() (joint *int) {
	p := x.pipes[0]
	joint = new(int)
	x.hold = func() bool {
		x.wake = 0
		due := p.mp.suspectAt.Add(100 * Millisecond)
		if p.mp.out != OutSuspect || x.now >= due {
			return false
		}
		x.wake = due
		return true
	}
	x.write = func() {
		q := x.link(0, p.id, 0).q
		if p.mp.out != OutSuspect || len(q) < 2 || q[0].at == q[len(q)-1].at {
			return
		}
		*joint++
		for i := range q {
			q[i].at = q[len(q)-1].at
		}
	}
	return joint
}

// One acknowledgement may cover a late record and the PIPE_PING sent since.
// It is still a late delivery: two show a slower path, one may be an outage.
func TestLateDeliveryWithPing(t *testing.T) {
	for _, c := range []struct{ first, size int }{{64 << 10, 4 << 10}, {4 << 20, 16 << 10}} {
		start := func() (*slowSim, *int) {
			x := newSlowSim(t, Millisecond, PolicyAffinity, steadyRate(1.25e6))
			x.send(c.first, 60*Second)
			x.until(Second, func() bool { return false })
			joint := x.jointPing()
			return x, joint
		}
		x, joint := start()
		x.rate[0] = steadyRate(float64(2 * c.size))
		n := x.suspicions()
		for range 80 {
			x.send(c.size, 60*Second)
			x.until(300*Millisecond, func() bool { return false })
		}
		if n = x.suspicions() - n; n > 2 || *joint == 0 {
			t.Errorf("%d bytes: %d suspicions, want at most 2; %d joint arrivals", c.size, n, *joint)
		}

		x, joint = start()
		path := x.pipes[0].path()
		at, proven := x.now.Sub(x.start), path.proven
		x.out = append(x.out, outage{0, at, at + 4*Second})
		x.send(c.size, 60*Second)
		if got := path.proven; got < proven/2 || *joint == 0 {
			t.Errorf("%d bytes: proven %.0f B/s after an outage, %.0f before; %d joint arrivals", c.size, got, proven, *joint)
		}
	}
}
