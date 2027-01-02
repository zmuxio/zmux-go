package core

import (
	"bytes"
	"fmt"
	"slices"
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// A network that became a hundred times slower still delivers. Its pipe
// may look stalled once or twice, but it never fails.
func TestSlowerNetworkKeepsPipe(t *testing.T) {
	for _, c := range []struct {
		name   string
		before float64
		after  float64
		delay  Duration
		told   bool // the change was reported
		most   int
	}{
		{"1.25M", 1.25e6, 12.5e3, 25 * Millisecond, false, 2},
		{"12.5M", 12.5e6, 125e3, 25 * Millisecond, false, 2},
		{"5M_far", 5e6, 12.5e3, 300 * Millisecond, false, 2},
		{"1.25M_told", 1.25e6, 12.5e3, 25 * Millisecond, true, 0},
		{"5M_far_told", 5e6, 12.5e3, 300 * Millisecond, true, 0},
	} {
		for _, window := range testWindows {
			t.Run(c.name+window.name, func(t *testing.T) {
				x := newSlowSimWindow(t, window.bytes, c.delay, PolicyAffinity, steadyRate(c.before))
				x.send(4<<20, 60*Second)
				x.until(Second, func() bool { return false })
				x.rate[0] = steadyRate(c.after)
				p := x.pipes[0]
				if c.told {
					p.path().restart(x.now)
				}
				n := x.suspicions()
				x.send(256<<10, 120*Second)
				if got := x.suspicions() - n; got > c.most || x.end[0].SessionStats().BytesReinjected != 0 {
					t.Errorf("suspicions %d, want at most %d; reinjected %d", got, c.most, x.end[0].SessionStats().BytesReinjected)
				}
				if p.mp.out != OutActive {
					t.Errorf("pipe is %v", p.mp.out)
				}
			})
		}
	}
}

// A pipe is not stalled before its own round trip is over, however soon
// another pipe reports, nor before a report on another pipe can be back.
func TestRelativeStallCoversOwnRoundTrip(t *testing.T) {
	for _, rate := range []float64{100e3, 12.5e6} {
		x := newSlowSim(t, 25*Millisecond, PolicySpreadRoundRobin, steadyRate(12.5e6), steadyRate(rate))
		x.far = []Duration{25 * Millisecond, 575 * Millisecond}
		for _, e := range x.end {
			for _, p := range e.pipes {
				e.PathMigrated(p.id, x.now)
			}
		}
		n := 0
		for i := range 20 {
			if i == 4 {
				n = x.suspicions() // the distance is known by now
			}
			x.send(64<<10, 30*Second)
			x.until(700*Millisecond, func() bool { return false })
		}
		if n = x.suspicions() - n; n != 0 {
			t.Errorf("%.0f B/s: %d suspicions of a pipe that answers in time", rate, n)
		}
	}
}

// The same pipe after an idle time that outlasts what is known of its base.
func TestRelativeStallCoversRoundTripAfterIdle(t *testing.T) {
	for _, far := range []Duration{200 * Millisecond, 300 * Millisecond, 600 * Millisecond} {
		x := newSlowSim(t, 10*Millisecond, PolicySpreadRoundRobin, slices.Repeat([]func(Duration) float64{steadyRate(12.5e6)}, 2)...)
		x.far = []Duration{10 * Millisecond, far / 2}
		for range 5 {
			x.send(64<<10, 30*Second)
			x.until(700*Millisecond, func() bool { return false })
		}
		p := x.pipes[1]
		if !x.until(10*Second, func() bool { _, known := p.path().base(x.now); return !known }) {
			t.Fatalf("%d ms: the base never expired", far/Millisecond)
		}
		n := x.suspicions()
		for range 5 {
			x.send(64<<10, 30*Second)
			x.until(700*Millisecond, func() bool { return false })
		}
		if n = x.suspicions() - n; n != 0 {
			t.Errorf("%d ms: %d suspicions of a pipe that answers in time", far/Millisecond, n)
		}
	}
}

// A long round trip is no stall, from the first byte on.
func TestLongRoundTripNotSuspect(t *testing.T) {
	for _, delay := range []Duration{100 * Millisecond, 200 * Millisecond, 400 * Millisecond, 750 * Millisecond} {
		for _, rates := range [][]func(Duration) float64{{steadyRate(1e6)}, {steadyRate(1e6), steadyRate(1e6)}} {
			x := newSlowSim(t, delay, PolicyAffinity, rates...)
			for range 10 {
				x.send(64<<10, 60*Second)
				x.until(Second, func() bool { return false })
			}
			if n := x.suspicions(); n != 0 {
				t.Errorf("%d ms, %d pipes: %d suspicions", 2*delay/Millisecond, len(rates), n)
			}
		}
	}
}

// Nothing announces a longer round trip. The silence before its first
// answer can look like a stall, but fails no pipe.
func TestRoundTripSurgeKeepsPipes(t *testing.T) {
	for _, delay := range []Duration{300 * Millisecond, 750 * Millisecond} {
		for _, rates := range [][]func(Duration) float64{{steadyRate(1e6)}, {steadyRate(1e6), steadyRate(1e6)}} {
			x := newSlowSim(t, 10*Millisecond, PolicyAffinity, rates...)
			x.send(256<<10, 60*Second)
			x.far = make([]Duration, len(rates))
			for i := range x.far {
				x.far[i] = delay
			}
			for range 5 {
				x.send(64<<10, 60*Second)
				x.until(Second, func() bool { return false })
			}
			for i, p := range x.pipes {
				if p.mp.out != OutActive || p.mp.failures != 0 {
					t.Errorf("%d ms, pipe %d of %d: %v after %d failures", 2*delay/Millisecond, i, len(rates), p.mp.out, p.mp.failures)
				}
			}
			if n := x.suspicions(); n > 2*len(rates) {
				t.Errorf("%d ms, %d pipes: %d suspicions", 2*delay/Millisecond, len(rates), n)
			}
		}
	}
}

// A drain waits for everything in flight as long as it keeps arriving.
func TestDrainFollowsProgress(t *testing.T) {
	for _, rate := range []float64{5e3, 12.5e3, 125e3} {
		lines := []func(Duration) float64{steadyRate(rate), steadyRate(rate)}
		x := newSlowSimWindow(t, 64<<20, 300*Millisecond, PolicyAffinity, lines...)
		s := x.end[0]
		x.send(64<<10, 120*Second)
		// The line became ten times slower while it was full.
		x.pending = cwPayload(4<<20, 5)
		x.until(2*Second, func() bool { return false })
		p := x.pipes[0]
		if x.pipes[1].out.snd.so-x.pipes[1].out.snd.cum > p.out.snd.so-p.out.snd.cum {
			p = x.pipes[1]
		}
		k := 0
		if p != x.pipes[0] {
			k = 1
		}
		flight := p.out.snd.so - p.out.snd.cum
		x.rate[k] = steadyRate(rate / 10)
		x.pending = nil
		if err := s.RemovePipe(p.id, true); err != nil {
			t.Fatal(err)
		}
		failures := p.mp.failures
		ok := x.until(300*Second, func() bool { return p.mp.out != OutDraining })
		if !ok || p.mp.out == OutFailed || p.mp.failures != failures {
			t.Errorf("%.0f B/s: %d bytes in flight, drain ended as %v after %d ms", rate, flight, p.mp.out, x.now.Sub(p.mp.drainStart)/Millisecond)
		}
	}
}

// An answer that comes after its request stopped counting as outstanding
// still measures the round trip.
func TestLatePingAnswerMeasures(t *testing.T) {
	m := newCWSim(t, cwConfigs(), CarrierInfo{Framing: FramingRecords}, 900*Millisecond)
	m.established()
	s := m.end[0]
	s.ping = pingState{next: s.ping.next, maxSent: s.ping.maxSent, respSeen: s.ping.respSeen}
	sent := m.now
	ticket, err := s.Ping(nil)
	if err != nil {
		t.Fatal(err)
	}
	expired := false
	if !m.run(10*Second, func() bool {
		expired = expired || s.ping.outstanding == 0 && m.now > sent.Add(Second)
		done, _, _ := s.PingDone(ticket)
		return done
	}) {
		t.Fatal("no answer")
	}
	_, rtt, _ := s.PingDone(ticket)
	if !expired {
		t.Skip("the request never timed out")
	}
	if want := m.now.Sub(sent); rtt < want-10*Millisecond || rtt > want {
		t.Errorf("round trip %v, want %v", rtt, want)
	}
}

// Bytes of this end that wait for the line do not make the path worse.
func TestOwnQueueIsNotWorseQuality(t *testing.T) {
	for _, rate := range []float64{10e3, 12.5e3, 125e3, 1.25e6} {
		const delay = 300 * Millisecond
		x := newFlowSim(t, delay, rate, true)
		s := x.end[0]
		var longest Duration
		for from := x.now; x.now < from.Add(40*Second); {
			x.run(10 * Millisecond)
			longest = max(longest, nonNil(s.pipe(0)).mp.rtt.latest)
			if e, ok := takePathQuality(s, 0); ok && e.PathQuality != PathQualityRestored {
				t.Errorf("%.0f B/s: reason %v after %d ms, round trip %v", rate, e.PathQuality, x.now.Sub(from)/Millisecond, e.RTT)
				break
			}
		}
		t.Logf("%.0f B/s: round trips up to %d ms", rate, longest/Millisecond)
		if rate < 100e3 && longest < 3*delay {
			t.Errorf("%.0f B/s: no queue, round trips up to %d ms", rate, longest/Millisecond)
		}
	}
}

// A few small frames just over a packet, such as credit for the other
// direction, wait little longer than a packet on a path without a rate.
func TestUnprovenWaitGrowsWithBytes(t *testing.T) {
	x := newSlowSim(t, 20*Millisecond, PolicyAffinity, steadyRate(1<<20))
	x.send(100, 60*Second)
	s, p := x.end[0], x.pipes[0]
	pto := s.pto(p.mp)
	cost := func(n uint64) Duration { return s.confirmCost(p, pto, n, stallTerm{}) }
	if got := cost(packetBytes); got != pto {
		t.Errorf("a packet waits %v, want %v", got, pto)
	}
	if got := cost(packetBytes * 5 / 4); got != pto*5/4 {
		t.Errorf("5/4 of a packet wait %v, want %v", got, pto*5/4)
	}
	if got := cost(1 << 20); got != s.initialPTO() {
		t.Errorf("a large write waits %v, want %v", got, s.initialPTO())
	}
}

// A small delivery after an idle time leaves the rate a transfer showed: a
// dead pipe is found as soon as without it, and a slow one is not suspected.
func TestSmallDeliveryKeepsService(t *testing.T) {
	for _, rate := range []float64{16 << 10, 256 << 10, 8 << 20} {
		found := func(small int) Duration {
			x := newSlowSim(t, 5*Millisecond, PolicyAffinity, steadyRate(rate))
			x.send(int(min(rate*4, 1<<20)), 60*Second)
			n := 0
			for i := range 2 {
				x.until(Duration(1+4*i)*60*Second, func() bool { return false })
				// The records that keep the pipe alive show a few bytes of it.
				if x.pipes[0].path().service(x.now).low > rate/2 {
					t.Fatalf("%.0f B/s: the rate never expired", rate)
				}
				if small > 0 {
					x.send(small, 60*Second)
					x.until(500*Millisecond, func() bool { return false })
				}
				if i == 0 {
					n = x.suspicions()
					x.send(64<<10, 60*Second)
					n = x.suspicions() - n
				}
			}
			if n != 0 {
				t.Errorf("%.0f B/s, %d bytes: %d suspicions", rate, small, n)
			}
			x.pending = cwPayload(64<<10, 5)
			x.until(3*Millisecond, func() bool { return false })
			suspect, _ := x.kill()
			return suspect
		}
		alone := found(0)
		for _, small := range []int{1, 100, 1000} {
			got := found(small)
			t.Logf("%.0f B/s, %d bytes: %d ms, %d without", rate, small, got/Millisecond, alone/Millisecond)
			if got > alone*5/4 {
				t.Errorf("%.0f B/s, %d bytes: suspect after %d ms, %d without", rate, small, got/Millisecond, alone/Millisecond)
			}
		}
	}
}

// resumable makes the session of x one that survives its last pipe.
func (x *slowSim) resumable() {
	for _, s := range x.end {
		s.feat.Resume, s.cfg.Resume = true, 60*Second
	}
}

// The last pipe keeps its time whether or not the session can resume: a
// replacement is dialed from the suspicion on, and the pipe may yet answer.
func TestLastPipeLimit(t *testing.T) {
	for _, c := range []struct {
		name     string
		resume   bool
		dead     Duration
		delay    Duration
		from, to Duration
	}{
		{"resume", true, 0, 5 * Millisecond, 15 * Second, 16 * Second},
		{"resume, far", true, 0, 500 * Millisecond, 15 * Second, 17 * Second},
		{"no resume", false, 0, 5 * Millisecond, 15 * Second, 16 * Second},
		{"resume, configured", true, 6 * Second, 5 * Millisecond, 6 * Second, 7 * Second},
		{"no resume, configured", false, 6 * Second, 5 * Millisecond, 6 * Second, 7 * Second},
	} {
		t.Run(c.name, func(t *testing.T) {
			x := newSlowSim(t, c.delay, PolicyAffinity, steadyRate(8<<20))
			if c.resume {
				x.resumable()
			}
			x.end[0].cfg.DeadTimeout = c.dead
			x.send(1<<20, 60*Second)
			x.pending = cwPayload(64<<10, 5)
			x.until(c.delay/2, func() bool { return false })
			p := x.pipes[0]
			var due Time
			at := x.now
			x.placed = func() {
				if p.mp.out == OutSuspect && due == 0 {
					due = x.end[0].stallFailsAt(p)
				}
			}
			suspect, failed := x.kill()
			if failed < c.from-2*c.delay || failed > c.to {
				t.Errorf("failed after %d ms, suspect after %d ms", failed/Millisecond, suspect/Millisecond)
			}
			if at.Add(failed) != due {
				t.Errorf("failed after %d ms, announced %d ms", failed/Millisecond, due.Sub(at)/Millisecond)
			}
		})
	}
}

// Changes of a working network do not fail the last pipe of a session that
// can resume.
func TestLastPipeKeepsThroughChanges(t *testing.T) {
	half := func(at func(Duration) Duration) func(*slowSim) {
		return func(x *slowSim) {
			x.transit = func(_, _ int, _ Duration) Duration { return at(x.now.Sub(x.start)) / 2 }
		}
	}
	for _, c := range []struct {
		name string
		rate func(Duration) float64
		set  func(*slowSim)
		idle Duration
	}{
		{"round trip 1.8 to 2.4 s", steadyRate(1 << 20), half(func(d Duration) Duration {
			if d < 60*Second {
				return 1800 * Millisecond
			}
			return 2400 * Millisecond
		}), 0},
		{"round trip up and down", steadyRate(1 << 20), half(func(d Duration) Duration {
			return [...]Duration{20, 600, 50, 1500, 100}[d/(7*Second)%5] * Millisecond
		}), 0},
		{"rate up and down", func(d Duration) float64 {
			return [...]float64{2 << 20, 200 << 10, 4 << 20, 400 << 10}[d/(5*Second)%4]
		}, func(*slowSim) {}, 0},
		{"idle for 20 minutes, then a longer way", steadyRate(1 << 20), half(func(d Duration) Duration {
			if d < 600*Second {
				return 40 * Millisecond
			}
			return 1200 * Millisecond
		}), 1200 * Second},
		{"outages of 1.5 s", steadyRate(1 << 20), func(x *slowSim) {
			for i := range Duration(10) {
				x.out = append(x.out, outage{0, (10 + 10*i) * Second, (10+10*i)*Second + 1500*Millisecond})
			}
		}, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			x := newSlowSim(t, 20*Millisecond, PolicyAffinity, c.rate)
			c.set(x)
			x.resumable()
			p := x.pipes[0]
			for x.now.Sub(x.start) < 120*Second {
				x.send(64<<10, 60*Second)
				x.until(300*Millisecond, func() bool { return false })
			}
			if c.idle > 0 {
				x.until(c.idle, func() bool { return false })
				x.send(64<<10, 60*Second)
			}
			if p.mp.out != OutActive || x.end[0].state != StateActive {
				t.Errorf("pipe %v, session %v, %d suspicions", p.mp.out, x.end[0].state, x.suspicions())
			}
		})
	}
}

// When round trips grow from 20 to 640 ms unannounced, the sender may take the
// pipe for suspect until the first late answer. That costs at most what it had
// under way once, no pipe fails, and it does not go on.
func TestRoundTripJump(t *testing.T) {
	skipUnderRace(t)
	const jump, settled, end = 20 * Second, 35 * Second, 60 * Second
	for _, policy := range []Policy{PolicyAffinity, PolicySpreadETA} {
		for _, load := range []int{20e3, 512 << 10, 4 << 20} {
			for _, both := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%d/both=%t", policyNames[policy], load, both), func(t *testing.T) {
					x := newSlowSim(t, 10*Millisecond, policy, slices.Repeat([]func(Duration) float64{steadyRate(8 << 20)}, 2)...)
					longer := -1
					x.transit = func(_, k int, d Duration) Duration {
						if x.now.Sub(x.start) >= jump && (both || k == longer) {
							return 320 * Millisecond
						}
						return d
					}
					run := func(to Duration) {
						for x.now.Sub(x.start) < to {
							x.pending = append(x.pending, cwPayload(load/20, 3)...)
							x.until(50*Millisecond, func() bool { return false })
							x.reader.got = x.reader.got[:0]
						}
					}
					run(jump - Second)
					longer = 0
					if m := x.stream.snd.mps; m != nil && m.bind.set {
						longer = slices.IndexFunc(x.pipes, func(p *Pipe) bool { return p.id == m.bind.pipe })
					}
					before := x.suspicions()
					run(settled)
					after := x.suspicions()
					run(end)
					var again, failures uint64
					for _, p := range x.pipes {
						again += p.mp.reinjectedBytes
						failures += p.mp.failures
					}
					t.Logf("%d B again, %d suspicions, %d later", again, after-before, x.suspicions()-after)
					if under := uint64(load)*640/1000 + 16<<10; again > under {
						t.Errorf("%d bytes sent again, %d were under way", again, under)
					}
					if failures != 0 || x.suspicions() != after {
						t.Errorf("%d failures, %d suspicions after the change", failures, x.suspicions()-after)
					}
				})
			}
		}
	}
}

// A closing session takes no new pipe, so its last one keeps its time: what it
// carries still arrives after an outage of more than T_fail.
func TestCloseOutlastsOutage(t *testing.T) {
	cfg := cwMPConfigs()
	m := newCWSim(t, cfg, CarrierInfo{Framing: FramingRecords}, 20*Millisecond)
	m.seed([2]uint64{1, 2})
	m.established()
	c := m.end[0]
	c.feat.Resume, c.cfg.Resume = true, 30*Second
	m.run(500*Millisecond, func() bool { return false })
	st, err := c.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	data := cwPayload(48<<10, 3)
	if n, err := c.Write(st, data, true); err != nil || n != len(data) {
		t.Fatalf("write: %d %v", n, err)
	}
	r := &cwReader{m: m, i: 1}
	if !m.run(Second, func() bool { m.flush(0); return !c.Flushable() }) {
		t.Fatal("the data was not handed to the carrier")
	}
	for i := range 2 {
		m.link(i, 0, 0).silent = true
	}
	c.Close(0x10, nil)
	if !c.closeFr.waitLanes {
		t.Fatal("the close does not wait for the data")
	}
	m.run(2100*Millisecond, func() bool { return false })
	if out, _, ok := c.PipeState(0); !ok || out == OutFailed {
		t.Fatalf("the last pipe failed while closing: %v", out)
	}
	for i := range 2 {
		m.link(i, 0, 0).silent = false
	}
	m.run(2*Second, func() bool { r.read(); return len(r.got) == len(data) })
	if !bytes.Equal(r.got, data) {
		t.Fatalf("read %d of %d bytes", len(r.got), len(data))
	}
}

// Two ends that can both dial give up the same dead pipe at once, and their
// joins cross. The session goes on over both new pipes and loses nothing.
func TestBothEndsRepair(t *testing.T) {
	cfg := cwMPConfigs()
	cfg[0].Local.Locator = []byte("locator0")
	for i := range cfg {
		cfg[i].SessionPolicy.Limits.SteadyAttachments, cfg[i].SessionPolicy.Limits.JoinHeadroom = 1, 0
		cfg[i].ProbeInterval, cfg[i].ProbeJitter = Second, 0
		cfg[i].Local.Has |= wire.HasResume
		cfg[i].Local.ResumeGrace, cfg[i].Resume = 30000, 30*Second
	}
	m := newCWSim(t, cfg, CarrierInfo{Framing: FramingRecords}, 20*Millisecond)
	m.seed([2]uint64{1, 2})
	m.established()
	for _, s := range m.end {
		t.Cleanup(s.finishClose)
	}
	m.run(3*Second, func() bool { return false }) // probes give round trips
	for i := range 2 {
		m.link(i, 0, 0).silent = true
	}
	var data [2][]byte
	var readers [2]*cwReader
	for i, s := range m.end {
		st, err := s.TryOpen(true, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		data[i] = cwPayload(4<<10, byte(i+3))
		if n, err := s.Write(st, data[i], true); err != nil || n != len(data[i]) {
			t.Fatalf("write: %d %v", n, err)
		}
		readers[i] = &cwReader{m: m, i: i}
	}
	at := m.now
	suspended := func() bool {
		return m.end[0].State() == StateSuspended && m.end[1].State() == StateSuspended
	}
	if !m.run(20*Second, suspended) {
		t.Fatalf("states %v and %v", m.end[0].State(), m.end[1].State())
	}
	if d := m.now.Sub(at); d < 15*Second || d > 16*Second {
		t.Errorf("both suspended after %d ms", d/Millisecond)
	}
	_, first := m.startJoin(2)
	m.end[0], m.end[1] = m.end[1], m.end[0]
	_, second := m.startJoin(2)
	m.end[0], m.end[1] = m.end[1], m.end[0]
	first()
	second()
	m.run(10*Second, func() bool {
		for _, r := range readers {
			r.read()
		}
		return len(readers[0].got) == len(data[1]) && len(readers[1].got) == len(data[0])
	})
	m.run(Second, func() bool { return false })
	for i, s := range m.end {
		if !bytes.Equal(readers[1-i].got, data[i]) {
			t.Errorf("end %d: %d of %d bytes arrived", i, len(readers[1-i].got), len(data[i]))
		}
		if covered, _ := s.Coverage(nil); s.State() != StateActive || covered != DirectionBoth || s.stats.Suspensions != 1 {
			t.Errorf("end %d: %v, covered %v, suspended %d times", i, s.State(), covered, s.stats.Suspensions)
		}
	}
}
