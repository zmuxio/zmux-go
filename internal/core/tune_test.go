package core

import "testing"

// TestTuneOutOfOrder receives a stream's data out of order, as multipath
// delivers it: a frame ending below the highest offset does not move the
// tuners back, so the rate samples stay that of the data and the windows
// stay bounded by it.
func TestTuneOutOfOrder(t *testing.T) {
	s := &Session{}
	s.tn.loopMin.update(100*Millisecond, 0)
	st := &Stream{}
	r := &st.rcv
	r.window = 1 << 10
	s.conn.win = 1 << 10
	recv := func(at Duration, end uint64) {
		s.now = Time(at)
		if end > r.highest {
			s.conn.recv += end - r.highest
			r.highest = end
		}
		s.tuneData(st)
	}
	recv(0, 1<<10)
	recv(150*Millisecond, 64<<10)
	recv(300*Millisecond, 32<<10) // below the highest, a rate interval later
	recv(450*Millisecond, 96<<10)
	for _, tu := range []*tuner{r.tune, s.conn.tune} {
		for _, x := range tu.rates {
			if x < 0 || x > 1<<20 {
				t.Fatalf("rate sample %g", x)
			}
		}
		if w := s.tuneGrow(tu, 1<<10, 0, ^uint64(0)); w > 1<<20 {
			t.Fatalf("window %d", w)
		}
	}
}

// TestTuneStaleMinimumRTT grows a session window whose base RTT is a
// minimum from before the path grew longer (0.6 ms; the path now takes
// 400 ms at 25 MB/s). Blocked at each limit, the sender delivers one window
// per round trip; the blocked credit-loop samples raise the RTT the window
// targets, so the window reaches the path's BDP instead of holding the
// rate at one window per round trip.
func TestTuneStaleMinimumRTT(t *testing.T) {
	const rtt = 400 * Millisecond
	const bdp = 25e6 * 0.4
	s := &Session{}
	s.tn.carrierMin = 600 * Microsecond
	c := &s.conn
	c.win = 1 << 20
	c.tune = &tuner{}
	var off uint64
	now := Time(0)
	for range 20 {
		blocked := float64(c.win) <= bdp
		c.tune.sent(off, now, blocked)
		s.now = now
		s.tuneScopeData(c.tune, off)
		now = now.Add(rtt)
		off += min64(c.win, uint64(bdp))
		s.now = now
		s.tuneScopeData(c.tune, off)
		c.win = s.tuneGrow(c.tune, c.win, 0, ^uint64(0))
	}
	if float64(c.win) < bdp {
		t.Fatalf("window %d after 20 round trips, below the path BDP %.0f", c.win, bdp)
	}
}

// TestTuneStalledLoopGrowsOneStep: a blocked credit loop that waited 30 s
// on a stalled sender is not a round trip of the path; the window it
// targets is far beyond the path's BDP, and the window moves only one
// doubling towards it per update (a relay whose downstream stalled grew a
// session window from 8 MB to the whole 1 GiB budget in one step).
func TestTuneStalledLoopGrowsOneStep(t *testing.T) {
	s := &Session{}
	s.tn.carrierMin = 10 * Millisecond
	c := &s.conn
	c.win = 8 << 20
	c.tune = &tuner{}
	// The sender ran at 100 MB/s, then stalled, blocked at the limit.
	s.now = 0
	s.tuneScopeData(c.tune, 0)
	s.now = Time(100 * Millisecond)
	s.tuneScopeData(c.tune, 10<<20)
	c.tune.sent(10<<20, s.now, true)
	s.now = s.now.Add(30 * Second)
	s.tuneScopeData(c.tune, 10<<20+1)
	if r, _ := s.tuneRTT(c.tune); r < 30*Second {
		t.Fatalf("the stalled loop was not sampled: %v", r)
	}
	if w := s.tuneGrow(c.tune, c.win, 0, ^uint64(0)); w > 2*c.win {
		t.Fatalf("window %d after one update, more than double %d", w, c.win)
	}
}

func TestTuneCreditLoopWindowMinimum(t *testing.T) {
	for _, tc := range []struct {
		name    string
		samples [2]Duration
		base    Duration
		want    Duration
	}{
		{name: "zero-after-positive", samples: [2]Duration{2 * Millisecond, 0}},
		{name: "zero-before-positive", samples: [2]Duration{0, 2 * Millisecond}},
		{name: "base-floor", samples: [2]Duration{2 * Millisecond, 0}, base: 600 * Microsecond, want: 600 * Microsecond},
		{name: "positive-submicrosecond", samples: [2]Duration{2 * Millisecond, 500}, want: 500},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &Session{now: Time(10 * Millisecond), mp: new(multiPath)}
			tu := &tuner{}
			s.tuneScopeData(tu, 0)
			checkTuneRTT(t, s, tu, 0, false)
			tu.sent(0, s.now, false)
			s.tuneScopeData(tu, 1)
			checkTuneRTT(t, s, tu, 0, false)
			tu.rttSeen[tu.idx] = tc.base
			for i, sample := range tc.samples {
				tu.sent(uint64(i+1), s.now.Add(-sample), true)
				s.tuneScopeData(tu, uint64(i+2))
			}
			checkTuneRTT(t, s, tu, tc.want, true)
		})
	}
}

func TestTuneCreditLoopDiscardsBackwardsSample(t *testing.T) {
	for _, tc := range []struct {
		name     string
		previous Duration
	}{
		{name: "without-sample"},
		{name: "with-sample", previous: 2 * Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &Session{now: Time(10 * Millisecond)}
			tu := &tuner{}
			s.tuneScopeData(tu, 0)
			if tc.previous != 0 {
				tu.sent(0, s.now.Add(-tc.previous), true)
				s.tuneScopeData(tu, 1)
			}
			before := s.tn.loopMin
			tu.sent(1, s.now, true)
			s.now = s.now.Add(-500)
			s.tuneScopeData(tu, 2)
			if tu.pn != 0 {
				t.Fatal("backwards sample left its pending entry")
			}
			if s.tn.loopMin != before {
				t.Fatalf("backwards sample changed single-pipe loop minimum from %+v to %+v", before, s.tn.loopMin)
			}
			checkTuneRTT(t, s, tu, tc.previous, tc.previous != 0)
		})
	}
}

func TestTuneCreditLoopExpiresAfterFourWindows(t *testing.T) {
	const window uint64 = 64 << 10
	s := &Session{now: Time(10 * Millisecond), mp: new(multiPath)}
	tu := &tuner{}
	s.tuneScopeData(tu, 0)
	tu.sent(0, s.now, true)
	off := uint64(1)
	s.tuneScopeData(tu, off)
	checkTuneRTT(t, s, tu, 0, true)
	for range len(tu.rates) - 1 {
		s.now = s.now.Add(Millisecond)
		off += window / 2
		s.tuneScopeData(tu, off)
		checkTuneRTT(t, s, tu, 0, true)
	}
	s.now = s.now.Add(Millisecond)
	off += window / 2
	s.tuneScopeData(tu, off)
	checkTuneRTT(t, s, tu, 0, false)
	if got := s.tuneGrow(tu, window, 0, ^uint64(0)); got != window {
		t.Fatalf("window grew without an RTT or latency budget: %d", got)
	}

	tu.sent(off, s.now.Add(-2*Millisecond), true)
	s.tuneScopeData(tu, off+1)
	checkTuneRTT(t, s, tu, 2*Millisecond, true)
	if got := s.tuneGrow(tu, window, 0, ^uint64(0)); got != 2*window {
		t.Fatalf("window after the new sample = %d, want %d", got, 2*window)
	}
}

func checkTuneRTT(t *testing.T, s *Session, tu *tuner, want Duration, present bool) {
	t.Helper()
	if got, ok := s.tuneRTT(tu); got != want || ok != present {
		t.Fatalf("autotune RTT = (%d ns, %t), want (%d ns, %t)", got, ok, want, present)
	}
}
