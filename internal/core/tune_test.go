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
