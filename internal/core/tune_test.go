package core

import (
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// TestTuneOutOfOrder receives a stream's data out of order, as multipath
// delivers it: a frame ending below the highest offset does not move the
// tuners back, so the rate samples stay that of the data and the windows
// stay bounded by it.
func TestTuneOutOfOrder(t *testing.T) {
	s := &Session{}
	s.tn.independent.update(100*Millisecond, 0)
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
		s.tuneData(st, 1, true, true)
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

// After a path change the carrier still reports a 0.6 ms minimum. Model a
// blocked sender delivering one window per RTT at a single clock tick.
// Only offsets advance, so even multi-GiB BDPs need no payload allocation.
func TestTuneStaleMinimumRTT(t *testing.T) {
	checkTuneRecovery(t, 200*Millisecond, 5_000_000)
	checkTuneRecovery(t, 400*Millisecond, 10_000_000)
	checkTuneRecovery(t, 600*Millisecond, 75_000_000)    // 1 Gbit/s
	checkTuneRecovery(t, 5*Second, 62_500_000)           // 100 Mbit/s
	checkTuneRecovery(t, 5*Second, 6_250_000_000)        // 10 Gbit/s
	checkTuneRecovery(t, Millisecond, 100_000_000)       // 800 Gbit/s
	checkTuneRecovery(t, 100*Millisecond, 5_000_000_000) // 400 Gbit/s
}

func checkTuneRecovery(t *testing.T, rtt Duration, bdp uint64) {
	t.Helper()
	s := &Session{}
	s.SetCarrierMinRTT(600 * Microsecond)
	c := &s.conn
	c.win = 1 << 20
	c.tune = &tuner{}
	off := c.win
	sampleTune(s, c.tune, off)
	for i := 0; i < 20 && c.win < bdp; i++ {
		c.tune.sent(s, off, off+c.win, s.now, true, false)
		s.now = s.now.Add(rtt)
		off += c.win
		sampleTune(s, c.tune, off)
		s.applyConnWindow(s.tuneGrow(c.tune, c.win, 0, ^uint64(0)))
	}
	t.Logf("RTT %d ms, window %d B, BDP %d B", rtt/Millisecond, c.win, bdp)
	if c.win < bdp {
		t.Fatalf("window %d after 20 round trips, below the path BDP %d", c.win, bdp)
	}
}

// Time waiting for approval precedes the trial. Credit waits after the
// larger window is granted count towards its measured delivery rate.
func TestTuneDelayedGrowthMeasurement(t *testing.T) {
	const w = 1 << 20
	s := &Session{}
	s.conn.win = w
	u := &tuner{trial: true}
	s.conn.tune = u
	u.delivery.reference = 10 * w
	s.cfg.WindowPredicate = true
	s.growConnWindow(2 * w)
	proposal, _, ok := s.WindowProposal()
	if !ok || proposal != 2*w {
		t.Fatal("missing growth proposal")
	}
	s.now = Time(500 * Millisecond)
	s.ApplyWindowProposal(proposal, true)
	u.delivery.data(s.now.Add(100*Millisecond), 2*w, 2*w, 2*w)
	if u.delivery.validating || u.delivery.plateau || u.delivery.best != 20*w {
		t.Fatalf("trial measured from before approval: %+v", u.delivery)
	}
}

// TestTuneStalledLoopGrowsOneStep: a blocked credit loop that waited 30 s
// on a stalled sender is not a round trip of the path; the window it
// targets is far beyond the path's BDP, and the window moves only one
// doubling towards it per update (a relay whose downstream stalled grew a
// session window from 8 MB to the whole 1 GiB budget in one step).
func TestTuneStalledLoopGrowsOneStep(t *testing.T) {
	s := &Session{}
	s.SetCarrierMinRTT(10 * Millisecond)
	c := &s.conn
	c.win = 8 << 20
	c.tune = &tuner{}
	// The sender ran at 100 MB/s, then stalled, blocked at the limit.
	s.now = 0
	sampleTune(s, c.tune, 0)
	s.now = Time(100 * Millisecond)
	sampleTune(s, c.tune, 10<<20)
	c.tune.sent(s, 10<<20, (10<<20)+1, s.now, true, false)
	s.now = s.now.Add(30 * Second)
	sampleTune(s, c.tune, 10<<20+1)
	if r, _ := observedRTT(s, c.tune); r < 30*Second {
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
			sampleTune(s, tu, 0)
			checkTuneRTT(t, s, tu, 0, false)
			tu.sent(s, 0, 1, s.now, false, false)
			sampleTune(s, tu, 1)
			checkTuneRTT(t, s, tu, 0, false)
			if tc.base > 0 {
				tu.rttSeen[tu.idx], tu.rttSeenMask = tc.base, 1<<tu.idx
			}
			for i, sample := range tc.samples {
				tu.sent(s, uint64(i+1), uint64(i+2), s.now.Add(-sample), true, false)
				sampleTune(s, tu, uint64(i+2))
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
			sampleTune(s, tu, 0)
			if tc.previous != 0 {
				tu.sent(s, 0, 1, s.now.Add(-tc.previous), true, false)
				sampleTune(s, tu, 1)
			}
			before := s.tn.loopMin
			tu.sent(s, 1, 2, s.now, true, false)
			s.now = s.now.Add(-500)
			sampleTune(s, tu, 2)
			if len(tu.pend) != 1 {
				t.Fatal("backwards sample changed the pending generation")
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
	sampleTune(s, tu, 0)
	tu.sent(s, 0, 1, s.now, true, false)
	off := uint64(1)
	sampleTune(s, tu, off)
	checkTuneRTT(t, s, tu, 0, true)
	for range len(tu.rates) - 1 {
		s.now = s.now.Add(Millisecond)
		off += window / 2
		sampleTune(s, tu, off)
		checkTuneRTT(t, s, tu, 0, true)
	}
	s.now = s.now.Add(Millisecond)
	off += window / 2
	sampleTune(s, tu, off)
	checkTuneRTT(t, s, tu, 0, false)
	if got := s.tuneGrow(tu, window, 0, ^uint64(0)); got != window {
		t.Fatalf("window grew without an RTT or latency budget: %d", got)
	}

	tu.sent(s, off, off+1, s.now.Add(-2*Millisecond), true, false)
	sampleTune(s, tu, off+1)
	checkTuneRTT(t, s, tu, 2*Millisecond, true)
	if got := s.tuneGrow(tu, window, 0, ^uint64(0)); got != 2*window {
		t.Fatalf("window after the new sample = %d, want %d", got, 2*window)
	}
}

func checkTuneRTT(t *testing.T, s *Session, tu *tuner, want Duration, present bool) {
	t.Helper()
	if got, ok := observedRTT(s, tu); got != want || ok != present {
		t.Fatalf("autotune RTT = (%d ns, %t), want (%d ns, %t)", got, ok, want, present)
	}
}

// TestTuneCarrierZeroIsSample: a reported carrier minimum of zero is a
// sample and wins over the credit loop; no report leaves the loop minimum.
func TestTuneCarrierZeroIsSample(t *testing.T) {
	s := &Session{}
	s.tn.independent.update(5*Millisecond, 0)
	if d, ok := s.tuneBaseRTT(&tuner{}); !ok || d != 5*Millisecond {
		t.Fatalf("without a carrier minimum: %v, %v; want the loop minimum", d, ok)
	}
	s.SetCarrierMinRTT(0)
	if d, ok := s.tuneBaseRTT(&tuner{}); !ok || d != 0 {
		t.Fatalf("carrier minimum 0: %v, %v; want 0, true", d, ok)
	}
}

func TestTuneUnblockedFrameBoundary(t *testing.T) {
	for _, split := range []bool{false, true} {
		s := &Session{}
		s.cfg.LatencyBudget = 100 * Microsecond
		s.SetCarrierMinRTT(4 * Microsecond)
		tu := new(tuner)
		sampleTune(s, tu, 0)
		s.now = Time(Millisecond)
		sampleTune(s, tu, 5_000_000)
		tu.sent(s, 5_500_000, 5_500_001, s.now, false, false)
		s.now = s.now.Add(s.cfg.LatencyBudget)
		if split {
			sampleTune(s, tu, 5_500_000)
		}
		sampleTune(s, tu, 5_500_001)
		w := s.tuneGrow(tu, 500_000, 0, ^uint64(0))
		t.Logf("split=%v loop mask %d, window %d", split, tu.loopSeenMask, w)
		if tu.loopSeenMask != 0 || s.tn.loopMin.has || w != 500_000 {
			t.Fatalf("split=%v loop mask %d, window %d", split, tu.loopSeenMask, w)
		}
	}
}

func TestTuneBlockedAtCreditSend(t *testing.T) {
	for _, tc := range []struct {
		name         string
		early, stale bool
	}{
		{"current", true, false}, {"late", false, false}, {"stale", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, p := channelSession(t, nil, false)
			st, e := s.lookupStream(streamID(0, true, s.role == RoleInitiator), true)
			if e != nil {
				t.Fatal(e)
			}
			c, r := &s.conn, &st.rcv
			c.tune, r.tune = new(tuner), new(tuner)
			c.rel, r.readOff = 1, 1
			oldConn, oldStream := c.adv, r.adv
			block := func() {
				for _, f := range []wire.Frame{
					{Kind: wire.KindDataBlocked, Value: oldConn},
					{Kind: wire.KindStreamDataBlocked, StreamID: st.id, Value: oldStream},
				} {
					if tc.stale {
						f.Value--
					}
					if err := s.dispatch(p, &f, Input{}); err != nil {
						t.Fatal(err)
					}
				}
			}
			if tc.early {
				block()
			}
			want := tc.early && !tc.stale
			if s.pend.maxData != want || (st.ctl&ctlMaxStreamData != 0) != want {
				t.Fatal("unexpected immediate credit update")
			}
			s.pend.maxData = true
			s.queueCtl(st, ctlMaxStreamData)
			publishReceiveCredit(s)
			if c.adv != oldConn+1 || r.adv != oldStream+1 {
				t.Fatal("credit did not advance")
			}
			if !tc.early {
				block()
			}
			s.now = s.now.Add(5 * Millisecond)
			c.recv, r.highest = c.adv, r.adv
			s.tuneData(st, 1, true, true)
			for _, tu := range []*tuner{c.tune, r.tune} {
				if (tu.loopSeenMask != 0) != want || want && tu.loopSeen[0] != 5*Millisecond {
					t.Fatalf("loop mask %d, samples %v", tu.loopSeenMask, tu.loopSeen)
				}
			}
		})
	}
}

func sampleTune(s *Session, t *tuner, off uint64) {
	w := s.conn.win
	if w == 0 {
		w = 64 << 10
	}
	s.tuneScopeData(t, off, off-min(t.high, off), w, true)
}
func observedRTT(s *Session, t *tuner) (Duration, bool) {
	base, ok := s.tuneBaseRTT(t)
	var loop Duration
	has := false
	for i, v := range t.loopSeen {
		if t.loopSeenMask&(1<<i) != 0 && (!has || v < loop) {
			loop, has = v, true
		}
	}
	return max(base, loop), ok || has
}

func TestTuneGapAndDuplicate(t *testing.T) {
	s := &Session{}
	s.conn.win = 64
	st := &Stream{}
	st.rcv.window = 64
	st.rcv.highest = 40
	s.conn.recv = 40
	s.tuneData(st, 16, true, true)
	tu := st.rcv.tune
	tu.sent(s, 40, 50, 0, true, false)
	tu.sent(s, 40, 50, 1, true, false)
	s.now = Time(5 * Millisecond)
	s.tuneData(st, 8, false, false)
	s.tuneData(st, 0, false, false)
	if tu.delivered != 16 || tu.n != 0 || len(tu.pend) != 1 || tu.fresh {
		t.Fatalf("gap or duplicate moved rate or loop: %+v", tu)
	}
	st.rcv.highest++
	s.conn.recv++
	s.tuneData(st, 1, true, true)
	if tu.n != 1 || !tu.fresh || len(tu.pend) != 0 {
		t.Fatal("missing new-high sample")
	}
}

func TestTunePlateauAndPathChange(t *testing.T) {
	const w = 1_380_000
	s := &Session{}
	s.SetCarrierMinRTT(Microsecond)
	u := &tuner{n: 1, started: true}
	s.conn.win = w
	s.conn.tune = u
	u.rates[0] = 5e9
	// One complete reference at 5 GB/s.
	u.delivery.data(0, 1, 1, w)
	u.delivery.data(Time(276*Microsecond), w, w-1, w)
	u.high = w
	s.now = Time(276 * Microsecond)
	for i := range 2 {
		old := u.high
		u.sent(s, old, old+w/2, s.now, true, false)
		s.now = s.now.Add(150 * Microsecond)
		s.tuneScopeData(u, old+w/2, w/2, w, true)
		if i == 0 && s.tuneGrow(u, w, 0, ^uint64(0)) != w {
			t.Fatal("one exhaustion")
		}
	}
	next := s.tuneGrow(u, w, 0, ^uint64(0))
	if u.delivery.validating {
		t.Fatal("unfunded trial")
	}
	s.applyConnWindow(next)
	if next != w+262144 || !u.delivery.validating {
		t.Fatal("missing trial", next, u.delivery)
	}
	t.Logf("qualified %d -> %d", w, next)
	// Deliver exactly 6 GB/s then alternate 5 and 6. The second 6 is
	// no improvement on the fastest validated window.
	rate := func(r uint64) {
		n := ((next + r - 1) / r) * r
		u.delivery.data(u.delivery.at.Add(Duration(n/r)), u.high+n, n, next)
		u.high += n
	}
	rate(6)
	if u.delivery.best != 6e9 || u.delivery.validating {
		t.Fatal(u.delivery)
	}
	rate(5)
	u.grew(next, true, u.delivery.at)
	rate(6)
	for range 3 {
		rate(5)
		rate(6)
		u.fresh = true
		u.duration = Millisecond
		if !u.delivery.plateau || u.proposal(Microsecond, 5e9, next) != 0 {
			t.Fatal("ratchet", u.delivery)
		}
	}
	u.sent(s, u.high, u.high+1, s.now, true, false)
	s.SetCarrierMinRTT(200 * Millisecond)
	s.refreshEvidence(u)
	if u.delivery.plateau || u.delivery.best != 0 || u.fresh || len(u.pend) != 0 {
		t.Fatal("inherited old path")
	}
}

func TestTunePredicateReplacement(t *testing.T) {
	s := &Session{}
	s.cfg.WindowPredicate = true
	s.conn.win = 1 << 20
	s.conn.tune = &tuner{}
	s.SetCarrierMinRTT(Millisecond)
	s.growConnWindow(2 << 20)
	w, _, ok := s.WindowProposal()
	if !ok {
		t.Fatal("missing proposal")
	}
	s.SetCarrierMinRTT(2 * Millisecond)
	s.refreshEvidence(s.conn.tune)
	s.growConnWindow(w)
	s.ApplyWindowProposal(w, true)
	if s.conn.win != 1<<20 || !s.HasWindowProposal() {
		t.Fatal("stale approval", s.conn.win)
	}
	// The replacement can ask for the same size at the same instant.
	// Only its own approval should consume the proposal and grow credit.
	fresh, delta, ok := s.WindowProposal()
	if !ok || fresh != w || delta != w-s.conn.win {
		t.Fatal("replacement proposal", fresh, delta, ok)
	}
	s.ApplyWindowProposal(fresh, true)
	if s.conn.win != w || s.HasWindowProposal() {
		t.Fatal("fresh approval", s.conn.win)
	}
}

func TestTuneClassEvidence(t *testing.T) {
	s, slow := statsMP()
	fast := s.pipes[0]
	standby, other := capacityExtra(s), capacityExtra(s)
	standby.mp.recvStandby = true
	other.mp.recvPrio = 9
	for i, p := range s.pipes {
		p.in = &inDir{}
		p.mp.rtt.update([]Duration{10, 60, 200, 500}[i]*Millisecond, 0, 0, s.now, false)
	}
	s.rxPipe = fast
	s.conn.win, s.conn.recv = 64, 32
	st := &Stream{}
	st.rcv.window, st.rcv.highest = 64, 32
	s.tuneData(st, 32, true, true)
	check := func(want Duration) {
		t.Helper()
		for _, tu := range []*tuner{st.rcv.tune, s.conn.tune} {
			if v, ok := s.tuneBaseRTT(tu); !ok || v != want {
				t.Fatal(v, ok, want)
			}
		}
	}
	check(60 * Millisecond)
	s.rxPipe = other
	s.tuneData(st, 0, false, false)
	check(60 * Millisecond)
	s.tuneData(st, 1, false, false)
	check(500 * Millisecond)
	if st.rcv.tune.delivered != 32 || s.conn.tune.delivered != 32 {
		t.Fatal("gap advanced service")
	}
	s.SetPipeCarrierMinRTT(slow.id, 0)
	s.SetPipeCarrierMinRTT(fast.id, 0)
	v := uint64(7)
	if err := s.SetPipe(slow.id, PipeSettings{RecvPriority: &v}); err != nil {
		t.Fatal(err)
	}
	s.rxPipe = fast
	s.tuneData(st, 1, false, false)
	check(0)
	if r, ok := s.receiveTierRTT(standby); !ok || r != 200*Millisecond {
		t.Fatal("takeover", r, ok)
	}
	other.out = nil
	if _, ok := s.pipeMinRTT(other); ok {
		t.Fatal("fate zero supplied a partner")
	}
	other.mp.fate, slow.mp.fate = 7, 7
	slow.mp.joinerLocal = !other.mp.joinerLocal
	if _, ok := s.pipeMinRTT(other); ok {
		t.Fatal("cross-joiner partner")
	}
	slow.mp.joinerLocal = other.mp.joinerLocal
	if r, ok := s.pipeMinRTT(other); !ok || r != 0 {
		t.Fatal("lost zero fate sample", r, ok)
	}
}
