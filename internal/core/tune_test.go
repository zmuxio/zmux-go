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
		if w, _ := s.tuneGrow(tu, 1<<10, 0); w > 1<<20 {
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
	c.adv = off
	sampleTune(s, c.tune, off, off)
	// A doubling needs one round trip to fill the window and one to measure it.
	rounds := 0
	for ; rounds < 40 && c.win < bdp; rounds++ {
		s.applyTuned(off)
		s.now = s.now.Add(rtt)
		n := c.adv - off
		// The first packet of the round, then the rest of it.
		sampleTune(s, c.tune, off+1, 1)
		sampleTune(s, c.tune, c.adv, n-1)
		off = c.adv
	}
	t.Logf("RTT %d ms, window %d B, BDP %d B, %d round trips", rtt/Millisecond, c.win, bdp, rounds)
	if c.win < bdp {
		t.Fatalf("window %d after %d round trips, below the path BDP %d", c.win, rounds, bdp)
	}
}

// applyTuned tunes the session window and advertises it with everything up
// to off consumed, as an update for a sender out of credit does.
func (s *Session) applyTuned(off uint64) {
	c := &s.conn
	c.rel = off
	s.tuneConnUpdate()
	c.tune.sent(c.adv, off+c.win, true)
	c.adv = off + c.win
}

// Neither the wait for approval nor the round trip that fills the larger
// window is part of the trial.
func TestTuneDelayedGrowthMeasurement(t *testing.T) {
	const w = 1 << 20
	s := &Session{}
	s.conn.win = w
	u := &tuner{}
	s.conn.tune = u
	s.cfg.WindowPredicate = true
	u.delivery.window, u.delivery.limited = w, 2
	u.delivery.rates[7] = 10 * w
	s.growConnWindow(2*w, u)
	proposal, _, ok := s.WindowProposal()
	if !ok || proposal != 2*w {
		t.Fatal("missing growth proposal")
	}
	s.now = Time(500 * Millisecond)
	s.ApplyWindowProposal(proposal, true)
	d := &u.delivery
	if !d.validating || !d.settling {
		t.Fatal("approved trial not started", d)
	}
	d.data(s.now.Add(40*Millisecond), w, w, 2*w)
	u.sent(w, 3*w, false)
	d.data(s.now.Add(50*Millisecond), 3*w, 2*w, 2*w)
	if d.open {
		t.Fatal("measured data within the first larger limit")
	}
	d.data(s.now.Add(100*Millisecond), 3*w+1, 1, 2*w)
	d.data(s.now.Add(200*Millisecond), 5*w+1, 2*w, 2*w)
	if d.validating || d.paused || d.last() != 20*w {
		t.Fatalf("trial measured %.0f, want %d: %+v", d.last(), 20*w, d)
	}
}

// A sender that stalls for 30 s while blocked is not a longer path: its
// rate is far below what the path just delivered.
func TestTuneStalledSenderKeepsWindow(t *testing.T) {
	s := &Session{}
	s.SetCarrierMinRTT(10 * Millisecond)
	c := &s.conn
	c.win = 8 << 20
	c.tune = &tuner{}
	sampleTune(s, c.tune, 1, 1)
	s.now = Time(100 * Millisecond)
	sampleTune(s, c.tune, 10<<20, 10<<20-1)
	c.tune.outOfCredit(10 << 20)
	s.now = s.now.Add(30 * Second)
	sampleTune(s, c.tune, 20<<20, 10<<20)
	c.tune.outOfCredit(20 << 20)
	s.now = s.now.Add(30 * Second)
	sampleTune(s, c.tune, 30<<20, 10<<20)
	if w, trial := s.tuneGrow(c.tune, c.win, 0); w != c.win || trial {
		t.Fatalf("window %d, trial %v after two stalls, want %d", w, trial, c.win)
	}
}

// TestTuneCarrierZeroIsSample: a reported carrier minimum of zero is a
// sample and wins over the session minimum; no report leaves that one.
func TestTuneCarrierZeroIsSample(t *testing.T) {
	s := &Session{}
	s.tn.independent.update(5*Millisecond, 0)
	if d, ok := s.tuneBaseRTT(&tuner{}); !ok || d != 5*Millisecond {
		t.Fatalf("without a carrier minimum: %v, %v; want the session minimum", d, ok)
	}
	s.SetCarrierMinRTT(0)
	if d, ok := s.tuneBaseRTT(&tuner{}); !ok || d != 0 {
		t.Fatalf("carrier minimum 0: %v, %v; want 0, true", d, ok)
	}
}

// A sender that uses each quarter of credit as it arrives reports the old
// limit after the next one was sent. That report still counts.
func TestTuneBlockedBehindNewerCredit(t *testing.T) {
	s, p := channelSession(t, nil, false)
	st, e := s.lookupStream(streamID(0, true, s.role == RoleInitiator), true)
	if e != nil || st == nil {
		t.Fatal("the stream did not open", e)
	}
	c, r := &s.conn, &st.rcv
	c.tune, r.tune = new(tuner), new(tuner)
	c.rel, r.readOff = 1, 1
	oldConn, oldStream := c.adv, r.adv
	s.pend.maxData = true
	s.queueCtl(st, ctlMaxStreamData)
	publishReceiveCredit(s)
	if c.adv != oldConn+1 || r.adv != oldStream+1 {
		t.Fatal("credit did not advance")
	}
	for _, f := range []wire.Frame{
		{Kind: wire.KindDataBlocked, Value: oldConn},
		{Kind: wire.KindStreamDataBlocked, StreamID: st.id, Value: oldStream},
	} {
		if err := s.dispatch(p, &f, Input{}); err != nil {
			t.Fatal(err)
		}
	}
	for _, tu := range []*tuner{c.tune, r.tune} {
		if !tu.delivery.blocked {
			t.Fatal("blocked report lost", tu.delivery)
		}
	}
}

func sampleTune(s *Session, t *tuner, off, n uint64) {
	w := s.conn.win
	if w == 0 {
		w = 64 << 10
	}
	s.tuneScopeData(t, off, n, w, true)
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
	tu.outOfCredit(40)
	s.now = Time(3 * Millisecond)
	s.tuneData(st, 8, false, false)
	s.tuneData(st, 0, false, false)
	if tu.idx != 0 || tu.delivery.bytes != 0 {
		t.Fatalf("gap or duplicate moved the rate: %+v", tu)
	}
	st.rcv.highest++
	s.conn.recv++
	s.tuneData(st, 1, true, true)
	if tu.idx != 1 || tu.delivery.bytes != 1 {
		t.Fatal("missing new-high sample")
	}
}

// deliverySim feeds windows of data at given rates to deliveryEvidence.
type deliverySim struct {
	d   deliveryEvidence
	at  Time
	off uint64
}

// window delivers one full window at r bytes/ns from a sender that ran out
// of credit if blocked.
func (x *deliverySim) window(w, r uint64, blocked bool) {
	if !x.d.open {
		x.off = max(x.off, x.d.cut) + 1
		x.d.data(x.at, x.off, 1, w)
	}
	if blocked {
		x.d.outOfCredit(x.off)
	}
	n := (w + r - 1) / r * r
	x.at = x.at.Add(Duration(n / r))
	x.off += n
	x.d.data(x.at, x.off, n, w)
}

func (x *deliverySim) grow(from, w uint64) {
	x.d.grew(from, w, true)
	x.d.cut, x.d.settling = x.off, false
}

func TestTuneTrialOutcome(t *testing.T) {
	const w = 8 << 20
	x := &deliverySim{}
	d := &x.d
	x.window(w, 4, false)
	x.window(w, 4, true)
	if d.ready(Millisecond) {
		t.Fatal("trial after one blocked window")
	}
	x.window(w, 4, true)
	if !d.ready(Millisecond) || d.last() != 4e9 {
		t.Fatal("no trial for a blocked sender", d)
	}
	x.grow(w, 2*w)
	x.window(2*w, 6, true)
	if d.paused || d.revert(0, 2*w) != 2*w || !d.ready(Millisecond) {
		t.Fatal("gain not kept", d)
	}
	// No better than the best of the recent windows, so alternating rates
	// cannot ratchet the window up.
	x.window(2*w, 5, true)
	x.grow(2*w, 4*w)
	x.window(4*w, 6, true)
	if !d.paused || d.ready(Millisecond) || d.revert(0, 4*w) != 4*w || d.revert(w, 4*w) != 3*w ||
		d.revert(2*w, 3*w) != 2*w || d.revert(2*w, 4*w) != 4*w {
		t.Fatal("trial without gain not undone once", d)
	}
	start, windows := x.at, 0
	for d.paused {
		x.window(2*w, 5, true)
		windows++
	}
	if x.at.Sub(start) < steadyPause || windows < steadyWindows || !d.ready(Millisecond) {
		t.Fatal("pause", x.at.Sub(start), windows, d)
	}
	// The path slowed down. The next trial comes sooner, and
	// the earlier rates are no bar for it.
	x.grow(2*w, 4*w)
	x.window(4*w, 5, true)
	d.revert(0, 4*w)
	d.revert(2*w, 4*w)
	x.at = x.at.Add(changedPause)
	x.off = max(x.off, d.cut)
	d.open = false
	for range changedWindows {
		x.window(2*w, 1, true)
	}
	if !d.ready(Millisecond) || d.ready(Second) {
		t.Fatal("no trial for a changed path beyond the horizon", d)
	}
	x.grow(2*w, 4*w)
	x.window(4*w, 2, true)
	if d.paused || d.undo {
		t.Fatal("an earlier path set the bar", d)
	}
	// An interrupted trial does not leave its window behind.
	x.grow(4*w, 8*w)
	d.reset()
	if d.revert(0, 8*w) != 8*w || d.revert(4*w, 8*w) != 4*w || d.last() != 0 {
		t.Fatal("interrupted trial kept", d)
	}
}

// The burst that fills a larger window is not a gain: a reader that takes
// data at a constant rate gives the trial the same rate as before.
func TestTuneSlowReaderKeepsWindow(t *testing.T) {
	const w = 1 << 20
	d := &deliveryEvidence{}
	at := Time(0)
	d.data(at, 1, 1, w)
	at = at.Add(100 * Millisecond)
	d.outOfCredit(w)
	d.data(at, w+1, w, w)
	at = at.Add(100 * Millisecond)
	d.outOfCredit(2 * w)
	d.data(at, 2*w+1, w, w)
	d.grew(w, 2*w, true)
	d.cut, d.settling = 4*w, false // the grant that carries the growth
	d.data(at.Add(Microsecond), 4*w, 2*w-1, 2*w)
	if d.open {
		t.Fatal("measured the burst")
	}
	d.data(at.Add(100*Millisecond), 4*w+1, 1, 2*w)
	d.data(at.Add(300*Millisecond), 6*w+1, 2*w, 2*w)
	if !d.paused || d.revert(0, 2*w) != 2*w || d.revert(w, 2*w) != w {
		t.Fatal("slow reader grew the window", d)
	}
}

func TestTunePredicateReplacement(t *testing.T) {
	s := &Session{}
	s.cfg.WindowPredicate = true
	s.conn.win = 1 << 20
	s.conn.tune = &tuner{}
	s.SetCarrierMinRTT(Millisecond)
	s.growConnWindow(2<<20, nil)
	w, _, ok := s.WindowProposal()
	if !ok {
		t.Fatal("missing proposal")
	}
	s.SetCarrierMinRTT(2 * Millisecond)
	s.refreshEvidence(s.conn.tune)
	s.growConnWindow(w, nil)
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
	if st.rcv.tune.delivery.bytes != 0 || s.conn.tune.delivery.bytes != 0 {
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
