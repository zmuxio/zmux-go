package core

import (
	"testing"
	"time"

	"github.com/zmuxio/zmux-go/internal/join"
	"github.com/zmuxio/zmux-go/shaping"
)

// probeSession is a multipath session with pipe 0 idle and live at time 0.
func probeSession(cfg Config) (*Session, *Pipe) {
	s := New(cfg, 0)
	if cfg.ProbeJitter > 0 {
		s.rng = schedulingRand(7)
	}
	s.AttachBootstrap(CarrierInfo{}, CarrierInfo{}, nil)
	s.exchange, s.state = exchanged, StateActive
	s.mp = &multiPath{}
	p := s.pipes[0]
	p.mp = &attach{out: OutActive, in: InOpen, probOpt: -1, weight: 1}
	s.drawProbe(p.mp, p, true)
	s.refreshPathTopology()
	return s, p
}

// With j = 0 every wait is exactly k, the first one included, and nothing
// is drawn; with j > 0 a bootstrap pipe's first wait lies in [0, k] and
// every later one in [k(1-j), k], the draws reaching both ends.
func TestProbeWaitJitter(t *testing.T) {
	cfg := DefaultConfig()
	cfg.ProbeInterval = 10 * Second
	cfg.ProbeJitter = 0
	s, p := probeSession(cfg)
	for range 100 {
		s.drawProbe(p.mp, p, false)
		if w := s.probeWait(p); w != 10*Second {
			t.Fatalf("j = 0: wait %v", w)
		}
	}
	if s.rng != nil {
		t.Fatal("j = 0 drew from the random source")
	}
	spread := func(t *testing.T, lo, hi Duration, draw func() Duration) {
		t.Helper()
		var low, high int
		for range 1000 {
			w := draw()
			if w < lo || w > hi {
				t.Fatalf("wait %v outside [%v, %v]", w, lo, hi)
			}
			switch {
			case w < lo+(hi-lo)/10:
				low++
			case w > hi-(hi-lo)/10:
				high++
			}
		}
		if low == 0 || high == 0 {
			t.Fatalf("draws near the ends: %d low, %d high", low, high)
		}
	}
	cfg.ProbeJitter = 0.4

	s, p = probeSession(cfg)
	spread(t, 0, 10*Second, func() Duration { // a bootstrap pipe's first wait
		s.drawProbe(p.mp, p, true)
		return s.probeWait(p)
	})
	spread(t, 6*Second, 10*Second, func() Duration {
		s.drawProbe(p.mp, p, false)
		return s.probeWait(p)
	})
	// The same seed gives the same draws.
	a, _ := probeSession(cfg)
	b, _ := probeSession(cfg)
	for range 10 {
		a.drawProbe(a.pipes[0].mp, a.pipes[0], true)
		b.drawProbe(b.pipes[0].mp, b.pipes[0], true)
		if a.pipes[0].mp.probeCut != b.pipes[0].mp.probeCut {
			t.Fatal("same seed, different draws")
		}
	}
}

// The default jitter is 0.25.
func TestProbeJitterDefault(t *testing.T) {
	if j := DefaultConfig().ProbeJitter; j != 0.25 {
		t.Fatalf("default probe jitter %v", j)
	}
}

// The probe interval is measured to the carrier: with records held for up
// to H_p (the shaping guardrail), probes wait k_eff = max(1 s, k - H_p),
// never more than k; an unshaped pipe or an unbounded delay leaves k.
func TestProbeWaitShapingHold(t *testing.T) {
	for _, c := range []struct {
		k, maxDelay, pauseTotal, want Duration
	}{
		{10 * Second, 3 * Second, 0, 7 * Second},
		{10 * Second, -1, 0, Second}, // a budget that bounds no delay
		{10 * Second, 0, 0, 10 * Second},
		{2 * Second, 3 * Second, 0, Second},
		{Second, 500 * Millisecond, 0, Second},
	} {
		cfg := DefaultConfig()
		cfg.ProbeInterval, cfg.ProbeJitter = c.k, 0
		switch {
		case c.maxDelay > 0:
			cfg.ShapeLimits.MaxAddedDelay = time.Duration(c.maxDelay)
		case c.maxDelay == 0:
			cfg.ShapeLimits.MaxAddedDelay = -1 // none added
		}
		s, p := probeSession(cfg)
		p.out = &outDir{lanes: []*outLane{{}}}
		if w := s.probeWait(p); w != c.k {
			t.Fatalf("unshaped: wait %v, want %v", w, c.k)
		}
		s.SetPipeShaper(0, &delayShaper{delay: time.Second})
		if w := s.probeWait(p); w != c.k {
			t.Fatalf("shaped in the middle of a wait: wait %v, want %v until the next one", w, c.k)
		}
		s.drawProbe(p.mp, p, false)
		if w := s.probeWait(p); w != c.want {
			t.Errorf("k %v, MaxDelay %v: wait %v, want %v", c.k, c.maxDelay, w, c.want)
		}
	}
}

// H_p is computed when a probe wait starts: a bound changed during a wait
// leaves it as it is, and the next wait takes the new one.
func TestProbeHoldAtWaitStart(t *testing.T) {
	cfg := DefaultConfig()
	cfg.ProbeInterval, cfg.ProbeJitter = 10*Second, 0
	cfg.ShapeLimits.MaxAddedDelay = 3 * time.Second
	s, p := probeSession(cfg)
	p.out = &outDir{lanes: []*outLane{{}}}
	s.SetPipeShaper(0, &delayShaper{delay: time.Second})
	s.drawProbe(p.mp, p, false)
	if w := s.probeWait(p); w != 7*Second {
		t.Fatalf("H_p = MaxDelay: wait %v, want 7 s", w)
	}
	s.SetShapeLimits(shaping.Limits{MaxAddedDelay: 2 * time.Second})
	if w := s.probeWait(p); w != 7*Second {
		t.Fatalf("H_p changed during the wait: %v", w)
	}
	s.drawProbe(p.mp, p, false)
	if w := s.probeWait(p); w != 8*Second {
		t.Fatalf("H_p = the new bound: wait %v, want 8 s", w)
	}
	// Without a local bound the budget's applies: this one bounds no
	// delay, so the wait is the floor.
	s.SetShapeLimits(shaping.Limits{})
	s.drawProbe(p.mp, p, false)
	if w := s.probeWait(p); w != Second {
		t.Fatalf("unbounded budget: wait %v, want 1 s", w)
	}
}

// A sample taken while the session is quiet does not enter min_rtt once
// there is one; smoothed_rtt takes it. A busy sample does.
func TestQuietSampleOutOfMinRTT(t *testing.T) {
	var r rttEst
	r.update(50*Millisecond, 0, 25*Millisecond, 0, true, 0, testLapse) // the first sample sets it, quiet or not
	if r.min != 50*Millisecond {
		t.Fatalf("first quiet sample: min %v", r.min)
	}
	r.update(20*Millisecond, 0, 25*Millisecond, Time(Second), true, 0, testLapse)
	if r.min != 50*Millisecond || r.smoothed >= 50*Millisecond {
		t.Fatalf("quiet sample: min %v, smoothed %v", r.min, r.smoothed)
	}
	// After expiry a quiet sample keeps the recorded minimum.
	r.update(90*Millisecond, 0, 25*Millisecond, Time(400*Second), true, 0, testLapse)
	if r.min != 50*Millisecond {
		t.Fatalf("expired minimum replaced by a quiet sample: %v", r.min)
	}
	r.update(30*Millisecond, 0, 25*Millisecond, Time(401*Second), false, 0, testLapse)
	if r.min != 30*Millisecond {
		t.Fatalf("busy sample: min %v", r.min)
	}
}

// Keep-alive waits are drawn from [k(1-j), k] with k capped at half the
// idle timeout, once per restart of the timer; j = 0 gives exactly k.
func TestKeepAliveWait(t *testing.T) {
	cfg := DefaultConfig()
	s := New(cfg, 0)
	s.rng = schedulingRand(3)
	s.exchange = exchanged
	if k := s.cfg.KeepAlive; k != 15*Second {
		t.Fatalf("default keep-alive %v", k)
	}
	s.cfg.KeepAlive, s.cfg.ProbeJitter = 15*Second, 0
	if at, ok := s.keepAliveAt(); !ok || at != Time(15*Second) {
		t.Fatalf("j = 0: %v %v", at, ok)
	}
	s.cfg.ProbeJitter = 0.5
	var low, high int
	for i := range 1000 {
		s.noteActivity(Time(i) * Time(Second))
		at, _ := s.keepAliveAt()
		w := at.Sub(s.timers.lastActivity)
		if again, _ := s.keepAliveAt(); again != at {
			t.Fatal("redrawn without a restart")
		}
		if w < 7500*Millisecond || w > 15*Second {
			t.Fatalf("wait %v outside [7.5 s, 15 s]", w)
		}
		if w < 8250*Millisecond {
			low++
		} else if w > 14250*Millisecond {
			high++
		}
	}
	if low == 0 || high == 0 {
		t.Fatalf("draws near the ends: %d low, %d high", low, high)
	}
	s.cfg.KeepAlive = 0
	if _, ok := s.keepAliveAt(); ok {
		t.Fatal("keep-alive off still due")
	}
}

// The per-pipe options win over the session's; a negative jitter is an
// explicit 0 over a session jitter.
func TestProbePerPipeOptions(t *testing.T) {
	cfg := DefaultConfig()
	cfg.ProbeJitter = 0.5
	s, p := probeSession(cfg)
	a := p.mp
	a.live.ProbeInterval, a.live.ProbeJitter = 3*Second, -1
	s.drawProbe(a, p, false)
	if w := s.probeWait(p); w != 3*Second {
		t.Fatalf("explicit 0 jitter: wait %v, want 3 s", w)
	}
	a.live.ProbeJitter = 0.25
	for range 200 {
		s.drawProbe(a, p, false)
		if w := s.probeWait(p); w < 2250*Millisecond || w > 3*Second {
			t.Fatalf("per-pipe jitter: wait %v", w)
		}
	}
	a.live.ProbeJitter = 0
	seen := false
	for range 200 {
		s.drawProbe(a, p, false)
		if s.probeWait(p) < 2250*Millisecond {
			seen = true
		}
	}
	if !seen {
		t.Fatal("unset per-pipe jitter did not fall back to the session's 0.5")
	}
}

// The probe falls due w after the later of the pipe becoming live and its
// last ack-eliciting byte; such a byte moves the start but keeps w.
func TestProbeDeadlineKeepsDraw(t *testing.T) {
	cfg := DefaultConfig()
	cfg.ProbeInterval = 10 * Second
	cfg.ProbeJitter = 0.5
	s, p := probeSession(cfg)
	a := p.mp
	s.drawProbe(a, p, false)
	w := s.probeWait(p)
	s.armPathDeadline(p, pathProbe)
	if got := s.mpNextTimeout(); got != Time(w) {
		t.Fatalf("first probe at %v, want %v", got, w)
	}
	f := a.probeCut
	a.lastElicit = Time(3 * Second)
	s.armPathDeadline(p, pathProbe)
	if got := s.mpNextTimeout(); got != Time(3*Second).Add(w) || a.probeCut != f {
		t.Fatalf("after a send: probe at %v (draw %v -> %v), want %v", got, f, a.probeCut, Time(3*Second).Add(w))
	}
	due := Time(3 * Second).Add(w)
	s.mpHandleTimeout(due)
	if !a.needPing {
		t.Fatal("no PIPE_PING owed at the deadline")
	}
}

// An attachment without an outbound direction at the peer probes at most
// every 15 s, also when the setting is longer or probes are off.
func TestProbeUnidirectionalCap(t *testing.T) {
	cfg := DefaultConfig()
	s, p := probeSession(cfg)
	p.in = nil
	p.mp.live.ProbeInterval = 60 * Second
	if k := s.probeInterval(p); k != 15*Second {
		t.Fatalf("ProbeInterval 60 s on an uplink: %v", k)
	}
	p.mp.live.ProbeInterval = 0
	s.cfg.ProbeInterval = 0
	if k := s.probeInterval(p); k != 15*Second {
		t.Fatalf("probe_interval 0 on an uplink: %v", k)
	}
	p.mp.live.ProbeInterval = 5 * Second
	if k := s.probeInterval(p); k != 5*Second {
		t.Fatalf("ProbeInterval 5 s on an uplink: %v", k)
	}
	q := s.pipes[0]
	q.in = &inDir{}
	q.mp.live.ProbeInterval = 0
	if k := s.probeInterval(q); k != 0 {
		t.Fatalf("probe_interval 0 on a pipe pair: %v", k)
	}
}

// A detection deadline that passed before the timer pass ran stays
// pending: a driver that rearms in between still gets a timer for it, and
// the pass then makes the pipe suspect.
func TestPassedSuspicionStaysPending(t *testing.T) {
	s, p := probeSession(DefaultConfig())
	a := p.mp
	a.unacked, a.oldestAt = true, 0
	s.armPathDeadline(p, pathStall)
	if !s.hasLiveInbound() {
		t.Fatal("no live inbound pipe in the test session")
	}
	late := Time(5 * Second)
	if got := s.mpNextTimeout(); got > Time(s.tSuspect(p)) {
		t.Fatalf("passed suspicion deadline reported as %v", got)
	}
	s.SetNow(late)
	s.mpHandleTimeout(late)
	if a.out != OutSuspect {
		t.Fatalf("state %v after the pass", a.out)
	}
}

// A joined pipe carried the joiner's PIPE_PING: the acceptor's first wait
// is drawn as every later one, from [k(1-j), k], never from the whole
// interval that only a bootstrap pipe uses.
func TestProbeAcceptedJoinFirstWait(t *testing.T) {
	for i := range 200 {
		s, _ := statsMP()
		s.cfg.ProbeInterval, s.cfg.ProbeJitter = 10*Second, 0.5
		s.rng = schedulingRand(uint64(i + 1))
		s.role, s.roleKnown = RoleInitiator, true
		s.exchange = exchanged
		s.prepareAdditional()
		if !acceptJoinForTest(t, s, 7) {
			t.Fatal("join")
		}
		var p *Pipe
		for _, x := range s.pipes {
			if x.id == 7 {
				p = x
			}
		}
		if p == nil {
			t.Fatal("no accepted pipe")
		}
		if w := s.probeWait(p); w < 5*Second || w > 10*Second {
			t.Fatalf("seed %d: accepted pipe's first wait %v outside [5 s, 10 s]", i+1, w)
		}
	}
}

// The silence limit of an inbound pipe without a local outbound direction
// is L_in, except for the last live inbound pipe, which gets max(L_in,
// T_dead).
func TestInboundSilenceLastPipe(t *testing.T) {
	cfg := DefaultConfig()
	cfg.DeadTimeout = 60 * Second
	s, p := probeSession(cfg)
	p.out = nil
	p.mp.out = OutNone
	s.refreshPathTopology()
	if next := s.mpNextTimeout(); next != Time(60*Second) {
		t.Fatalf("last inbound pipe: deadline %v, want T_dead 60 s", next)
	}
	s.mpHandleTimeout(Time(30 * Second))
	if p.mp.in != InOpen {
		t.Fatal("last inbound pipe failed at 30 s, past L_in but within T_dead")
	}
	// Opening alone proves no progress. The first record starts an allowance.
	q := &Pipe{id: 1, in: p.in, mp: &attach{out: OutNone, in: InOpen, lastRecord: s.now}}
	s.pipes = append(s.pipes, q)
	s.refreshPathTopology()
	if next := s.mpNextTimeout(); next != Time(60*Second) {
		t.Fatalf("OPEN without a record shortened the deadline to %v", next)
	}
	s.inboundRecord(q)
	want := s.now.Add(8 * s.initialPTO())
	if next := s.mpNextTimeout(); next != want {
		t.Fatalf("two inbound pipes: deadline %v, want L_in %v", next, want)
	}
}

// acceptJoinForTest runs the acceptor's handshake of a bidi join of pipe id.
func acceptJoinForTest(t *testing.T, s *Session, id uint64) bool {
	t.Helper()
	result, _ := confirmPeerForTest(t, s, id, 2, HandshakePayment{})
	return result == JoinAccepted
}

func confirmPeerForTest(t *testing.T, s *Session, id uint64, direction uint8, payment HandshakePayment) (JoinResult, uint64) {
	t.Helper()
	su, _ := join.LookupSuite(join.SuiteAES)
	psk := make([]byte, 32)
	setTestKeys(s, su.ID, psk)
	j, err := join.NewJoiner(join.JoinerConfig{Suite: su, Group: testJoinGroup, Mode: join.Trusted, Framing: join.Stream, Locator: []byte("L"), PSK: psk})
	if err != nil {
		t.Fatal(err)
	}
	hello, err := j.WriteHello(nil, join.HelloPayload{Pipe: join.Pipe{ID: id, Direction: direction}})
	if err != nil {
		t.Fatal(err)
	}
	h, _, err := join.ParseHello(hello, join.Stream)
	if err != nil {
		t.Fatal(err)
	}
	pj, res := s.OpenHello(h, FramingBytes, nil)
	if res != JoinAccepted {
		return res, 0
	}
	c := Carrier{HasIn: true, HasOut: true, Payment: payment}
	var plan JoinWrite
	reply, res, _ := s.ClaimHello(pj, c, 0, 1<<20, &plan)
	if res != JoinAccepted {
		return res, 0
	}
	plan.Complete(len(reply), false)
	if _, _, err := j.ReadReply(reply); err != nil {
		t.Fatal(err)
	}
	confirm, err := j.WriteConfirm(nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, done, err := pj.ReadConfirm(confirm); err != nil || !done {
		t.Fatalf("confirm: %v %v", done, err)
	}
	return s.ConfirmJoin(pj, c), uint64(len(reply))
}

// The answer to a PIPE_PING carries a PIPE_PING of its own only when the
// pipe has gone unproven for R_p = max(1 s, T_suspect): an advance of its
// acknowledged position proves it as a sent ack-eliciting byte does, so
// an answer that acknowledges the PIPE_PING the pipe sent carries none,
// however long that exchange took.
func TestAnswerPingAfterAdvance(t *testing.T) {
	cfg := DefaultConfig()
	s, p := probeSession(cfg)
	a := p.mp
	s.now = Time(10 * Second)
	a.lastElicit = 0
	a.lastAdvance = s.now
	s.answerPing(p)
	if a.needPing {
		t.Fatal("PIPE_PING added to an answer that follows an advance")
	}
	a.lastAdvance = s.now.Add(-2 * max(Second, s.tSuspect(p)))
	s.answerPing(p)
	if !a.needPing {
		t.Fatal("no PIPE_PING on a pipe unproven for longer than R_p")
	}
}

func (s *Session) mpNextTimeout() Time {
	d := deadlineSlots{backoff: Never, redundant: Never, ping: Never, pick: Never, tier: Never}
	s.setMultipathDeadlines(&d, false)
	return min(d.path, d.epoch, d.advice, d.prefix, d.backoff, d.redundant, d.ping, d.pick, d.tier)
}

// Without a setting an idle pipe pair is probed at half the effective idle
// timeout, 15 s with the default or no timeout; a pipe without an outbound
// direction at the peer and an epoch change stay at 15 s.
func TestProbeFollowsIdleTimeout(t *testing.T) {
	for _, c := range []struct {
		own    Duration
		peerMs uint64
		idle   Duration
		want   Duration
	}{
		{own: 30 * Second, peerMs: 30000, idle: 30 * Second, want: 15 * Second},
		{own: 480 * Second, peerMs: 480000, idle: 480 * Second, want: 240 * Second},
		{own: 480 * Second, peerMs: 30000, idle: 30 * Second, want: 15 * Second},
		{own: 480 * Second, idle: 480 * Second, want: 240 * Second},
		{peerMs: 60000, idle: 60 * Second, want: 30 * Second},
		{want: 15 * Second},
		{own: Second, idle: Second, want: Second},
	} {
		cfg := DefaultConfig()
		cfg.Local.MaxIdleTimeout, cfg.ProbeJitter = uint64(c.own/Millisecond), 0
		s, p := probeSession(cfg)
		s.peer.MaxIdleTimeout = c.peerMs
		if d := s.IdleTimeout(); d != c.idle {
			t.Errorf("%+v: idle timeout %v", c, d)
		}
		if k := s.probeInterval(p); k != c.want {
			t.Errorf("%+v: probe interval %v", c, k)
		}
		if r := s.epochRepeat(p); r != min(c.want, 15*Second) {
			t.Errorf("%+v: epoch repeat %v", c, r)
		}
		p.mp.live.ProbeInterval = 60 * Second
		if k, r := s.probeInterval(p), s.epochRepeat(p); k != 60*Second || r != 60*Second {
			t.Errorf("%+v: own setting: %v, %v", c, k, r)
		}
		p.mp.live.ProbeInterval = 0
		p.in = nil
		if k := s.probeInterval(p); k > 15*Second {
			t.Errorf("%+v: one-way pipe probed every %v", c, k)
		}
	}
}
