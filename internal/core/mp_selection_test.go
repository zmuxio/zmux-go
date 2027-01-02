package core

import (
	"math/rand/v2"
	"testing"
)

func TestRoutingRebind(t *testing.T) {
	for _, c := range []struct {
		name         string
		rate         float64
		own, pending uint64
		move         bool
	}{
		{"own queue", 2.5e6, 256000, 1e6, false},
		{"small", 12.5e6, 0, 64 << 10, true},
		{"large", 12.5e6, 0, 256 << 10, true},
		{"concurrent", 12.5e6, 250000, 1e6, true},
		// The rest is too little to pay for the queue the stream takes along.
		{"old hole", 12.5e6, 1250000, 25000, false},
		{"unknown", 0, 0, 4 << 20, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, st := placementSession(2, PolicyAffinity, c.own+c.pending)
			p, q := s.pipes[0], s.pipes[1]
			routingReading(s, p, 2.5e6, 100*Millisecond, 0)
			routingReading(s, q, c.rate, 100*Millisecond, 0)
			s.bind(st, p)
			st.snd.sent, p.out.snd.so = c.own, c.own
			s.refreshBindings(s.buildGate(&s.mp.gateBuf))
			if (s.boundPipe(st) == q) != c.move {
				t.Fatalf("moved=%v, want %v", s.boundPipe(st) == q, c.move)
			}
		})
	}
}

func TestRoutingClock(t *testing.T) {
	s, _ := placementSession(2, PolicyAffinity, 1e6)
	p, q := s.pipes[0], s.pipes[1]
	routingReading(s, p, 2.5e6, 30*Millisecond, 2*Millisecond)
	routingReading(s, q, 2.5e6, 160*Millisecond, 2*Millisecond)
	for _, origin := range []int64{-123456789, 234567891} {
		p.mp.fwdHas, q.mp.fwdHas = true, true
		p.mp.fwdMin, q.mp.fwdMin = origin+20000, origin+10000
		s.feat.AckTime = true
		if d := s.owd(p) - s.owd(q); d != 10*Millisecond {
			t.Errorf("forward difference %d", d)
		}
		s.feat.AckTime = false
		if d := s.owd(p) - s.owd(q); d != -130*Millisecond {
			t.Errorf("round trip difference %d", d)
		}
	}
}

func TestRoutingLoad(t *testing.T) {
	for _, jitter := range []Duration{0, 10, 50, 200} {
		for seed := range uint64(20) {
			s, st := placementSession(2, PolicyAffinity, 1e6)
			p, q := s.pipes[0], s.pipes[1]
			s.bind(st, p)
			rng := rand.New(rand.NewPCG(seed, 123))
			moves := 0
			for range 40 {
				for _, y := range s.pipes {
					routingReading(s, y, 2.5e6, 20*Millisecond, 2*Millisecond)
					y.mp.fwdHas = true
					y.mp.fwdMin = 10000 + rng.Int64N(1001)
					y.mp.rtt.smoothed += rng.Int64N(jitter+1) * Millisecond
				}
				s.feat.AckTime = true
				old := s.boundPipe(st)
				s.refreshBindings(s.buildGate(&s.mp.gateBuf))
				if s.boundPipe(st) != old {
					moves++
				}
				s.SetNow(s.now.Add(judgeEvery))
			}
			if moves > 1 {
				t.Fatalf("jitter %d seed %d moves %d", jitter, seed, moves)
			}
			if jitter == 0 && moves != 0 {
				t.Fatal("moved on 1 ms noise")
			}
			for _, y := range s.pipes {
				routingReading(s, y, 2.5e6, 20*Millisecond, 0)
			}
			other := &Stream{hasS: true, idSet: true, urgency: 3}
			other.snd.q.end = 128 << 10
			s.sched.ensure(other)
			for _, y := range []*Pipe{p, q, p, q} {
				s.bind(other, y)
				s.refreshBindings(s.buildGate(&s.mp.gateBuf))
				if s.boundPipe(st) == y {
					t.Fatalf("did not follow real load change on %d", y.id)
				}
				s.SetNow(s.now.Add(judgeEvery))
			}
		}
	}
}

func TestRoutingUnknownAge(t *testing.T) {
	s, st := placementSession(2, PolicyAffinity, 4<<20)
	s.pipes[1].mp.sendPrio = new(uint64(1))
	routingReading(s, s.pipes[0], 0, 10*Millisecond, 0)
	if nonNil(s.buildGate(&gate{})).last != 0 {
		t.Error("unknown service predicted overflow")
	}
	s.SetNow(st.snd.waitAt.Add(1100 * Millisecond))
	s.pipes[0].mp.oldestAt = s.now.Add(-10 * Millisecond)
	if nonNil(s.buildGate(&gate{})).last != 1 {
		t.Error("waiting age ignored")
	}
}

func trialReplay(t *testing.T) prefixReplay {
	t.Helper()
	x := newPrefixReplay(t)
	s := x.sim.end[0]
	s.SetPolicy(PolicyAffinity)
	s.SetRedundant(x.st, new(false))
	x.put(x.source, make([]byte, 16<<10))
	s.cfg.ReplicaPercent = 20
	s.replicaBytes(8<<20, false)
	s.conn.sendMax = s.conn.sent + 300000
	x.st.snd.wwait, x.st.snd.pending = true, 1<<20
	routingReading(s, x.source, 10e6, 20*Millisecond, 0)
	x.alt.out.lanes[0].info.LowWater = true
	x.alt.out.snd.lim = nil // made for a blind carrier
	routingReading(s, x.alt, 0, 20*Millisecond, 2*Millisecond)
	s.bind(x.st, x.source)
	s.SetNow(s.now.Add(judgeEvery))
	s.refreshBindings(s.buildGate(&s.mp.gateBuf))
	return x
}

func TestRoutingMeasurement(t *testing.T) {
	x := trialReplay(t)
	s := x.sim.end[0]
	if _, err := s.Write(x.st, make([]byte, 128<<10), false); err != nil {
		t.Fatal(err)
	}
	for range 256 {
		placementBatch(s, x.source, DefaultBatch)
	}
	sent, held := s.conn.sent, s.mp.retained
	for range 256 {
		placementBatch(s, x.alt, DefaultBatch)
	}
	if s.conn.sent != sent || s.mp.retained != held || s.boundPipe(x.st) != x.source {
		t.Fatal("measurement took new data or credit")
	}
	// All that is on its way, each byte once.
	if n := x.alt.mp.redundantBytes; n+packetBytes < x.st.snd.sent || n > x.st.snd.sent {
		t.Fatalf("measurement bytes %d of %d", n, x.st.snd.sent)
	}
	if x.st.snd.mps.oppSent.total() != 0 {
		t.Fatal("measurement suppressed repair")
	}
	r := capacityExtra(s)
	s.SetTopologyExclusion(x.source.id, true, false)
	if n := x.st.snd.mps.resend.total(); n != held {
		t.Fatalf("reinject on %d: %d", r.id, n)
	}
}

func TestRoutingInterval(t *testing.T) {
	s, _ := placementSession(2, PolicyAffinity, 1e6)
	p := s.pipes[0]
	routingReading(s, p, 2.5e6, 100*Millisecond, 2*Millisecond)
	before := s.serviceOf(p, s.now)
	// The reading stands until a write is overdue, then its silence alone
	// bounds the service.
	const n = 16 << 10
	p.out.snd.samples.push(sample{end: n, lead: n, sent: s.now})
	p.out.snd.elicitEnd = n
	p.mp.unacked, p.mp.oldestAt = true, s.now
	if c := s.routeService(p); c.high != before.high || c.low != before.low {
		t.Fatal(before, c)
	}
	at := s.overdueAt(p, 1e5)
	s.SetNow(at - Time(2*Microsecond))
	if c := s.routeService(p); c.high <= 1e5 {
		t.Fatal("proven early", c)
	}
	s.SetNow(at)
	if c := s.routeService(p); c.high > 1e5 || c.low != 0 || s.lastLow(p) != before.low {
		t.Fatal(before, c)
	}
}

func TestRoutingBudget(t *testing.T) {
	s, _ := placementSession(2, PolicyAffinity, 1e6)
	for _, p := range s.pipes {
		routingReading(s, p, 0, 100*Millisecond, 0)
	}
	s.mp.retained = 1 << 20
	// An unmeasured pipe holds no more than the limiter admits at the start.
	if n := s.capRetained(s.pipes[1], 64<<10); n != uint64(s.cfg.SpreadChunk) {
		t.Fatal(n)
	}
}

func TestRoutingSlowStart(t *testing.T) {
	x := trialReplay(t)
	s := x.sim.end[0]
	// A source that slows during a trial shares its link with it, so begin
	// the trial at the service it keeps.
	s.resetTrialPipe(x.alt)
	s.mp.trialed = trialPair{}
	routingReading(s, x.source, 4e6, 20*Millisecond, 0)
	x.source.mp.unacked = false // not overdue
	s.SetNow(s.now.Add(judgeEvery))
	s.refreshBindings(s.buildGate(&s.mp.gateBuf))
	if s.mp.trial == nil {
		t.Fatal("no trial")
	}

	// Deliveries raise the lower bound. The trial ends with a proven one
	// above, or a gain.
	for i, r := range []float64{1e6, 2e6, 8e6} {
		s.SetNow(s.now.Add(judgeEvery))
		x.alt.path().delivered(s.now, r, 64<<10)
		x.alt.path().re.round = uint64(i + 1)
		s.refreshBindings(s.buildGate(&s.mp.gateBuf))
		if i < 2 && s.mp.trial == nil {
			t.Fatal("ended while rising")
		}
	}
	if s.boundPipe(x.st) != x.alt {
		t.Fatal("failed to move")
	}
}

// On one link behind both pipes the trial takes service from the source.
// That is no gain, and no reason to move.
func TestRoutingShared(t *testing.T) {
	const mib = 1 << 20
	for _, delay := range []Duration{Millisecond, 10 * Millisecond, 50 * Millisecond} {
		first, second := steadyRate(4*mib), steadyRate(4*mib)
		x := newSlowSim(t, delay, PolicyAffinity, first, second)
		x.admit = func(_ int, begin Time, _ float64) Time { return max(begin, x.busy[0], x.busy[1]) }
		took, moves := x.many(1, 8*mib)
		n := uint64(0)
		for _, p := range x.pipes {
			n += p.mp.redundantBytes
		}
		t.Logf("%d ms, %d moves, %d KiB redundant", took/Millisecond, moves, n/1024)
		// 2 s of data, its copies at most a fifth of it, and the start.
		// One move each way costs nothing beyond that time.
		if moves > 2 || took > 2400*Millisecond+4*delay+20*Millisecond {
			t.Errorf("%d ms: %d moves, took %d ms", delay/Millisecond, moves, took/Millisecond)
		}
	}
}

func TestRoutingTrialCleanup(t *testing.T) {
	for _, action := range []func(*Session, prefixReplay){
		func(s *Session, x prefixReplay) { s.SetStreamPolicy(x.st, PolicySpreadRoundRobin, false) },
		func(s *Session, _ prefixReplay) { s.SetPolicy(PolicyCustom) },
		func(s *Session, _ prefixReplay) {
			s.cfg.ReplicaPercent = 0
			s.refreshBindings(s.buildGate(&s.mp.gateBuf))
		},
		func(s *Session, x prefixReplay) { s.Reset(x.st, 0) },
		func(s *Session, x prefixReplay) { s.releaseRetention(x.st) },
		func(s *Session, x prefixReplay) { s.startProbation(x.alt) },
		func(s *Session, x prefixReplay) { s.failPipe(x.alt, 0, nil) },
	} {
		x := trialReplay(t)
		s := x.sim.end[0]
		if s.mp.trial == nil {
			t.Fatal("no trial")
		}
		placementBatch(s, x.alt, DefaultBatch)
		action(s, x)
		if s.mp.trial != nil {
			t.Error("trial survived")
		}
	}
}

func TestRoutingConfirmation(t *testing.T) {
	s, _ := placementSession(2, PolicyAffinity, 128<<10)
	p := s.pipes[0]
	routingReading(s, p, 0, 600*Millisecond, 2*Millisecond)
	p.mp.unacked, p.mp.oldestAt = true, s.now
	p.out.snd.samples.push(sample{lead: 16 << 10, end: 16 << 10, sent: s.now})
	p.out.snd.elicitEnd = 16 << 10
	if due := s.progressBy(p); due != Never {
		t.Fatal(due)
	}
	if c := s.serviceOf(p, s.now); c.low != 0 || c.rate != 0 || c.known {
		t.Fatal(c)
	}
	if got := p.path().confirmationAt(s.now, 16<<10, 12500); got < 1910*Millisecond {
		t.Fatal(got)
	}
	p.mp.deviations = 0
	if _, ok := s.uncertainty(p); ok {
		t.Fatal("no sample")
	}
}

func TestRoutingTrialRotation(t *testing.T) {
	x := trialReplay(t)
	s := x.sim.end[0]
	s.cancelTrial()
	a, b := x.source, x.alt
	c := capacityExtra(s)
	d := capacityExtra(s)
	for _, p := range []*Pipe{a, b, c, d} {
		routingReading(s, p, 0, 20*Millisecond, 0)
		p.mp.tried = 0
	}
	routingReading(s, b, 4e6, 20*Millisecond, 0)
	s.bind(x.st, b)
	for _, want := range []*Pipe{a, c, d} {
		g := s.buildGate(&s.mp.gateBuf)
		s.judgePipes(g)
		var o trialOffer
		s.offerTrial(g, x.st, b, &o)
		if o.q != want {
			t.Fatalf("missing pipe %d", want.id)
		}
		want.mp.tried = s.now
		s.SetNow(s.now.Add(Microsecond))
	}
	// What a trial found holds until the source has become clearly slower. A
	// fast third pipe cannot hide that.
	routingReading(s, c, 100e6, 20*Millisecond, 0)
	routingReading(s, d, 1e6, 20*Millisecond, 0)
	a.mp.against = 4e6
	for _, v := range []struct {
		rate float64
		want *Pipe
	}{{3.5e6, nil}, {2e6, a}} {
		routingReading(s, b, v.rate, 20*Millisecond, 0)
		s.SetNow(s.now.Add(Microsecond))
		g := s.buildGate(&s.mp.gateBuf)
		s.judgePipes(g)
		var o trialOffer
		s.offerTrial(g, x.st, b, &o)
		if o.q != v.want {
			t.Fatalf("source at %g: trial of pipe zero is %v, want %v", v.rate, o.q == a, v.want == a)
		}
	}
}

func TestRoutingIdleExpiry(t *testing.T) {
	x := trialReplay(t)
	s := x.sim.end[0]
	s.cancelTrial()
	routingReading(s, x.source, 2e6, 20*Millisecond, 0)
	routingReading(s, x.alt, 8e6, 20*Millisecond, 0)
	s.scheduleJudgment()
	at := s.mp.prefixNext()
	if at == 0 || at > s.mp.aff.judgeAt {
		t.Fatal(at)
	}
	s.SetNow(s.mp.aff.judgeAt)
	s.prefixTimers(s.now, true)
	if s.boundPipe(x.st) != x.alt {
		t.Fatal("idle writers missed service change")
	}
	if s.mp.prefixNext() == Never {
		t.Fatal("no expiry wake")
	}
}

// A gap check that comes ahead of the next judgement must not lose it, with
// nothing sent or acknowledged any more.
func TestRoutingJudgementKept(t *testing.T) {
	x := trialReplay(t)
	s := x.sim.end[0]
	s.cancelTrial()
	s.SetNow(s.mp.aff.judgeAt)
	s.refreshBindings(s.buildGate(&s.mp.prefixGate))
	routingReading(s, x.source, 2e6, 20*Millisecond, 0)
	routingReading(s, x.alt, 8e6, 20*Millisecond, 0)
	s.scheduleJudgment()
	s.checkLeaving()
	s.prefixTimers(s.now, true)
	at := s.prefixTimers(s.now, false)
	if at > s.mp.aff.judgeAt {
		t.Fatalf("next check in %v, judgement in %v", at.Sub(s.now), s.mp.aff.judgeAt.Sub(s.now))
	}
	s.SetNow(at)
	s.prefixTimers(s.now, true)
	if s.boundPipe(x.st) != x.alt {
		t.Fatal("service change missed")
	}
}

// A move asks for a check at once. The expiry of the evidence that the same
// pass noted stays due.
func TestRoutingExpiryKept(t *testing.T) {
	x := trialReplay(t)
	s := x.sim.end[0]
	s.cancelTrial()
	routingReading(s, x.source, 2e6, 20*Millisecond, 0)
	routingReading(s, x.alt, 8e6, 20*Millisecond, 0)
	s.SetNow(s.mp.aff.judgeAt)
	s.refreshBindings(s.buildGate(&s.mp.prefixGate))
	if s.boundPipe(x.st) != x.alt {
		t.Fatal("no move")
	}
	s.untrackPrefix(x.st) // no gap asks for a check of its own
	s.prefixTimers(s.now, true)
	until := max(s.mp.aff.judgeAt, min(x.source.mp.judged.expires, x.alt.mp.judged.expires))
	if at := s.prefixTimers(s.now, false); at > until {
		t.Fatalf("next check at %d, evidence until %d", at, until)
	}
}

func TestRoutingTrialPriority(t *testing.T) {
	for _, standby := range []bool{true, false} {
		x := trialReplay(t)
		s := x.sim.end[0]
		if standby {
			x.alt.mp.sendStandby = new(true)
		} else {
			x.alt.mp.sendPrio = new(uint64(1))
		}
		s.SetNow(s.now.Add(judgeEvery))
		s.refreshBindings(s.buildGate(&s.mp.gateBuf))
		placementBatch(s, x.alt, DefaultBatch)
		if s.mp.trial != nil || x.alt.mp.redundantBytes != 0 {
			t.Fatalf("measurement on lower priority pipe, standby %v", standby)
		}
	}
}
func TestRoutingUrgentCredit(t *testing.T) {
	x := trialReplay(t)
	s := x.sim.end[0]
	if s.mp.trial == nil {
		t.Fatal("no measurement")
	}
	before := s.conn.sent
	placementBatch(s, x.alt, DefaultBatch)
	if s.conn.sent != before || x.alt.mp.redundantBytes == 0 {
		t.Fatal("measurement changed credit or did not run")
	}
	st, err := s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	s.SetPriority(st, 0, false)
	if _, err := s.Write(st, make([]byte, 1024), false); err != nil {
		t.Fatal(err)
	}
	placementBatch(s, x.source, DefaultBatch)
	if st.snd.sent != st.snd.preLen+1024 || s.conn.sent < before+st.snd.sent {
		t.Fatalf("urgent bytes %d, total new bytes %d", st.snd.sent, s.conn.sent-before)
	}
}

func TestRoutingTrialLog(t *testing.T) {
	x := trialReplay(t)
	s := x.sim.end[0]
	placementBatch(s, x.alt, DefaultBatch)
	lane := x.alt.out.lanes[0]
	m := x.st.snd.mps
	var d *frameDesc
	for i := range lane.log.n {
		f := &lane.log.at(i).d
		if f.trial {
			d = f
			break
		}
	}
	if d == nil || d.off < x.st.snd.preLen || d.n == 0 {
		t.Fatal("missing measurement payload")
	}
	s.lost(d)
	if m.resend.len() != 0 {
		t.Fatal("measurement loss queued a repair")
	}
	lo, hi := d.off, d.off+d.n
	m.resend.add(lo, hi)
	s.cancelRepair(d)
	s.subtractLive(x.source)
	d.reinjected = true
	if lane.log.resendEnd(x.st.id, lo, hi, true) != lo {
		t.Fatal("measurement charged to source")
	}
	s.restoreRetained(x.alt)
	if m.resend.covered(lo, hi) != hi-lo {
		t.Fatal("measurement displaced recovery")
	}
	d.reinjected = false
	s.cancelTrial()
	if trialFlight(x.alt) < hi-lo {
		t.Fatal("copies on their way not counted")
	}
	before := x.st.retained()
	s.ackLog(lane, lane.pos)
	if trialFlight(x.alt) != 0 {
		t.Fatal("acknowledged copies still counted")
	}
	if lane.log.n != 0 || x.st.retained() >= before || m.resend.len() != 0 || s.mp.trial != nil || s.boundPipe(x.st) != x.source {
		t.Fatal("late measurement acknowledgement")
	}
}

func TestRoutingTrialCharge(t *testing.T) {
	x := trialReplay(t)
	s := x.sim.end[0]
	room := s.replicaRoom()
	placementBatch(s, x.alt, 4096)
	if tr := s.mp.trial; tr == nil || tr.used == 0 || tr.used > 4096 || s.replicaRoom()+tr.used != room {
		t.Fatalf("trial %+v", tr)
	}
}

// A direction that sends too little to earn the next train does not keep
// the one trial of the session.
func TestRoutingTrialUnfunded(t *testing.T) {
	x := trialReplay(t)
	s := x.sim.end[0]
	if s.mp.trial == nil {
		t.Fatal("no trial")
	}
	s.replicaBytes(s.replicaRoom(), true)
	start := s.now
	x.source.mp.unacked = false // its silence would look like lost service
	for s.mp.trial != nil && s.now.Sub(start) < Second {
		s.SetNow(max(s.now+1, s.mp.aff.judgeAt))
		routingReading(s, x.source, 10e6, 20*Millisecond, 0)
		s.refreshBindings(s.buildGate(&s.mp.gateBuf))
	}
	// Two round trips at least, for the direction sends once in each.
	if took := s.now.Sub(start); s.mp.trial != nil || x.alt.mp.tried == 0 || took < 40*Millisecond {
		t.Fatalf("waited %d ms, trial %+v", took/Millisecond, s.mp.trial)
	}
}

func TestRoutingTrialOpening(t *testing.T) {
	x := trialReplay(t)
	s := x.sim.end[0]
	x.st.snd.preLen = 128
	placementBatch(s, x.alt, 4096)
	l := &x.alt.out.lanes[0].log
	for i := range l.n {
		d := l.at(i).d
		if d.trial && d.off < 128 {
			t.Fatal(d)
		}
	}
	if s.mp.trial == nil || s.mp.trial.used == 0 {
		t.Fatal("missing copy")
	}
}
