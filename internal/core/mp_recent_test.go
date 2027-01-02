package core

import "testing"

func TestWeightedTurnsFollowRates(t *testing.T) {
	for _, own := range []bool{false, true} {
		s, g := mpBenchSession(2)
		s.cfg.Policy = PolicySpreadRateWeighted
		st := &Stream{hasS: true}
		if own {
			st.pol = uint8(s.cfg.Policy) + 1
		}
		const chunk = 16 << 10
		s.cfg.SpreadChunk = chunk
		st.snd.q.end = 1 << 30
		turn := func() *Pipe {
			p := s.rrPick(g, 0, st)
			s.rrSent(g, 0, p, st, 0, chunk)
			return p
		}
		for _, p := range s.pipes {
			routingReading(s, p, 100e6, 20*Millisecond, 0)
		}
		first := turn()
		for _, p := range s.pipes {
			routingReading(s, p, 1e6, 20*Millisecond, 0)
		}
		n := 0
		for range 100 {
			if turn() == first {
				n++
			}
		}
		if n != 50 {
			t.Errorf("own=%v: split %d/%d after rate drop", own, n, 100-n)
		}
		if allocs := testing.AllocsPerRun(100, func() { turn() }); allocs != 0 {
			t.Fatalf("own=%v: %v allocations per chunk", own, allocs)
		}
	}
}

func TestWeightedTurnsBounded(t *testing.T) {
	s, g := mpBenchSession(4)
	s.cfg.Policy = PolicySpreadRateWeighted
	st := &Stream{hasS: true}
	for i := range 200 {
		p := s.pipes[i%4]
		p.mp.weight = uint64(i % 7)
		p.out.lanes[0].writing = i%3 == 0
		s.rrCommit(g, 0, s.rrPick(g, 0, st), st)
		for _, q := range s.pipes {
			if v := q.mp.rrCur; v < -1 || v > 1 {
				t.Fatalf("turn %d pipe %d balance %g", i, q.id, v)
			}
		}
	}
}

func TestPlacementTrial(t *testing.T) {
	for _, policy := range []Policy{PolicySpreadETA, PolicySpreadRateWeighted, PolicyAffinity, PolicyCustom, PolicySessionAffinity, PolicySpreadRoundRobin} {
		x := trialReplay(t)
		s := x.sim.end[0]
		s.SetPolicy(policy)
		s.bind(x.st, x.source)
		x.alt.mp.tried = 0
		s.SetNow(s.now.Add(judgeEvery))
		s.refreshBindings(s.buildGate(&s.mp.gateBuf))
		want := policy == PolicySpreadETA || policy == PolicySpreadRateWeighted || policy == PolicyAffinity
		if (s.mp.trial != nil) != want || s.serviceOf(x.alt, s.now).rate != 0 {
			t.Fatalf("policy %v trial %+v", policy, s.mp.trial)
		}
	}
}

func TestInboundBurstSpacing(t *testing.T) {
	s, pair := probeSession(DefaultConfig())
	q := &Pipe{id: 1, in: &inDir{lanes: []*inLane{{}, {lane: 1}}}, mp: &attach{in: InOpen, weight: 1}}
	s.pipes = append(s.pipes, q)
	s.refreshPathTopology()
	record := NewBuf([]byte{0}).Span(0, 1)
	receive := func(lane uint64, gap Duration) {
		t.Helper()
		if s.ReceiveMessage(q.id, lane, record, s.now.Add(gap)) != RecordValid {
			t.Fatal("invalid record")
		}
	}
	limit := func() Duration { return s.pathDeadlineAt(q, pathSilence).Sub(s.now) }
	const normal, batched = 17250 * Millisecond, 19250 * Millisecond
	receive(0, Second)
	if limit() != normal {
		t.Fatalf("initial limit %d", limit())
	}
	// Allow the first long gap while the return path is slow.
	pair.mp.rtt.smoothed = 2 * Second
	s.pathRTTChanged(pair, false)
	for range 6 {
		s.mpHandleTimeout(s.now.Add(19*Second - 1))
		if q.mp.in != InOpen {
			t.Fatal("failed before the next burst")
		}
		receive(1, 1)
		pair.mp.rtt.smoothed = 100 * Millisecond
		s.pathRTTChanged(pair, false)
		for range 128 {
			receive(0, 0)
		}
		if limit() != batched {
			t.Fatalf("burst lost slack: %d", limit())
		}
	}
	for range 19 {
		receive(0, Second)
		s.mpHandleTimeout(s.now)
	}
	if limit() != normal {
		t.Errorf("after regular traffic: %d, want %d", limit(), normal)
	}
	s.mpHandleTimeout(s.now.Add(normal))
	if q.mp.in == InOpen {
		t.Error("silence deadline did not fire")
	}
}

func TestProbationRecentUptime(t *testing.T) {
	s, p := statsMP()
	p.mp.probOpt = Second
	s.startProbation(p)
	recoverPipe := func() {
		s.makeSuspect(p)
		p.mp.recoveryAcked = true
		s.tryRecoverPipe(p)
	}
	recoverPipe()
	for up := 2 * Second; up <= 32*Second; up *= 2 {
		s.SetNow(s.now.Add(up))
		s.expirePathDeadlines(s.now)
		recoverPipe()
	}
	for i := range 10 {
		up := 900 * Millisecond
		if i < 6 && i%2 == 0 {
			up = 3 * Second
		}
		s.SetNow(s.now.Add(up))
		s.expirePathDeadlines(s.now)
		if !p.mp.prob.on {
			t.Fatal("flapping pipe regained data")
		}
		recoverPipe()
	}
	end, ok := s.probationEnd(p)
	if !ok || end.Sub(s.now) != 1800*Millisecond || p.mp.prob.k != probMaxK {
		t.Fatalf("probation %d, k=%d", end.Sub(s.now), p.mp.prob.k)
	}
}

func TestReplacementStreak(t *testing.T) {
	for _, base := range []Duration{0, Second} {
		s, p := statsMP()
		p.mp.probOpt = base
		for range 7 {
			s.makeSuspect(p)
			p.mp.recoveryAcked = true
			s.tryRecoverPipe(p)
			s.SetNow(s.now.Add(900 * Millisecond))
		}
		if got := s.qualityBackoff(p); got != 60*Second {
			t.Fatalf("backoff while flapping %d", got)
		}
		s.SetNow(s.now.Add(100 * Second))
		s.expirePathDeadlines(s.now)
		if got := s.qualityBackoff(p); got != Second || p.mp.suspects != 7 {
			t.Errorf("base=%d: healthy backoff %d, suspects %d", base, got, p.mp.suspects)
		}
		s.makeSuspect(p)
		if got := s.qualityBackoff(p); got != 2*Second {
			t.Errorf("first new suspicion backoff %d", got)
		}
	}
}

// A longer path becomes the reference once the former one has expired.
func TestQualityMovingBaseline(t *testing.T) {
	s, p, sibling := qualityTestSession()
	p.out.snd.so = 1024
	p.out.lanes[0].log.seed(retained{d: frameDesc{kind: dStream, n: 1024}})
	end := p.path().rtt.minV.expires
	healthy := 0
	for i := 2; i <= 401; i++ {
		setPathTime(s, Duration(i)*Second)
		p.path().observeRTT(600*Millisecond, 0, s.now, false)
		p.path().roundTrip(s.now, 600*Millisecond, 0, false)
		observePath(s, sibling, 160*Millisecond, 1e6)
		s.pathQualityTimers(s.now, true)
		_, _, advised := s.ReplacementAdvice(p.id)
		if s.now.Add(Second) < end {
			if i > 5 && !advised {
				t.Fatal("lost advice during short congestion", i)
			}
			continue
		}
		if s.now < end {
			continue
		}
		healthy++
		if healthy == 1 && (advised || p.mp.quality.since == 0) {
			t.Error("first healthy observation should suspend advice and retain the episode")
		}
		if healthy == 2 || i == 401 {
			_, ref, _, _ := s.qualityRTT(p)
			if ref != 600*Millisecond || advised || p.mp.quality.since != 0 {
				t.Fatalf("second %d: reference %d, advised %v", i, ref, advised)
			}
		}
	}
	if healthy < 2 {
		t.Fatal("the former reference never expired")
	}
}

func TestPenaltyAckTail(t *testing.T) {
	for _, mixed := range []bool{false, true} {
		r := newWindowRig(t)
		r.ol.pos = 120
		if mixed {
			w := recWriter{framing: FramingRecords, anyElic: true, elicEnd: 98,
				b: &Batch{recs: []recMark{{size: 98, eliciting: true}, {size: 19}}}}
			r.a.onSent(r.p, r.ol, 0, &w, 0, 0)
		} else {
			w := recWriter{framing: FramingBytes, anyElic: true, elicEnd: 100,
				b: &Batch{recs: []recMark{{size: 98, eliciting: true}}}}
			r.ol.pos = 100
			r.a.onSent(r.p, r.ol, 0, &w, 0, 0)
			r.ol.pos = 120
			r.a.onSent(r.p, r.ol, 100, &recWriter{}, 0, 0)
		}
		r.s.penalize(r.p)
		r.ack(99, Time(Millisecond), 0, 0)
		if !r.p.mp.penalized {
			t.Fatal("partial ACK lifted penalty")
		}
		r.ack(100, Time(2*Millisecond), 0, 0)
		if r.p.mp.penalized {
			t.Errorf("mixed=%v: penalty still waits for %d after ACK of %d", mixed, r.p.mp.penaltyEnd, r.ps.cum)
		}
	}
}

func TestPenaltyBoundaryFrozen(t *testing.T) {
	r := newWindowRig(t)
	r.send(0)
	r.s.penalize(r.p)
	r.send(Time(Millisecond))
	r.s.penalize(r.p)
	r.ack(flowBatch, Time(2*Millisecond), 0, 0)
	if r.p.mp.penalized || r.s.SessionStats().Penalties != 1 {
		t.Fatal("a second repair moved the original ACK boundary")
	}
}

func TestProbationHistoryExpires(t *testing.T) {
	s, p := statsMP()
	p.mp.rtt.smoothed = 25 * Millisecond
	p.mp.fate = 7
	s.makeSuspect(p)
	p.mp.recoveryAcked = true
	s.tryRecoverPipe(p)
	if d := s.probationBase(p); d != Second {
		t.Fatalf("immediate return base %d", d)
	}
	s.SetNow(Time(Second))
	s.expirePathDeadlines(s.now)
	s.SetNow(Time(12 * Second))
	if d := s.probationBase(p); d != 100*Millisecond {
		t.Errorf("healthy base %d", d)
	}
	q := capacityExtra(s)
	q.mp.fate, q.mp.rtt = p.mp.fate, p.mp.rtt
	s.startProbation(q)
	if end, ok := s.probationEnd(q); !ok || end.Sub(s.now) != 100*Millisecond {
		t.Errorf("healthy group join %d", end.Sub(s.now))
	}
}

func TestProbationHealthAfterDisable(t *testing.T) {
	s, p := statsMP()
	p.mp.rtt.smoothed = 25 * Millisecond
	s.makeSuspect(p)
	p.mp.recoveryAcked = true
	s.tryRecoverPipe(p)
	zero := Duration(0)
	if err := s.SetPipe(p.id, PipeSettings{Probation: &zero}); err != nil {
		t.Fatal(err)
	}
	s.SetNow(Time(12 * Second))
	auto := Duration(-1)
	if err := s.SetPipe(p.id, PipeSettings{Probation: &auto}); err != nil {
		t.Fatal(err)
	}
	if d := s.probationBase(p); d != 100*Millisecond {
		t.Fatalf("healthy base after probation disabled: %d", d)
	}
}

func TestInboundSilenceAfterLongGap(t *testing.T) {
	cfg := DefaultConfig()
	cfg.DeadTimeout = 30 * Second
	s, p := probeSession(cfg)
	p.out, p.mp.out = nil, OutNone
	p.in.lanes[0].expectTP = false
	s.refreshPathTopology()
	record := NewBuf([]byte{0}).Span(0, 1)
	for _, gap := range []Duration{Second, 24 * Second, Second} {
		at := s.now.Add(gap)
		s.mpHandleTimeout(at - 1)
		if s.ReceiveMessage(p.id, 0, record, at) != RecordValid {
			t.Fatal("last path lost protection")
		}
	}
	if got := s.pathDeadlineAt(p, pathSilence).Sub(s.now); got != 30*Second {
		t.Fatalf("last path limit %d", got)
	}
	due := s.now.Add(20 * Second)
	s.SetNow(s.now.Add(5 * Second))
	for id := uint64(1); id <= 3; id++ {
		q := &Pipe{id: id, in: &inDir{lanes: []*inLane{{}}}, mp: &attach{in: InOpen, lastRecord: s.now}}
		s.pipes = append(s.pipes, q)
	}
	// A measured short return path leaves the ordinary 20 s cap
	// in force after another pipe proves progress.
	q := s.pipes[1]
	q.out, q.mp.out = &outDir{}, OutActive
	q.mp.rtt.smoothed = 100 * Millisecond
	s.refreshPathTopology()
	s.SetNow(p.mp.lastRecord.Add(16 * Second))
	s.inboundRecord(q)
	if got := s.pathDeadlineAt(p, pathSilence).Sub(p.mp.lastRecord); got != 20*Second {
		t.Errorf("after normal traffic resumed: %d", got)
	}
	s.mpHandleTimeout(due - 1)
	if p.mp.in != InOpen {
		t.Fatal("failed before the silence limit")
	}
	s.mpHandleTimeout(due)
	if p.mp.in == InOpen {
		t.Fatal("still open at the silence limit")
	}
}
