package core

import "testing"

func capacitySession() *Session {
	s := New(DefaultConfig(), 0)
	s.AttachBootstrap(CarrierInfo{}, CarrierInfo{}, nil)
	s.exchange, s.state = exchanged, StateActive
	return s
}
func capacityExtra(s *Session) *Pipe {
	p := &Pipe{id: uint64(len(s.pipes) * 2), mp: &attach{out: OutActive, in: InOpen, probOpt: -1, weight: 1}, out: &outDir{lanes: []*outLane{{}}}}
	s.enablePathQuality(s.pipes[0])
	s.enablePathQuality(p)
	s.pipes = append(s.pipes, p)
	return p
}
func capacityMP() *Session {
	s := capacitySession()
	s.mp = &multiPath{}
	s.pipes[0].mp = &attach{out: OutActive, in: InOpen, probOpt: -1, weight: 1}
	return s
}
func measuredRate(p *Pipe, rate float64) {
	p.path().setRate(0, rate, true)
	steady(p.path(), 0)
}

// sendingRate is measuredRate of a pipe with data under way.
func sendingRate(p *Pipe, rate float64) {
	measuredRate(p, rate)
	if p.out.snd.samples.n == 0 {
		p.out.snd.samples.push(sample{end: 1000, stream: true})
	}
}
func takeCapacity(s *Session) (Event, bool) {
	for {
		e, ok := s.PollEvent()
		if !ok {
			return Event{}, false
		}
		if e.Kind == EvCapacityBelow || e.Kind == EvCapacityRestored {
			return e, true
		}
	}
}
func wantCapacity(t *testing.T, s *Session, kind EventKind, rate float64) {
	t.Helper()
	e, ok := takeCapacity(s)
	if !ok || e.Kind != kind || e.Rate != rate {
		t.Fatalf("capacity event %+v, present %v; want kind %v rate %v", e, ok, kind, rate)
	}
}
func TestCapacityCountsAcceptedApplicationLimitedSampleWithoutEndingPlacement(t *testing.T) {
	s := capacitySession()
	p := s.pipes[0]
	s.SetCapacityFloor(CapacityFloor{Rate: 1500000, RateRatio: 1.01})
	s.q.below = true
	p.out.carriedAt = 1
	p.path().setRate(1, 2000000, false)
	if p.path().re.measured {
		t.Fatal("application-limited sample ended placement")
	}
	s.qualitySample(p)
	wantCapacity(t, s, EvCapacityRestored, 2000000)
}

// A rate that expired is unknown, not 0.
func TestCapacityWithAnExpiredRate(t *testing.T) {
	s := capacityMP()
	p := capacityExtra(s)
	sendingRate(s.pipes[0], 3000000)
	sendingRate(p, 2000000)
	s.SetCapacityFloor(CapacityFloor{Rate: 4000000, RateRatio: 1.01})
	p.path().re = rateEst{hasSample: true}
	p.out.snd.samples.push(sample{end: 1000, stream: true})
	s.checkCapacityFloor()
	if e, ok := takeCapacity(s); ok {
		t.Fatalf("with one rate unknown: %+v", e)
	}
	sendingRate(p, 500000)
	s.checkCapacityFloor()
	wantCapacity(t, s, EvCapacityBelow, 3500000)
	sendingRate(s.pipes[0], 5000000)
	p.path().re = rateEst{hasSample: true}
	s.checkCapacityFloor()
	wantCapacity(t, s, EvCapacityRestored, 5000000)
}

// An idle pipe that was never measured does not hide a shortage.
func TestCapacityWithAnIdlePipe(t *testing.T) {
	s := capacityMP()
	capacityExtra(s)
	sendingRate(s.pipes[0], 3000000)
	s.SetCapacityFloor(CapacityFloor{Rate: 4000000})
	wantCapacity(t, s, EvCapacityBelow, 3000000)
}

// A transfer that needs less than the floor shows a lower bound of a path
// that can carry more, no shortage.
func TestCapacityOfALightTransfer(t *testing.T) {
	x := newFlowSim(t, 20*Millisecond, 2.5e6, true)
	s, src := x.end[0], x.src
	x.src = nil
	write := func() {
		if _, err := s.Write(src, x.data[:4000], false); err != nil {
			t.Fatal(err)
		}
		x.run(10 * Millisecond)
	}
	write()
	s.SetCapacityFloor(CapacityFloor{Rate: 1250000})
	bounds := 0
	for range 500 {
		write()
		if r := s.serviceOf(s.pipes[0], s.now); !r.known && r.low > 0 && r.low < 1250000 {
			bounds++
		}
		if e, ok := takeCapacity(s); ok {
			t.Fatalf("%+v at %d, path %+v", e.Rate, x.now, s.serviceOf(s.pipes[0], s.now))
		}
	}
	if bounds == 0 {
		t.Fatal("no lower bound below the floor")
	}
}

// A transfer that met the floor and ended shows no shortage, however long the
// session then idles. One that resumes on a slower link does.
func TestCapacityAfterIdling(t *testing.T) {
	for _, counts := range []bool{true, false} {
		x := newFlowSim(t, 20*Millisecond, 2.5e6, counts)
		s, src := x.end[0], x.src
		s.SetCapacityFloor(CapacityFloor{Rate: 1250000})
		met := false
		for range 100 {
			x.run(100 * Millisecond)
			met = met || s.serviceOf(s.pipes[0], s.now).known || s.pipes[0].out.delivered.Load == LoadBacklogged
		}
		if !met {
			t.Fatal("the transfer has no rate")
		}
		x.src = nil
		x.run(10 * 60 * Second)
		s.SetCapacityFloor(CapacityFloor{Rate: 1250000})
		if e, ok := takeCapacity(s); ok {
			t.Fatalf("counts %t: %v while idle", counts, e.Rate)
		}
		if s.unsent > 0 || s.sendsData() || s.serviceOf(s.pipes[0], s.now).known {
			t.Fatal("not idle, or its rate is still current")
		}
		x.down.rate = 250e3
		x.src = src
		x.run(30 * Second)
		if e, ok := takeCapacity(s); !ok || e.Kind != EvCapacityBelow || e.Rate > 1250000 {
			t.Fatalf("counts %t: slow transfer reported %t, %v", counts, ok, e.Rate)
		}
	}
}

// The last pipe of an idle session fails unnoticed. The next write is data
// that no pipe carries.
func TestCapacityOfAWriteWithoutPipes(t *testing.T) {
	x := newFlowSim(t, 20*Millisecond, 2.5e6, true)
	s := x.end[0]
	p := s.pipes[0]
	s.SetCapacityFloor(CapacityFloor{Rate: 1250000})
	p.mp.out = OutFailed
	s.emitPipeState(p)
	if e, ok := takeCapacity(s); ok {
		t.Fatalf("%+v while idle", e)
	}
	for range 2 { // one report
		if _, err := s.Write(x.src, x.data[:1000], false); err != nil {
			t.Fatal(err)
		}
	}
	wantCapacity(t, s, EvCapacityBelow, 0)
	if e, ok := takeCapacity(s); ok {
		t.Fatalf("again: %+v", e)
	}
}

// Data written before the session is established waits for its first pipe.
func TestCapacityBeforeEstablishment(t *testing.T) {
	s := New(DefaultConfig(), 0)
	s.unsent = 1
	s.SetCapacityFloor(CapacityFloor{Rate: 1250000})
	if e, ok := takeCapacity(s); ok {
		t.Fatalf("%+v", e)
	}
}

// Readings of an idle session that expire one by one are no shortage.
func TestCapacityWhileRatesExpire(t *testing.T) {
	s := capacityMP()
	p := capacityExtra(s)
	for _, q := range s.pipes {
		measuredRate(q, 2500000)
	}
	s.SetCapacityFloor(CapacityFloor{Rate: 4000000})
	p.path().re = rateEst{hasSample: true}
	s.checkCapacityFloor()
	if e, ok := takeCapacity(s); ok {
		t.Fatalf("%+v while idle", e)
	}
}
func TestCapacityFollowsProbationExpiryAndExplicitDisable(t *testing.T) {
	s := capacityMP()
	p := capacityExtra(s)
	sendingRate(s.pipes[0], 2000000)
	sendingRate(p, 3000000)
	p.mp.prob.on = true
	p.mp.probOpt = 10 * Millisecond
	s.armPathDeadline(p, pathProbationEnd)
	s.SetCapacityFloor(CapacityFloor{Rate: 4000000, RateRatio: 1.01})
	wantCapacity(t, s, EvCapacityBelow, 2000000)
	s.now = Time(10 * Millisecond)
	s.expirePathDeadlines(s.now)
	wantCapacity(t, s, EvCapacityRestored, 5000000)
	p.mp.prob.on = true
	s.checkCapacityFloor()
	wantCapacity(t, s, EvCapacityBelow, 2000000)
	zero := Duration(0)
	if err := s.SetPipe(p.id, PipeSettings{Probation: &zero}); err != nil {
		t.Fatal(err)
	}
	wantCapacity(t, s, EvCapacityRestored, 5000000)
}
func TestCapacityRevalidationExcludesTransientPathsButKeepsLastPathFallback(t *testing.T) {
	s := capacityMP()
	p := capacityExtra(s)
	sendingRate(s.pipes[0], 2000000)
	sendingRate(p, 3000000)
	s.SetCapacityFloor(CapacityFloor{Rate: 4000000, RateRatio: 1.01})
	if err := s.RevalidatePipe(p.id, s.now); err != nil {
		t.Fatal(err)
	}
	wantCapacity(t, s, EvCapacityBelow, 2000000)
	s.endRevalidation(p)
	wantCapacity(t, s, EvCapacityRestored, 5000000)
	standby := true
	s.pipes[0].mp.sendStandby = &standby
	p.mp.reval = true
	s.checkCapacityFloor()
	wantCapacity(t, s, EvCapacityBelow, 0)
	s.pipes[0].mp.reval = true
	s.SetCapacityFloor(CapacityFloor{Rate: 2500000, RateRatio: 1.01})
	if e, ok := takeCapacity(s); ok {
		t.Fatalf("fallback should count the non-standby path: %+v", e)
	}
}
func TestCapacityDrainCannotTemporarilyRestoreARevalidatingPath(t *testing.T) {
	s := capacityMP()
	p := capacityExtra(s)
	sendingRate(s.pipes[0], 2000000)
	sendingRate(p, 3000000)
	p.mp.reval = true
	s.SetCapacityFloor(CapacityFloor{Rate: 4000000, RateRatio: 1.01})
	wantCapacity(t, s, EvCapacityBelow, 2000000)
	s.startDrain(p)
	if e, ok := takeCapacity(s); ok {
		t.Fatalf("draining produced transient capacity event %+v", e)
	}
}
func TestCapacityPenaltyEntryAndLastAcknowledgementNeedNoLaterTraffic(t *testing.T) {
	s := capacityMP()
	p := capacityExtra(s)
	sendingRate(s.pipes[0], 1000000)
	sendingRate(p, 4000000)
	s.SetCapacityFloor(CapacityFloor{Rate: 2500000, RateRatio: 1.01})
	p.out.snd.so, p.out.snd.elicitEnd = 100, 100
	s.penalize(p)
	wantCapacity(t, s, EvCapacityBelow, 1000000)
	p.out.snd.cum = 99
	s.penaltyAcked(p)
	if e, ok := takeCapacity(s); ok {
		t.Fatalf("early restoration %+v", e)
	}
	p.out.snd.cum = 100
	s.penaltyAcked(p)
	// A repair gates capacity until its last ACK; it has no slope.
	wantCapacity(t, s, EvCapacityRestored, 5000000)
}

func TestCapacityStateAndPriorityChangesReportWithoutAnotherAcknowledgement(t *testing.T) {
	s := capacityMP()
	p := s.pipes[0]
	sendingRate(p, 2000000)
	s.SetCapacityFloor(CapacityFloor{Rate: 1500000, RateRatio: 1.01})
	p.mp.out = OutFailed
	s.emitPipeState(p)
	wantCapacity(t, s, EvCapacityBelow, 0)
	p.mp.out = OutActive
	s.emitPipeState(p)
	wantCapacity(t, s, EvCapacityRestored, 2000000)
	standby := true
	p.mp.sendStandby = &standby
	s.emitPriority(p)
	wantCapacity(t, s, EvCapacityBelow, 0)
	standby = false
	s.emitPriority(p)
	wantCapacity(t, s, EvCapacityRestored, 2000000)
	s.SetCapacityFloor(CapacityFloor{})
	if s.q.floorSet || s.q.floor != nil {
		t.Fatal("zero floor retained monitoring state")
	}
	p.mp.out = OutFailed
	s.emitPipeState(p)
	if e, ok := takeCapacity(s); ok {
		t.Fatalf("disabled floor reported %+v", e)
	}
}

func TestExpiredProbationRemainsAnImmediateDeadline(t *testing.T) {
	s := capacityMP()
	p := capacityExtra(s)
	p.mp.prob.on = true
	p.mp.probOpt = 10 * Millisecond
	s.armPathDeadline(p, pathProbationEnd)
	s.now = Time(20 * Millisecond)
	next := s.mp.clock.due.Next()
	if next == Never || next > s.now {
		t.Fatalf("expired probation omitted from next deadline: %v", next)
	}
	if !p.mp.prob.on {
		t.Fatal("deadline query mutated probation")
	}
	s.expirePathDeadlines(s.now)
	if p.mp.prob.on {
		t.Fatal("due probation was not cleared")
	}
}
func pipeQualityEvents(s *Session) int {
	n := 0
	for {
		e, ok := s.PollEvent()
		if !ok {
			return n
		}
		if e.Kind == EvPipeQuality {
			n++
		}
	}
}

// The pipe's own band goes before the session's; clearing it follows the
// session's band again.
func TestPipeQualityBandOverride(t *testing.T) {
	s := capacitySession()
	s.cfg.PathAdvice = true
	p := s.pipes[0]
	sample := func(rtt Duration) int {
		s.now = s.now.Add(2 * Second) // past the band's MinInterval
		r := p.rtt()
		r.has, r.smoothed, r.latest, r.latestAt = true, rtt, rtt, s.now
		s.measured(p)
		return pipeQualityEvents(s)
	}
	s.SetDefaultQualityBand(QualityBand{RTT: 10 * Millisecond})
	if err := s.SetQualityBand(p.id, &QualityBand{RTT: Second}); err != nil {
		t.Fatal(err)
	}
	sample(100 * Millisecond) // the first values
	if n := sample(300 * Millisecond); n != 0 {
		t.Fatalf("%d reports within the pipe's band", n)
	}
	if err := s.SetQualityBand(p.id, nil); err != nil {
		t.Fatal(err)
	}
	if n := sample(600 * Millisecond); n != 1 {
		t.Fatalf("%d reports following the session's band, want 1", n)
	}
	if n := sample(605 * Millisecond); n != 0 {
		t.Fatalf("%d reports within the session's band", n)
	}
}

// A change of the network is reported once, at once, if it took away
// something that was reported. The first new values need not wait for it.
func TestPipeQualityAfterNetworkChange(t *testing.T) {
	s := capacityMP()
	s.cfg.PathAdvice = true
	p, other := s.pipes[0], capacityExtra(s)
	s.now = Time(Second)
	pipeQualityEvents(s)
	s.NetworkChanged(s.now)
	if n := pipeQualityEvents(s); n != 0 {
		t.Fatalf("%d reports without a measurement to lose", n)
	}
	for _, q := range s.pipes {
		acked(s, q, 20*Millisecond, 0)
	}
	if n := pipeQualityEvents(s); n != 2 {
		t.Fatalf("%d first reports of two pipes", n)
	}
	s.PipeNetworkChanged(p.id, s.now)
	s.PipeNetworkChanged(p.id, s.now)
	if n := pipeQualityEvents(s); n != 1 {
		t.Fatalf("%d reports of the change", n)
	}
	if p.rtt().has || !other.rtt().has || p.changes != 3 || other.changes != 1 {
		t.Fatalf("changes %d and %d, round trips %t and %t", p.changes, other.changes, p.rtt().has, other.rtt().has)
	}
	acked(s, p, 50*Millisecond, 0)
	if n := pipeQualityEvents(s); n != 1 {
		t.Fatalf("%d reports of the new path", n)
	}
}

// A suspect pipe is tried again at once on the new network.
func TestSuspectPipeProbedAfterNetworkChange(t *testing.T) {
	s, p := stallSession(DefaultConfig(), false, PipeLiveness{})
	s.pipes = append(s.pipes, &Pipe{id: 2, out: p.out, mp: &attach{out: OutActive, in: InNone, probOpt: -1, weight: 1}})
	runTo(s, p.mp.tref().Add(s.tSuspect(p)))
	if p.mp.out != OutSuspect {
		t.Fatalf("state %v", p.mp.out)
	}
	p.mp.needPing, p.mp.suspPing = false, false
	s.PipeNetworkChanged(p.id, s.now)
	if !p.mp.needPing || !p.mp.suspPing || p.mp.reval {
		t.Fatalf("probe due %t, of a suspect %t, revalidating %t", p.mp.needPing, p.mp.suspPing, p.mp.reval)
	}
}
