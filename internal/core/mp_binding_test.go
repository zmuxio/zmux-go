package core

import (
	"slices"
	"strconv"
	"testing"
)

// noisyRate changes every 100 ms, evenly within spread around base.
func noisyRate(seed uint64, base, spread float64) func(Duration) float64 {
	return func(d Duration) float64 {
		h := (uint64(d/(100*Millisecond)) + seed) * 0x9E3779B97F4A7C15
		h ^= h >> 31
		h *= 0xBF58476D1CE4E5B9
		h ^= h >> 29
		return base * (1 - spread + 2*spread*float64(h%1000)/1000)
	}
}

// Bulk directions leave a slow pipe: 16 MiB take 2 s on the fast one.
func TestBindingLeavesSlowPipe(t *testing.T) {
	skipUnderRace(t)
	const kib, total = 1 << 10, 16 << 20
	const fast = 8 << 20
	for _, c := range []struct {
		rate float64
		wait Duration // to measure the slow pipe and to drain it
	}{
		{64 * kib, 2000 * Millisecond},
		{128 * kib, 2000 * Millisecond},
		{256 * kib, 1000 * Millisecond},
		{1024 * kib, 250 * Millisecond},
	} {
		for _, first := range []bool{true, false} {
			for _, delay := range []Duration{5 * Millisecond, 25 * Millisecond} {
				for _, n := range []int{1, 2, 16} {
					if !first && (delay != 5*Millisecond || n == 1) {
						continue // much the same
					}
					order := "/slow_first/"
					rates := []func(Duration) float64{steadyRate(c.rate), steadyRate(fast)}
					if !first {
						order = "/fast_first/"
						rates[0], rates[1] = rates[1], rates[0]
					}
					name := strconv.Itoa(int(c.rate)/kib) + "K" + order + strconv.Itoa(int(delay/Millisecond)) + "ms/" + strconv.Itoa(n)
					t.Run(name, func(t *testing.T) {
						x := newSlowSim(t, delay, PolicyAffinity, rates...)
						x.measureService()
						last, moves := x.many(n, total/n)
						limit := 2400 * Millisecond
						if n == 1 && first {
							limit += c.wait
						}
						if last > limit || moves > 2*n {
							t.Errorf("%d ms with %d moves, want at most %d ms and %d moves", last/Millisecond, moves, limit/Millisecond, 2*n)
						}
					})
				}
			}
		}
	}
}

// The first data goes on every unmeasured pipe. The pipe that delivers it
// first takes the direction before the slow one has shown its service.
func TestBindingFollowsFirstCopy(t *testing.T) {
	x := newSlowSim(t, 43*Millisecond, PolicyAffinity, steadyRate(170e3), steadyRate(25e6))
	x.send(1, 10*Second)
	x.until(2*Second, func() bool { return false })
	x.pending = cwPayload(256<<10, 1)
	x.turn()
	slow, st := x.pipes[0], x.stream
	x.until(90*Millisecond, func() bool { return false })
	if p := x.end[0].boundPipe(st); p == nil || p == slow || slow.mp.judged.rate != 0 {
		t.Fatalf("bound to %v, slow pipe at %.0f", p, slow.mp.judged.rate)
	}
}

// A bulk direction leaves a pipe that got slow at once: what is in flight
// there goes out once more on the fast one, and no byte three times.
func TestBindingCopies(t *testing.T) {
	const kib, mib = 1 << 10, 1 << 20
	for _, c := range []struct {
		name    string
		after   float64 // rate of the first pipe after the drop
		delay   Duration
		n       int
		limit   Duration
		copies  bool
		maxCopy uint64
	}{
		{"64K/5ms/1", 64 * kib, 5 * Millisecond, 1, 2500 * Millisecond, true, 512 * kib},
		{"64K/25ms/2", 64 * kib, 25 * Millisecond, 2, 2100 * Millisecond, true, 1536 * kib},
		// Too similar for copies.
		{"5M/5ms/1", 5 * mib, 5 * Millisecond, 1, 2500 * Millisecond, false, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			var x *slowSim
			var drops *Pipe // the pipe in use by then
			rate := func(k int) func(Duration) float64 {
				return func(at Duration) float64 {
					if at < 300*Millisecond {
						return 8 * mib
					}
					if drops == nil {
						drops = x.end[0].boundPipe(x.stream)
					}
					if x.pipes[k] == drops {
						return c.after
					}
					return 8 * mib
				}
			}
			x = newSlowSim(t, c.delay, PolicyAffinity, rate(0), rate(1))
			x.measureService()
			s := x.end[0]
			s.cfg.TraceStreams = true
			sent := map[[2]uint64]int{}
			x.placed = func() {
				for e, ok := s.PollEvent(); ok; e, ok = s.PollEvent() {
					if e.Kind != EvStreamPlaced || e.Measurement {
						continue
					}
					for b := (e.Offset + kib - 1) / kib; b*kib < e.Offset+e.Count; b++ {
						if sent[[2]uint64{e.Stream, b}]++; sent[[2]uint64{e.Stream, b}] > 2 {
							t.Fatalf("stream %d offset %d sent three times", e.Stream, b*kib)
						}
					}
				}
			}
			took, _ := x.many(c.n, 16*mib/c.n)
			st := s.SessionStats()
			copied := st.BytesReinjected
			t.Logf("%d ms, %d KiB sent twice", took/Millisecond, copied/kib)
			if len(sent) < 16*kib {
				t.Fatal("placements were not traced")
			}
			if took > c.limit || (st.BytesOpportunistic != 0) != c.copies || copied > c.maxCopy {
				t.Errorf("want at most %d ms, copies %v, at most %d KiB", c.limit/Millisecond, c.copies, c.maxCopy/kib)
			}
		})
	}
}

// Two slow pipes full of data hold up the few acknowledgements the receiver
// waits for. It must not fail a pipe on which the data still arrives.
func TestReceiverKeepsSlowPipes(t *testing.T) {
	const kib = 1 << 10
	x := newSlowSim(t, 50*Millisecond, PolicyAffinity, []func(Duration) float64{steadyRate(64 * kib), steadyRate(64 * kib)}...)
	took, _ := x.many(3, 8<<20/3)
	for i, s := range x.end {
		if n := s.SessionStats().PipeFailures; n != 0 {
			t.Errorf("end %d failed %d pipes in %d ms", i, n, took/Millisecond)
		}
	}
}

// Arriving data postpones the failure of a suspect pipe, never its
// suspicion. The recovery cap does not bound inbound progress.
func TestStallWhileDataArrives(t *testing.T) {
	s, _ := mpBenchSession(2)
	p := s.pipes[0]
	a := p.mp
	s.now = Time(100 * Second)
	s.mp.clock.inbound, s.mp.clock.activeOut = 2, 1
	a.unacked, a.oldestAt, a.lastAdvance = true, s.now, s.now
	from := a.tref()
	a.dataAt = from.Add(Second)
	if at := s.pathDeadlineAt(p, pathStall); at != from.Add(s.tSuspect(p)) {
		t.Fatal("data moved the suspicion", at.Sub(from))
	}
	a.out = OutSuspect
	a.stallStart, a.altSince, a.hasAlternative = from, from, true
	if s.suspectFail(p) >= s.tDead(p) {
		t.Fatal("fixture has no room between the limits")
	}
	for _, c := range []struct{ data, want Duration }{
		{0, s.suspectFail(p)},
		{Second, Second + s.suspectFail(p)},
		{s.tDead(p), s.tDead(p) + s.suspectFail(p)},
	} {
		a.dataAt = from.Add(c.data)
		if at := s.pathDeadlineAt(p, pathStall); at != from.Add(c.want) {
			t.Errorf("data until %d ms: fails after %d ms, want %d", c.data/Millisecond, at.Sub(from)/Millisecond, c.want/Millisecond)
		}
	}
}

// linkTime is how long a link of that rate takes for n bytes when the sender
// starts with initialFlight and doubles it every round trip.
func linkTime(rate func(Duration) float64, delay Duration, n float64) Duration {
	const step = Millisecond
	flight := float64(initialFlight)
	var at Duration
	for next := 2 * delay; n > 0; at += step {
		if at >= next {
			flight, next = 2*flight, next+2*delay
		}
		n -= min(rate(at), flight*1e9/float64(2*delay)) * float64(step) / 1e9
	}
	return at + delay
}

// Similar pipes share the streams, which do not wander between them.
func TestBindingBalance(t *testing.T) {
	skipUnderRace(t)
	const mib = 1 << 20
	for _, c := range []struct {
		name  string
		rates []func(Duration) float64
		moves int // of each stream: no back and forth, while a few follow the rates
	}{
		{"equal", []func(Duration) float64{steadyRate(8 * mib), steadyRate(8 * mib)}, 6},
		{"close", []func(Duration) float64{steadyRate(8 * mib), steadyRate(7 * mib)}, 4},
		// The service really changes every 100 ms. A direction need not
		// follow more than every other change, of some 12 in this time.
		{"noisy", []func(Duration) float64{noisyRate(1, 8*mib, 0.6), noisyRate(99, 8*mib, 0.6)}, 9},
	} {
		for _, delay := range []Duration{5 * Millisecond, 25 * Millisecond} {
			for _, n := range []int{1, 4, 16} {
				t.Run(c.name+"/"+strconv.Itoa(int(delay/Millisecond))+"ms/"+strconv.Itoa(n), func(t *testing.T) {
					x := newSlowSim(t, delay, PolicyAffinity, c.rates...)
					last, moves := x.many(n, 16*mib/n)
					limit := 1700 * Millisecond
					if n == 1 {
						// One direction does no better than a pipe of its own.
						var single, link Duration
						for _, rate := range c.rates {
							took, _ := newSlowSim(t, delay, PolicyAffinity, rate).many(1, 16*mib)
							single, link = max(single, took), max(link, linkTime(rate, delay, 16*mib))
						}
						// It also uses 80 % of the link, whatever a pipe of its own does.
						limit = min(single*9/8, link*5/4)
					}
					t.Logf("%d ms, %d moves", last/Millisecond, moves)
					if last > limit || moves > c.moves*n {
						t.Errorf("want at most %d ms and %d moves", limit/Millisecond, c.moves*n)
					}
				})
			}
		}
	}
}

// bindingFixture has a near pipe of 1 MB/s and a farther one of 100 MB/s,
// both measured, and one direction bound to the near one.
func bindingFixture(t *testing.T, size uint64) (*Session, *Stream) {
	t.Helper()
	s, _ := mpBenchSession(2)
	s.cfg.Policy = PolicyAffinity
	measuredRate(s.pipes[1], 100e6)
	st := s.newStream(true, true)
	st.idSet, st.urgency = true, 3
	s.streams[st.id] = st
	s.cfg.SendBuffer = 8 << 20
	st.snd.maxData, s.conn.sendMax = 8<<20, 8<<20
	if n, err := s.Write(st, make([]byte, size), false); n != int(size) || err != nil {
		t.Fatal(n, err)
	}
	m := st.snd.mpState()
	m.bind = binding{pipe: s.pipes[0].id, set: true}
	return s, st
}

func TestRateRebinding(t *testing.T) {
	const bulk, small = 4 << 20, 1 << 10
	for _, c := range []struct {
		name  string
		size  uint64
		setup func(*Session, *Stream)
		moves bool
	}{
		{"bulk", bulk, nil, true},
		{"small", small, nil, true},
		{"tail of a bulk transfer", 1 << 20, func(s *Session, st *Stream) {
			s.advanceFlight(st, 1<<20-200<<10)
			s.syncUnsent(st)
		}, true},
		{"similar rate", bulk, func(s *Session, _ *Stream) {
			s.pipes[1].path().re = s.pipes[0].path().re
		}, false},
		{"behind the bytes of others", 32 << 10, func(s *Session, _ *Stream) {
			s.pipes[1].path().re = rateEst{}
			measuredRate(s.pipes[1], 1.5e6)
			s.pipes[0].out.snd.so += 1 << 20
		}, true},
		{"positive gain below one round trip", 32 << 10, func(s *Session, _ *Stream) {
			s.pipes[0].mp.rtt.smoothed = 100 * Millisecond
		}, true},
		{"unusable pipe", small, func(s *Session, _ *Stream) {
			s.pipes[0].mp.out = OutDraining
			s.mp.invalidateCandidates()
		}, true},
		{"other tier", bulk, func(s *Session, _ *Stream) {
			prio := uint64(9)
			s.pipes[1].mp.sendPrio = &prio
			s.cfg.OverflowDelay = 10 * Second
		}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, st := bindingFixture(t, c.size)
			if c.setup != nil {
				c.setup(s, st)
			}
			g := s.buildGate(&s.mp.gateBuf)
			s.refreshBindings(g)
			if to := s.boundPipe(st).id; (to == s.pipes[1].id) != c.moves {
				t.Fatalf("bound for pipe %d, moves %v", to, c.moves)
			}
		})
	}
}

func TestTryUnknownPipe(t *testing.T) {
	x := trialReplay(t)
	s := x.sim.end[0]
	if tr := s.mp.trial; tr == nil || tr.from != 0 || tr.to != x.alt.id || s.boundPipe(x.st) != x.source {
		t.Fatalf("trial %+v", tr)
	}
}

// The pipe a direction moves to may have nothing else to write.
func TestMoveWakesPipe(t *testing.T) {
	s, st := bindingFixture(t, 4<<20)
	for _, p := range s.pipes {
		p.out.sig = &WriteSignal{}
		p.out.lanes[0].confirmed, p.out.lanes[0].tpSent = true, true
	}
	s.refreshBindings(s.buildGate(&s.mp.gateBuf))
	q := s.boundPipe(st)
	if req := s.TakePollRequests(); q != s.pipes[1] || !slices.ContainsFunc(req, func(r PollRequest) bool { return r.Pipe == q.id }) {
		t.Fatalf("bound for pipe %d, woke %v", q.id, req)
	}
}

// A direction in a less-preferred tier is offered the room of a better one,
// but not at every batch.
func TestRoomOfBetterTier(t *testing.T) {
	s, st := bindingFixture(t, 1<<20)
	s.now = s.now.Add(20 * Second)
	for _, p := range s.pipes {
		routingReading(s, p, 100e6, 10*Millisecond, 0)
	}
	prio := uint64(200)
	s.pipes[0].mp.sendPrio = &prio
	s.mp.invalidateCandidates()
	load := s.newStream(true, true)
	load.id, load.idSet, load.urgency, load.snd.maxData = 4, true, 3, 8<<20
	s.streams[load.id] = load
	if _, err := s.Write(load, make([]byte, 4<<20), false); err != nil {
		t.Fatal(err)
	}
	load.snd.mpState().bind = binding{pipe: s.pipes[1].id, set: true}
	s.cfg.OverflowDelay = 20 * Millisecond
	look := func() uint64 {
		s.refreshBindings(s.buildGate(&s.mp.gateBuf))
		return s.boundPipe(st).id
	}
	if look() != s.pipes[0].id {
		t.Fatal("moved to a full tier")
	}
	load.snd.mpState().bind = binding{}
	if s.now = s.mp.aff.judgeAt - 1; look() != s.pipes[0].id {
		t.Fatal("judged again too soon")
	}
	if s.now = s.now.Add(1); look() != s.pipes[1].id {
		t.Fatal("stayed though the better tier has room")
	}
}

// What a direction sent on a pipe that became slow, on any of its lanes,
// goes out once more, with its FIN, though that followed alone; not while the
// target is unusable. A policy that spreads leaves the
// slow pipe only while it may send nothing new.
func TestLeaveSlowPipe(t *testing.T) {
	for _, c := range []struct {
		policy             Policy
		usable, new, leave bool
		rtt                Duration // of the target
	}{
		{PolicyAffinity, true, false, true, 10 * Millisecond},
		{PolicyAffinity, true, false, false, 100 * Second}, // the slow pipe delivers first
		{PolicyAffinity, false, false, false, 10 * Millisecond},
		{PolicySpreadETA, true, false, true, 10 * Millisecond},
		{PolicySpreadETA, true, true, false, 10 * Millisecond},
	} {
		x := newPrefixReplay(t)
		s, st, p, q := x.sim.end[0], x.st, x.source, x.alt
		s.cfg.Policy = c.policy
		p.out.lanes = append(p.out.lanes, &outLane{lane: 1, info: p.out.lanes[0].info, confirmed: true})
		x.put(p, make([]byte, 4<<10))
		m := st.snd.mps
		m.bind = binding{pipe: p.id, set: true}
		if _, err := s.Write(st, make([]byte, 4<<10), false); err != nil {
			t.Fatal(err)
		}
		q.mp.topologyOut = true
		s.mp.invalidateCandidates()
		b := GetBatch()
		if !s.PollTransmit(p.id, 1, b, DefaultBatch, s.now) {
			t.Fatal("nothing for the second lane")
		}
		s.WriteDone(b, b.Len(), nil, s.now)
		PutBatch(b)
		if _, err := s.Write(st, nil, !c.new); err != nil {
			t.Fatal(err)
		}
		x.transmit(0, p.id)
		if c.new {
			if _, err := s.Write(st, make([]byte, 100), false); err != nil {
				t.Fatal(err)
			}
		} else if !st.snd.finSent || m.prefix.first == nil || m.prefix.last.d.fin {
			t.Fatal("no FIN of its own")
		}
		q.mp.topologyOut = false
		m.bind = binding{pipe: q.id, set: true}
		if !c.usable {
			q.mp.out = OutSuspect
		}
		s.mp.invalidateCandidates()
		routingReading(s, p, 1638.4, 277*Millisecond, 0)
		routingReading(s, q, 2e6, c.rtt, 0)
		s.leaveSlow(s.buildGate(&s.mp.gateBuf), st)
		if n := s.planChunk(st, nil); n.resend != c.leave || c.leave && (n.off != m.acked.prefix() || n.off+n.n != st.snd.q.end || !n.fin) {
			t.Errorf("%+v: next chunk %+v, want a copy of all with the FIN", c, n)
		}
		if !c.leave {
			continue
		}
		// Once the slow pipe is lost, its data must go out again whatever
		// becomes of the target.
		s.reinjectPipe(p)
		s.cancelPrefixTail(m)
		if n := m.resend.covered(0, st.snd.q.end); n != st.snd.q.end-m.acked.prefix() {
			t.Errorf("%+v: %d bytes left to send again after the loss", c, n)
		}
	}
}
