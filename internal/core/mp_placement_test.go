package core

import (
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

func placementSession(n int, policy Policy, size uint64) (*Session, *Stream) {
	s, _ := mpBenchSession(n)
	s.SetNow(Time(Second))
	s.cfg.Policy, s.cfg.OverflowDelay = policy, Second
	s.conn.sendMax = 1 << 30
	st := &Stream{hasS: true, idSet: true, urgency: 3}
	st.snd.q.end, st.snd.maxData, st.snd.waitAt = size, 1<<30, s.now
	s.sched.ensure(st)
	return s, st
}

func blockBoundLane(s *Session, p *Pipe, st *Stream) *outLane {
	s.feat.LanesOut, s.peer.MaxLanes = true, 3
	p.out.offerLanes(true)
	l := &outLane{lane: 1, confirmed: true, notWritable: true}
	p.out.lanes = append(p.out.lanes, l)
	s.bindBatch(p, l, []*Stream{st}, 1)
	return l
}

func acceptsStream(s *Session, p *Pipe, st *Stream) bool {
	var d decision
	s.newDecision(&d, p, nil)
	return s.onPipe(&d, st)
}

func TestPlacementBoundLane(t *testing.T) {
	for _, pol := range []Policy{PolicySpreadRoundRobin, PolicySpreadRateWeighted, PolicySpreadETA, PolicyAffinity, PolicySessionAffinity} {
		for _, lower := range []bool{false, true} {
			s, st := placementSession(3, pol, 100)
			p := s.pipes[0]
			measuredRate(p, 100e6)
			if lower {
				for _, q := range s.pipes[1:] {
					q.mp.sendPrio = new(uint64(1))
				}
				s.SetNow(s.now.Add(Second))
			}
			if !acceptsStream(s, p, st) {
				t.Fatalf("policy %v: invalid initial choice", pol)
			}
			l := blockBoundLane(s, p, st)
			if !s.lane0Open(p) || s.laneFor(p, st) != l {
				t.Fatal("missing partial block")
			}
			if acceptsStream(s, p, st) {
				t.Errorf("policy %v: picked the blocked lane", pol)
			}
			if !acceptsStream(s, s.pipes[1], st) && !acceptsStream(s, s.pipes[2], st) {
				t.Errorf("policy %v, lower=%v: no alternative", pol, lower)
			}
			l.notWritable = false
			if !acceptsStream(s, p, st) {
				t.Errorf("policy %v: no recovery", pol)
			}
		}
	}
}

func TestResendWritableDestination(t *testing.T) {
	for _, n := range []int{2, 4} {
		s, st := placementSession(n, PolicySpreadETA, 32<<10)
		st.snd.sent = st.snd.q.end
		st.snd.mpState().resend.add(0, st.snd.sent)
		p := s.pipes[0]
		measuredRate(p, 100e6)
		slow := s.pipes[n-1]
		for _, q := range s.pipes[1 : n-1] {
			q.out.lanes[0].writing = true
		}
		p.out.lanes[0].notWritable = true
		if !acceptsStream(s, slow, st) {
			t.Errorf("%d pipes: blocked fastest", n)
		}
		p.out.lanes[0].notWritable = false
		s.startReinjectHold(p)
		p.mp.holdSent = uint64(s.cfg.SpreadChunk)
		if !acceptsStream(s, slow, st) {
			t.Errorf("%d pipes: exhausted fastest", n)
		}
		p.mp.holdSent--
		st.snd.preLen = 2
		if !acceptsStream(s, slow, st) || acceptsStream(s, p, st) {
			t.Errorf("%d pipes: split preamble", n)
		}
		s.SetNow(p.mp.holdUntil)
		if !acceptsStream(s, p, st) {
			t.Fatal("no recovery")
		}
		blockBoundLane(s, p, st)
		if !acceptsStream(s, slow, st) {
			t.Errorf("%d pipes: blocked lane", n)
		}
	}
}

func TestAffinitySkipsIneligibleTrial(t *testing.T) {
	for n := 3; n <= 5; n++ {
		s, st := placementSession(n, PolicyAffinity, 64<<10)
		for i, p := range s.pipes {
			p.mp.rtt = rttEst{has: true, minV: validity{expires: Never}, min: 10 * Millisecond, smoothed: 10 * Millisecond}
			if i >= 2 {
				p.path().re = rateEst{}
			}
		}
		measuredRate(s.pipes[1], 100e6)
		s.bind(st, s.pipes[0])
		g := s.buildGate(&gate{})
		for range 101 {
			s.refreshBindings(g)
			if s.boundPipe(st) != s.pipes[1] {
				t.Errorf("%d pipes: stayed on %d", n, nonNil(s.boundPipe(st)).id)
				break
			}
			s.SetNow(s.now.Add(judgeEvery))
		}
	}
}

func TestTierAgeWakeChain(t *testing.T) {
	for n := 3; n <= 5; n++ {
		s, _ := placementSession(n, PolicySpreadETA, 100)
		for i, p := range s.pipes {
			p.mp.sendPrio = new(uint64(i))
			p.out.snd.gated = i < n-1
		}
		s.refreshTierPlacement()
		for i := 1; i < n; i++ {
			if s.mp.tierAt != s.now.Add(Second) {
				t.Errorf("%d tiers: next wake after %d levels = %v", n, i, s.mp.tierAt)
				break
			}
			s.mpHandleTimeout(s.mp.tierAt)
			if len(s.mp.tierSince) != i+1 {
				t.Fatal(s.mp.tierSince)
			}
		}
	}
}

func TestTierAgeAcrossPriorityChanges(t *testing.T) {
	s, _ := placementSession(3, PolicyAffinity, 100)
	g := gate{tiers: []tierInfo{{prio: 0}, {prio: 1}, {prio: 2}}, last: 2}
	s.mp.tierSince = make([]tierMark, 0, 3)
	start := s.now
	s.refreshTiers(&gate{tiers: g.tiers[1:], last: 1})
	s.SetNow(start.Add(900 * Millisecond))
	s.refreshTiers(&g)
	s.refreshTiers(&gate{tiers: g.tiers[1:], last: 1})
	for _, m := range s.mp.tierSince {
		if m.since != start {
			t.Errorf("tier %d lost age: %v", m.prio, m.since)
		}
	}
}

func TestTierOwnRate(t *testing.T) {
	s, _ := placementSession(3, PolicySpreadETA, 3500000)
	s.pipes[2].mp.sendPrio = new(uint64(1))
	p := s.pipes[0]
	routingReading(s, p, 0, 10*Millisecond, 0)
	g := nonNil(s.buildGate(&gate{}))
	if g.tiers[0].r != 2e6 || g.last != 0 {
		t.Fatal(g.tiers)
	}
	s.gateQuality(g)
	if g.quality[0].rate != 0 {
		t.Fatal(g.quality)
	}
}

// A measured tier keeps what it can send within the overflow delay, 1 MB
// here, and passes on the rest at once. Without a measurement only the age
// of the data counts.
func TestTierDrain(t *testing.T) {
	for _, c := range []struct {
		size     uint64
		measured bool
		last     int // the last eligible tier
	}{{1e6 - 1000, true, 0}, {1e6 + 1000, true, 1}, {1e6 + 1000, false, 0}} {
		s, _ := placementSession(2, PolicyAffinity, c.size)
		s.pipes[1].mp.sendPrio = new(uint64(1))
		if !c.measured {
			s.pipes[0].path().re = rateEst{}
		}
		if g := nonNil(s.buildGate(&gate{})); g.last != c.last {
			t.Errorf("%d bytes, measured %v: last tier %d, want %d", c.size, c.measured, g.last, c.last)
		}
		s.SetNow(s.now.Add(s.cfg.OverflowDelay))
		if g := nonNil(s.buildGate(&gate{})); g.last != 1 {
			t.Errorf("%d bytes, measured %v: kept for the overflow delay", c.size, c.measured)
		}
	}
}

func TestTierPolicyDemand(t *testing.T) {
	for _, policy := range []Policy{PolicyAffinity, PolicySessionAffinity} {
		for _, own := range []Policy{PolicySessionAffinity, PolicySpreadETA, PolicySpreadRoundRobin} {
			s, st := placementSession(3, policy, 2<<20)
			s.pipes[2].mp.sendPrio = new(uint64(1))
			measuredRate(s.pipes[1], 100e6)
			s.SetStreamPolicy(st, own, false)
			g := nonNil(s.buildGate(&gate{}))
			want := own == PolicySessionAffinity
			if (g.last == 1) != want {
				t.Errorf("default %v override %v: rate %g last %d", policy, own, g.tiers[0].r, g.last)
			}
			if !want {
				continue
			}
			other := &Stream{hasS: true, idSet: true, urgency: 3}
			other.snd.q.end, other.snd.maxData, other.snd.waitAt = 100000000, 1<<30, s.now
			s.sched.ensure(other)
			s.SetStreamPolicy(other, PolicySpreadETA, false)
			g = s.buildGate(g)
			if g.tiers[1].offered != float64(2<<20)-1e6 {
				t.Errorf("shared room: %g", g.tiers[1].offered)
			}
			other.snd.q.end = 1000
			g = s.buildGate(g)
			if g.tiers[1].offered != float64(2<<20)-1e6 {
				t.Errorf("idle spare masked constrained demand: %g", g.tiers[1].offered)
			}
		}
	}
}

func TestSaturationAcrossTierRemoval(t *testing.T) {
	s, _ := placementSession(3, PolicyAffinity, 100)
	g := &gate{tiers: []tierInfo{{prio: 7, sat: true}}}
	start := s.now
	for i := range 5 {
		s.SetNow(start.Add(Duration(i) * Millisecond))
		if i%2 == 0 {
			s.refreshTiers(g)
		} else {
			s.refreshTiers(nil)
		}
	}
	s.refreshTiers(nil)
	if len(s.events) != 1 || !s.events[0].Saturated || s.mp.tierAt != start.Add(Second) {
		t.Errorf("events %d deadline %d", len(s.events), s.mp.tierAt)
	}
	s.SetNow(start.Add(Second))
	s.refreshTiers(nil)
	if len(s.events) != 2 || s.events[1].Saturated {
		t.Errorf("events %d", len(s.events))
	}
}

func TestReinjectionAckScope(t *testing.T) {
	s, _ := mpBenchSession(3)
	s.ack = newAckState(s)
	a, b := s.pipes[1], s.pipes[2]
	s.startReinjectHold(a)
	s.startReinjectHold(b)
	ack := func(p *Pipe, pos uint64) {
		p.out.lanes[0].pos, p.out.snd.so = pos, pos
		f := wire.Frame{Entries: wire.AppendAckEntry(nil, wire.AckEntry{PipeID: p.id, Position: pos})}
		if err := s.ack.onPipeAck(&f, s.now, b); err != nil {
			t.Fatal(err)
		}
	}
	ack(s.pipes[0], 1)
	ack(a, 0)
	if !a.mp.held1 || !b.mp.held1 {
		t.Error("unrelated ACK lifted holds")
	}
	ack(a, 1)
	if a.mp.held1 || !b.mp.held1 {
		t.Error("wrong hold lifted")
	}
}

func placementBatch(s *Session, p *Pipe, limit int) {
	b := GetBatch()
	defer PutBatch(b)
	if s.PollTransmit(p.id, 0, b, limit, s.now) {
		s.WriteDone(b, b.Len(), nil, s.now)
	}
}

func TestReinjectionPartialBatches(t *testing.T) {
	x := newPrefixReplay(t)
	s := x.sim.end[0]
	s.feat.Preamble = false
	// A carrier that shows its queue starts with room for the whole write.
	for _, p := range s.pipes {
		s.SetCarrierUnsent(p.id, 0, 0, s.now)
	}
	x.put(x.source, make([]byte, 32<<10))
	s.SetTopologyExclusion(x.source.id, true, false)
	queued := x.st.snd.mps.resend.total()
	if queued != 32<<10 {
		t.Fatalf("queued %d", queued)
	}
	s.startReinjectHold(x.alt)
	for range 2 {
		placementBatch(s, x.alt, 12000)
	}
	if got := s.SessionStats().BytesReinjected; got != uint64(s.cfg.SpreadChunk) {
		t.Fatalf("first round sent %d", got)
	}
	s.SetNow(x.alt.mp.holdUntil)
	for range 2 {
		placementBatch(s, x.alt, DefaultBatch)
	}
	if got := s.SessionStats().BytesReinjected; got != queued || x.st.snd.mps.resend.len() != 0 {
		t.Fatalf("sent %d/%d", got, queued)
	}
}

func customPlacement(t *testing.T) (prefixReplay, *Session, *PickRequest) {
	t.Helper()
	x := newPrefixReplay(t)
	s := x.sim.end[0]
	s.feat.Preamble = false
	s.SetPolicy(PolicyCustom)
	s.SetRedundant(x.st, new(false))
	if n, err := s.Write(x.st, make([]byte, 32<<10), false); err != nil || n != 32<<10 {
		t.Fatalf("write %d %v", n, err)
	}
	placementBatch(s, x.source, DefaultBatch)
	var req PickRequest
	if !s.TakePick(&req) || len(req.Frames) != 1 || req.Pipes[0].Pipe != x.source.id {
		t.Fatal("missing request")
	}
	return x, s, &req
}

func TestCustomPlacementRestrictions(t *testing.T) {
	for _, kind := range []string{"local", "peer", "topology", "revalidate"} {
		t.Run(kind, func(t *testing.T) {
			x, s, req := customPlacement(t)
			s.AnswerPick(req, []PickAnswer{{Index: 0}}, false)
			change := func(block bool) {
				switch kind {
				case "local":
					if err := s.SetPipe(0, PipeSettings{Hold: &block}); err != nil {
						t.Fatal(err)
					}
				case "peer":
					f := wire.Frame{PipeID: 0, Seq: x.source.mp.peerSeq + 1}
					if block {
						f.Status = wire.PipeStatusHeld
					}
					if err := s.onPipeStatus(&f); err != nil {
						t.Fatal(err)
					}
				case "topology":
					s.SetTopologyExclusion(0, block, false)
				case "revalidate":
					if block {
						if err := s.RevalidatePipe(0, s.now); err != nil {
							t.Fatal(err)
						}
					} else {
						s.endRevalidation(x.source)
					}
				}
			}
			change(true)
			placementBatch(s, x.source, DefaultBatch)
			if x.st.snd.sent != 0 || s.mp.pickGen == req.Gen {
				t.Errorf("sent %d, generation %d -> %d", x.st.snd.sent, req.Gen, s.mp.pickGen)
			}
			change(false)
			placementBatch(s, x.source, DefaultBatch)
			placementBatch(s, x.alt, DefaultBatch)
			if x.st.snd.sent == 0 && !s.WantsPick() {
				t.Fatal("no recovery")
			}
		})
	}
}

func TestCustomPlacementGrant(t *testing.T) {
	for _, size := range []uint64{1, 18000} {
		x, s, req := customPlacement(t)
		s.AnswerPick(req, []PickAnswer{{Index: 0, Bytes: size}}, false)
		for range 2 {
			placementBatch(s, x.source, 12000)
		}
		if got := x.st.snd.sent; got != size {
			t.Errorf("grant %d sent %d", size, got)
		}
	}
}

func TestCustomPlacementWait(t *testing.T) {
	x, s, req := customPlacement(t)
	s.AnswerPick(req, []PickAnswer{{Wait: true}}, false)
	placementBatch(s, x.source, DefaultBatch)
	if s.WantsPick() || x.st.snd.sent != 0 {
		t.Fatal("wait ignored")
	}
	s.SetNow(s.now.Add(2 * pickWait))
	s.pickInput()
	placementBatch(s, x.source, DefaultBatch)
	if !s.WantsPick() || s.SessionStats().SchedulerFallbacks != 0 || x.st.snd.sent != 0 {
		t.Fatalf("pick %v fallbacks %d sent %d", s.WantsPick(), s.SessionStats().SchedulerFallbacks, x.st.snd.sent)
	}
}

func TestCustomPlacementFallback(t *testing.T) {
	for _, late := range []bool{false, true} {
		x, s, req := customPlacement(t)
		if late {
			s.pickChanged()
		}
		idx := -1
		if late {
			idx = 0
		}
		s.AnswerPick(req, []PickAnswer{{Index: idx}}, false)
		s.SetNow(s.now.Add(2 * pickWait))
		for _, p := range []*Pipe{x.alt, x.source, x.alt} {
			placementBatch(s, p, DefaultBatch)
		}
		if got := s.SessionStats().SchedulerFallbacks; got != 1 || x.st.snd.sent != uint64(s.cfg.SpreadChunk) || !s.WantsPick() {
			t.Errorf("late %v fallbacks %d sent %d pick %v", late, got, x.st.snd.sent, s.WantsPick())
		}
	}
}

func TestCustomPlacementSuperseded(t *testing.T) {
	x, s, req := customPlacement(t)
	s.SetNow(s.now.Add(pickWait))
	placementBatch(s, x.source, DefaultBatch)
	var next PickRequest
	if !s.TakePick(&next) {
		t.Fatal("timeout did not ask after one chunk")
	}
	s.AnswerPick(&next, []PickAnswer{{Index: 1, Bytes: 5}}, false)
	s.AnswerPick(req, []PickAnswer{{Index: 0}}, false)
	before := x.st.snd.sent
	placementBatch(s, x.source, DefaultBatch)
	if x.st.snd.sent != before {
		t.Fatal("late answer overwrote the new grant")
	}
	placementBatch(s, x.alt, DefaultBatch)
	if x.st.snd.sent != before+5 {
		t.Fatalf("new grant sent %d", x.st.snd.sent-before)
	}
}

func TestTierBoundLaneSubscription(t *testing.T) {
	s, a, b, l := busyLane0(t)
	a.out.lanes[0].writing = false
	b.mp.sendPrio = new(uint64(1))
	s.mp.invalidateCandidates()
	s.SetPolicy(PolicySpreadRoundRobin)
	s.SetNow(s.now.Add(s.cfg.OverflowDelay))
	it := s.sched.iter()
	st := nonNil(it.next())
	s.bindBatch(a, l, []*Stream{st}, 1)
	placementBatch(s, b, DefaultBatch)
	if b.out.lanes[0].tierWaitOn != a {
		t.Fatal("missing preferred lane subscription")
	}
	s.SetWritable(a.id, 1, false, s.now)
	placementBatch(s, b, DefaultBatch)
	if st.snd.sent == 0 || b.out.lanes[0].tierWaitOn != nil {
		t.Fatal("stuck behind an unrelated lane")
	}
}

func TestPrefixBoundLane(t *testing.T) {
	x := newPrefixReplay(t)
	s := x.sim.end[0]
	x.put(x.source, make([]byte, 256))
	l := blockBoundLane(s, x.alt, x.st)
	s.HandleTimeout(s.mp.prefixNext())
	if s.mp.prefixPending != 0 {
		t.Fatal("reserved a repair on a blocked lane")
	}
	l.notWritable = false
	s.wakePrefix()
	s.HandleTimeout(s.now)
	if s.mp.prefixPending == 0 {
		t.Fatal("no repair after recovery")
	}
}

func TestPlacementSharesOnlyWritableLanes(t *testing.T) {
	for _, pol := range []Policy{PolicySpreadRoundRobin, PolicySpreadRateWeighted} {
		s, st := placementSession(3, pol, 1<<20)
		p := s.pipes[0]
		blockBoundLane(s, p, st)
		g := s.buildGate(&gate{})
		q := s.rrPick(g, 0, st)
		if q == nil || q == p {
			t.Fatalf("wrong winner %v", pol)
		}
		s.rrCommit(g, 0, q, st)
		if p.mp.rrCur != 0 {
			t.Fatalf("blocked direction earned %g", p.mp.rrCur)
		}
	}
}

func TestPlacementExcludesDeliveredLane(t *testing.T) {
	s, st := placementSession(3, PolicyAffinity, 64<<10)
	p := s.pipes[0]
	l := blockBoundLane(s, p, st)
	l.pos = 1024
	l.segs.push(sendSeg{end: l.pos})
	p.out.snd.so = 1 << 20
	zero := p.out.lanes[0]
	zero.pos = p.out.snd.so - l.pos
	zero.acked = zero.pos
	s.judgePipes(s.buildGate(&s.mp.gateBuf))
	if backlog := s.serviceCost(p, st, s.serviceOf(p, s.now).rate, 0) - float64(st.unsent())/s.serviceOf(p, s.now).rate; backlog != 0 {
		t.Errorf("backlog %g", backlog)
	}
	var req PickRequest
	s.TakePick(&req)
	if got := req.Pipes[0].InFlight; got != l.pos {
		t.Fatalf("in flight %d", got)
	}
}

func TestPlacementSteadyAllocations(t *testing.T) {
	s, st := placementSession(5, PolicySpreadRoundRobin, 64<<10)
	for i, p := range s.pipes {
		p.mp.sendPrio = new(uint64(i / 2))
	}
	blockBoundLane(s, s.pipes[0], st)
	s.SetNow(s.now.Add(Second))
	var d decision
	run := func() {
		s.newDecision(&d, s.pipes[1], nil)
		d.probe = true
		s.refreshTiers(d.g)
		for _, pol := range []Policy{PolicySpreadRoundRobin, PolicySpreadRateWeighted, PolicySpreadETA, PolicyAffinity, PolicySessionAffinity} {
			s.cfg.Policy = pol
			s.onPipe(&d, st)
		}
	}
	run()
	run()
	if n := testing.AllocsPerRun(100, run); n != 0 {
		t.Fatalf("%g allocations per decision", n)
	}
}

func TestPlacementLaneWaitsForOverflow(t *testing.T) {
	for _, pol := range []Policy{PolicyAffinity, PolicySessionAffinity, PolicySpreadETA, PolicySpreadRateWeighted, PolicySpreadRoundRobin} {
		s, st := placementSession(2, pol, 100)
		p, q := s.pipes[0], s.pipes[1]
		q.mp.sendPrio = new(uint64(1))
		blockBoundLane(s, p, st)
		if acceptsStream(s, q, st) {
			t.Errorf("policy %v overflowed before the age deadline", pol)
		}
		s.SetNow(s.now.Add(s.cfg.OverflowDelay))
		if !acceptsStream(s, q, st) {
			t.Errorf("policy %v missed age overflow", pol)
		}
	}
}

func TestCustomPlacementOverlappingTimeouts(t *testing.T) {
	s, a, _ := quietWriterPipes()
	s.cfg.Policy = PolicyCustom
	s.loc[0].limit, s.peer.MaxStreamDataBidiRem, s.conn.sendMax = 10, 1<<20, 1<<20
	first := laneStream(t, s, 32)
	acceptsStream(s, a, first)
	var req PickRequest
	if !s.TakePick(&req) {
		t.Fatal("no initial request")
	}
	at := s.now.Add(pickWait)
	s.SetNow(s.now.Add(pickWait / 2))
	second := laneStream(t, s, 32)
	acceptsStream(s, a, second)
	var next PickRequest
	if !s.TakePick(&next) {
		t.Fatal("no second request")
	}
	s.AnswerPick(&req, []PickAnswer{{Index: 0}}, false)
	s.mpHandleTimeout(at)
	if acceptsStream(s, a, second) {
		t.Fatal("second request timed out early")
	}
	if !s.mp.pickTimer || s.mp.pickDeadline != at.Add(pickWait/2) {
		t.Fatal("lost the second fallback deadline")
	}
}

func TestPrefixAgeOverflowExcludesSource(t *testing.T) {
	x := newPrefixReplay(t)
	s := x.sim.end[0]
	anchor := s.now
	if err := s.SetPipe(x.alt.id, PipeSettings{SendPriority: new(uint64(1))}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(x.st, []byte{1}, false); err != nil {
		t.Fatal(err)
	}
	s.cfg.OverflowDelay = Millisecond
	x.sim.now = s.now.Add(s.cfg.OverflowDelay)
	x.proveAlternative()
	x.st.snd.mpState().repair = prefixRepair{source: x.source, anchor: anchor}
	var d decision
	s.newDecision(&d, x.alt, nil)
	if d.g.last != 1 || d.g.fed != 0 || !s.open(x.source) || !s.hasDelivery(x.alt, anchor) {
		t.Fatal("missing age overflow or delivery evidence")
	}
	if target, eligible := s.repairTarget(&d, x.st, 256); !eligible || target != x.alt {
		t.Fatalf("repair blocked by original: eligible %v", eligible)
	}
}

func TestMixedPolicyOverflowOwnership(t *testing.T) {
	for _, activeLarge := range []bool{false, true} {
		s, a := placementSession(3, PolicySessionAffinity, 2<<20)
		s.pipes[2].mp.sendPrio = new(uint64(1))
		b := &Stream{hasS: true, idSet: true, urgency: 3}
		b.snd.maxData, b.snd.waitAt, b.snd.q.end = 1<<30, s.now, 100
		if !activeLarge {
			a.snd.q.end, b.snd.q.end = 100, 4<<20
		}
		s.sched.ensure(b)
		s.SetStreamPolicy(b, PolicySpreadETA, false)
		q := s.pipes[2]
		if acceptsStream(s, q, a) != activeLarge || acceptsStream(s, q, b) == activeLarge {
			t.Fatalf("active large %v: overflow shared across policies", activeLarge)
		}
	}
}

func TestLaneDemandFollowsPlacement(t *testing.T) {
	s, st := placementSession(2, PolicySessionAffinity, 100)
	s.feat.LanesOut, s.peer.MaxLanes = true, 3
	p, q := s.pipes[0], s.pipes[1]
	q.out.offerLanes(true)
	q.out.lanes[0].acked = 1
	if acceptsStream(s, q, st) || q.out.lo.requested {
		t.Fatal("inactive pipe opened a lane for another pipe's direction")
	}
	l := blockBoundLane(s, p, &Stream{urgency: 3})
	l.notWritable = false
	p.out.lanes[0].acked = 1
	q.out.lanes[0].notWritable = true
	if acceptsStream(s, p, st) || !p.out.lo.requested {
		t.Fatal("no lane requested for the waiting direction")
	}
}

func TestReinjectionWaitsForEarlierArrival(t *testing.T) {
	s, st := placementSession(2, PolicySpreadRateWeighted, 1<<14)
	st.snd.sent = st.snd.q.end
	st.snd.mpState().resend.add(0, st.snd.sent)
	fast, slow := s.pipes[0], s.pipes[1]
	fast.out.snd.lim = fast.path().newLimiter(s.now)
	fast.out.snd.lim.held = true
	fast.mp.unacked = true
	fast.mp.oldestAt = s.now
	fast.out.snd.elicitEnd, fast.out.snd.so = 1<<14, 1<<14
	slow.mp.rtt = rttEst{has: true, min: 200 * Millisecond, smoothed: 200 * Millisecond}
	if acceptsStream(s, slow, st) || acceptsStream(s, fast, st) {
		t.Fatal("sent despite an earlier arrival after the next ACK")
	}
	fast.out.lanes[0].notWritable = true
	if !acceptsStream(s, slow, st) {
		t.Fatal("waited for a blocked carrier")
	}
	fast.out.lanes[0].notWritable = false
	slow.mp.rtt = fast.mp.rtt
	if !acceptsStream(s, slow, st) {
		t.Fatal("waited longer than immediate delivery")
	}
}

// The fast pipe has an outstanding write sent at t=1s.
func placementWaitSession() (*Session, *Pipe, *Pipe, *Stream) {
	s, fast, slow := quietWriterPipes()
	s.SetNow(Time(Second))
	s.feat.Multipath, s.cfg.Policy = true, PolicySpreadETA
	s.conn.sendMax = 1 << 20
	observePath(s, fast, 10*Millisecond, 2e6)
	observePath(s, slow, 100*Millisecond, 2e6)
	fast.mp.rtt.rttvar = 0
	s.HandleTimeout(s.now)
	fast.out.snd.lim = fast.path().newLimiter(s.now)
	fast.out.snd.lim.held = true
	fast.mp.oldestAt, fast.mp.unacked = s.now, true
	fast.out.snd.elicitEnd, fast.out.snd.so, fast.out.lanes[0].pos = 1<<14, 1<<14, 1<<14
	st := &Stream{sess: s, id: 4, idSet: true, opened: true, hasS: true, urgency: 3}
	st.snd.q.write(make([]byte, 1024))
	st.snd.maxData = 1 << 20
	s.streams = map[uint64]*Stream{st.id: st}
	s.sched.ensure(st)
	return s, fast, slow, st
}

func TestPlacementAckDeadline(t *testing.T) {
	t.Run("no opportunity", func(t *testing.T) {
		s, fast, slow, st := placementWaitSession()
		blockBoundLane(s, slow, st)
		if acceptsStream(s, slow, st) || s.NextTimeout() == s.progressBy(fast) {
			t.Fatal("blocked writer scheduled a placement check")
		}
	})
	for _, kind := range []string{"resend", "spread", "ack", "blocked", "closed"} {
		t.Run(kind, func(t *testing.T) {
			s, fast, slow, st := placementWaitSession()
			if kind != "spread" {
				st.snd.sent = st.snd.q.end
				st.snd.mpState().resend.add(0, st.snd.sent)
			}
			due := s.progressBy(fast)
			s.SetNow(s.now.Add(6 * Millisecond))
			if s.WantsWrite(slow.id, 0) || s.NextTimeout() == due {
				t.Fatal("probe scheduled work")
			}
			placementBatch(s, slow, DefaultBatch)
			if slow.out.snd.so != 0 || slow.out.sig.Ready.Load() {
				t.Fatal("slow pipe did not yield")
			}
			if got := s.NextTimeout(); got != due {
				t.Errorf("next timeout %v, want %v", got, due)
			}
			s.HandleTimeout(due - 1)
			if slow.out.sig.Ready.Load() {
				t.Fatal("early wake")
			}
			switch kind {
			case "ack":
				if err := s.mpAckEntry(wire.AckEntry{PipeID: fast.id, Position: fast.out.snd.so}, s.now, fast); err != nil {
					t.Fatal(err)
				}
				if !s.ClaimWrite(fast.id, 0, fast.out.sig) {
					t.Fatal("ACK did not release fast writer")
				}
				slow.out.sig.Ready.Store(false)
				if s.NextTimeout() == due {
					t.Error("ACK left old deadline armed")
				}
				s.HandleTimeout(due)
				if slow.out.sig.Ready.Load() {
					t.Fatal("second wake after ACK")
				}
				return
			case "blocked":
				s.SetWritable(fast.id, 0, false, s.now)
			case "closed":
				s.failPipe(fast, wire.PipeFailed, nil)
			default:
				s.HandleTimeout(due)
			}
			if s.NextTimeout() == due {
				t.Fatal("stale deadline")
			}
			if !s.ClaimWrite(slow.id, 0, slow.out.sig) {
				t.Error("slow writer left asleep")
			}
			placementBatch(s, slow, DefaultBatch)
			if st.sendable() || slow.out.snd.so == 0 {
				t.Fatal("slow pipe did not send")
			}
		})
	}
}

func TestBlockedCopyAllowsNewData(t *testing.T) {
	s, fast, slow, st := placementWaitSession()
	s.SetPolicy(PolicySpreadRoundRobin)
	st.snd.sent = 512
	m := st.snd.mpState()
	m.repair = prefixRepair{target: fast, hi: 512}
	m.resend.add(0, 512)
	s.mp.prefixScheduler = &prefixScheduler{prefixBytes: 512, prefixPending: 512}
	due := s.progressBy(fast)
	placementBatch(s, slow, DefaultBatch)
	if st.snd.sent != 512 || s.NextTimeout() != due {
		t.Errorf("sent %d before ACK stall, deadline %v", st.snd.sent, s.NextTimeout())
	}
	s.HandleTimeout(due)
	placementBatch(s, slow, DefaultBatch)
	if st.snd.sent != 1024 || m.resend.total() != 512 {
		t.Fatalf("sent %d, pending %d", st.snd.sent, m.resend.total())
	}
	if s.WantsWrite(slow.id, 0) {
		t.Fatal("only a blocked copy remains")
	}
}

func TestResendWaitRemaining(t *testing.T) {
	s, fast, slow, st := placementWaitSession()
	routingReading(s, slow, 2e6, 16*Millisecond, 0)
	st.snd.sent = st.snd.q.end
	st.snd.mpState().resend.add(0, st.snd.sent)
	if !acceptsStream(s, slow, st) || s.NextTimeout() == s.progressBy(fast) {
		t.Fatal("slow writer beats a full RTT")
	}
	s.SetNow(s.now.Add(6 * Millisecond))
	if acceptsStream(s, slow, st) {
		t.Fatal("fast writer wins with only 4 ms to wait")
	}
}

func TestCopyOnBlockedLane(t *testing.T) {
	s, fast, slow, st := placementWaitSession()
	s.SetPolicy(PolicySpreadRoundRobin)
	fast.out.snd.lim = nil
	blockBoundLane(s, fast, st)
	st.snd.sent = 512
	m := st.snd.mpState()
	m.repair = prefixRepair{target: fast, hi: 512}
	m.resend.add(0, 512)
	if !acceptsStream(s, slow, st) {
		t.Fatal("another lane's progress can keep the copy blocked")
	}
}

func TestLateAckPlacement(t *testing.T) {
	s, fast, slow, st := placementWaitSession()
	start := s.now
	st.snd.sent = st.snd.q.end
	st.snd.mpState().resend.add(0, st.snd.sent)
	s.SetNow(start.Add(12 * Millisecond))
	if acceptsStream(s, slow, st) {
		t.Fatal("gave up after one RTT despite a healthy ACK stall")
	}
	original := s.progressBy(fast)
	left := original.Sub(s.now)
	if wait := s.resendWait(fast, st, st.snd.sent); wait != left/2 {
		t.Fatalf("late ACK cost %v with %v left", wait, left)
	}
	// Partial progress leaves the pipe paced and the oldest write unchanged.
	fast.out.snd.cum = 1
	s.mpAdvanced(fast, fast.out.lanes[0], &fast.out.snd, s.now, false)
	due := s.progressBy(fast)
	if got := s.NextTimeout(); got != due {
		t.Fatalf("deadline after progress %v, want %v", got, due)
	}
	s.HandleTimeout(original)
	if slow.out.sig.Ready.Load() || acceptsStream(s, slow, st) {
		t.Fatal("ignored intervening ACK progress")
	}
	s.HandleTimeout(due - 1)
	if wait := s.resendWait(fast, st, st.snd.sent); wait != 1 {
		t.Fatalf("last tick cost %v", wait)
	}
	s.HandleTimeout(due)
	if !s.ClaimWrite(slow.id, 0, slow.out.sig) || !acceptsStream(s, slow, st) {
		t.Fatal("still waiting after the healthy stall limit")
	}
}
