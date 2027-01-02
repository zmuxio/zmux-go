package core

import (
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// movePath moves p to another path the way each trigger does.
func movePath(s *Session, p *Pipe, carrier bool) {
	if carrier {
		s.SetCarrierConn(p.id, new(int))
		return
	}
	s.PathMigrated(p.id, s.now)
}

// What the old path still delivers must not raise what the new one may hold
// before it has delivered anything itself.
func TestPathChangeStartsFromInitialFlight(t *testing.T) {
	for _, carrier := range []bool{true, false} {
		for _, multi := range []bool{false, true} {
			s := capacitySession()
			if multi {
				s = capacityMP()
			}
			p := s.pipes[0]
			s.ack = newAckState(s)
			s.now = Time(Second)
			s.SetCarrierConn(p.id, new(int))
			l, ol := nonNil(s.limiterOf(p)), p.out.lanes[0]
			for range 20 {
				limiterLaneSend(s, p, ol, 64<<10)
				s.now = s.now.Add(10 * Millisecond)
				limiterLaneAck(s, p, ol, ol.pos)
			}
			limiterLaneSend(s, p, ol, 64<<10)
			limiterLaneSend(s, p, ol, 64<<10)
			movePath(s, p, carrier)
			old := ol.pos
			limiterLaneSend(s, p, ol, 1000)
			s.now = s.now.Add(10 * Millisecond)
			limiterLaneAck(s, p, ol, old)
			if limit := s.flightLimit(p); l.re.hasSample || l.baseHas {
				t.Errorf("carrier %t multipath %t: %d bytes admitted after the old flight arrived", carrier, multi, limit)
			}
			if p.rtt().has || hasRate(p.path(), s.now) {
				t.Errorf("carrier %t multipath %t: the old flight measured the new path: %+v", carrier, multi, p.rtt())
			}
			if p.out.snd.cum != old {
				t.Errorf("carrier %t multipath %t: position %d, want %d", carrier, multi, p.out.snd.cum, old)
			}
			s.now = s.now.Add(30 * Millisecond)
			limiterLaneAck(s, p, ol, ol.pos)
			if r := p.rtt(); !r.has || r.latest != 40*Millisecond || r.min != r.latest {
				t.Errorf("carrier %t multipath %t: first round trip of the new path %+v", carrier, multi, r)
			}
		}
	}
}

// Data that the old flight holds back goes out when one report clears that
// flight: no other input or timer wakes the writer.
func TestPathChangeWakesHeldWriter(t *testing.T) {
	for _, carrier := range []bool{true, false} {
		for _, multi := range []bool{false, true} {
			s := capacitySession()
			if multi {
				s = capacityMP()
			}
			s.ack = newAckState(s)
			s.now = Time(Second)
			p := s.pipes[0]
			ol := p.out.lanes[0]
			p.out.sig, ol.confirmed, ol.tpSent, s.peerMaxRecord = &WriteSignal{}, true, true, 65535
			s.SetCarrierConn(p.id, new(int))
			s.limiterOf(p)
			for range 10 {
				limiterLaneSend(s, p, ol, 64<<10)
				s.now = s.now.Add(10 * Millisecond)
				limiterLaneAck(s, p, ol, ol.pos)
			}
			limiterLaneSend(s, p, ol, 4*initialFlight)
			s.loc[0].limit, s.peer.MaxStreamDataBidiRem, s.conn.sendMax = 10, 1<<20, 1<<20
			laneStream(t, s, 256<<10)
			movePath(s, p, carrier)
			poll := func() {
				b := GetBatch()
				defer PutBatch(b)
				for p.out.sig.Ready.Swap(false) {
					if s.PollTransmit(p.id, 0, b, DefaultBatch, s.now) {
						s.WriteDone(b, b.Len(), nil, s.now)
					}
				}
			}
			poll()
			if !s.limHeld(p) {
				t.Errorf("carrier %t multipath %t: %d bytes in flight do not count as a hold", carrier, multi, s.limInFlight(p))
			}
			s.now = s.now.Add(10 * Millisecond)
			sent := ol.pos
			limiterLaneAck(s, p, ol, sent)
			if !p.out.sig.Ready.Load() {
				t.Errorf("carrier %t multipath %t: the writer sleeps with data and room", carrier, multi)
				continue
			}
			if poll(); ol.pos == sent {
				t.Errorf("carrier %t multipath %t: nothing sent", carrier, multi)
			}
		}
	}
}

// A carrier that reports its backlog is asked again at once, not when the
// former path would have drained it. Its limiter starts anew too.
func TestPathChangeOpensGate(t *testing.T) {
	s := capacitySession()
	s.ack = newAckState(s)
	s.now = Time(Second)
	p := s.pipes[0]
	ol, ps := p.out.lanes[0], &p.out.snd
	p.out.sig, ol.confirmed, ol.tpSent, s.peerMaxRecord = &WriteSignal{}, true, true, 65535
	l := s.limiterOf(p)
	limiterLaneSend(s, p, ol, 512<<10)
	s.SetCarrierUnsent(p.id, 0, 512<<10, s.now)
	if s.paceRoom(p) != 0 || !ps.gated {
		t.Fatal("the carrier is not gated")
	}
	s.loc[0].limit, s.peer.MaxStreamDataBidiRem, s.conn.sendMax = 10, 1<<20, 1<<20
	laneStream(t, s, 256<<10)
	p.out.sig.Ready.Store(false)
	s.PathMigrated(p.id, s.now)
	if ps.gated || !p.out.sig.Ready.Load() {
		t.Error("the writer waits for the former path to drain")
	}
	if ps.pathStart != ps.so || l.re.hasSample {
		t.Errorf("the limiter will count %d old bytes", ps.so-ps.pathStart)
	}
}

// The rate of a fast path must not time the acknowledgements of a slow one.
func TestPathChangeForgetsService(t *testing.T) {
	s, _ := statsMP()
	s.ack = newAckState(s)
	s.now = Time(Second)
	p := s.pipes[0]
	ol := p.out.lanes[0]
	p.path().setRate(s.now, 100e6, true)
	if s.ackService(p).rate < 50e6 {
		t.Fatal("the old path has no rate")
	}
	s.PathMigrated(p.id, s.now)
	limiterLaneSend(s, p, ol, 1000)
	s.now = s.now.Add(40 * Millisecond)
	limiterLaneAck(s, p, ol, ol.pos)
	if low := s.ackService(p).rate; low > 1000/0.04 {
		t.Errorf("rate %v of a path that delivered 1000 bytes in 40 ms", low)
	}
}

// The life of a rate on the old path is not that of the first on the new one.
func TestPathChangeForgetsCachedRate(t *testing.T) {
	x := newFlowSim(t, 20*Millisecond, 2.5e6, true)
	s := x.end[0]
	p := s.pipes[0]
	s.EnableMemberFeedback()
	publish := func(load LoadEvidence, rate float64, life Duration) QualityObservation {
		s.publishDelivery(p, MeasuredDelivery{Start: s.now.Add(-Second), End: s.now, Interval: Second,
			Bytes: uint64(rate), BytesPerSecond: rate, Load: load}, s.now.Add(life), false)
		got := s.TakeQualityUpdates()
		if len(got) == 0 {
			t.Fatal("no rate")
		}
		return got[len(got)-1]
	}
	publish(LoadBacklogged, 2e6, 100*Second)
	s.PathMigrated(p.id, s.now.Add(Millisecond))
	s.now = s.now.Add(Second)
	p.path().setRate(s.now, 1000, true)
	p.path().re.slope.expires = s.now.Add(50 * Second)
	if o := publish(LoadLocallyLimited, 500, Second); o.Rate != 1000 || o.ValidFor > Second {
		t.Fatalf("first rate on the new path: %+v", o)
	}
}

// The peer no longer hears what the old path delivered.
func TestPathChangeForgetsQualityReport(t *testing.T) {
	s, p := statsMP()
	s.ack = newAckState(s)
	s.now = Time(Second)
	s.feat.PeerQuality = true
	for range 2 {
		s.queueQuality(p, MeasureDelivery(s.now.Add(-Second), s.now, 1200), false)
	}
	s.PathMigrated(p.id, s.now)
	if q := p.out.snd.qualityReport(); q != nil {
		t.Fatalf("still to report: %+v", q)
	}
}

// One report covers the old flight and a write on the new path. Only the
// round trip of the new write counts, no rate.
func TestPathChangeMixedReport(t *testing.T) {
	s := capacitySession()
	p := s.pipes[0]
	s.ack = newAckState(s)
	s.now = Time(Second)
	ol := p.out.lanes[0]
	s.limiterOf(p)
	limiterLaneSend(s, p, ol, 1<<20)
	s.now = s.now.Add(5 * Millisecond)
	s.PathMigrated(p.id, s.now)
	limiterLaneSend(s, p, ol, 1000)
	s.now = s.now.Add(20 * Millisecond)
	limiterLaneAck(s, p, ol, ol.pos)
	if r := p.rtt(); !r.has || r.latest != 20*Millisecond {
		t.Errorf("round trip %+v", r)
	}
	if hasRate(p.path(), s.now) {
		t.Errorf("rate %+v from a report that covers both paths", p.path().service(s.now))
	}
}

// A suspicion's probe is an exception to the silence of the pipe, not to the
// change of path.
func TestPathChangeIgnoresOldProbe(t *testing.T) {
	s, p := probeSession(DefaultConfig())
	a := newAckState(s)
	s.ack = a
	ol, ps := p.out.lanes[0], &p.out.snd
	ol.pos, ps.so = 100, 100
	s.now = Time(Second)
	ps.samples.push(sample{end: 100, lead: 100, sent: s.now, probe: true})
	ps.prevSent, ps.prevAckAt, ps.prevOK = s.now.Add(-Second), s.now, true
	s.PathMigrated(p.id, s.now)
	s.now = s.now.Add(Second)
	ol.acked = 100
	a.advanced(p, ol, wire.AckEntry{Position: 100}, s.now)
	if p.rtt().has || ps.cum != 100 {
		t.Fatalf("old probe sampled: %+v, position %d", p.rtt(), ps.cum)
	}
}

// Repeated changes do not postpone the verdict about a silent pipe.
func TestPathChangeKeepsStall(t *testing.T) {
	s, p := probeSession(DefaultConfig())
	s.ack = newAckState(s)
	s.now = Time(Second)
	limiterLaneSend(s, p, p.out.lanes[0], 1000)
	p.mp.stallStart = s.now
	stall, ok := p.mp.stallStart, s.ackStall(p)
	sent := p.out.snd.samples.at(0).sent
	for range 5 {
		s.PathMigrated(p.id, s.now.Add(Second))
	}
	if p.mp.stallStart != stall || s.ackStall(p) != ok || p.out.snd.samples.at(0).sent != sent {
		t.Fatalf("stall moved from %v to %v", stall, p.mp.stallStart)
	}
	if x := p.path(); x.epoch != 5 || x.generation != 5 {
		t.Fatalf("%d changes counted as %d", 5, x.epoch)
	}
}

// The kernel keeps its minimum for the connection: after a change of network
// it describes the old one until it takes another value.
func TestPathChangeKernelMinimum(t *testing.T) {
	s := capacitySession()
	p := s.pipes[0]
	s.now = Time(Second)
	s.SetCarrierConn(p.id, 1)
	known := func(want Duration) bool {
		v, ok := p.path().recentMin(s.now)
		return ok && v == want
	}
	s.SetCarrierMinRTT(10 * Millisecond)
	if !known(10 * Millisecond) {
		t.Fatal("no kernel minimum")
	}
	for range 2 {
		s.PathMigrated(p.id, s.now)
		s.SetCarrierMinRTT(10 * Millisecond)
		if v, ok := p.path().recentMin(s.now); ok {
			t.Fatalf("minimum %v of the old network", v)
		}
	}
	s.SetCarrierMinRTT(40 * Millisecond)
	s.SetCarrierMinRTT(40 * Millisecond)
	if !known(40 * Millisecond) {
		t.Fatal("new kernel minimum ignored")
	}
	s.SetCarrierConn(p.id, 2)
	s.SetCarrierMinRTT(40 * Millisecond)
	if !known(40 * Millisecond) {
		t.Fatal("minimum of a new carrier ignored")
	}
}

// Another port of the same carrier keeps its datagram channel, another
// carrier does not.
func TestPathChangeDatagramChannel(t *testing.T) {
	s, p := channelSession(t, &testChannel{max: 1200}, true)
	s.SetCarrierConn(p.id, 1)
	p.chBinding = datagramChannelBinding{id: 4, hasID: true, known: true}
	binding := p.chBinding
	reportDatagramLoss(t, s, p, true, 1, 6)
	s.PathMigrated(p.id, s.now)
	if p.chBinding != binding {
		t.Fatal("migration dropped the channel")
	}
	if err := s.ReportDatagramLoss(p.id, 1, true, s.now, 100, 6); err == nil {
		t.Fatal("evidence of the old path accepted")
	}
	s.SetCarrierConn(p.id, 2)
	if p.chBinding == binding {
		t.Fatal("the channel of the former carrier stayed")
	}
}

// ACK times of two paths are not comparable.
func TestPathChangeAckTiming(t *testing.T) {
	s := capacitySession()
	p := s.pipes[0]
	il := p.in.lanes[0]
	at := func(now Time, stamp uint64) {
		s.now = now
		s.observeAckTiming(p, il, stamp)
	}
	at(Time(Second), 1000)
	at(Time(2*Second), 1001000)
	if !s.queueOnLane(il, s.now).valid {
		t.Fatal("no estimate")
	}
	generation := il.timing.generation
	s.PathMigrated(p.id, s.now)
	at(Time(3*Second), 1901000) // 100 ms more delay than before
	if s.queueOnLane(il, s.now).valid || il.timing.generation == generation {
		t.Fatal("estimate survived the change")
	}
	at(Time(4*Second), 2901000)
	if q := s.queueOnLane(il, s.now); !q.valid || q.delay != 0 {
		t.Fatalf("queue %+v from the delay of the old path", q)
	}
}

// An application that resumes on a ten times slower network must not fill it
// with a flight sized for the former one.
func TestPathChangeWhileIdle(t *testing.T) {
	const fast, slow = 100e6, 10e6
	t0 := Time(Second)
	cfg := [2]Config{DefaultConfig(), DefaultConfig()}
	cfg[1].Role, cfg[1].TransportRole = RoleResponder, RoleResponder
	sc := simCfg{framing: FramingBytes}
	links := [2]*simLink{{rate: fast, delay: 10 * Millisecond}, {rate: fast, delay: 10 * Millisecond}}
	var e [2]*simEnd
	for i := range e {
		cfg[i].Local.InitialMaxData = 64 << 20
		cfg[i].Local.MaxStreamDataBidiRem, cfg[i].Local.MaxStreamDataBidiLoc = 64<<20, 64<<20
		e[i] = &simEnd{s: New(cfg[i], t0), out: links[i], info: CarrierInfo{Framing: FramingBytes}}
		e[i].s.rng = schedulingRand(uint64(i + 1))
		e[i].s.AttachBootstrap(e[i].info, e[i].info, nil)
	}
	chunk, buf := make([]byte, 256<<10), make([]byte, 1<<20)
	var out, in *Stream
	now := t0
	run := func(until Time, write bool) {
		for now < until {
			next := until
			for i, x := range e {
				x.s.SetNow(now)
				if x.s.NextTimeout() <= now {
					x.s.HandleTimeout(now)
				}
				x.deliver(now, links[1-i], sc)
				if err := x.s.Err(); err != nil {
					t.Fatal(err)
				}
			}
			if out == nil && e[0].s.Established() {
				out, _ = e[0].s.TryOpen(true, nil, nil)
			}
			for write && out != nil {
				if n, err := e[0].s.Write(out, chunk, false); err != nil || n < len(chunk) {
					break
				}
			}
			if in == nil {
				in, _ = e[1].s.TryAccept(true)
			}
			for in != nil {
				if n, _, err := e[1].s.Read(in, buf); err != nil || n == 0 {
					break
				}
			}
			for _, x := range e {
				if err := x.flush(now, sc); err != nil {
					t.Fatal(err)
				}
				next = min(next, x.s.NextTimeout())
				if len(x.out.q) > 0 {
					next = min(next, x.out.q[0].at)
				}
			}
			now = max(now+1, next)
		}
	}
	run(t0.Add(Second), true)
	if r := e[0].s.pipes[0].path().service(now); r.rate < fast/2 {
		t.Fatalf("rate %+v before the change", r)
	}
	run(now.Add(5*Second), false)
	for _, l := range links {
		l.rate, l.delay = slow, 30*Millisecond
	}
	links[0].queueFrom = now
	e[0].s.PathMigrated(0, now)
	run(now.Add(60*Millisecond), true)
	// The initial flight and one record that was larger than its rest.
	if limit := timeAt(2*initialFlight, slow); links[0].maxQueue > limit {
		t.Fatalf("first round queued %v, want at most %v", links[0].maxQueue, limit)
	}
	run(now.Add(Second), true)
	if r := e[0].s.pipes[0].path().service(now); r.rate < slow/2 || r.rate > 2*slow {
		t.Fatalf("rate %+v on a path of %g", r, slow)
	}
}
