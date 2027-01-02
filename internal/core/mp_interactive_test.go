package core

import (
	"bytes"
	"cmp"
	"slices"
	"testing"
	"time"
)

type rrArrival struct {
	to   *Session
	data []byte
	pipe uint64
	at   Time
}

// TestSpreadETAInteractive replays write opportunities on actual core
// sessions. It seeds the estimates at the start of each exchange to replay
// the same short observation window after a collapse. The carrier clock
// models data delivery independently of those estimates. The replay does not
// drive timer callbacks between write opportunities.
func TestSpreadETAInteractive(t *testing.T) {
	cfg := cwMPConfigs()
	for i := range cfg {
		cfg[i].SessionPolicy.Limits.SteadyAttachments = 12
		cfg[i].Policy = PolicySpreadETA
		cfg[i].TraceStreams = true
		cfg[i].Probation = -1
	}
	m := newCWSim(t, cfg, CarrierInfo{Framing: FramingRecords}, Millisecond)
	m.seed([2]uint64{1, 2})
	m.established()
	fast, peer := m.end[0], m.end[1]
	var ids []uint64
	for range 2 {
		ids = append(ids, m.join())
	}
	high, impaired := ids[0], ids[1]
	for _, s := range m.end {
		// The service is the same on every pipe and known throughout.
		s.workProbe = &workProbe{service: func(_ *Pipe, now Time) serviceReading {
			return exactService(now, 2e6, 1)
		}}
	}
	m.run(500*Millisecond, func() bool { return false })

	var arrivals []rrArrival
	transmit := func(s, to *Session, id uint64, delay Duration, rate uint64) {
		b := GetBatch()
		defer PutBatch(b)
		if !s.PollTransmit(id, 0, b, DefaultBatch, m.now) {
			return
		}
		at := m.now.Add(delay)
		for _, rec := range b.Messages() {
			if rate > 0 {
				at = at.Add(timeAt(uint64(len(rec)), float64(rate)))
			}
			arrivals = append(arrivals, rrArrival{to: to, pipe: id, at: at, data: bytes.Clone(rec)})
		}
		s.WriteDone(b, b.Len(), nil, m.now)
		slices.SortStableFunc(arrivals, func(a, b rrArrival) int { return cmp.Compare(a.at, b.at) })
	}
	deliver := func() *Session {
		a := arrivals[0]
		arrivals[0] = rrArrival{}
		arrivals = arrivals[1:]
		m.now = a.at
		receiveMessageTest(a.to, a.pipe, 0, a.data, a.at)
		return a.to
	}
	drain := func(s *Session, kind EventKind, id, offset uint64) (Event, bool) {
		var found Event
		for e, ok := s.PollEvent(); ok; e, ok = s.PollEvent() {
			if e.Kind == kind && e.Stream == id && e.Offset == offset {
				found = e
			}
		}
		return found, found.Kind != 0
	}
	seedEstimates := func(s *Session) {
		s.SetNow(m.now)
		for i, p := range s.pipes {
			rtt := Duration(277+4*i) * Millisecond
			minRTT := rtt
			switch p.id {
			case high:
				rtt, minRTT = 970*Millisecond, 970*Millisecond
			case impaired:
				// The impaired pipe remains in the same active tier.
				rtt, minRTT = 2770*Millisecond, 295*Millisecond
			}
			p.mp.rtt = rttEst{has: true, minV: validity{expires: Never}, min: minRTT, smoothed: rtt}
			p.path().baseD, p.path().baseHas, p.path().fwdHas = minRTT, true, false
			p.path().baseV.adopt(s.now, s.now, testLapse)
			p.path().re.slope.adopt(s.now, s.now, testLapse)
			p.path().re.r, p.path().re.measured = 2e6, true
			p.path().re.hasSample = true
		}
		if !s.pipeUsable(s.pipe(impaired), false) {
			t.Fatal("impaired pipe left the candidate set")
		}
	}
	write := func(s *Session, st *Stream, data []byte) {
		t.Helper()
		if n, err := s.Write(st, data, false); n != len(data) || err != nil {
			t.Fatalf("write %d of %d: %v", n, len(data), err)
		}
	}
	read := func(s *Session, st *Stream, data []byte) int {
		t.Helper()
		n, _, err := s.Read(st, data)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}

	st, err := fast.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	seedEstimates(fast)
	write(fast, st, []byte{1})
	transmit(fast, peer, 0, 138500*Microsecond, 0)
	for len(arrivals) != 0 {
		deliver()
	}
	remote, ok := peer.TryAccept(true)
	if !ok || read(peer, remote, make([]byte, 1)) != 1 {
		t.Fatal("stream did not open")
	}
	id, _ := st.ID()
	drain(fast, 0, 0, 0)
	drain(peer, 0, 0, 0)

	var rtts, gaps []Duration
	for i := range 100 {
		seedEstimates(fast)
		seedEstimates(peer)
		start := m.now
		off := st.snd.sent
		// Two smaller writes before waiting on the response. A slow pipe
		// takes its write opportunity first in 1/16 of the exchanges.
		n := 256 + (i/16)*64
		request := make([]byte, n+32)
		for j := range request {
			request[j] = byte(i + j)
		}
		write(fast, st, request[:n])
		if i%16 == 15 {
			// The high-RTT pipe also gets an opportunity but is never due
			// this prefix, with its current minimum RTT correctly estimated.
			transmit(fast, peer, high, 485*Millisecond, 0)
			transmit(fast, peer, impaired, 1385*Millisecond, 12)
		}
		placement, placed := drain(fast, EvStreamPlaced, id, off)
		secondWrite := start.Add(Millisecond)
		for len(arrivals) != 0 && arrivals[0].at <= secondWrite {
			deliver()
		}
		m.now = secondWrite
		write(fast, st, request[n:])
		transmit(fast, peer, 0, 138500*Microsecond, 0)
		got := make([]byte, len(request))
		var gotN int
		var exposed Event
		// Reply when the stream is readable in full. Control records still
		// in flight stay on the carrier while the exchange continues.
		for gotN < len(got) && len(arrivals) != 0 {
			if deliver() != peer {
				continue
			}
			gotN += read(peer, remote, got[gotN:])
			for e, ok := peer.PollEvent(); ok; e, ok = peer.PollEvent() {
				if e.Stream != id || e.Offset != off {
					continue
				}
				switch e.Kind {
				case EvStreamGapStarted:
					if e.Pipe != 0 || gotN != 0 {
						t.Fatalf("unexpected gap start %+v after reading %d bytes", e, gotN)
					}
					exposed = e
				case EvStreamGapFilled:
					if !placed || placement.Pipe != impaired || e.Pipe != impaired ||
						exposed.Kind != EvStreamGapStarted || e.Wait != e.At.Sub(exposed.At) {
						t.Fatalf("placement %+v, gap start %+v, fill %+v", placement, exposed, e)
					}
					gaps = append(gaps, e.Wait)
				default:
					// Other events of this stream are not part of the replay.
				}
			}
		}
		if gotN != len(request) || !bytes.Equal(got, request) {
			t.Fatalf("request %d: got %d of %d ordered bytes", i, gotN, len(request))
		}
		write(peer, remote, got)
		transmit(peer, fast, 0, 138500*Microsecond, 0)
		gotN = 0
		for gotN < len(got) && len(arrivals) != 0 {
			if deliver() == fast {
				gotN += read(fast, st, got[gotN:])
			}
		}
		if gotN != len(got) || !bytes.Equal(got, request) {
			t.Fatalf("echo %d: invalid response", i)
		}
		drain(fast, 0, 0, 0)
		drain(peer, 0, 0, 0)
		rtts = append(rtts, m.now.Sub(start))
	}
	slices.Sort(rtts)
	slices.Sort(gaps)
	t.Logf("100 RR exchanges: p50=%v p99=%v; gap waits=%v",
		time.Duration(rtts[49]), time.Duration(rtts[98]), gapsAsDurations(gaps))
	if len(gaps) != 0 || rtts[98] != 278*Millisecond {
		t.Fatal("a slow placement delayed an interactive exchange")
	}
	stats := peer.SessionStats()
	if stats.StreamGapsStarted != uint64(len(gaps)) || stats.StreamGapsFilled != uint64(len(gaps)) {
		t.Fatalf("gap counters: started %d, filled %d, read %d", stats.StreamGapsStarted, stats.StreamGapsFilled, len(gaps))
	}
}

func gapsAsDurations(gaps []Duration) []time.Duration {
	out := make([]time.Duration, len(gaps))
	for i, gap := range gaps {
		out[i] = time.Duration(gap)
	}
	return out
}

// Freeze the gate inputs independently of the estimator warmup.
func setSpreadEstimates(s *Session, d *decision, fast *Pipe) {
	d.g.base = s.owdBase()
	s.gateQuality(d.g)
	for i, p := range d.g.pipes {
		eta := 0.054
		if p == fast {
			eta = 0.050
		}
		d.g.quality[i] = pathEstimate{arrival: eta, delay: eta, rate: 1e6}
	}
}

// The full beta margin applies even to a single chunk.
func TestSpreadETAOrderedBudget(t *testing.T) {
	s, g := mpBenchSession(2)
	s.cfg.Policy = PolicySpreadETA
	fast, slow := g.pipes[0], g.pipes[1]
	fast.mp.rtt = rttEst{has: true, minV: validity{expires: Never}, min: 100 * Millisecond, smoothed: 100 * Millisecond}
	slow.mp.rtt = rttEst{has: true, minV: validity{expires: Never}, min: 108 * Millisecond, smoothed: 108 * Millisecond}
	measuredRate(fast, 1e6)
	routingReading(s, slow, 1e6, slow.mp.rtt.min, 0)
	s.conn.sendMax = 1 << 20
	st := &Stream{urgency: 3, incr: true, hasS: true}
	st.snd.maxData = 1 << 20
	for _, x := range []struct {
		want  *Pipe
		ready uint64
	}{{ready: 256, want: slow}, {ready: 256 << 10, want: slow}} {
		st.snd.q.end = x.ready
		s.sched.ensure(st)
		var d decision
		s.newDecision(&d, slow, nil)
		setSpreadEstimates(s, &d, fast)
		if got := s.onPipe(&d, st); got != (x.want == slow) {
			t.Fatalf("%d ready bytes: slow pipe allowed=%v, want pipe %d", x.ready, got, x.want.id)
		}
	}
	// With a 16 KiB chunk, subtracting ETA would need only 4 KB.
	// Subtracting propagation alone needs over 20 KB.
	st.snd.maxData = 12000
	var limited decision
	s.newDecision(&limited, slow, nil)
	setSpreadEstimates(s, &limited, fast)
	if s.onPipe(&limited, st) {
		t.Fatal("BLEST discounted serialization")
	}
	st.snd.maxData = 1 << 20
	for round := uint64(1); round <= 20; round++ {
		slow.path().re.advance(round, round)
		slow.path().setRate(s.now, 12, true)
	}
	var d decision
	s.newDecision(&d, slow, nil)
	if s.onPipe(&d, st) {
		t.Fatal("a measured 12 B/s pipe took bulk data within the same budget")
	}
}

// While a pipe remains active, overdue progress increases its ETA. The
// same ACK-stall deadline still triggers the existing suspicion transition.
func TestSpreadETAAckStall(t *testing.T) {
	cfg := DefaultConfig()
	s, impaired := stallSession(cfg, false, PipeLiveness{})
	fast := capacityExtra(s)
	for i, p := range []*Pipe{impaired, fast} {
		rtt := Duration(100+i) * Millisecond
		p.mp.rtt = rttEst{has: true, minV: validity{expires: Never}, min: rtt, smoothed: rtt}
		measuredRate(p, 1e6)
	}
	s.refreshPathTopology()
	a := impaired.mp
	impaired.out.lanes[0].log.seed(retained{end: 1, sent: a.oldestAt, d: frameDesc{kind: dStream, n: 1}})
	if etaOf(s, impaired) >= etaOf(s, fast) {
		t.Fatal("before ACK delay, the initially faster pipe has a worse ETA")
	}
	s.SetNow(a.tref().Add(s.pto(a) + 10*Millisecond))
	if !s.pipeUsable(impaired, false) || etaOf(s, impaired) <= etaOf(s, fast) {
		t.Fatal("overdue but still active pipe did not receive an ETA penalty")
	}
	due := a.tref().Add(s.tSuspect(impaired))
	s.SetNow(due)
	s.mpHandleTimeout(due)
	if a.out != OutSuspect || s.pipeUsable(impaired, false) {
		t.Fatal("the existing liveness timer did not remove the suspect pipe")
	}
}

func TestSpreadETASingleChunkUsesLevelBacklog(t *testing.T) {
	s, g := mpBenchSession(2)
	s.cfg.Policy = PolicySpreadETA
	fast, slow := g.pipes[0], g.pipes[1]
	routingReading(s, fast, 1e6, 100*Millisecond, 0)
	routingReading(s, slow, 1e6, 108*Millisecond, 0)
	s.conn.sendMax = 1 << 20
	bulk := &Stream{hasS: true, urgency: 3, incr: false}
	bulk.snd.q.end, bulk.snd.maxData = 256<<10, 1<<20
	s.sched.ensure(bulk)
	rr := &Stream{hasS: true, urgency: 3, incr: true}
	rr.snd.q.end, rr.snd.maxData = 64, 1<<20
	s.sched.ensure(rr)
	var d decision
	s.newDecision(&d, slow, nil)
	fast.mp.rtt.min = 100 * Millisecond
	slow.mp.rtt.min = 108 * Millisecond
	setSpreadEstimates(s, &d, fast)
	if !s.onPipe(&d, rr) || !s.onPipe(&d, bulk) {
		t.Fatal("eligible short tail or bulk blocked")
	}
}

func TestSpreadETAQueuesAndACKDelayHaveOneAccountingEntry(t *testing.T) {
	s, p := statsMP()
	s.ack = newAckState(s)
	s.SetNow(Time(Second))
	observePath(s, p, 100*Millisecond, 1e6)
	p.mp.quality.rtt, p.mp.quality.hasRTT = 200*Millisecond, true
	p.path().baseD = 100 * Millisecond
	p.mp.rtt.rttvar = 0

	got := s.estimate(p, s.owdBase(), 50_000)
	if got.arrival != .1 {
		t.Fatalf("RTT and queue overlap counted twice: %.6f", got.arrival)
	}
	s.ack.peerDelay = 10 * Millisecond
	if again := s.estimate(p, s.owdBase(), 50_000); again != got {
		t.Fatal("ETA subtracted ACK delay from an already adjusted observation")
	}
	s.SetNow(Time(5 * Second))
	routingReading(s, p, 1e6, 100*Millisecond, 0)
	if idle := s.estimate(p, s.owdBase(), 50_000); idle.arrival != got.arrival {
		t.Fatal("idle time counted as unacknowledged data")
	}
	p.out.lanes[0].log.seed(retained{end: 1, sent: Time(Second), d: frameDesc{kind: dStream, n: 1}})
	if pending := s.estimate(p, s.owdBase(), 50_000); pending.arrival <= got.arrival {
		t.Fatal("pending data with no ACK made no difference")
	}
}

func TestStreamSpreadETAUsesTierSnapshot(t *testing.T) {
	s, _ := mpBenchSession(3)
	s.cfg.Policy = PolicySessionAffinity
	s.cfg.OverflowDelay = Second
	s.SetNow(Time(Second))
	s.pipes[2].mp.sendPrio = new(uint64(1))
	for _, p := range s.pipes {
		routingReading(s, p, 1000, 100*Millisecond, 0)
		p.mp.quality.advice = PathQualityLocalStall // advice does not set the service rate
	}
	s.conn.sendMax = 1 << 20
	st := &Stream{hasS: true}
	st.snd.maxData, st.snd.q.end = 4096, 4096
	s.sched.ensure(st)
	s.SetStreamPolicy(st, PolicySpreadETA, false)
	g := s.buildGate(&gate{})
	if g == nil {
		t.Fatal("no gate for a multipath session")
	}
	if g.tiers[0].r != s.serviceOf(s.pipes[0], s.now).rate+s.serviceOf(s.pipes[1], s.now).rate || g.last != 1 {
		t.Fatalf("stream ETA override did not drive tier overflow: %+v", g.tiers)
	}
}

func TestSustainedRefill(t *testing.T) {
	s, g := mpBenchSession(2)
	if g == nil {
		t.Fatal("no usable pipe")
	}
	const size = 4 << 20
	s.cfg.SendBuffer = size
	for _, p := range g.pipes {
		p.mp.rtt = rttEst{has: true, minV: validity{expires: Never}, min: 70 * Millisecond, smoothed: 70 * Millisecond}
		measuredRate(p, 125e6)
	}
	st := &Stream{hasS: true}
	sp := &st.snd
	sp.q.end = size
	sp.pending = 1
	s.WaitWrite(st)
	s.noteWrite(st, 0)
	for range 10 {
		s.noteWrite(st, 0)
	}
	if s.expectedBytes(st) != size+1 {
		t.Fatal("prediction without progress")
	}
	for i := 1; i <= 2; i++ {
		s.now = s.now.Add(4 * Millisecond)
		s.advanceFlight(st, sp.sent+500000)
		sp.q.end += 500000
		s.syncUnsent(st)
		s.noteWrite(st, 500000)
		if i == 1 && s.expectedBytes(st) != size+1 {
			t.Fatal("one refill")
		}
	}
	t.Logf("queue %d demand %d", st.unsent(), s.expectedBytes(st))
	if s.expectedBytes(st) != size+1000000 {
		t.Fatal("refill prediction")
	}
	s.EndWaitWrite(st)
	if s.expectedBytes(st) != size {
		t.Fatal("stale demand")
	}
}

// A rejected opportunity never reaches chunkSent, and probes never send
// at all. Both reuse storage but must see the new backlog and sharers.
func TestSpreadETARefreshAfterRejection(t *testing.T) {
	for _, probe := range []bool{false, true} {
		s, slow := statsMP()
		s.cfg.Policy = PolicySpreadETA
		s.conn.sendMax = 8 << 20
		s.workProbe = &workProbe{}
		routingReading(s, s.pipes[0], 80e6, 70*Millisecond, 0)
		routingReading(s, slow, 35e6, 90*Millisecond, 0)
		st := &Stream{urgency: 3, incr: true, hasS: true}
		st.snd.maxData, st.snd.q.end = 4<<20, uint64(s.cfg.SpreadChunk)
		s.sched.ensure(st)
		var d decision
		allowed := func() bool {
			s.newDecision(&d, slow, nil)
			d.probe = probe
			return s.onPipe(&d, st)
		}
		if allowed() || s.workProbe.ecfRejected != 1 {
			t.Fatal("one chunk should wait for the fast pipe")
		}
		st.snd.q.end = 1 << 20
		if !allowed() {
			t.Fatalf("probe=%v: ECF ignored refill after rejection", probe)
		}

		// F is about 1.64 MB. One stream cannot cover it, two can.
		st.snd.maxData = 1 << 20
		if allowed() || s.workProbe.blestRejected != 1 {
			t.Fatal("one stream must cover all the credit")
		}
		other := &Stream{urgency: 3, incr: true, hasS: true}
		other.snd.maxData, other.snd.q.end = 1<<20, 1<<20
		s.sched.ensure(other)
		if !allowed() {
			t.Fatalf("probe=%v: BLEST ignored new sharer", probe)
		}
		s.sched.remove(other)
		if allowed() {
			t.Fatalf("probe=%v: BLEST counted departed sharer", probe)
		}
	}
}

func TestSpreadETACredit(t *testing.T) {
	s, slow := statsMP()
	s.cfg.Policy = PolicySpreadETA
	s.workProbe = &workProbe{}
	for i, minimum := range []Duration{2 * Millisecond, 5 * Millisecond} {
		p := s.pipes[i]
		p.mp.rtt = rttEst{has: true, minV: validity{expires: Never}, min: minimum, smoothed: minimum + 14*Millisecond}
		setBase(p, s.now, minimum)
		measuredRate(p, 125e6)
	}
	const credit = 8 << 20
	st := &Stream{urgency: 3, incr: true, hasS: true}
	s.conn.sendMax, st.snd.maxData = credit, credit
	st.snd.q.end = 4 << 20
	s.sched.ensure(st)
	check := func(name string, want bool) {
		t.Helper()
		var d decision
		s.newDecision(&d, slow, nil)
		before := s.workProbe.blestRejected
		got := s.onPipe(&d, st)
		if got != want || s.workProbe.blestRejected-before != b2i(!want) {
			t.Fatalf("%s: admitted=%v, want %v, probe %+v", name, got, want, s.workProbe)
		}
	}

	// The fast pipe can send 2141384 B while the chunk travels.
	check("common 14 ms", true)
	st.snd.q.end = uint64(s.cfg.SpreadChunk)
	check("absolute ETA for ECF at the tail", true)
	st.snd.q.end = 4 << 20
	s.conn.sendMax = 2e6
	check("session credit", false)
	s.conn.sendMax, st.snd.maxData = credit, 2e6
	check("stream credit", false)
	st.snd.maxData = credit
}

func TestSpreadETAResidual(t *testing.T) {
	s, p := statsMP()
	s.ack = newAckState(s)
	s.ack.peerDelay = 25 * Millisecond
	s.now = Time(4 * Second)
	fast := s.pipes[0]
	for _, q := range s.pipes {
		observePath(s, q, 277*Millisecond, 2e6)
	}
	p.mp.rtt.min, p.mp.rtt.smoothed = 295*Millisecond, 2770*Millisecond
	p.path().baseD = p.mp.rtt.min
	check := func(queue float64, arrival, delay Duration) {
		t.Helper()
		e := s.estimate(p, s.owdBase(), queue)
		if Duration(e.arrival*1e9+.5) != arrival || Duration(e.delay*1e9+.5) != delay {
			t.Fatalf("queue %g arrival %.9f T %.9f", queue, e.arrival, e.delay)
		}
	}
	check(0, 2631500*Microsecond, 2631500*Microsecond)
	check(2e6, 2631500*Microsecond, 1631500*Microsecond)
	check(6e6, 3156500*Microsecond, 156500*Microsecond)
	p.mp.rtt = fast.mp.rtt
	p.mp.baseD = fast.mp.baseD
	s.conn.sendMax = 1 << 30
	x := p.out.lanes[0]
	y := &outLane{lane: 1}
	p.out.lanes = append(p.out.lanes, y)
	x.log.seed(retained{end: 1, d: frameDesc{kind: dMaxData}})
	check(0, 138500*Microsecond, 138500*Microsecond)
	for i, l := range []*outLane{y, x} {
		l.log.seed(retained{sent: Time(Duration(i+1) * Second), end: 2, d: frameDesc{kind: dStream, n: 10}})
	}
	check(0, 2836500*Microsecond, 2836500*Microsecond)
	s.ackLog(y, 2)
	check(0, 1836500*Microsecond, 1836500*Microsecond)
	p.mp.noSample, p.mp.noSampleAt = true, Time(2*Second)
	check(0, 138500*Microsecond, 138500*Microsecond)
	s.ackLog(x, 2)
	p.mp.noSample = false
	check(0, 138500*Microsecond, 138500*Microsecond)
}

func TestRoundRobinLazyEstimate(t *testing.T) {
	s, g := mpBenchSession(2)
	s.cfg.Policy = PolicySpreadRoundRobin
	var d decision
	s.newDecision(&d, g.pipes[0], nil)
	st := &Stream{hasS: true}
	st.snd.q.end, st.snd.maxData = 1<<20, 1<<20
	if !s.onPipe(&d, st) || len(d.g.quality) != 0 {
		t.Fatal("round robin should only need weights")
	}
	s.cfg.Policy = PolicySpreadETA
	s.onPipe(&d, st)
	if len(d.g.quality) != 2 {
		t.Fatal("ETA placement did not populate the snapshot")
	}
}
