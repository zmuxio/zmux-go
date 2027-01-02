package core

import (
	"math"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go/internal/join"
	"github.com/zmuxio/zmux-go/internal/wire"
)

// pathSim is a pipe of rate bytes/s and round trip rtt paced by the
// limiter: each millisecond the sender sends what the limiter allows (it
// always has data), the path delivers at its rate, and the peer
// acknowledges what arrived one way back later.
type pathSim struct {
	link         *randomCarrier
	oracle, bare uint64

	oracleRate              float64
	lim                     *limiter
	s                       *Session
	arrivals                []simArrival
	now                     Time
	rate                    float64
	delay                   Duration // round trip
	sent                    uint64
	acked                   uint64
	offline                 Time
	busy                    Time // the path has delivered everything sent by then
	reverseBusy             Time // reports wait behind data on the return path
	coalesce, timed, paused bool
	pending                 []simArrival
	received, reported      uint64
	first, latest           Time
	jitter                  simLink
}

type simArrival struct {
	done       Time
	lag        Duration
	at         Time
	pos        uint64
	hold       Duration
	receivedAt Time
}

func newPathSim(rate float64, rtt Duration) *pathSim {
	p := &pathSim{rate: rate, delay: rtt, now: Time(Second)}
	p.s = capacitySession()
	p.s.now = p.now
	p.s.ack = newAckState(p.s)
	p.lim = p.s.limiterOf(p.s.pipes[0])
	return p
}

func (p *pathSim) step() {
	p.now = p.now.Add(Millisecond)
	now := p.now
	if p.link != nil {
		p.link.step(now)
	}
	var ack uint64
	var hold Duration
	var receivedAt Time
	if p.coalesce || p.timed || p.jitter.jitter > 0 {
		for len(p.arrivals) > 0 && p.arrivals[0].at <= now {
			if p.received == p.reported {
				p.first = now
			}
			p.received, p.latest = p.arrivals[0].pos, now
			p.arrivals = p.arrivals[1:]
		}
		if p.received > p.reported && (!p.coalesce || p.received-p.reported >= defaultAckThreshold || now.Sub(p.first) >= 25*Millisecond) {
			out := max(now, p.reverseBusy).Add(p.delay/2 + p.jitter.extra() - p.jitter.jitter/2)
			if p.link != nil {
				out = out.Add(p.link.reverseDelay)
				if k := len(p.pending); k > 0 {
					out = max(out, p.pending[k-1].at)
				}
			}
			p.pending = append(p.pending, simArrival{at: out, pos: p.received, hold: now.Sub(p.latest), receivedAt: p.latest})
			p.reported = p.received
		}
		for len(p.pending) > 0 && p.pending[0].at <= now {
			ack, hold, receivedAt = p.pending[0].pos, p.pending[0].hold, p.pending[0].receivedAt
			p.pending = p.pending[1:]
		}
	} else {
		for len(p.arrivals) > 0 && p.arrivals[0].at.Add(p.delay/2) <= now {
			ack = p.arrivals[0].pos
			p.arrivals = p.arrivals[1:]
		}
	}
	if p.bare > 0 {
		p.acked = max(p.acked, ack)
		for p.sent-p.acked < p.bare {
			p.transmit(16 << 10)
		}
		return
	}
	if p.oracle > 0 {
		p.acked = max(p.acked, ack)
		if used := p.sent - p.acked; used < p.oracle {
			n := min(p.oracle-used, uint64(2<<20))
			if p.oracleRate > 0 {
				// Keep the same credit bucket and handoff granularity
				// when only the measurements are supplied by the oracle.
				c := uint64(p.s.cfg.SpreadChunk)
				quantum := max(float64(c), p.oracleRate*float64(max(limGranularity, p.lim.jitter))/1e9)
				token := min(p.lim.tokens+p.oracleRate*float64(now.Sub(p.lim.refilled))/1e9, quantum)
				if token < 1 {
					return
				}
				n = min(n, ((uint64(token)-1)/c+1)*c)
				if used == 0 {
					n = min(n, max(c, bytesAt(p.oracleRate, limGranularity)))
				}
				p.lim.tokens, p.lim.hasTokens, p.lim.refilled = token-float64(max(n, 3)), true, now
			}
			p.transmit(max(n, 3))
		}
		return
	}
	s := p.s
	s.now = now
	q := s.pipes[0]
	ol := q.out.lanes[0]
	if ack > p.acked {
		p.acked = ack
		ol.acked = ack
		s.ack.timed = p.timed
		s.ack.ackTime = uint64(receivedAt.Add(hold)) / uint64(Microsecond)
		s.ack.advanced(q, ol, wire.AckEntry{Position: ack, Delay: uint64(hold / Microsecond)}, now)
	}
	s.paceTimeout(now)
	if p.paused {
		q.path().re.appLimited(q.out.snd.so)
		return
	}
	if room := s.paceRoom(q); room > 0 && !p.lim.held {
		n := min(uint64(room), 2<<20)
		limiterLaneSend(s, q, ol, n)
		p.transmit(n)
	}
	q.path().re.blocked()
}

func (p *pathSim) transmit(n uint64) {
	p.sent += n
	if p.link != nil {
		return
	}
	start := maxT(p.busy, p.now)
	done := start.Add(timeAt(n, p.rate))
	p.busy = done
	lag := p.delay/2 + p.jitter.extra() - p.jitter.jitter/2
	p.arrivals = append(p.arrivals, simArrival{at: done.Add(lag), done: done, lag: lag, pos: p.sent})
}

// Reprice only unfinished service. Bytes already on the propagation
// leg keep their delivery time. During a blackout the service clock stops.
func (p *pathSim) change(rate float64, outage Duration) {
	from := max(p.now, p.offline)
	p.offline = max(p.offline, p.now.Add(outage))
	start := max(p.now, p.offline)
	finish := func(d Time) Time {
		if d <= from {
			return d
		}
		return start.Add(Duration(float64(d.Sub(from)) * p.rate / rate))
	}
	p.busy = max(p.offline, finish(p.busy))
	var last Time
	for i := range p.arrivals {
		a := &p.arrivals[i]
		if a.done > from {
			a.done = finish(a.done)
			a.at = a.done.Add(a.lag)
		}
		a.at = max(last, p.offline, a.at)
		last = a.at
	}
	for i := range p.pending {
		p.pending[i].at = max(p.pending[i].at, p.offline)
	}
	p.rate = rate
}

func (p *pathSim) queue() Duration { return max(p.busy.Sub(p.now), 0) }

func (p *pathSim) run(d Duration) uint64 {
	start := p.acked
	for range int(d / Millisecond) {
		p.step()
	}
	return p.acked - start
}

func TestLimiterStartupEndsAndQueueStaysSmall(t *testing.T) {
	// 100 Mbit/s x 10 ms behind a carrier that hides any buffer.
	p := newPathSim(12.5e6, 10*Millisecond)
	p.run(2 * Second)
	if v, m := slopeReading(p.lim.pathState, p.now); !m.known || v <= 0 {
		t.Fatalf("no service after 2 s: %g %+v", v, m)
	}
	got := float64(p.run(2*Second)) * 8 / 2 / 1e6
	if got < 90 {
		t.Fatalf("%.1f Mbit/s", got)
	}
	var worst Duration
	for range 1000 {
		p.step()
		worst = max(worst, p.queue())
	}
	if worst >= 25*Millisecond {
		t.Fatalf("queue %v", worst)
	}
}

func TestLimiterRateDropBoundedWithinProbe(t *testing.T) {
	// 100 Mbit/s x 100 ms, then 20 Mbit/s.
	p := newPathSim(12.5e6, 100*Millisecond)
	p.run(15 * Second)
	p.change(2.5e6, 0)
	p.run(2500 * Millisecond)
	var worst Duration
	for range 2500 {
		p.step()
		worst = max(worst, p.queue())
	}
	if worst >= 300*Millisecond {
		t.Fatalf("queue %v", worst)
	}
	if got := float64(p.run(5*Second)) * 8 / 5 / 1e6; got < 17 {
		t.Fatalf("%.1f Mbit/s", got)
	}
}

func TestLimiterDelayRiseIsLearnt(t *testing.T) {
	// 10 Mbit/s whose round trip rises from 10 to 300 ms.
	p := newPathSim(1.25e6, 10*Millisecond)
	p.run(5 * Second)
	p.delay = 300 * Millisecond
	p.run(5 * Second)
	if !p.lim.baseHas || p.lim.baseD < 250*Millisecond {
		t.Fatalf("base %v", p.lim.baseD)
	}
	if v, m := slopeReading(p.lim.pathState, p.now); !m.known || v < 1e6 {
		t.Fatal("lost service on delay rise", v, m)
	}
	if got := float64(p.run(5*Second)) * 8 / 5 / 1e6; got < 8.5 {
		t.Fatalf("%.1f Mbit/s", got)
	}
}

func TestLimiterPacingQuantum(t *testing.T) {
	s := capacitySession()
	s.ack = newAckState(s)
	s.now = Time(Second)
	p := s.pipes[0]
	l := nonNil(s.limiterOf(p))
	l.setRate(s.now, 1.25e9, true)
	l.roundTrip(s.now, 10*Millisecond, 0, false)
	s.now = s.now.Add(30 * Millisecond)
	room := s.paceRoom(p)
	// A tick of service at the gain of a start, in whole chunks.
	tick, chunk := int64(startupGain*1.25e9/1000), int64(s.cfg.SpreadChunk)
	if room < tick || room > tick+chunk {
		t.Fatal(room)
	}
	limiterLaneSend(s, p, p.out.lanes[0], uint64(room))
	if !l.held || l.release != s.now.Add(limGranularity) {
		t.Fatal(l.held, l.release.Sub(s.now))
	}
}

// recoveryLimit is how long a path whose round trip changes may take to carry
// its rate again. Up to tenfold is common when a route changes. Beyond it only
// has to end.
func recoveryLimit(from, to Duration) Duration {
	if max(from, to) > 10*min(from, to) {
		return 30 * Second
	}
	return max(5*Second, 40*to)
}

// recovers reports whether the delivery over a round trip reaches 90 % of the
// rate in time.
func (p *pathSim) recovers(limit Duration) bool {
	span := max(p.delay, 50*Millisecond)
	for from := p.now; p.now.Sub(from) < limit; {
		if float64(p.run(span))*1e9 >= .9*p.rate*float64(span) {
			return true
		}
	}
	return false
}

// Exercise both a path already carrying bulk data and one where a
// short exchange supplied only a delay, with no service rate. Give
// each direction independent jitter in [-1,1) ms, preserving order.
func TestLimiterBaseRise(t *testing.T) {
	skipUnderRace(t)
	ms := Millisecond
	for _, rate := range []float64{1.25e6, 5e6, 25e6, 125e6} {
		for _, d := range [][2]Duration{{ms / 10, 5 * ms}, {ms / 10, 15 * ms}, {ms / 10, 30 * ms}, {ms / 10, 50 * ms}, {ms / 10, 150 * ms},
			{5 * ms, 15 * ms}, {5 * ms, 30 * ms}, {5 * ms, 50 * ms}, {5 * ms, 150 * ms},
			{10 * ms, 15 * ms}, {10 * ms, 30 * ms}, {10 * ms, 50 * ms}, {10 * ms, 150 * ms}, {60 * ms, 600 * ms}, {100 * ms, 300 * ms}} {
			for flags := range 16 {
				for _, initial := range []float64{initialRate, 125e6, 1e5} {
					checkBaseRise(t, rate, initial, d[0], d[1], flags)
				}
			}
		}
	}
}

func checkBaseRise(t *testing.T, rate, initial float64, from, to Duration, flags int) {
	t.Helper()
	coalesce, timed, bulk := flags&1 != 0, flags&2 != 0, flags&4 != 0
	var jitter Duration
	if flags&8 != 0 {
		jitter = 2 * Millisecond
	}
	p := newPathSim(rate, from)
	p.lim.setRate(p.now, initial, false)
	p.coalesce, p.timed = coalesce, timed
	if bulk {
		p.run(3 * Second)
	} else {
		p.lim.baseD, p.lim.baseHas = from, true
		*p.s.pipes[0].rtt() = rttEst{smoothed: max(from, Millisecond), rttvar: Millisecond}
		if timed {
			p.lim.fwdHas = true
			p.lim.fwdMin = from / 2 / Microsecond
		}
	}
	p.jitter.jitter, p.jitter.rnd = jitter, 123
	p.delay = to
	limit := recoveryLimit(from, to)
	if !timed && !bulk {
		// The rate is unknown as well, and no slope shows the room left.
		limit = max(limit, 40*Second)
	}
	if !p.recovers(limit) {
		t.Errorf("initial %g %.0f Mbit/s %v to %v bulk=%t timed=%t coalesced=%t jitter=%v: base %v", initial, rate/125000, time.Duration(from), time.Duration(to), bulk, timed, coalesce, time.Duration(jitter), time.Duration(p.lim.baseD))
	}
}

// An optimistic initial pace serializes the first burst slowly. The
// measured base can then be just over half the new RTT, so pressure
// above twice the base alone cannot detect the undersized cap.
func TestLimiterRiseAfterFastStart(t *testing.T) {
	for _, initial := range []float64{1e5, 125e6} {
		p := newPathSim(25e6, 10*Millisecond)
		p.lim.setRate(p.now, initial, false)
		p.coalesce = true
		p.run(3 * Second)
		p.delay = 50 * Millisecond
		p.run(5 * Second)
		if got := float64(p.run(5*Second)) / (5 * p.rate); got < 0.95 {
			t.Fatalf("initial %.0f B/s: %.2f%%, base %v", initial, 100*got, time.Duration(p.lim.baseD))
		}
	}
}

func TestLimiterPingBeforeTimedBulk(t *testing.T) {
	for _, initial := range []float64{1e5, 125e6} {
		p := newPathSim(125e6, 150*Millisecond)
		p.coalesce, p.timed = true, true
		p.lim.setRate(p.now, initial, false)
		p.s.pacePing(100 * Microsecond)
		if !p.recovers(recoveryLimit(100*Microsecond, p.delay)) || p.lim.baseD < p.delay {
			t.Fatalf("initial %.0f B/s: rate %.1f MB/s, base %v", initial, p.lim.re.value()/1e6, time.Duration(p.lim.baseD))
		}
	}
}

func TestLimiterRepeatedChanges(t *testing.T) {
	for _, timed := range []bool{false, true} {
		p := newPathSim(25e6, 5*Millisecond)
		p.timed, p.coalesce = timed, true
		p.run(3 * Second)
		for _, ms := range []Duration{150, 5, 30, 5, 150} {
			from := p.delay
			p.delay = ms * Millisecond
			if !p.recovers(recoveryLimit(from, p.delay)) {
				t.Fatalf("timed %t, RTT %d ms: base %v", timed, ms, time.Duration(p.lim.baseD))
			}
			// Our own queue can hide a shorter path for baseSpan. A longer
			// probe that is due then starts the next one.
			p.run(2 * baseSpan)
			if ms == 5 && p.lim.baseD >= 15*Millisecond {
				t.Fatalf("base did not fall: %v", time.Duration(p.lim.baseD))
			}
		}
	}
}

// Resume a full pipe after all outstanding data has arrived. Count at
// the receiver so the first window includes one propagation delay.
func TestLimiterIdleResume(t *testing.T) {
	for _, ms := range []Duration{20, 100, 200} {
		for _, gap := range []Duration{12, 60, 600} {
			for _, mbps := range []float64{10, 100, 1000} {
				checkIdleResume(t, ms*Millisecond, gap*Second, mbps*125000)
			}
		}
	}
}

func checkIdleResume(t *testing.T, rtt, idle Duration, rate float64) {
	t.Helper()
	p := newPathSim(12.5e6, rtt)
	p.coalesce, p.timed = true, true
	p.run(5 * Second)
	p.paused = true
	for range 2000 {
		if p.sent == p.acked {
			break
		}
		p.step()
	}
	if p.sent != p.acked {
		t.Fatal("pipe did not drain before idle")
	}
	p.paused = false
	p.now = p.now.Add(idle)
	p.change(rate, 0)
	if r, m := slopeReading(p.lim.pathState, p.now); m.known || r != 0 {
		t.Fatal("expired reading", r, m)
	}
	start := p.received
	var peak, at, after Duration
	var first float64
	for elapsed := Millisecond; elapsed <= 3*Second; elapsed += Millisecond {
		p.step()
		q := p.queue()
		if q > peak {
			peak, at = q, elapsed
		}
		if elapsed == at+rtt {
			after = q
		}
		if elapsed == Second {
			first = float64(p.received-start) / rate
		}
	}
	got := float64(p.received-start) / (3 * rate)
	minFirst, minThree := 0.80, 0.90
	if rate > 12.5e6 {
		minFirst, minThree = 0.15, 0.68
	}
	if first < minFirst || got < minThree || rate < 12.5e6 && (at >= 3*rtt || after >= peak) {
		t.Fatalf("RTT %v idle %v %.0f Mbit/s: %.1f%% in 1s, %.1f%% in 3s, peak %v at %v, one RTT later %v", time.Duration(rtt), time.Duration(idle), rate/125000, first*100, got*100, time.Duration(peak), time.Duration(at), time.Duration(after))
	}
}

// The path can change during a pause. Behind the old round trip the window
// must not hold the rate down until the next regular probe.
func TestLimiterIdleChange(t *testing.T) {
	for _, to := range []Duration{2 * Millisecond, 30 * Millisecond, 100 * Millisecond, 200 * Millisecond} {
		for _, mbps := range []float64{10, 20, 100} {
			p := newPathSim(12.5e6, 10*Millisecond)
			p.lim.unpaced = true
			p.coalesce, p.timed = true, true
			p.run(5 * Second)
			p.paused = true
			for range 2000 {
				if p.sent == p.acked {
					break
				}
				p.step()
			}
			p.paused = false
			p.now = p.now.Add(27 * Second)
			p.change(mbps*125000, 0)
			p.delay = to
			// A start, a probe and the rise after it.
			p.run(2*Second + 10*to)
			if got := float64(p.run(Second)) / p.rate; got < .9 {
				t.Errorf("%v %.0f Mbit/s: %.1f%%, base %v", time.Duration(to), mbps, got*100, time.Duration(p.lim.baseD))
			}
		}
	}
}

// An outage stretches the smoothed round trip, and the path may return another.
// Neither the time of our own bytes nor that of the outage may widen the window
// after the probe, whatever was under way when the outage began.
func TestLimiterChangedAfterOutage(t *testing.T) {
	skipUnderRace(t)
	for _, after := range []struct {
		rate  float64
		delay Duration
	}{{625000, 30 * Millisecond}, {10e6, 30 * Millisecond}, {2.5e6, 100 * Millisecond}} {
		for flags := range 4 {
			// A round trip and the wait for a report.
			for phase := range 55 {
				p := newPathSim(2.5e6, 30*Millisecond)
				p.lim.unpaced = flags&1 != 0
				p.coalesce, p.timed = true, flags&2 != 0
				p.run(5*Second + Duration(phase)*Millisecond)
				p.change(after.rate, 8*Second)
				p.delay = after.delay
				p.run(8 * Second)
				for range 10000 {
					if p.lim.mode == limProbe && !p.lim.pr.half {
						break
					}
					p.step()
				}
				p.run(Second)
				var peak Duration
				start := p.acked
				for range 5000 {
					p.step()
					peak = max(peak, p.queue())
				}
				// The window holds two round trips and at most one more of the
				// way back. Each of two reports may cover a threshold.
				limit := 3*p.delay + 2*timeAt(defaultAckThreshold, p.rate)
				share := float64(p.acked-start) / (5 * p.rate)
				if after.delay > 30*Millisecond && flags == 3 {
					// Known: the way back still holds the outage here in about
					// half of the phases, and a queue of 2 s passes once.
					limit = max(limit, 2*Second)
				}
				if peak > limit || share < .8 {
					t.Errorf("%.0f Mbit/s %v flags %d phase %d: queue %v, want at most %v; %.1f%%", p.rate/125000, time.Duration(p.delay), flags, phase, time.Duration(peak), time.Duration(limit), share*100)
				}
			}
		}
	}
}

// Every long pause may question the reference once. On a path that stays as it
// was that must not slow down the transfers between the pauses.
func TestLimiterRepeatedPauses(t *testing.T) {
	const rounds = 20
	for _, rtt := range []Duration{Millisecond, 10 * Millisecond, 100 * Millisecond, 300 * Millisecond} {
		for flags := range 4 {
			p := newPathSim(12.5e6, rtt)
			p.lim.unpaced = flags&1 != 0
			p.coalesce, p.timed = true, flags&2 != 0
			p.run(5 * Second)
			var probes int
			least := uint64(math.MaxUint64)
			for range rounds {
				p.paused = true
				for range 2000 {
					if p.sent == p.acked {
						break
					}
					p.step()
				}
				p.now, p.paused = p.now.Add(15*Second), false
				start, was := p.acked, false
				for range 3000 {
					p.step()
					is := p.lim.mode == limProbe && !p.lim.pr.half
					if is && !was {
						probes++
					}
					was = is
				}
				least = min(least, p.acked-start)
			}
			share := float64(least) / (3 * p.rate)
			// The first round trip, three without growth and the probe.
			want := 1 - float64(5*rtt+probeMin)/float64(3*Second)
			if probes > rounds || share < want {
				t.Errorf("RTT %v flags %d: %d probes in %d rounds, least %.1f%%, want %.1f%%", time.Duration(rtt), flags, probes, rounds, share*100, want*100)
			}
		}
	}
}

// Exercise the actual PIPE_ACK input. The transport RTT minimum may
// include a fixed receiver wait even though the limiter can remove it.
func TestLimiterPeerDelay(t *testing.T) {
	for _, timed := range []bool{false, true} {
		s := capacitySession()
		s.ack = newAckState(s)
		s.ack.timed = timed
		p := s.pipes[0]
		ol := p.out.lanes[0]
		ps := &p.out.snd
		l := nonNil(s.limiterOf(p))
		ack := func(i uint64, elapsed Duration) {
			sent := s.now
			s.now = sent.Add(elapsed)
			ps.so, ol.pos, ol.acked, ps.elicitEnd = i, i, i, i
			ps.samples.push(sample{end: i, sent: sent, lead: 1, drained: true})
			s.ack.ackTime = uint64(sent.Sub(s.start)/Microsecond) + 25000
			s.ack.advanced(p, ol, wire.AckEntry{Position: i, Delay: 20000}, s.now)
		}
		for i := uint64(1); i <= 50; i++ {
			ack(i, 30*Millisecond)
		}
		// The peer's wait comes off a round trip only as far as the least one
		// shows that not all of them included it.
		if l.baseD != 30*Millisecond || p.rtt().min != 30*Millisecond || timed && l.fwdMin != 5000 {
			t.Fatalf("timed %t base %v transport min %v forward %d", timed, l.baseD, p.rtt().min, l.fwdMin)
		}
		ack(51, 55*Millisecond)
		if l.baseD != 30*Millisecond {
			t.Fatalf("base %v", l.baseD)
		}
		ack(52, 19*Millisecond)
		if l.baseD != 19*Millisecond || ps.cum != 52 {
			t.Fatalf("base %v cumulative %d", l.baseD, ps.cum)
		}
	}
}

// Feed the real send-order mapping and PIPE_ACK handler. The carrier
// delivers records in order within a lane but independently across lanes.
func limiterLaneSend(s *Session, p *Pipe, ol *outLane, n uint64) {
	b := Batch{pos: n, recs: []recMark{{size: int(n) - 2, paced: uint32(n - 2), eliciting: true}}}
	w := recWriter{b: &b}
	w.elicEnd, w.anyElic, w.newData = int(n), true, true
	start := ol.pos
	ol.pos += n
	ol.elicitPos = ol.pos
	s.ack.onSent(p, ol, start, &w, s.now, 0)
	s.paceSent(p, &b)
}

func limiterLaneAck(s *Session, p *Pipe, ol *outLane, pos uint64) {
	ol.acked = pos
	s.ack.advanced(p, ol, wire.AckEntry{PipeID: p.id, Lane: ol.lane, Position: pos}, s.now)
}

func TestLimiterLaneGap(t *testing.T) {
	for _, multiple := range []bool{false, true} {
		s := capacitySession()
		if multiple {
			s = capacityMP()
			s.prepareAdditional()
			capacityExtra(s)
			s.feat.Multipath = true
		}
		s.ack = newAckState(s)
		s.feat.LanesOut = true
		s.peer.MaxLanes = 4
		s.now = Time(Second)
		for _, p := range s.pipes {
			l := s.limiterOf(p)
			var gen uint64
			if p.mp != nil {
				p.mp.mode = join.Trusted
				gen = p.mp.health.send.generation
			}
			for i := uint64(1); i <= 3; i++ {
				id, ok := s.LaneOpened(p.id, CarrierInfo{Lanes: true}, nil)
				if !ok || id != i {
					t.Fatalf("opening lane %d of pipe %d", i, p.id)
				}
				ol := p.out.lanes[i]
				if i == 3 {
					s.laneRefused(p, ol)
				} else {
					ol.pos = 20
					limiterLaneAck(s, p, ol, ol.pos)
				}
			}
			if p.out.snd.lim != l || p.out.snd.cum != 0 || p.mp != nil && gen != p.mp.health.send.generation {
				t.Fatal("lane changed the attachment")
			}
			// Establish a 1 MB/s pipe, then lose a record on lane 1.
			ps := &p.out.snd
			a := p.out.lanes[1]
			limiterLaneSend(s, p, a, 10000)
			s.now = s.now.Add(10 * Millisecond)
			limiterLaneAck(s, p, a, a.pos)
			l.setRate(s.now, 1e6, true)
			l.roundTrip(s.now, 10*Millisecond, 0, false)
			limiterLaneSend(s, p, a, 4000)
			if ps.cum != 10000 || l.baseD != 10*Millisecond {
				t.Fatalf("initial ACK on pipe %d: %d %d", p.id, ps.cum, l.baseD)
			}
		}
		for range 9 {
			s.now = s.now.Add(10 * Millisecond)
			for _, p := range s.pipes {
				limiterLaneSend(s, p, p.out.lanes[2], 10000)
			}
		}
		s.now = s.now.Add(30 * Millisecond)
		s.paceTimeout(s.now)
		for _, p := range s.pipes {
			b := p.out.lanes[2]
			ps := &p.out.snd
			if !s.limHeld(p) {
				t.Fatal("expected cap hold before lane ACK")
			}
			limiterLaneAck(s, p, b, b.pos)
			if ps.cum != 10000 || p.path().re.round != 1 || s.heldBytes(p) != 90000 || s.limInFlight(p) != 4000 || s.limHeld(p) {
				t.Errorf("pipe %d: cum %d round %d held bytes %d flight %d hold %t", p.id, ps.cum, p.path().re.round, s.heldBytes(p), s.limInFlight(p), s.limHeld(p))
			}
		}
		s.now = s.now.Add(Second)
		for i, p := range s.pipes {
			ps := &p.out.snd
			last := ps.lim.baseV.at
			a := p.out.lanes[1]
			limiterLaneAck(s, p, a, a.pos)
			if ps.cum != ps.so || p.path().re.round != 2 || p.path().re.value() > 1.1e6 || ps.lim.baseV.at != last || s.limInFlight(p) != 0 {
				t.Errorf("pipe %d: cum %d rate %g last %d want %d ", p.id, ps.cum, p.path().re.value(), ps.lim.baseV.at, last)
			}
			if i == 0 && multiple && s.pipes[1].out.snd.cum != 10000 {
				t.Fatal("other pipe advanced")
			}
		}
	}
}

// A full carrier rotating over the lanes, with staggered ACKs. Each
// write is serialized at the common rate before its lane can return an ACK.
func TestLimiterLaneSteady(t *testing.T) {
	for _, lanes := range []uint64{4, 16} {
		for _, rate := range []float64{5e6, 25e6} {
			s, p := laneSession(t, lanes-1)
			s.ack = newAckState(s)
			s.now = Time(Second)
			ps, l := &p.out.snd, nonNil(s.limiterOf(p))
			const rtt = 20 * Millisecond
			l.roundTrip(s.now, rtt, 0, false)
			p.path().setRate(s.now, rate, true)
			busy := s.now
			var seq, start uint64
			var queue, peak Duration
			pending := make([][]simArrival, lanes)
			var prev uint64
			worst := 2.0
			for tick := range 32000 {
				s.now = s.now.Add(Millisecond)
				p.path().re.blocked() // data always waits
				for i, q := range pending {
					for len(q) > 0 && q[0].at <= s.now {
						limiterLaneAck(s, p, p.out.lanes[i], q[0].pos)
						q = q[1:]
					}
					pending[i] = q
				}
				if l.held && l.release <= s.now {
					s.paceRefresh(p, l)
				}
				for !s.limHeld(p) && s.paceRoom(p) > 0 {
					i := seq % lanes
					seq++
					ol := p.out.lanes[i]
					const n = 12000
					limiterLaneSend(s, p, ol, n)
					busy = max(busy, s.now).Add(timeAt(n, rate))
					at := busy.Add(rtt + Duration(i%4)*2*Millisecond)
					pending[i] = append(pending[i], simArrival{at: at, pos: ol.pos})
				}
				if tick == 1999 {
					start = ps.cum
					prev = start + ps.deliveredHeld
				}
				if tick >= 2000 && tick%100 == 99 {
					delivered := ps.cum + ps.deliveredHeld
					worst = min(worst, float64(delivered-prev)*10/rate)
					prev = delivered
				}
				if tick >= 2000 {
					q := max(busy.Sub(s.now), 0)
					queue += q
					peak = max(peak, q)
				}
			}
			fill := float64(ps.cum-start) / (30 * rate)
			t.Logf("%d lanes %.0f Mbit/s: %.3f%% mean %.3f ms peak %.3f ms", lanes, rate/125000, fill*100, float64(queue)/3e10, float64(peak)/1e6)
			v, m := slopeReading(l.pathState, s.now)
			t.Logf("window worst %.3f slope %.2f known %t", worst, v/125000, m.known)
			if !m.known || v < .7*rate || v > 1.3*rate || worst == 0 {
				t.Error("lost aggregate lane service")
			}
			pp := s.limParams(p)
			pp.rate = rate
			// A probe adds a quarter of a round trip to what the peer may
			// leave unreported. The window lets a round trip stand, and the
			// lanes arrive up to 6 ms and a quantum apart.
			slack := timeAt(pp.slack(), rate)
			meanLimit, peakLimit := slack+rtt/4, slack+rtt+6*Millisecond+timeAt(2*pp.chunk, rate)
			if fill < 0.95 || queue/30000 > meanLimit || peak > peakLimit {
				t.Errorf("fill %.3f peak %d", fill, peak)
			}
		}
	}
}

// Keep a hole in the first lane for a second on a 40 Mbit/s pipe.
// Release it once the second lane has delivered almost 5 MB.
func TestLimiterLaneCatchUp(t *testing.T) {
	s, p := laneSession(t, 2)
	s.ack = newAckState(s)
	s.now = Time(Second)
	ps, l := &p.out.snd, s.limiterOf(p)
	const rate = 5e6
	const rtt = 20 * Millisecond
	p.path().setRate(s.now, rate, true)
	l.roundTrip(s.now, rtt, 0, false)
	// One byte already delivered, past the initial application bubble.
	ps.so, ps.cum, ps.elicitEnd = 1, 1, 1
	lost, live := p.out.lanes[1], p.out.lanes[2]
	limiterLaneSend(s, p, lost, 10000)
	// Each subsequent 10 kB record occupies 2 ms of the same link.
	for tick := 1; tick <= 500; tick++ {
		s.now = s.now.Add(2 * Millisecond)
		s.paceTimeout(s.now)
		if tick > 11 {
			limiterLaneAck(s, p, live, uint64(tick-11)*10000)
		}
		if s.limHeld(p) || s.paceRoom(p) < 10000 {
			t.Fatalf("live lane stopped at %d", tick)
		}
		limiterLaneSend(s, p, live, 10000)
	}
	if ps.cum != 1 || p.path().re.round != 0 || l.last.pos != 4890001 || ps.deliveredHeld != 4890000 || s.heldBytes(p) != 4890000 {
		t.Fatal("aggregate delivery did not track the live lane")
	}
	limiterLaneAck(s, p, lost, lost.pos)
	if ps.cum != 4900001 || !p.path().re.measured || p.path().re.round != 1 || ps.deliveredHeld != 0 || l.last.pos > ps.cum || p.path().re.value() > 1.1*rate {
		t.Fatalf("catch-up: cum %d round %d rate %.0f", ps.cum, p.path().re.round, p.path().re.value())
	}
	t.Logf("advanced %d, rate %.0f B/s", ps.cum-1, p.path().re.value())
}

// Each pipe starts at its own rate. Alternate a lower and a higher
// first bottleneck sample after expiry; the siblings must be untouched.
func TestLimiterIsolatedPipes(t *testing.T) {
	s := capacityMP()
	s.prepareAdditional()
	capacityExtra(s)
	capacityExtra(s)
	s.ack = newAckState(s)
	s.now = Time(Second)
	rates := []float64{25e6, 5e6, 1.25e6}
	delays := []Duration{5 * Millisecond, 20 * Millisecond, 50 * Millisecond}
	for i, p := range s.pipes {
		l := s.limiterOf(p)
		l.roundTrip(s.now, delays[i], 0, false)
		measuredRate(p, rates[i])
	}
	s.now = s.now.Add(12 * Second)
	for i, p := range s.pipes {
		ps := &p.out.snd
		rates[i] = []float64{2.5e6, 50e6, 12.5e6}[i]
		room := s.paceRoom(p)
		if room <= 0 || p.path().re.fresh(s.now) {
			t.Fatalf("pipe %d did not resume as unknown", i)
		}
		ps.cum, ps.so, ps.elicitEnd = 10000, 10000, 10000
		p.path().setRate(s.now, rates[i], true)
		delays[i] /= 2
		p.path().roundTrip(s.now, delays[i], 0, false)
		s.paceAck(p, s.now, &limAck{roundEnd: true})
		for j, q := range s.pipes {
			r, m := slopeReading(q.path(), s.now)
			if m.known != (j <= i) || m.known && r != rates[j] || q.path().baseD != delays[j] || s.limHeld(q) {
				t.Fatal(i, j, r, m)
			}
		}
	}
}

func TestLimiterReprice(t *testing.T) {
	p := newPathSim(1e6, 20*Millisecond)
	p.transmit(10000)
	p.transmit(20000)
	p.now = p.now.Add(15 * Millisecond)
	before := p.arrivals[0].at
	p.change(.5e6, 0)
	if p.queue() != 30*Millisecond || p.arrivals[0].at != before || p.arrivals[1].at != p.busy.Add(10*Millisecond) {
		t.Fatal("repriced propagation", p.queue())
	}
	p.change(1e6, Second)
	p.now = p.now.Add(500 * Millisecond)
	p.change(3e6, 0)
	if p.queue() != 505*Millisecond {
		t.Fatal("lost queued service during outage", p.queue())
	}
}
