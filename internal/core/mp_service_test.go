package core

import (
	"bytes"
	"math"
	"os"
	"strconv"
	"testing"
)

// slowSim serializes the forward direction of each pipe at a rate that may
// change, and steps from event to event so that every delay is exact.
type slowSim struct {
	admit   func(k int, begin Time, rate float64) Time
	transit func(side, k int, delay Duration) Duration
	*cwSim
	pipes   []*Pipe
	rate    []func(Duration) float64 // bytes/s after start
	busy    []Time
	service map[*Pipe]*simService
	bucket  []*allowance // limits the pipe as well
	start   Time
	far     []Duration // delay of each pipe; nil: the same
	out     []outage
	wake    Time // of the scenario, 0: none
	idle    int  // turns in a row in which timers fired to no effect
	turned  Time // the last turn
	dead    int  // the pipe that carries nothing any more; -1: none
	reader  cwReader
	stream  *Stream
	pending []byte // still to write
	write   func() // runs before each turn
	trace   func(*Pipe, uint64, Time)
	placed  func()      // runs after each turn
	hold    func() bool // the sender cannot write in this turn
}

// outage is a time in which a pipe carries nothing, and loses nothing.
type outage struct {
	pipe     int
	from, to Duration // after start
}

func steadyRate(r float64) func(Duration) float64 { return func(Duration) float64 { return r } }

func dropRate(at Duration, before, after float64) func(Duration) float64 {
	return func(d Duration) float64 {
		if d < at {
			return before
		}
		return after
	}
}

// allowance lets a burst pass at once and then a steady rate, as a relay
// with a traffic allowance does.
type allowance struct {
	rate, burst, tokens float64
	at                  Time
}

// take is when n bytes offered at now may go.
func (b *allowance) take(now Time, n float64) Time {
	b.tokens = min(b.burst, b.tokens+b.rate*float64(now.Sub(b.at))/1e9) - n
	b.at = now
	if b.tokens < 0 {
		return now.Add(Duration(-b.tokens / b.rate * 1e9))
	}
	return now
}

func newSlowSim(t *testing.T, delay Duration, policy Policy, rates ...func(Duration) float64) *slowSim {
	t.Helper()
	return newSlowSimWindow(t, 0, delay, policy, rates...)
}

// newSlowSimWindow gives the streams an initial window; 0: the default.
func newSlowSimWindow(t *testing.T, window uint64, delay Duration, policy Policy, rates ...func(Duration) float64) *slowSim {
	t.Helper()
	cfg := cwMPConfigs()
	cfg[0].Policy = policy
	if window != 0 {
		for i := range cfg {
			l := &cfg[i].Local
			l.InitialMaxData, l.MaxStreamDataBidiRem, l.MaxStreamDataBidiLoc = window, window, window
			if err := cfg[i].ReserveReceive(); err != nil {
				t.Fatal(err)
			}
		}
	}
	m := newCWSim(t, cfg, CarrierInfo{Framing: FramingRecords}, delay)
	m.seed([2]uint64{15, 23})
	m.established()
	for range rates[1:] {
		m.join()
	}
	m.run(6*Second, func() bool { return false })
	x := &slowSim{cwSim: m, rate: rates, busy: make([]Time, len(rates)), bucket: make([]*allowance, len(rates)), dead: -1, reader: cwReader{m: m, i: 1}}
	x.pipes = append(x.pipes, m.end[0].pipes...)
	x.start = m.now
	st, err := m.end[0].TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	x.stream = st
	return x
}

func (x *slowSim) oneWay(k int) Duration {
	if x.far != nil {
		return x.far[k]
	}
	return x.delay
}

func (x *slowSim) travel(side, k int) Duration {
	d := x.oneWay(k)
	if x.transit != nil {
		return x.transit(side, k, d)
	}
	return d
}

func (x *slowSim) turn() {
	if x.write != nil {
		x.write()
	}
	if len(x.pending) != 0 {
		n, err := x.end[0].Write(x.stream, x.pending, false)
		if err != nil {
			x.t.Fatal(err)
		}
		x.pending = x.pending[n:]
	}
	due, fired := 0, false
	for _, l := range x.links {
		if len(l.q) != 0 && l.q[0].at <= x.now {
			due++
		}
	}
	for i, s := range x.end {
		s.SetNow(x.now)
		x.deliver(i)
		if s.NextTimeout() <= x.now {
			s.HandleTimeout(x.now)
			fired = true
		}
		x.carrier(i)
		sizes := make([]int, len(x.pipes))
		for k, p := range x.pipes {
			sizes[k] = len(x.link(i, p.id, 0).q)
		}
		if i != 0 || x.hold == nil || !x.hold() {
			x.flush(i)
		}
		for k, p := range x.pipes {
			l := x.link(i, p.id, 0)
			if k == x.dead {
				l.q = nil
				continue
			}
			if i != 0 {
				for j := sizes[k]; j < len(l.q); j++ {
					l.q[j].at = x.now.Add(x.travel(i, k))
				}
				continue
			}
			pos := p.out.lanes[0].pos
			for j := sizes[k]; j < len(l.q); j++ {
				pos -= uint64(recordPositionBytes(len(l.q[j].data)))
			}
			for j := sizes[k]; j < len(l.q); j++ {
				pos += uint64(recordPositionBytes(len(l.q[j].data)))
				begin := max(x.busy[k], x.now)
				for _, o := range x.out {
					if at := begin.Sub(x.start); o.pipe == k && at >= o.from && at < o.to {
						begin = x.start.Add(o.to)
					}
				}
				r := x.rate[k](begin.Sub(x.start))
				if x.admit != nil {
					begin = x.admit(k, begin, r)
				}
				if b := x.bucket[k]; b != nil {
					begin = b.take(begin, float64(len(l.q[j].data)))
				}
				prev := x.busy[k]
				x.busy[k] = begin.Add(timeAt(uint64(len(l.q[j].data)), r))
				if m := x.service[p]; m != nil {
					m.offer(p, begin, prev, x.busy[k], r, x.now, x.oneWay(k), pos, uint64(len(l.q[j].data)))
				}
				l.q[j].at = x.busy[k].Add(x.travel(i, k))
				if x.trace != nil {
					x.trace(p, pos, l.q[j].at)
				}
			}
		}
		x.carrier(i)
	}
	// A timer that is due again as soon as it fired, while nothing arrives,
	// keeps the driver of a real session busy for nothing.
	if x.idle++; !fired || due != 0 || x.now > x.turned.Add(Microsecond) {
		x.idle = 0
	}
	x.turned = x.now
	if x.idle > 100 {
		x.t.Fatalf("timers fire to no effect %d ms after the start", x.now.Sub(x.start)/Millisecond)
	}
	if x.reader.m != nil {
		x.reader.read()
	}
	if x.placed != nil {
		x.placed()
	}
}

// until runs until done or for d.
func (x *slowSim) until(d Duration, done func() bool) bool {
	end := x.now.Add(d)
	for {
		x.turn()
		if done() {
			return true
		}
		next := min(end, x.end[0].NextTimeout(), x.end[1].NextTimeout())
		if x.wake != 0 {
			next = min(next, x.wake)
		}
		for _, l := range x.links {
			if len(l.q) != 0 {
				next = min(next, l.q[0].at)
			}
		}
		if x.now >= end {
			return false
		}
		x.now = max(next, x.now.Add(Microsecond))
	}
}

// send writes n more bytes and runs until the peer read them all.
func (x *slowSim) send(n int, limit Duration) {
	x.t.Helper()
	body := cwPayload(n, 3)
	base := len(x.reader.got)
	x.pending = body
	if !x.until(limit, func() bool { return len(x.reader.got) == base+n }) {
		x.t.Fatalf("read %d of %d", len(x.reader.got)-base, n)
	}
	if !bytes.Equal(x.reader.got[base:], body) {
		x.t.Fatal("payload differs")
	}
}

func (x *slowSim) suspicions() int {
	n := 0
	for _, p := range x.pipes {
		n += int(p.mp.suspects)
	}
	return n
}

// kill silences the pipe with the most bytes in flight, and reports how
// long it took to turn suspect and to fail, from the failure on.
func (x *slowSim) kill() (suspect, failed Duration) {
	x.t.Helper()
	var most uint64
	for k, p := range x.pipes {
		if n := p.out.snd.so - p.out.snd.cum; n > most {
			most, x.dead = n, k
		}
	}
	if x.dead < 0 {
		x.t.Fatal("nothing in flight")
	}
	for i := range x.end {
		x.link(i, x.pipes[x.dead].id, 0).q = nil
	}
	p, at := x.pipes[x.dead], x.now
	if p.mp.out != OutActive {
		x.t.Fatal("the pipe was suspect before it died")
	}
	x.until(60*Second, func() bool {
		if suspect == 0 && p.mp.out != OutActive {
			suspect = x.now.Sub(at)
		}
		return p.mp.out != OutActive && p.mp.out != OutSuspect
	})
	return suspect, x.now.Sub(at)
}

// A large initial window leaves only the limiter to bound a slow pipe.
var testWindows = []struct {
	name  string
	bytes uint64
}{{"", 0}, {"/64M_window", 64 << 20}}

var policyNames = map[Policy]string{PolicyAffinity: "affinity", PolicySpreadETA: "eta", PolicySpreadRoundRobin: "rr"}

func TestSlowPipeNotSuspect(t *testing.T) {
	skipUnderRace(t)
	const kib = 1 << 10
	slow, fast := steadyRate(64*kib), steadyRate(8<<20)
	isolated := func(size int) func(*slowSim) {
		return func(x *slowSim) {
			for range 12 {
				x.send(size, 30*Second)
				for range 8 {
					x.send(100, 10*Second)
					x.until(50*Millisecond, func() bool { return false })
				}
			}
		}
	}
	bulk := func(n int) func(*slowSim) { return func(x *slowSim) { x.send(n, 200*Second) } }
	for _, c := range []struct {
		name  string
		delay Duration
		rates []func(Duration) float64
		run   func(*slowSim)
		most  int // suspicions
	}{
		{"64K", 5 * Millisecond, []func(Duration) float64{slow}, bulk(256 * kib), 0},
		{"64K_no_delay", 0, []func(Duration) float64{slow}, bulk(256 * kib), 0},
		{"64K_far", 100 * Millisecond, []func(Duration) float64{slow}, bulk(256 * kib), 0},
		{"16K", 5 * Millisecond, []func(Duration) float64{steadyRate(16 * kib)}, bulk(256 * kib), 0},
		{"20K", 5 * Millisecond, []func(Duration) float64{steadyRate(20 * kib)}, bulk(256 * kib), 0},
		// No evidence tells the first block from a dead pipe.
		{"4K", 5 * Millisecond, []func(Duration) float64{steadyRate(4 * kib)}, bulk(64 * kib), 1},
		// Deep buffers: the sender alone bounds the queue.
		{"5K_far", 300 * Millisecond, []func(Duration) float64{steadyRate(5e3)}, bulk(128 * kib), 0},
		{"10K_far", 300 * Millisecond, []func(Duration) float64{steadyRate(10e3)}, bulk(256 * kib), 0},
		{"two_10K_far", 300 * Millisecond, []func(Duration) float64{steadyRate(10e3), steadyRate(10e3)}, bulk(256 * kib), 0},
		{"10K_isolated", 300 * Millisecond, []func(Duration) float64{steadyRate(10e3)}, isolated(16 * kib), 0},
		{"64K_isolated", 5 * Millisecond, []func(Duration) float64{slow}, isolated(16 * kib), 0},
		{"64K_isolated_no_delay", 0, []func(Duration) float64{slow}, isolated(16 * kib), 0},
		// A drop below what the shown pace allows looks like a failure, and
		// the first slow gap like an outage.
		{"drop_to_256K", 5 * Millisecond, []func(Duration) float64{dropRate(200*Millisecond, 8<<20, 256*kib)}, bulk(4 << 20), 0},
		// Falls of 128 to 512 times are beyond what networks commonly do. They
		// may look like a failure a few times, but the pipe never fails.
		{"drop_to_64K", 5 * Millisecond, []func(Duration) float64{dropRate(200*Millisecond, 8<<20, 64*kib)}, bulk(3 << 20), 4},
		{"drop_to_16K", 5 * Millisecond, []func(Duration) float64{dropRate(200*Millisecond, 8<<20, 16*kib)}, bulk(2 << 20), 4},
		{"drop_64K_to_16K", 5 * Millisecond, []func(Duration) float64{dropRate(2*Second, 64*kib, 16*kib)}, bulk(256 * kib), 0},
		{"drop_isolated", 5 * Millisecond, []func(Duration) float64{dropRate(2*Second, 8<<20, 32*kib)}, isolated(16 * kib), 2},
		{"two_64K", 5 * Millisecond, []func(Duration) float64{slow, slow}, bulk(512 * kib), 0},
		{"two_64K_16K", 5 * Millisecond, []func(Duration) float64{slow, steadyRate(16 * kib)}, bulk(512 * kib), 0},
		{"two_64K_fast", 5 * Millisecond, []func(Duration) float64{slow, fast}, bulk(16 << 20), 0},
		{"two_128K_fast", 5 * Millisecond, []func(Duration) float64{steadyRate(128 * kib), fast}, bulk(16 << 20), 0},
		{"two_256K_fast", 5 * Millisecond, []func(Duration) float64{steadyRate(256 * kib), fast}, bulk(16 << 20), 0},
		{"two_drop_to_64K", 5 * Millisecond, []func(Duration) float64{dropRate(300*Millisecond, 8<<20, 64*kib), fast}, bulk(16 << 20), 4},
	} {
		for _, policy := range []Policy{PolicyAffinity, PolicySpreadETA, PolicySpreadRoundRobin} {
			if len(c.rates) == 1 && policy != PolicyAffinity {
				continue
			}
			for _, window := range testWindows {
				t.Run(c.name+"/"+policyNames[policy]+window.name, func(t *testing.T) {
					x := newSlowSimWindow(t, window.bytes, c.delay, policy, c.rates...)
					c.run(x)
					st := x.end[0].SessionStats()
					t.Logf("suspicions %d reinjected %d ms %d", x.suspicions(), st.BytesReinjected, x.now.Sub(x.start)/Millisecond)
					if n := x.suspicions(); n > c.most {
						t.Errorf("suspicions %d, want at most %d", n, c.most)
					}
					for _, p := range x.pipes {
						if p.mp.failures != 0 || p.mp.out == OutFailed || p.mp.retired {
							t.Errorf("pipe %d failed", p.id)
						}
					}
				})
			}
		}
	}
}

// A relay that lets a burst pass and then slows down looks like a failure
// at the end of the burst, and at most twice.
func TestAllowanceNotSuspect(t *testing.T) {
	const kib = 1 << 10
	for _, burst := range []int{64 * kib, 256 * kib, 1024 * kib} {
		t.Run(strconv.Itoa(burst/kib)+"K", func(t *testing.T) {
			x := newSlowSim(t, 5*Millisecond, PolicyAffinity, steadyRate(8<<20))
			x.bucket[0] = &allowance{rate: 64 * kib, burst: float64(burst), tokens: float64(burst), at: x.now}
			x.send(burst+512*kib, 60*Second)
			for range 5 {
				x.until(2*Second, func() bool { return false })
				x.send(200*kib, 30*Second)
			}
			if n := x.suspicions(); n > 2 {
				t.Errorf("suspicions %d, want at most 2", n)
			}
		})
	}
}

func TestDeadPipeDetection(t *testing.T) {
	skipUnderRace(t)
	const kib = 1 << 10
	slow, fast, mid := steadyRate(64*kib), steadyRate(12.5e6), steadyRate(2.5e6)
	for _, c := range []struct {
		name  string
		rates []func(Duration) float64
		first int // bytes delivered before
		most  Duration
	}{
		{"fast_known", []func(Duration) float64{fast}, 1 << 20, 260 * Millisecond},
		{"fast_unknown", []func(Duration) float64{fast}, 100, 2100 * Millisecond},
		{"mid_known", []func(Duration) float64{steadyRate(256 * kib)}, 256 * kib, 5 * Second},
		{"two_mid_known", []func(Duration) float64{steadyRate(256 * kib), steadyRate(256 * kib)}, 1 << 20, 2500 * Millisecond},
		{"slow_known", []func(Duration) float64{slow}, 64 * kib, 6 * Second},
		{"slow_unknown", []func(Duration) float64{slow}, 100, 2100 * Millisecond},
		{"two_known", []func(Duration) float64{fast, mid}, 4 << 20, 400 * Millisecond},
		// The failure waits 2 s from the last arrival at least, which comes up
		// to a round trip after the break. The suspicion before it and the
		// timer that finds it add the rest.
		{"two_unknown", []func(Duration) float64{fast, mid}, 100, 2200 * Millisecond},
		{"two_slow_known", []func(Duration) float64{slow, slow}, 256 * kib, 12 * Second},
	} {
		for _, policy := range []Policy{PolicyAffinity, PolicySpreadETA, PolicySpreadRoundRobin} {
			if len(c.rates) == 1 && policy != PolicyAffinity {
				continue
			}
			for _, busy := range []bool{false, true} {
				name := c.name + "/" + policyNames[policy]
				if busy {
					name += "/bulk"
				}
				for _, window := range testWindows {
					t.Run(name+window.name, func(t *testing.T) {
						x := newSlowSimWindow(t, window.bytes, 5*Millisecond, policy, c.rates...)
						x.send(c.first, 60*Second)
						x.until(300*Millisecond, func() bool { return false })
						size := 16 * kib
						if busy {
							size = 32 << 20
						}
						x.pending = cwPayload(size, 5)
						x.turn()
						if busy && c.first > 100 {
							x.until(Second, func() bool { return false })
						}
						before := x.suspicions()
						suspect, failed := x.kill()
						t.Logf("suspect %d ms, failed %d ms, before %d", suspect/Millisecond, failed/Millisecond, before)
						if failed >= 60*Second || suspect > c.most {
							t.Errorf("suspect after %d ms, want at most %d", suspect/Millisecond, c.most/Millisecond)
						}
					})
				}
			}
		}
	}
}

// A stall is judged by what the path had shown when it started.
func TestStallTerm(t *testing.T) {
	s, _ := mpBenchSession(1)
	p := s.pipes[0]
	x := p.path()
	x.restart(s.now)
	var term stallTerm
	check := func(what string, start Time, want float64) {
		t.Helper()
		if got := s.shownService(p, &term, start).rate; got != want {
			t.Errorf("%s: %v B/s, want %v", what, got, want)
		}
	}
	check("unknown", 1, 0)
	x.showRate(100e3)
	check("same stall", 1, 0)
	check("next stall", 2, 100e3)
	x.showRate(1e6)
	check("same stall", 2, 100e3)
	x.provenLow(s.now) // as its acknowledgement does
	x.re = rateEst{}
	check("expired", 3, 1e6)
	x.delivered(s.now, 50, packetBytes)
	check("after a packet", 4, 1e6)
	x.restart(s.now)
	check("new path", 4, 0)
}

// many sends size bytes on each of n streams, and reports when all of them
// were read and how often a direction changed its pipe.
func (x *slowSim) many(n, size int) (took Duration, moves int) {
	streams, left, rd := []*Stream{x.stream}, make([][]byte, n), make([]int, n)
	for len(streams) < n {
		st, err := x.end[0].TryOpen(true, nil, nil)
		if err != nil {
			x.t.Fatal(err)
		}
		streams = append(streams, st)
	}
	for i := range left {
		left[i] = cwPayload(size, 3)
	}
	bound := make([]uint64, n)
	buf := make([]byte, 64<<10)
	begin := x.now
	x.reader.m = nil
	var peers []*Stream
	x.write = func() {
		for i, st := range streams {
			if len(left[i]) != 0 {
				k, err := x.end[0].Write(st, left[i], false)
				if err != nil {
					x.t.Fatal(err)
				}
				if left[i] = left[i][k:]; len(left[i]) != 0 {
					x.end[0].WaitWrite(st)
				}
			}
		}
	}
	x.until(120*Second, func() bool {
		for i, st := range streams {
			if m := st.snd.mps; m != nil && m.bind.set {
				if bound[i] != 0 && bound[i] != m.bind.pipe+1 {
					moves++
				}
				bound[i] = m.bind.pipe + 1
			}
		}
		for {
			st, _ := x.end[1].TryAccept(true)
			if st == nil {
				break
			}
			peers = append(peers, st)
		}
		done := len(peers) == n
		for i, st := range peers {
			for {
				k, _, _ := x.end[1].Read(st, buf)
				if k == 0 {
					break
				}
				rd[i] += k
			}
			done = done && rd[i] == size
		}
		return done
	})
	for i := range rd {
		if rd[i] != size {
			x.t.Fatalf("stream %d: read %d of %d", i, rd[i], size)
		}
	}
	return x.now.Sub(begin), moves
}

// An idealized service interval for routing tests. Only back-to-back
// transmissions can establish an upper bound, and only after their ACK.
const simError = 2 * Millisecond

type simService struct {
	floor        serviceReading
	start, first Time
	bytes        uint64
	rate         float64
	pending      []simObservation
	last         serviceReading
}
type simObservation struct {
	end   uint64
	sent  Time
	span  Duration
	rate  float64
	floor float64
}

func (m *simService) offer(p *Pipe, begin, prev, end Time, r float64, sent Time, delay Duration, pos, n uint64) {
	if begin > prev || m.rate != r {
		m.start, m.rate, m.first, m.bytes = end, r, sent, 0
		// When service changes under backlog the preceding departure
		// is already a measured endpoint of the new interval.
		if begin == prev {
			m.start = prev
		}
	}
	m.bytes += n
	log := &p.out.lanes[0].log
	data := false
	for i := log.n - 1; i >= 0; i-- {
		entry := log.at(i)
		if entry.end < pos {
			break
		}
		if entry.end == pos && entry.d.kind == dStream && entry.d.n > 0 {
			data = true
			break
		}
	}
	if !data {
		return
	}
	// A whole busy period provides a floor even if the last write
	// was short. Publish the bound only after the ACK of this record.
	lb := float64(m.bytes) * 1e9 / float64(end.Sub(m.first)+2*delay+simError)
	m.pending = append(m.pending, simObservation{pos, sent, end.Sub(m.start), r, lb})
}
func (m *simService) read(p *Pipe, now Time) serviceReading {
	const u = simError
	for len(m.pending) > 0 && m.pending[0].end <= p.out.lanes[0].acked {
		y := m.pending[0]
		m.pending = m.pending[1:]
		if m.last.low == 0 || now >= simExpiry(p, m.last.at) {
			m.last = serviceReading{high: math.Inf(1)}
		}
		// Timed deliveries also bound service for spans shorter than
		// the clock error, though they cannot prove an upper bound.
		if y.span > 0 {
			y.floor = max(y.floor, y.rate*float64(y.span)/float64(y.span+u))
		}
		// A weaker floor remains evidence when a stronger one
		// expires. It cannot extend an earlier measurement.
		m.floor = withBound(serviceReading{high: math.Inf(1)}, y.floor, now)
		m.last = withBound(m.last, y.floor, now)
		if y.span > u && now > y.sent {
			since := now
			if low := y.rate * float64(y.span) / float64(y.span+u); m.last.known && low <= m.last.high && y.rate*float64(y.span)/float64(y.span-u) >= m.last.low {
				since = m.last.changed
			}
			m.last = serviceReading{at: now, changed: since, known: true, rate: y.rate, low: y.rate * float64(y.span) / float64(y.span+u), high: y.rate * float64(y.span) / float64(y.span-u), span: y.span - u}
		}
	}
	c := m.last
	if c.low == 0 || now >= simExpiry(p, c.at) {
		c = serviceReading{high: math.Inf(1)}
	}
	if now < simExpiry(p, m.floor.at) {
		c = withBound(c, m.floor.low, m.floor.at)
	}
	c.expires = simExpiry(p, c.at)
	return c
}

// simExpiry keeps a reading for as long as it has held, and until one
// more could come back.
func simExpiry(p *Pipe, at Time) Time {
	return at.Add(max(p.path().confirmationAt(at, 0, 0), p.path().re.slope.stable()))
}

func withBound(c serviceReading, lb float64, at Time) serviceReading {
	if at < c.at || lb <= c.low {
		return c
	}
	if lb > c.high || !c.known {
		return serviceReading{at: at, changed: at, low: lb, high: math.Inf(1)}
	}
	c.low, c.rate = lb, max(c.rate, lb)
	// A floor cannot extend the life of an older upper bound.
	return c
}

func (x *slowSim) measureService() {
	if os.Getenv("ZMUX_REAL_SERVICE") == "1" {
		return
	}
	x.service = make(map[*Pipe]*simService)
	for _, p := range x.pipes {
		x.service[p] = new(simService)
	}
	x.end[0].workProbe = &workProbe{uncertainty: simError, service: func(p *Pipe, now Time) serviceReading {
		return x.service[p].read(p, now)
	}}
}
