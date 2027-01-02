package core

import (
	"math"
	"math/rand/v2"
	"testing"
)

// flow is n streams that send the same: one body of size bytes, or count
// messages of size bytes, one after every.
type flow struct {
	at      Duration // after the start, or after the end of flow number after
	after   int      // from 1; 0: none
	n, size int
	every   Duration
	count   int
	fin     bool
}

// pipeChange is a change of the sender's settings for a pipe, or its
// graceful removal.
type pipeChange struct {
	at      Duration
	pipe    int
	prio    uint64
	standby bool
	drain   bool
}

// flowTime is when the peer had read all data of a flow, and its end, from
// the start of the flow; -1: not in time.
type flowTime struct{ data, end Duration }

type flowStream struct {
	flow int
	st   *Stream
	peer *Stream
	left int // bytes, or messages
	next Time
	read int
	eof  bool
}

// play runs the flows until the peer has read them all, for at most limit.
// It fails a run that sends a copy on the pipe that carries the original.
func (x *slowSim) play(limit Duration, changes []pipeChange, flows ...flow) []flowTime {
	x.t.Helper()
	const kib = 1 << 10
	begun, took := make([]Time, len(flows)), make([]flowTime, len(flows))
	for i := range took {
		took[i] = flowTime{-1, -1}
	}
	var streams []*flowStream
	zero, buf := make([]byte, 32<<20), make([]byte, 64<<10)
	s, r := x.end[0], x.end[1]
	s.cfg.TraceStreams = true
	placed := map[[2]uint64]uint64{}
	x.reader.m = nil
	x.write = func() {
		x.wake = Never
		due := func(at Time) bool {
			if x.now < at {
				x.wake = min(x.wake, at)
			}
			return x.now >= at
		}
		rest := changes[:0:0]
		for _, c := range changes {
			if !due(x.start.Add(c.at)) {
				rest = append(rest, c)
				continue
			}
			var err error
			if id := x.pipes[c.pipe].id; c.drain {
				err = s.RemovePipe(id, true)
			} else {
				err = s.SetPipe(id, PipeSettings{SendPriority: &c.prio, SendStandby: &c.standby})
			}
			if err != nil {
				x.t.Fatal(err)
			}
		}
		changes = rest
		for i, f := range flows {
			at := x.start.Add(f.at)
			if f.after != 0 {
				if took[f.after-1].end < 0 {
					continue
				}
				at = begun[f.after-1].Add(took[f.after-1].end + f.at)
			}
			if begun[i] != 0 || !due(at) {
				continue
			}
			begun[i] = x.now
			for range f.n {
				st, err := s.TryOpen(true, nil, nil)
				if err != nil {
					x.t.Fatal(err)
				}
				z := &flowStream{flow: i, st: st, left: f.size, next: x.now}
				if f.every != 0 {
					z.left = f.count
				}
				streams = append(streams, z)
			}
		}
		for _, z := range streams {
			f := flows[z.flow]
			for z.left != 0 && due(z.next) {
				n, each := min(z.left, len(zero)), 1
				if f.every != 0 {
					n, each = f.size, f.size
				}
				k, err := s.Write(z.st, zero[:n], f.fin && n == z.left*each)
				if err != nil {
					x.t.Fatal(err)
				}
				z.left -= k / each
				if f.every != 0 {
					z.next = z.next.Add(f.every)
				} else if k < n {
					s.WaitWrite(z.st)
					break
				}
			}
		}
	}
	x.placed = func() {
		for e, ok := s.PollEvent(); ok; e, ok = s.PollEvent() {
			for b := (e.Offset + kib - 1) / kib; e.Kind == EvStreamPlaced && !e.Measurement && b*kib < e.Offset+e.Count; b++ {
				key := [2]uint64{e.Stream, b}
				if p, again := placed[key]; again && p == e.Pipe {
					x.t.Fatalf("stream %d offset %d sent twice on pipe %d", e.Stream, b*kib, p)
				}
				placed[key] = e.Pipe
			}
		}
	}
	x.until(limit, func() bool {
		for {
			st, _ := r.TryAccept(true)
			if st == nil {
				break
			}
			for _, z := range streams {
				if z.st.idSet && z.st.id == st.id {
					z.peer = st
				}
			}
		}
		data, open := make([]int, len(flows)), make([]int, len(flows))
		for _, z := range streams {
			f := flows[z.flow]
			for k := 1; k != 0 && z.peer != nil && !z.eof; {
				k, z.eof, _ = r.Read(z.peer, buf)
				z.read += k
			}
			if z.read != f.size*max(1, f.count) {
				data[z.flow]++
			}
			if data[z.flow] != 0 || f.fin && !z.eof {
				open[z.flow]++
			}
		}
		done := true
		for i := range flows {
			if begun[i] != 0 && data[i] == 0 && took[i].data < 0 {
				took[i].data = x.now.Sub(begun[i])
			}
			if begun[i] != 0 && open[i] == 0 && took[i].end < 0 {
				took[i].end = x.now.Sub(begun[i])
				x.wake = x.now // for what waits for it
			}
			done = done && took[i].end >= 0
		}
		return done
	})
	return took
}

// Every byte and the end of every stream arrive, no timer spins and no
// copy shares the pipe of its original, whatever the pipes and the traffic
// do. The settings may leave only a slow pipe to use, so that a run without
// them must end within a time the rates allow.
func TestSweep(t *testing.T) {
	skipUnderRace(t)
	const kib, mib = 1 << 10, 1 << 20
	pick := func(r *rand.Rand, v ...int) int { return v[r.IntN(len(v))] }
	for seed := range uint64(160) {
		r := rand.New(rand.NewPCG(seed, 7))
		n := pick(r, 2, 2, 3, 4)
		rates, far := make([]func(Duration) float64, n), make([]Duration, n)
		best := 0.0 // the highest rate that lasts
		base := pick(r, 1, 5, 10, 25, 50, 100, 200)
		for i := range n {
			from := math.Exp2(r.Float64()*9-3) * mib // 128 KiB/s to 64 MiB/s
			to := from
			if r.IntN(4) == 0 {
				to = max(16*kib, from*math.Exp2(-r.Float64()*7))
			}
			if i == n-1 {
				from, to = max(from, 2*mib), max(from, 2*mib)
			}
			best = max(best, to)
			rates[i] = dropRate(Duration(pick(r, 100, 300, 600, 1500))*Millisecond, from, to)
			far[i] = Duration(min(200, base*pick(r, 1, 1, 2, 3))) * Millisecond
		}
		fin := r.IntN(3) != 0
		var flows []flow
		switch r.IntN(5) { // earlier traffic
		case 0:
			flows = append(flows, flow{n: 4, size: 256 * kib, fin: fin})
		case 1:
			flows = append(flows, flow{n: 1, size: pick(r, 100, 1300, 4000), every: 50 * Millisecond, count: 20})
		case 2:
			flows = append(flows, flow{n: pick(r, 1, 10), size: pick(r, 4000, 200000), fin: fin})
		}
		streams := pick(r, 1, 2, 4, 16, 64, 200)
		flows = append(flows,
			flow{at: Duration(pick(r, 10, 300, 1200, 12000)) * Millisecond, after: len(flows), n: streams, size: 4 * mib / streams, fin: fin},
			flow{after: len(flows), n: 1, size: 200, every: 20 * Millisecond, count: 30, fin: fin})
		var changes []pipeChange
		limit := 60 * Second
		if r.IntN(4) == 0 {
			changes = append(changes, pipeChange{at: Duration(pick(r, 100, 400, 900)) * Millisecond, pipe: r.IntN(n), prio: uint64(pick(r, 0, 3)), standby: r.IntN(2) == 0})
			limit = 1000 * Second
		}
		var out []outage
		if r.IntN(3) == 0 {
			from := Duration(pick(r, 50, 200, 500, 1200)) * Millisecond
			out = append(out, outage{r.IntN(n), from, from + Duration(pick(r, 100, 800, 2000))*Millisecond})
		}
		policy := []Policy{PolicyAffinity, PolicyAffinity, PolicySpreadETA, PolicyAffinity, PolicySpreadRoundRobin, PolicyAffinity, PolicyAffinity, PolicySpreadRateWeighted}[seed%8]
		x := newSlowSim(t, Duration(base)*Millisecond, policy, rates...)
		x.far, x.out = far, out
		took := x.play(limit, changes, flows...)
		for i, f := range took {
			if f.end < 0 {
				t.Errorf("seed %d: flow %d of %d ended %v, data %v, best rate %.0f KiB/s", seed, i, len(took), f.end, f.data, best/kib)
			}
		}
	}
}

// Traffic that a transfer over fresh pipes does not show: earlier traffic,
// many small streams, the end of a stream, a drop to a fraction.
func TestBindingScenarios(t *testing.T) {
	skipUnderRace(t)
	const kib, mib, ms = 1 << 10, 1 << 20, Millisecond
	fast := steadyRate(8 * mib)
	slows := func(to float64) func(Duration) float64 { return dropRate(300*ms, 8*mib, to) }
	small := func(n int) flow { return flow{n: n, size: 48 * mib / n} }
	later := []flow{{n: 4, size: 4 * mib}, {at: 1200 * ms, after: 1, n: 1, size: 16 * mib}}
	for _, c := range []struct {
		name    string
		delay   Duration
		rates   []func(Duration) float64
		changes []pipeChange
		flows   []flow
		most    Duration // for the last flow, to its end
	}{
		// Copies for a pipe that may not carry them kept the timers busy.
		{"three pipes", 5 * ms, []func(Duration) float64{slows(64 * kib), dropRate(500*ms, 6*mib, 1.5*mib), fast}, nil, []flow{{n: 1, size: 8 * mib}}, 6 * Second},
		{"standby", 25 * ms, []func(Duration) float64{slows(256 * kib), fast}, []pipeChange{{at: 640 * ms, pipe: 1, standby: true}}, []flow{{n: 1, size: 4 * mib}}, 10 * Second},
		// Gaps of an idle or barely used pipe are not its pace.
		{"window ramp 8+1", 50 * ms, []func(Duration) float64{fast, steadyRate(mib)}, nil, later, 2600 * ms},
		{"window ramp 8+2", 10 * ms, []func(Duration) float64{fast, steadyRate(2 * mib)}, nil, later, 2400 * ms},
		{"window ramp 20+8", 25 * ms, []func(Duration) float64{steadyRate(20 * mib), fast}, nil, later, 1200 * ms},
		// Small streams leave a slow pipe as well.
		{"16 streams", 25 * ms, []func(Duration) float64{slows(64 * kib), fast}, nil, []flow{small(16)}, 6500 * ms},
		{"200 streams", 25 * ms, []func(Duration) float64{slows(64 * kib), fast}, nil, []flow{small(200)}, 6500 * ms},
		{"200 streams 256K", 25 * ms, []func(Duration) float64{slows(256 * kib), fast}, nil, []flow{small(200)}, 6500 * ms},
		// A pipe that never carried a load gets a try, and one that turns
		// out slow is left again.
		{"unknown third pipe", 5 * ms, []func(Duration) float64{slows(64 * kib), dropRate(500*ms, 6*mib, 1.5*mib), fast}, nil, []flow{{n: 1, size: 24 * mib}}, 4200 * ms},
		{"unknown fast pipe", 5 * ms, []func(Duration) float64{steadyRate(2 * mib), fast}, nil, []flow{{n: 1, size: 24 * mib}}, 3700 * ms},
		{"unknown slow pipe", 5 * ms, []func(Duration) float64{fast, steadyRate(64 * kib)}, nil, []flow{{n: 1, size: 24 * mib}}, 3400 * ms},
		// A pause is no reason to measure the base RTT again, which holds
		// the pipe to a fraction of its rate and looks like a drop.
		{"burst after a pause", 10 * ms, []func(Duration) float64{steadyRate(48 * mib), steadyRate(4 * mib)}, nil, []flow{{n: 4, size: 8 * mib}, {at: 1500 * ms, after: 1, n: 1, size: 16 * mib}}, 600 * ms},
		// The preferred tier cannot send this within the overflow delay. The
		// pause may end the reading of its rate, which then takes the longest
		// wait for a tier of 1 s before the 24 MiB need 1.5 s on the other.
		{"slow first tier", 10 * ms, []func(Duration) float64{steadyRate(16 * mib), steadyRate(256 * kib)}, []pipeChange{{prio: 3}}, []flow{{n: 1, size: 8 * mib}, {at: 300 * ms, after: 1, n: 1, size: 24 * mib}}, 3500 * ms},
		// What a short slow phase made of the faster pipe does not keep the
		// streams off it for good.
		{"past slow phase", 5 * ms, []func(Duration) float64{func(at Duration) float64 {
			if at >= Second && at < 1300*ms {
				return 64 * kib
			}
			return 8 * mib
		}, steadyRate(4 * mib)}, nil, []flow{{n: 1, size: 16 * mib}, {at: 15 * Second, n: 1, size: 32 * mib}}, 6 * Second},
		// Copies for a less-preferred tier do not wait for its turn.
		{"drop of the first tier", 25 * ms, []func(Duration) float64{slows(256 * kib), fast}, []pipeChange{{pipe: 1, prio: 3}}, []flow{{n: 1, size: 4 * mib, fin: true}}, 1500 * ms},
		{"drain", 25 * ms, []func(Duration) float64{slows(128 * kib), steadyRate(4 * mib)}, []pipeChange{{at: 320 * ms, drain: true}}, []flow{{n: 1, size: 4 * mib, fin: true}}, 2500 * ms},
		// The FIN leaves the slow pipe with the data.
		{"end", 25 * ms, []func(Duration) float64{slows(128 * kib), fast}, nil, []flow{{n: 1, size: 2560 * kib, fin: true}}, 1200 * ms},
		{"end of 4M", 25 * ms, []func(Duration) float64{slows(128 * kib), fast}, nil, []flow{{n: 1, size: 4 * mib, fin: true}}, 1300 * ms},
		// The loss of the slow pipe finds copies queued for a target that
		// a change of the settings then takes away.
		{"loss of a queued copy", 10 * ms, []func(Duration) float64{steadyRate(1.2431542743177426 * mib), dropRate(100*ms, 2.0754114528328307*mib, 0.022155465550643027*mib), steadyRate(0.0757973617137122 * mib)},
			[]pipeChange{{at: 2 * Second, pipe: 1, prio: 3}}, []flow{{n: 1, size: 200, every: 20 * ms, count: 100}, {n: 64, size: 128 * kib, fin: true}}, 9 * Second},
	} {
		t.Run(c.name, func(t *testing.T) {
			x := newSlowSim(t, c.delay, PolicyAffinity, c.rates...)
			x.measureService()
			took := x.play(120*Second, c.changes, c.flows...)
			end := took[len(took)-1].end
			t.Logf("%d ms, %d suspicions, %d KiB sent twice", end/ms, x.suspicions(), x.end[0].SessionStats().BytesReinjected/kib)
			if end < 0 || end > c.most {
				t.Errorf("ended after %d ms, want at most %d", end/ms, c.most/ms)
			}
		})
	}
}

// A long transfer goes back to the preferred tier once that has room again,
// also when its own pipe moves to a lower tier. It leaves a pipe that becomes
// standby at once.
func TestReturnToFirstTier(t *testing.T) {
	skipUnderRace(t)
	const mib, ms = 1 << 20, Millisecond
	slowPhase := func(at Duration) float64 {
		if at >= Second && at < 4*Second {
			return 1.2 * mib
		}
		return 24 * mib
	}
	for _, c := range []struct {
		name    string
		rates   [2]func(Duration) float64
		changes []pipeChange
		pipe    int       // that carries little
		most    [2]uint64 // bytes on it: of 1 stream, and of 8, whose backlog overflows more
	}{
		{"slow phase", [2]func(Duration) float64{slowPhase, steadyRate(12 * mib)}, []pipeChange{{pipe: 1, prio: 3}}, 1, [2]uint64{72 * mib, 140 * mib}},
		{"lower priority", [2]func(Duration) float64{steadyRate(12 * mib), steadyRate(24 * mib)}, []pipeChange{{pipe: 1, prio: 3}, {at: Second, prio: 5}}, 0, [2]uint64{30 * mib, 120 * mib}},
		{"standby", [2]func(Duration) float64{steadyRate(12 * mib), steadyRate(12 * mib)}, []pipeChange{{pipe: 1, prio: 3}, {at: Second, standby: true}}, 0, [2]uint64{14 * mib, 14 * mib}},
	} {
		t.Run(c.name, func(t *testing.T) {
			for i, n := range []int{1, 8} {
				x := newSlowSim(t, 10*ms, PolicyAffinity, c.rates[0], c.rates[1])
				x.far = []Duration{10 * ms, 30 * ms}
				took := x.play(60*Second, c.changes, flow{n: n, size: 256 * mib / n})
				sent := x.pipes[c.pipe].out.snd.so
				t.Logf("%d streams: %d ms, %d MiB", n, took[0].end/ms, sent/mib)
				if took[0].end < 0 || sent > c.most[i] {
					t.Errorf("%d streams: pipe %d carried %d MiB, want at most %d", n, c.pipe, sent/mib, c.most[i]/mib)
				}
			}
		})
	}
}

// A direction that spreads and has used up its credit does not wait for the
// few bytes it gave a pipe that then got slow.
func TestSpreadLeavesSlowPipe(t *testing.T) {
	skipUnderRace(t)
	const kib, mib, ms = 1 << 10, 1 << 20, Millisecond
	for _, policy := range []Policy{PolicySpreadETA, PolicySpreadRoundRobin, PolicySpreadRateWeighted} {
		for _, to := range []float64{16 * kib, 128 * kib} {
			for _, delay := range []Duration{ms, 25 * ms} {
				// What the credit leaves over differs with the start.
				for i := range 40 {
					x := newSlowSim(t, delay, policy, dropRate(100*ms, 1.6*mib, to), steadyRate(47*mib))
					x.measureService()
					took := x.play(60*Second, nil, flow{at: 300*ms + Duration(i)*1700*Microsecond, n: 1, size: 4*mib + i*1237})
					if end := took[0].end; end < 0 || end > 600*ms {
						t.Errorf("policy %v, %.0f KiB/s, %d ms, start %d: ended after %d ms", policy, to/kib, delay/ms, i, end/ms)
					}
				}
			}
		}
	}
}

// A pipe that carried nothing for a while is no slower for it: once dead,
// it is found as fast as one that never paused.
func TestDeadPipeAfterOutage(t *testing.T) {
	const kib = 1 << 10
	for _, stall := range []Duration{0, 300 * Millisecond, Second, 5 * Second} {
		for _, n := range []int{1300, 4000} {
			x := newSlowSim(t, 5*Millisecond, PolicyAffinity, steadyRate(8<<20))
			x.send(1<<20, 60*Second)
			from := x.now.Sub(x.start) + 500*Millisecond
			x.out = []outage{{0, from, from + stall}}
			x.until(500*Millisecond, func() bool { return false })
			x.send(n, 60*Second)
			x.until(3*Second, func() bool { return false })
			x.pending = cwPayload(200*kib, 5)
			x.until(8*Millisecond, func() bool { return false })
			if suspect, failed := x.kill(); suspect > 300*Millisecond || failed > 16*Second {
				t.Errorf("outage of %d ms, %d bytes: suspect after %d ms, failed after %d ms", stall/Millisecond, n, suspect/Millisecond, failed/Millisecond)
			}
		}
	}
}

// A pipe that stalled reports that fault once. Removed later, or while it
// still stalls, it ends as a planned drain.
func TestRemovedPipeAfterStall(t *testing.T) {
	const ms = Millisecond
	for _, c := range []struct {
		name string
		when OutState
	}{{"recovered", OutActive}, {"stalled", OutSuspect}} {
		t.Run(c.name, func(t *testing.T) {
			x := newSlowSim(t, 5*ms, PolicyAffinity, steadyRate(8<<20), steadyRate(9<<20))
			s := x.end[0]
			p := s.boundPipe(x.stream)
			for x.send(64<<10, 60*Second); p == nil; p = s.boundPipe(x.stream) {
				x.send(64<<10, 60*Second)
			}
			from := x.now.Sub(x.start)
			for k, q := range x.pipes {
				if q == p {
					x.out = []outage{{k, from, from + 500*ms}}
				}
			}
			faults := 0
			var last DirectionHealth
			x.placed = func() {
				for e, ok := s.PollEvent(); ok; e, ok = s.PollEvent() {
					if e.Kind == EvPipeHealth && e.Pipe == p.id && e.Dir == DirOut {
						if last = e.HealthAfter; failedHealthEdge(e.HealthBefore, last) {
							faults++
						}
					}
				}
			}
			x.pending = cwPayload(64<<10, 3)
			if !x.until(10*Second, func() bool { return p.mp.suspects != 0 && p.mp.out == c.when }) {
				t.Fatal("the pipe does not stall and get there")
			}
			// A planned drain must wait for the idle sibling's probe ACK.
			if !x.until(100*ms, func() bool {
				covered, _ := s.Coverage([]uint64{p.id})
				return covered == DirectionBoth && p.mp.out == c.when
			}) {
				t.Fatal("no proven alternative for drain")
			}
			if err := s.RemovePipe(p.id, true); err != nil {
				t.Fatal(err)
			}
			if !x.until(10*Second, func() bool { return last.State == HealthEnded }) {
				t.Fatalf("the pipe does not end: %+v", last)
			}
			if last.Reason != HealthPlannedDrain || faults != 1 {
				t.Errorf("ended for %v after %d faults, want %v after 1", last.Reason, faults, HealthPlannedDrain)
			}
		})
	}
}
