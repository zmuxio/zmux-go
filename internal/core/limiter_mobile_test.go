package core

import (
	"math"
	"math/rand"
	"slices"
	"testing"
)

// mobileRun uses common random numbers for the channel and the handoff
// clock. Oracle has instantaneous window control only. trueBucket
// also knows the pacing rate. Causal sees ordered, delayed reports.
// Inject substitutes only the delayed service reading in the controller.
func mobileRun(t *testing.T, name string, seed int64, jitter Duration, rates, delays [2]float64, hold int, outage Duration, oracle string) float64 {
	t.Helper()
	r := rand.New(rand.NewSource(seed))
	noise := rand.New(rand.NewSource(^seed))
	pick := func(v [2]float64) float64 { return v[0] * math.Pow(v[1]/v[0], r.Float64()) }
	p := newPathSim(pick(rates)*125000, Duration(pick(delays)*float64(Millisecond)))
	p.coalesce, p.timed = true, true

	var offered float64
	var qs []Duration
	var start uint64

	const warm, total = 5000, 125000
	type observation struct {
		at    Time
		rate  float64
		delay Duration
	}
	var pending []observation
	var visible observation
	var observedRate float64
	var next Time
	const h = 25 * Millisecond
	for i := range total {
		oldQueue := p.queue()
		changed := hold > 0 && i%hold == 0
		if changed {
			p.change(pick(rates)*125000, 0)
			p.delay = Duration(pick(delays) * float64(Millisecond))
		}
		if outage > 0 && i%20000 == 15000 {
			p.change(p.rate, outage)
		}
		extra := noise.Int63n(jitter + 1)
		if oracle != "" {
			// Reports remain ordered. A blackout delays feedback and
			// service. A change cannot become visible through the blackout.
			switch {
			case i == 0 || oracle == "oracle" || oracle == "trueBucket":
				visible = observation{p.now, p.rate, p.delay}
				observedRate = p.rate
			case changed:
				at := max(p.offline, p.now.Add(oldQueue)).Add(p.delay + h + jitter)
				pending = append(pending, observation{at, p.rate, p.delay})
			}
			if p.now >= p.offline {
				for len(pending) > 0 && pending[0].at <= p.now {
					visible = pending[0]
					pending = pending[1:]
					if visible.rate < observedRate {
						observedRate = visible.rate
					}
				}
				if p.now >= next && observedRate < visible.rate {
					observedRate = min(observedRate*2, visible.rate)
					next = p.now.Add(visible.delay + h + jitter)
				}
			}
			if oracle == "inject" {
				p.lim.record(p.now, visible.rate, true, 0)
			} else {
				win := visible.delay + jitter
				if oracle != "oracle" {
					win += h
					p.oracleRate = observedRate
					p.lim.jitter = jitter
				}
				p.oracle = bytesAt(observedRate, win) + 2*max(uint64(p.s.cfg.SpreadChunk), bytesAt(observedRate, limGranularity))
			}
		}
		sent := p.sent
		p.step()
		if p.sent > sent {
			p.late(extra)
		}
		if i+1 == warm {
			start = p.acked
		}
		if i >= warm {
			offered += p.rate / 1000
			qs = append(qs, p.queue())
		}
	}
	slices.Sort(qs)
	at := func(f float64) int64 { return qs[int(f*float64(len(qs)-1))] / Millisecond }
	used := float64(p.acked-start) / offered
	if oracle != "" {
		name = oracle + " " + name
	}
	t.Logf("%-34s seed %d: used %5.1f%% of capacity, queue median %d ms, p95 %d ms, max %d ms", name, seed, 100*used, at(.5), at(.95), at(1))
	return used
}

// A steady path keeps 90 % of its capacity. Where the jitter is 2.5 times the
// round trip, a run of 120 s differs by several percent from seed to seed: a
// few late reports in a row decide it. There the mean of the seeds keeps 90 %,
// and each of them 80 %.
func TestLimiterMobile(t *testing.T) {
	skipUnderRace(t)
	ms := Millisecond
	for _, oracle := range []string{"oracle", "trueBucket", "causal", "inject", ""} {
		var sum float64
		for _, seed := range []int64{1, 2, 3, 4, 5, 6} {
			fixed := [2]float64{20, 20}
			d80 := [2]float64{80, 80}
			mobileRun(t, "steady 20M 80ms jitter 0", seed, 0, fixed, d80, 0, 0, oracle)
			mild := mobileRun(t, "steady 20M 80ms jitter 50", seed, 50*ms, fixed, d80, 0, 0, oracle)
			wild := mobileRun(t, "steady 20M 80ms jitter 200", seed, 200*ms, fixed, d80, 0, 0, oracle)
			sum += wild
			if oracle == "" && (mild < .9 || wild < .8) {
				t.Errorf("seed %d: %.1f%% used at 50 ms of jitter, %.1f%% at 200 ms", seed, 100*mild, 100*wild)
			}
			mobileRun(t, "wander 2-40M 60-250ms jitter 50", seed, 50*ms, [2]float64{2, 40}, [2]float64{60, 250}, 2000, 0, oracle)
			mobileRun(t, "rail: same, each 1s, 2s outages", seed, 100*ms, [2]float64{2, 40}, [2]float64{60, 250}, 1000, 2*Second, oracle)
		}
		if oracle == "" && sum/6 < .9 {
			t.Errorf("%.1f%% used on average at 200 ms of jitter", 100*sum/6)
		}
	}
}

func TestLimiterStep(t *testing.T) {
	for _, j := range []Duration{0, 1, 3, 10} {
		for _, pair := range [][2]float64{{20, 100}, {500, 1000}, {100, 100}} {
			p := newPathSim(pair[0]*125000, 50*Millisecond)
			p.coalesce, p.timed = true, true
			p.jitter.jitter, p.jitter.rnd = j*Millisecond, 123
			p.run(5 * Second)
			p.change(pair[1]*125000, 0)
			if pair[0] == pair[1] {
				p.delay = 80 * Millisecond
			}
			p.run(4 * Second)
			got := float64(p.run(Second)) / p.rate
			if got < .7 {
				t.Errorf("%v jitter %d ms: lost supply", pair, j)
			}
			t.Logf("step: %v j%d fill %.3f P%.2f q%.2f R%.3f u%.3f", pair, j, got, float64(p.lim.baseD)/1e6, float64(p.queue())/1e6, p.lim.re.value()/125000, float64(p.lim.u)/1e6)
		}
	}
}

func TestLimiterRenew(t *testing.T) {
	p := newPathSim(125e6, 200*Millisecond)
	p.coalesce, p.timed = true, true
	p.jitter.jitter, p.jitter.rnd = Millisecond, 123
	var worst float64 = 2
	var at int
	for i := range 1000 {
		got := float64(p.run(100*Millisecond)) * 10 / p.rate
		if i >= 800 && got < worst {
			worst, at = got, i
			l := p.lim
			t.Logf("low %.1f fill%.3f P%.2f q%.2f r%.2f u%.2f J%.2f age%.2f", float64(i)/10, got, float64(l.baseD)/1e6, float64(p.queue())/1e6, l.re.value()/125000, float64(l.u)/1e6, float64(l.jitter)/1e6, float64(p.now.Sub(l.re.slope.at))/1e9)
		}
	}
	if _, ok := p.lim.base(p.now); !ok || worst == 0 {
		t.Error("lost delivery or propagation across renewal")
	}
	t.Logf("renew: worst %.3f at %.1f s P%.3f age %.3f", worst, float64(at)/10, float64(p.lim.baseD)/1e6, float64(p.now.Sub(p.lim.baseV.at))/1e9)
}

func TestLimiterOutage(t *testing.T) {
	p := newPathSim(12.5e6, 80*Millisecond)
	p.coalesce, p.timed = true, true
	p.jitter.jitter, p.jitter.rnd = 3*Millisecond, 123
	p.run(5 * Second)
	down := p.now.Add(2 * Second)
	p.change(p.rate, 2*Second)
	var peak float64
	for range 4000 {
		p.step()
		r, m := slopeReading(p.lim.pathState, p.now)
		if m.known && p.now >= down {
			peak = max(peak, r)
		}
	}
	if peak > 1.3*p.rate || peak < .7*p.rate {
		t.Error("unstable service after handover")
	}
	t.Logf("outage: peak %.2f end %.2f", peak/125000, p.lim.re.value()/125000)
}

// A reconnect releases two timed reports in close succession after idle.
func TestLimiterCompressedStart(t *testing.T) {
	p := newPathSim(12.5e6, 80*Millisecond)
	p.timed = true
	p.run(5 * Second)
	p.paused = true
	p.run(12 * Second)
	p.paused = false
	p.run(2 * Millisecond)
	p.paused = true
	for i := 0; i < 200 && len(p.pending) < 2; i++ {
		p.step()
	}
	if len(p.pending) < 2 {
		t.Fatal("missing reports")
	}
	for i := range p.pending {
		p.pending[i].at = p.now.Add(2*Second + Duration(i+1)*Millisecond)
		p.pending[i].receivedAt = p.now.Add(2*Second + Duration(i)*50*Microsecond)
	}
	p.run(2*Second + 2*Millisecond)
	r, m := slopeReading(p.lim.pathState, p.now)
	if m.known {
		t.Error("priced a compressed flight")
	}
	t.Logf("compressed: rate %.3f known %t u %.3f", r/125000, m.known, float64(p.lim.u)/1e6)
}

func (p *pathSim) late(extra Duration) {
	n := len(p.arrivals)
	a := &p.arrivals[n-1]
	a.lag += extra
	a.at = a.done.Add(a.lag)
	if n > 1 {
		a.at = max(a.at, p.arrivals[n-2].at)
	}
}
