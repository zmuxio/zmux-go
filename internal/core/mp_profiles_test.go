package core

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

// Keep the packet sequence ordered on each carrier. The two directions
// and different carriers see independent tails and burst interruptions.
func TestRoutingProfiles(t *testing.T) {
	skipUnderRace(t)
	for _, cohort := range []string{"uniform", "equal", "change", "queue"} {
		pure := cohort == "uniform"
		var delays, extra []float64
		for seed := range uint64(64) {
			r := rand.New(rand.NewPCG(0x9ca375d1+seed, 0xf3ea48c2))
			logSample := func(low, high float64) float64 { return low * math.Pow(high/low, r.Float64()) }
			rtt := Duration(logSample(1, 600) * float64(Millisecond))
			mbps := logSample(.1, 1000)
			rate := mbps * 1e6 / 8
			at := Duration(r.Float64() * float64(4*rtt))
			after := logSample(.1, 1000) * 1e6 / 8
			if cohort == "equal" {
				after = rate
			}
			if pure {
				rtt = 50 * Millisecond
				after = rate
			}
			policy := []Policy{PolicyAffinity, PolicySpreadETA, PolicySpreadRoundRobin, PolicySpreadRateWeighted}[seed%4]
			x := newSlowSim(t, rtt/2, policy, dropRate(at, rate, after), steadyRate(rate))
			if cohort == "queue" {
				// A tail drop costs a retransmission round. The queued bytes
				// already ahead drain during that round. Later losses in the
				// same burst share the retransmission time on an ordered pipe.
				depth := logSample(1200, 1<<20)
				lost := 1 + r.IntN(8)
				var retry [2]Time
				x.admit = func(k int, begin Time, v float64) Time {
					if begin.Sub(x.now) > Duration(depth/v*1e9) && x.now >= retry[k] {
						retry[k] = x.now.Add(rtt)
					}
					if k == 0 && lost > 0 && x.now.Sub(x.start) >= at {
						retry[k] = max(retry[k], x.now.Add(rtt))
						lost--
					}
					return max(begin, retry[k])
				}
				t.Logf("queue seed=%d bytes=%.0f burst=%d", seed, depth, lost)
			}
			if cohort == "change" {
				burst := logSample(1<<10, 1<<20)
				x.bucket[0] = &allowance{rate: rate, burst: burst, tokens: burst, at: x.now}
				// Burst loss blocks a reliable byte stream until recovery.
				loss := Duration(r.Float64() * float64(4*rtt))
				x.out = []outage{{1, loss, loss + Duration(1+r.IntN(4))*rtt}}
			}
			var jitter [2][2]*rand.Rand
			for i := range jitter {
				for k := range jitter[i] {
					jitter[i][k] = rand.New(rand.NewPCG(r.Uint64(), r.Uint64()))
				}
			}
			x.transit = func(i, k int, d Duration) Duration {
				rng := jitter[i][k]
				if pure {
					return d + rng.Int64N(50*Millisecond)
				}
				scale := float64(d) * []float64{0.1, 0.5}[i]
				return d + Duration(scale*math.Abs(rng.NormFloat64())/math.Sqrt(max(rng.Float64(), 0.001)))
			}
			const n = 256 << 10
			var track profileTrace
			x.trace = track.record
			x.send(n, 120*Second)
			st := x.end[0].SessionStats()
			ms := float64(x.now.Sub(x.start)) / 1e6
			pct := float64(st.BytesOpportunistic) * 100 / n
			delays = append(delays, ms)
			extra = append(extra, pct)
			late, copied := track.lateBytes()
			t.Logf("profile cohort=%s seed=%d policy=%d rtt=%.3f mbps=%.4f after=%.4f at=%.3f elapsed=%.3f repair=%.4f redundant=%.4f trial=%d repairB=%d lateB=%d copiesB=%d reinjected=%d", cohort, seed, policy, float64(rtt)/1e6, rate*8e-6, after*8e-6, float64(at)/1e6, ms, pct, float64(st.BytesRedundant)*100/n, track.trial, track.repair, late, copied, st.BytesReinjected)
		}
		for name, v := range map[string][]float64{"elapsed_ms": delays, "repair_percent": extra} {
			slices.Sort(v)
			var sum float64
			for _, z := range v {
				sum += z
			}
			t.Logf("cohort=%s %s mean=%.3f p50=%.3f p95=%.3f worst=%.3f", cohort, name, sum/float64(len(v)), v[len(v)/2], v[len(v)*95/100], v[len(v)-1])
		}
	}
}

// Count bytes, including partial overlaps, on each ordered carrier.
type profileSpan struct {
	lo, hi uint64
	at     Time
}
type profileTrace struct {
	last              map[*Pipe]Time
	originals, copies []profileSpan
	repair, trial     uint64
}

func (v *profileTrace) record(p *Pipe, pos uint64, at Time) {
	if v.last == nil {
		v.last = make(map[*Pipe]Time)
	}
	at = max(v.last[p], at)
	v.last[p] = at
	l := &p.out.lanes[0].log
	for i := l.n - 1; i >= 0; i-- {
		e := l.at(i)
		if e.end < pos {
			break
		}
		d := e.d
		if e.end != pos || d.kind != dStream || d.n == 0 {
			continue
		}
		span := profileSpan{d.off, d.off + d.n, at}
		if d.fresh {
			v.originals = append(v.originals, span)
			continue
		}
		v.copies = append(v.copies, span)
		if d.trial {
			v.trial += d.n
		}
		if d.repair {
			v.repair += d.n
		}
	}
}
func (v *profileTrace) lateBytes() (late, total uint64) {
	for _, c := range v.copies {
		for _, o := range v.originals {
			lo, hi := max(o.lo, c.lo), min(o.hi, c.hi)
			if hi > lo {
				total += hi - lo
				if c.at > o.at {
					late += hi - lo
				}
			}
		}
	}
	return late, total
}
