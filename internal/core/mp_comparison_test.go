package core

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

// unmeasuredCost bounds what a slower pipe may cost against the fastest one
// alone: a quarter, the round trips that find it out, and what it holds by
// then, a first window.
func unmeasuredCost(control, delay Duration, slow float64) Duration {
	return control + control/4 + 8*delay + Duration(initialFlight/slow*1e9)
}

// Pair each heterogeneous link with its fast-only control on the same clock.
func TestRoutingHeterogeneous(t *testing.T) {
	skipUnderRace(t)
	for seed := range uint64(12) {
		r := rand.New(rand.NewPCG(seed+0xa836578d, 0xad193c1b))
		delay := Duration(float64(Millisecond) * math.Pow(200, r.Float64()) / 2)
		fast := 1e6 * math.Pow(32, r.Float64())
		slow := 12500 * math.Pow(fast/12500, r.Float64())
		for _, policy := range []Policy{PolicyAffinity, PolicySpreadETA, PolicySpreadRateWeighted, PolicySessionAffinity} {
			var control Duration
			for _, layout := range []string{"single", "standby", "fast-first", "slow-first"} {
				rates := []func(Duration) float64{steadyRate(fast)}
				good := 0
				if layout != "single" {
					rates = append(rates, steadyRate(slow))
				}
				if layout == "slow-first" {
					rates[0], rates[1] = rates[1], rates[0]
					good = 1
				}
				x := newSlowSim(t, delay, policy, rates...)
				s := x.end[0]
				if layout == "standby" {
					x.pipes[1].mp.sendStandby = new(true)
				}
				var firstTrial, firstFast, secondTrial Time
				var fastBytes, extra uint64
				var last *pathTrial
				x.trace = func(p *Pipe, pos uint64, _ Time) {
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
						if d.trial {
							extra += d.n
							if firstTrial == 0 {
								firstTrial = x.now
								last = s.mp.trial
							} else if last != s.mp.trial && secondTrial == 0 {
								secondTrial = x.now
							}
						}
						if d.fresh && p == x.pipes[good] {
							fastBytes += d.n
							if firstFast == 0 {
								firstFast = x.now
							}
						}
					}
				}
				const amount = 1 << 20
				x.send(amount, 120*Second)
				elapsed := x.now.Sub(x.start)
				if layout == "single" {
					control = elapsed
				}
				// session-affinity goes by delay, here the same on both.
				if most := unmeasuredCost(control, delay, slow); elapsed > most && policy != PolicySessionAffinity {
					t.Errorf("seed %d, policy %d, %s: %d ms, want at most %d", seed, policy, layout, elapsed/Millisecond, most/Millisecond)
				}
				if layout == "standby" && extra != 0 {
					t.Errorf("standby received %d measurement bytes", extra)
				}
				ms := func(at Time) int64 {
					if at == 0 {
						return -1
					}
					return at.Sub(x.start) / Millisecond
				}
				t.Logf("pair seed=%d policy=%d layout=%s fast=%.3f slow=%.3f rtt=%.2f ratio=%.4f elapsed=%d first=%d share=%.4f trial=%d try=%d retry=%d", seed, policy, layout, fast*8e-6, slow*8e-6, float64(delay)/5e5, float64(control)/float64(elapsed), elapsed/Millisecond, ms(firstFast), float64(fastBytes)/amount, extra, ms(firstTrial), ms(secondTrial))
			}
		}
	}
}

// The single-pipe control has the same propagation and fastest service.
// Running both orders exposes accidental dependence on pipe IDs.
func TestRoutingPermutations(t *testing.T) {
	skipUnderRace(t)
	counts := rand.New(rand.NewPCG(0xb34771, 0xae28)).Perm(16)
	for seed := range uint64(24) {
		flows := 1 + counts[int(seed)%len(counts)]
		r := rand.New(rand.NewPCG(0x17f2dcb+seed, 0x397cb471))
		delay := Duration(float64(Millisecond) * math.Pow(600, r.Float64()) / 2)
		gap := math.Pow(1000, r.Float64())
		minFast := max(1e6, 12500*gap)
		fast := minFast * math.Pow(125e6/minFast, r.Float64())
		pipes := 2 + r.IntN(3)
		rates := make([]float64, pipes)
		rates[0], rates[1] = fast, fast/gap
		for k := 2; k < pipes; k++ {
			rates[k] = fast / math.Pow(gap, r.Float64())
		}
		r.Shuffle(pipes, func(i, j int) { rates[i], rates[j] = rates[j], rates[i] })
		for _, policy := range []Policy{PolicyAffinity, PolicySpreadETA, PolicySpreadRateWeighted} {
			run := func(order string, speeds []float64) Duration {
				links := make([]func(Duration) float64, len(speeds))
				for i, v := range speeds {
					links[i] = steadyRate(v)
				}
				x := newSlowSim(t, delay, policy, links...)
				size := (1 << 20) / flows
				half := uint64(size*flows) / 2
				sent := uint64(0)
				tail := make([]uint64, len(speeds))
				// Count original placements in the second half of the payload.
				x.trace = func(p *Pipe, pos uint64, _ Time) {
					l := &p.out.lanes[0].log
					for i := l.n - 1; i >= 0; i-- {
						e := l.at(i)
						if e.end < pos {
							break
						}
						if e.end == pos && e.d.kind == dStream && e.d.fresh {
							pre := x.end[0].streams[e.d.id].snd.preLen
							end := e.d.off + e.d.n
							next := sent + end - min(end, max(pre, e.d.off))
							tail[slices.Index(x.pipes, p)] += next - min(next, max(half, sent))
							sent = next
						}
					}
				}
				elapsed, _ := x.many(flows, size)
				if sent != uint64(size*flows) {
					t.Fatalf("seed %d traced %d of %d", seed, sent, size*flows)
				}
				var total float64
				for _, v := range speeds {
					total += v
				}
				for i, v := range speeds {
					t.Logf("portion seed=%d policy=%d flows=%d order=%s pipe=%d actual=%.6f ideal=%.6f", seed, policy, flows, order, i, float64(tail[i])/float64(sent-half), v/total)
				}
				return elapsed
			}
			best := run("single", []float64{fast})
			forward := run("forward", rates)
			slices.Reverse(rates)
			reversed := run("reversed", rates)
			slices.Reverse(rates)
			if most := unmeasuredCost(best, delay, slices.Min(rates)); max(forward, reversed) > most {
				t.Errorf("seed %d, policy %d: %d and %d ms, want at most %d", seed, policy, forward/Millisecond, reversed/Millisecond, most/Millisecond)
			}
			t.Logf("order seed=%d policy=%d paths=%d rtt=%.3f fast=%.3f gap=%.3f control=%d forward=%.4f reversed=%.4f", seed, policy, pipes, float64(delay)/5e5, fast*8e-6, gap, best/Millisecond, float64(forward)/float64(best), float64(reversed)/float64(best))
		}
	}
}

// Replay simultaneous service intervals. A shared server delivers
// exactly the measured copies plus the remainder on the source.
func TestRoutingOverlap(t *testing.T) {
	for seed := range uint64(200) {
		r := rand.New(rand.NewPCG(0x408ac7+seed, 0x8128b))
		shared := seed%2 == 0
		rtt := Duration(float64(Millisecond) * math.Pow(600, r.Float64()))
		rate := 12500 * math.Pow(1e4, r.Float64())
		factor := 1.2 * math.Pow(1000/1.2, r.Float64())
		s, st := placementSession(2, PolicyAffinity, 1<<20)
		p, q := s.pipes[0], s.pipes[1]
		s.bind(st, p)
		begin := s.now.Add(rtt)
		drop := begin.Add(r.Int64N(2*rtt) - rtt)
		finish := begin.Add(rtt)
		pRate, qRate, overlap := rate, rate, 0.0
		s.workProbe = &workProbe{service: func(pipe *Pipe, now Time) serviceReading {
			v := pRate
			if pipe == q {
				v = qRate
			}
			if v == 0 {
				return serviceReading{high: math.Inf(1)}
			}
			c := exactService(now, v, rtt)
			if pipe == p {
				c.high += overlap
			}
			return c
		}}
		trialRate := rate * r.Float64()
		var moved Time
		for i := range 3 {
			end := finish.Add(Duration(i) * max(rtt, judgeEvery))
			s.SetNow(end)
			// Integrate the actual rates across the change within the round.
			prior := min(rtt, max(0, drop.Sub(end.Add(-rtt))))
			total := rate * (float64(prior) + float64(rtt-prior)/factor) / float64(rtt)
			pRate, qRate = total, rate
			if i == 0 {
				qRate = trialRate
				if shared {
					qRate = min(qRate, total*r.Float64())
					pRate -= qRate
				}
				bytes := uint64(math.Ceil(qRate * float64(rtt) / 1e9))
				overlap = float64(bytes) * 1e9 / float64(rtt)
			} else {
				overlap = 0
				if shared {
					qRate = total
				}
			}
			for _, y := range s.pipes {
				routingReading(s, y, 0, rtt, 0)
			}
			s.refreshBindings(s.buildGate(&s.mp.gateBuf))
			if s.boundPipe(st) == q {
				moved = end
				break
			}
		}
		if shared == (moved != 0) {
			t.Fatalf("seed %d shared %t move %d", seed, shared, moved)
		}
		t.Logf("overlap seed=%d shared=%t factor=%.4f delay_ms=%.4f", seed, shared, factor, float64(max(0, moved.Sub(drop)))/1e6)
	}
}
