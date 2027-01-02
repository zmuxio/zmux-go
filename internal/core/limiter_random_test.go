package core

import (
	"math"
	"math/rand"
	"slices"
	"testing"
)

// A reliable ordered carrier with a finite service queue, token bucket
// and retransmissions. Overflow waits at the sender. A lost run uses
// capacity again and holds following deliveries for one repair RTT.
type randomCarrier struct {
	p                    *pathSim
	rng, noise, loss     *rand.Rand
	reverseDelay         Duration
	damaged              uint64
	forward, reverse     Duration
	depth, burst, credit uint64
	used, good           uint64
	repair, arrival      Time
	lossAt               uint64
}

func (c *randomCarrier) configure() {
	p := c.p
	logSample := func(low, high float64) float64 { return low * math.Pow(high/low, c.rng.Float64()) }
	p.rate = logSample(.1, 1000) * 125000
	p.delay = Duration(logSample(1, 600) * float64(Millisecond))
	c.forward = Duration(logSample(.001, 1) * float64(p.delay))
	c.reverse = Duration(logSample(.001, 1) * float64(p.delay))
	c.depth = max(1500, bytesAt(p.rate, Duration(float64(p.delay)*logSample(.1, 8))))
	c.burst = max(1500, bytesAt(p.rate, Duration(logSample(1, 100)*float64(Millisecond))))
	c.credit = min(c.credit, c.burst)
}

func (c *randomCarrier) tail(scale Duration) Duration {
	// Pareto excess with tail index two. Use independent directional scales.
	return Duration(float64(scale) * (1/math.Sqrt(1-c.noise.Float64()) - 1))
}

func (c *randomCarrier) step(now Time) {
	p := c.p
	forward := c.tail(c.forward)
	c.reverseDelay = c.tail(c.reverse)
	c.credit = min(c.burst, c.credit+uint64(p.rate/1000))
	n := min(c.credit, p.sent-c.good, c.depth)
	if n == 0 {
		return
	}
	c.credit -= n
	c.used += n
	if c.used >= c.lossAt {
		// Packet runs and the distances between them are in wire bytes.
		c.damaged += 1500 * uint64(2+c.loss.Intn(15))
		c.lossAt = c.used + 1500*uint64(1+c.loss.Intn(2000))
		c.repair = now.Add(p.delay)
	}
	lost := min(c.damaged, n)
	c.damaged -= lost
	n -= lost
	if n == 0 {
		return
	}
	c.good += n
	c.arrival = max(c.arrival, c.repair, now.Add(p.delay/2+forward))
	p.arrivals = append(p.arrivals, simArrival{at: c.arrival, pos: c.good})
}

// Each trace uses a separate channel RNG, independent of the sender.
// These distributions are test inputs, never inputs to the controller.
func TestLimiterRandomCarrier(t *testing.T) {
	skipUnderRace(t)
	const cases = 64
	var util, queue []float64
	for k := range cases {
		seed := int64(0x539c137a + k)
		p := newPathSim(1, 1)
		c := &randomCarrier{p: p, rng: rand.New(rand.NewSource(seed)), noise: rand.New(rand.NewSource(^seed)), loss: rand.New(rand.NewSource(seed << 1)), lossAt: 1500 * uint64(1+k)}
		p.link, p.coalesce, p.timed = c, true, k%2 == 0
		var capacity float64
		var qs []Duration
		var next int
		for i := range 24000 {
			if i == next {
				c.configure()
				next += 1 + c.rng.Intn(8000)
			}
			p.step()
			capacity += p.rate / 1000
			qs = append(qs, timeAt(p.sent-c.good, p.rate))
			if p.acked > c.good || c.good > p.sent || math.IsNaN(p.lim.tokens) {
				t.Fatal(seed, i, "delivery ledger")
			}
		}
		slices.Sort(qs)
		u := 100 * float64(p.acked) / capacity
		q := float64(qs[95*len(qs)/100]) / float64(Millisecond)
		util = append(util, u)
		queue = append(queue, q)
		t.Logf("trace %d timed=%t use %.3f q95 %.3f", seed, p.timed, u, q)
	}
	for i, v := range [][]float64{util, queue} {
		slices.Sort(v)
		var sum float64
		for _, a := range v {
			sum += a
		}
		t.Logf("%s mean %.3f min %.3f p10 %.3f p50 %.3f p90 %.3f max %.3f", []string{"use", "q95ms"}[i], sum/cases, v[0], v[cases/10], v[cases/2], v[9*cases/10], v[cases-1])
	}
}
