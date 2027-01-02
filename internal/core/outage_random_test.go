package core

import (
	"bytes"
	"math"
	"math/rand/v2"
	"strconv"
	"testing"
)

// A reliable FIFO with head retransmission, burst credit and competing
// backlog. Each direction changes independently, including on the ACK path.
type outageLink struct {
	rng                           *rand.Rand
	up, change, free, last, ready Time
	rto, delay, burst             Duration
	rate                          float64
	queued                        int
}

func (l *outageLink) reshape(now Time) {
	l.rate = math.Pow(10, 4*l.rng.Float64()) * 0.1e6 / 8
	l.burst = Duration(l.rng.Float64() * float64(l.delay))
	l.free = max(l.free, now.Add(Duration((math.Pow(10, 2*l.rng.Float64())-1)*float64(l.delay)/10)))
}

func (l *outageLink) schedule(now Time, q []cwMsg) {
	for k := l.queued; k < len(q); k++ {
		at := max(now, l.ready)
		for wait := l.rto; at < l.up; wait *= 2 {
			at = at.Add(wait)
		}
		l.ready = at
		if at >= l.change {
			l.reshape(at)
			l.change = Never
		}
		cost := Duration(float64(len(q[k].data)) * float64(Second) / l.rate)
		l.free = max(l.free, at.Add(-l.burst)).Add(cost)
		// Pareto tail with shape 2, scaled to the one-way propagation time.
		jitter := Duration((1/math.Sqrt(1-l.rng.Float64()) - 1) * float64(l.delay) / 10)
		l.last = max(l.last, max(at, l.free).Add(l.delay).Add(jitter))
		q[k].at = l.last
	}
	l.queued = len(q)
}

func TestOutageDistribution(t *testing.T) {
	for n := range 32 {
		t.Run(strconv.Itoa(n), func(t *testing.T) { sampleOutage(t, uint64(n)) })
	}
}

func sampleOutage(t *testing.T, seed uint64) {
	t.Helper()
	rng := rand.New(rand.NewPCG(seed, seed+1))
	m := quietPair(t, 2, false, 0)
	m.run(rng.Int64N(Second), func() bool { return false })
	start := m.now
	first := start.Add(rng.Int64N(6 * Second))
	up := [2]Time{first, first.Add(rng.Int64N(3 * Second))}
	if rng.IntN(2) == 1 {
		up[0], up[1] = up[1], up[0]
	}
	ids := [2]uint64{0, m.end[0].pipes[1].id}
	var links [2][2]outageLink
	for j := range ids {
		rtt := Duration(1+rng.IntN(600)) * Millisecond
		share := 1 + rng.Int64N(rtt-1)
		for i, d := range []Duration{share, rtt - share} {
			l := &links[i][j]
			l.rng = rand.New(rand.NewPCG(rng.Uint64(), rng.Uint64()))
			l.delay, l.up, l.rto = d, up[j], max(200*Millisecond, rtt)
			l.change = l.up.Add(rng.Int64N(3 * Second))
			l.reshape(l.up)
		}
	}
	m.outageProbe(1, ids[rng.IntN(2)])
	st, err := m.end[0].TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	data := cwPayload(32768, 4)
	if n, err := m.end[0].Write(st, data, true); err != nil || n != len(data) {
		t.Fatal(n, err)
	}
	m.flush(0)
	reader := cwReader{m: m, i: 1}
	var lost, delivered Time
	for m.now.Sub(start) < 20*Second {
		next := start.Add(20 * Second)
		for i, s := range m.end {
			next = min(next, s.NextTimeout())
			for j, id := range ids {
				p := s.pipe(id)
				if p == nil || p.mp.out == OutFailed {
					if lost == 0 {
						lost = m.now
					}
					m.link(i^1, id, 0).silent = true
				}
				l := &links[i][j]
				c := m.link(i, id, 0)
				l.schedule(m.now, c.q)
				if !c.silent && len(c.q) > 0 {
					next = min(next, c.q[0].at)
				}
			}
		}
		next = max(next, m.now.Add(Millisecond))
		for i := range links {
			for j, id := range ids {
				c := m.link(i, id, 0)
				for _, rec := range c.q {
					if c.silent || rec.at > next {
						break
					}
					links[i][j].queued--
				}
			}
		}
		m.now = next.Add(-Millisecond)
		m.step()
		reader.read()
		if delivered == 0 && len(reader.got) > 0 {
			delivered = m.now
		}
	}
	if !bytes.Equal(reader.got, data) {
		t.Errorf("received %d of %d bytes", len(reader.got), len(data))
	}
	if lost != 0 && lost < first {
		t.Error("failed during common silence")
	}
	t.Logf("seed %d, first path up at %d ms, first byte at %d ms, both survived: %t",
		seed, first.Sub(start)/Millisecond, delivered.Sub(start)/Millisecond, lost == 0)
}
