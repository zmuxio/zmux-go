package core

import (
	"slices"
	"testing"
	"time"
)

// Each sender's reports wait behind the other's data. Sample the wait
// a small write would see at the carrier every millisecond.
func TestLimiterDuplexStartup(t *testing.T) {
	const rate, rtt = 280000, 100 * Millisecond
	for _, tc := range []struct {
		visible bool
		offset  int // milliseconds before the second sender starts
	}{{false, 0}, {true, 0}, {true, 1000}} {
		a, b := newPathSim(rate, rtt), newPathSim(rate, rtt)
		for _, p := range []*pathSim{a, b} {
			p.timed, p.coalesce, p.lim.unpaced = true, true, tc.visible
		}
		step := func() {
			a.reverseBusy, b.reverseBusy = b.busy, a.busy
			a.step()
			b.step()
		}
		for i := range 5000 {
			b.paused = i < tc.offset
			step()
		}
		start := a.received
		waits := make([]Duration, 35000)
		for i := range waits {
			step()
			waits[i] = a.queue()
			if tc.offset != 0 {
				// With staggered starts the two queues differ. Include both
				// directions and propagation for a small round trip.
				waits[i] += b.queue() + rtt
			}
		}
		slices.Sort(waits)
		median, p95 := waits[len(waits)/2], waits[len(waits)*95/100]
		fill := float64(a.received-start) / (35 * rate)
		t.Logf("visible %t, offset %d ms: median %v, p95 %v, fill %.2f%%", tc.visible, tc.offset, time.Duration(median), time.Duration(p95), 100*fill)
		if !a.lim.re.measured || !b.lim.re.measured {
			t.Error("missing service measurement")
		}
		if tc.offset != 0 {
			// Allow 30% over the 2.2 s median and 3.7 s p95 of v1.6.25.
			if median > 2200*Millisecond*13/10 || p95 > 3700*Millisecond*13/10 {
				t.Error("staggered round trip exceeded the latency budget")
			}
			continue
		}
		// Allow a round trip and the single pipe's low-water mark at
		// the median, and twice that wait at the tail.
		limit := rtt + timeAt(a.s.lowWaterFloor(), rate)
		if median > limit || p95 > 2*limit || fill < .8 {
			t.Error("symmetric queues or throughput out of bounds")
		}
	}
}

// A measured path still needs flight for reports delayed on their way back.
func TestLimiterReverseQueue(t *testing.T) {
	for _, visible := range []bool{false, true} {
		p := newPathSim(1e6, 100*Millisecond)
		p.timed, p.coalesce, p.lim.unpaced = true, true, visible
		p.run(10 * Second)
		run := func(seconds int) uint64 {
			start := p.received
			for range seconds * 1000 {
				p.reverseBusy = p.now.Add(5 * p.delay)
				p.step()
			}
			return p.received - start
		}
		run(5)
		fill := float64(run(20)) / (20 * p.rate)
		t.Logf("visible %t: fill %.2f%%", visible, 100*fill)
		if fill < .7 || !visible && fill < .9 {
			t.Errorf("visible %t: fill %.2f%%", visible, 100*fill)
		}
	}
}
