package zmuxhttp

import (
	"testing"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
)

type slotFlight struct {
	sent, ack time.Time
	n         int
	retry     bool
}

type slotLink struct {
	pieceSizing
	q                   [16]slotFlight
	slots, limit, floor int
	now, link           time.Time
	seq                 uint32
	fixed, down         bool
	lastAck             time.Time
	noise               slotNoise
	reordered           int
}

// A response frees the earliest slot. Down Ack can advance only over
// a contiguous prefix, including any piece repeated after a failed attempt.
func (l *slotLink) next(ms, mb int, jitter, loss bool) int {
	k := 0
	for i := 1; i < l.slots; i++ {
		if l.q[i].ack.Before(l.q[k].ack) {
			k = i
		}
	}
	if r := l.q[k]; r.n != 0 {
		l.now = r.ack
		if !l.fixed && !r.retry {
			l.delivered(r.n, l.slots, l.limit, r.sent, l.now)
		}
	}
	n := l.size(l.limit, l.now)
	if l.now.After(l.link) {
		l.link = l.now
	}
	l.seq = l.seq*1664525 + 1013904223
	d := time.Duration(ms) * time.Millisecond
	if jitter {
		d += 3 * d * time.Duration(l.seq>>16) / 65536
	}
	serial := time.Duration(n) * 8000 / time.Duration(mb)
	if l.noise != (slotNoise{}) {
		d = l.noise.delay(d, l.seq)
		if l.noise.compete {
			serial = l.noise.service(l.link, serial)
		}
	}
	l.link = l.link.Add(serial)
	retry := loss && l.seq%100 == 0
	ack := l.link.Add(d)
	if retry {
		ack = ack.Add(d + serial)
	}
	if ack.Before(l.lastAck) {
		l.reordered++
	}
	if l.down && ack.Before(l.lastAck) {
		ack = l.lastAck
	}
	l.lastAck = ack
	l.q[k] = slotFlight{l.now, ack, n, retry}
	return n
}

func (l *slotLink) measure(ms, mb int, jitter, loss bool) (float64, int, time.Duration) {
	l.next(ms, mb, jitter, loss)
	start := l.now
	ahead := l.floor / 2
	var wait time.Duration
	total := 0
	for range 512 {
		link := l.link
		n := l.next(ms, mb, jitter, loss)
		total += n
		if ahead >= 0 {
			if ahead < n {
				wait = max(link.Sub(start), l.now.Sub(start)) + time.Duration(ahead)*8000/time.Duration(mb)
			}
			ahead -= n
		}
	}
	return float64(total) * 8000 / float64(l.now.Sub(start)), total / 512, wait
}

func newSlotLink(floor, k, p, ms int, seed uint32) *slotLink {
	now := time.Unix(1, 0)
	l := &slotLink{floor: floor, slots: k, limit: p, now: now, link: now, seq: seed}
	l.write = floor / 2
	l.delivered(1, k, p, now.Add(-time.Duration(ms)*time.Millisecond), now)
	return l
}

func TestExchangeSlotRate(t *testing.T) {
	for _, down := range []bool{true, false} {
		for _, floor := range []int{32768, 131072} {
			for _, ms := range []int{1, 20, 100, 300} {
				for _, mb := range []int{10, 100, 1000} {
					for _, k := range []int{1, 2, 4} {
						p := DefaultExchangePieceSize(false)
						l := newSlotLink(floor, k, p, ms, 1)
						l.down = down
						for range 256 {
							l.next(ms, 10, false, false)
						}
						for range 64 * k {
							l.next(ms, mb, false, false)
						}
						rate, n, wait := l.measure(ms, mb, false, false)
						ceiling := min(float64(mb), float64(k*p)*8000/(float64(ms)*1e6+float64(p)*8000/float64(mb)))
						// Bound priority by the smallest saturating piece and one pending
						// turn. A single slot can leave at most one tenth of a cycle idle.
						bdp := ms * mb * 125
						bound := max(floor, 9*bdp)
						if k > 1 {
							bound = max(floor/2/k, (bdp+k-2)/(k-1))
						}
						bound = min(p, bound)
						// Sweep every dispatch phase. At saturation the next byte
						// follows k pieces less one RTT. Otherwise the longest
						// slot gap is a cycle less k-1 serializations.
						maxGap := max(k*bound-bdp, bdp-(k-2)*bound)
						maxWait := time.Duration(maxGap+floor/2+k) * 8000 / time.Duration(mb)
						sum := wait
						for range k - 1 {
							_, _, other := l.measure(ms, mb, false, false)
							wait = max(wait, other)
							sum += other
						}
						// Across k phases the idle gaps share one cycle.
						cycle := max(k*(k*bound-bdp), bdp+bound)
						if sum > time.Duration(cycle+k*(floor/2+k))*8000/time.Duration(mb) {
							t.Errorf("priority delay across %d slots: %v", k, sum)
						}
						if rate < .90*ceiling || n > bound+1 || wait <= 0 || wait > maxWait {
							t.Errorf("bad %d %d %d %d: %g of %g, n %d wait %v", floor, ms, mb, k, rate, ceiling, n, wait)
						}
					}
				}
			}
		}
	}
}

func TestExchangeSlotChange(t *testing.T) {
	for _, k := range []int{1, 2, 4} {
		for _, down := range []bool{true, false} {
			for _, seed := range []uint32{1, 42, 1234} {
				for _, c := range [][4]int{{20, 1000, 200, 1000}, {200, 1000, 20, 1000}, {20, 1000, 20, 10}, {20, 10, 20, 1000}, {20, 10, 200, 10}, {200, 10, 20, 10}, {20, 100, 200, 100}, {200, 100, 20, 100}} {
					p := DefaultExchangePieceSize(false)
					l := newSlotLink(32768, k, p, c[0], seed)
					l.down = down
					for range 40 * k {
						l.next(c[0], c[1], false, false)
					}
					n0 := l.target
					// Drain the old flight, one inclusive history and its final response.
					for range (core.RateRounds + 2) * k {
						l.next(c[2], c[3], false, false)
					}
					if c[1] > c[3] && l.target > 10*c[2]*c[3]*125/k {
						t.Errorf("drop %v slots=%d target=%d", c, k, l.target)
					}
					for range (30 - core.RateRounds) * k {
						l.next(c[2], c[3], false, false)
					}
					n1 := l.target
					rate, n, _ := l.measure(c[2], c[3], false, false)
					ms, mb := c[2], c[3]
					ceiling := min(float64(mb), float64(k*p)*8000/(float64(ms)*1e6+float64(p)*8000/float64(mb)))
					if rate < .90*ceiling {
						t.Errorf("change %v %d: %g of %g, n %d %d %d", c, k, rate, ceiling, n0, n1, n)
					}
					ref := newSlotLink(32768, k, p, ms, l.seq)
					ref.fixed = true
					ref.down = down
					for range 32 * k {
						l.next(ms, mb, true, true)
						ref.next(ms, mb, true, true)
					}
					rate, n, _ = l.measure(ms, mb, true, true)
					base, _, _ := ref.measure(ms, mb, true, true)
					if rate < .90*base {
						t.Errorf("jitter %v %d %t: %g of %g, n %d", c, k, down, rate, base, n)
					}
				}
			}
		}
	}
}

func TestExchangeSlotRestart(t *testing.T) {
	for _, k := range []int{1, 2, 4} {
		for _, down := range []bool{false, true} {
			l := newSlotLink(32768, k, DefaultExchangePieceSize(false), 20, 42)
			l.down = down
			for range 40 * k {
				l.next(20, 10, false, false)
			}
			l.now = l.link.Add(l.life + time.Second)
			l.q = [16]slotFlight{}
			if l.size(l.limit, l.now) != l.limit {
				t.Fatal("idle rate did not expire")
			}
			for range 64 {
				sent := l.now
				l.now = l.now.Add(time.Millisecond)
				l.delivered(1, k, l.limit, sent, l.now)
			}
			if l.base != time.Millisecond || l.size(l.limit, l.now) != l.limit {
				t.Fatal("partial writes set a bulk limit")
			}
			for range 32 * k {
				l.next(1, 1000, false, false)
			}
			r, _, _ := l.measure(1, 1000, false, false)
			if r < .9*min(1000.0, float64(k*l.limit)*8000/(1e6+float64(l.limit)*8)) {
				t.Fatal("slow restart", k, down, r)
			}
		}
	}
}
