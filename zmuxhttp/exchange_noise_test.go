package zmuxhttp

import (
	"testing"
	"time"
)

type slotNoise struct {
	epoch            time.Time
	jitter, tail     int
	compete, reorder bool
}

// Use the high bits for jitter and the low bits for exceptional delays.
func (v slotNoise) delay(d time.Duration, seq uint32) time.Duration {
	rtt := d
	d += d * time.Duration(v.jitter) * (time.Duration(seq>>16) - 32768) / (100 * 32768)
	if int(seq&65535)*100 < v.tail*65536 {
		d *= 2 + time.Duration(seq&3)
	}
	if v.reorder && seq&28 == 0 {
		d += rtt
	}
	return d
}

// Service is constant within a virtual second, shared by all requests.
func (v slotNoise) share(at time.Time) int64 {
	x := uint32((at.Unix()+42)&0xffffffff) * 2654435761
	x = (x ^ (x >> 16)) * 2246822519
	return int64(65536 + x>>16)
}

func (v slotNoise) service(at time.Time, work time.Duration) time.Duration {
	at = time.Unix(0, int64(at.Sub(v.epoch)))
	start := at
	for work > 0 {
		share := v.share(at)
		left := time.Second - time.Duration(at.Nanosecond())
		done := time.Duration(int64(left) * share / 131072)
		if done >= work {
			return at.Sub(start) + time.Duration((int64(work)*131072+share-1)/share)
		}
		work -= done
		at = at.Add(left)
	}
	return at.Sub(start)
}

type slotScore struct {
	ratio, probe, tiny, bytes float64
	reordered                 int
}

// Start competing traffic at the same virtual second after each warmup.
// Count bytes between serialization boundaries, including idle gaps.
func (l *slotLink) score(ms, mb, count int) slotScore {
	for range 512 {
		l.next(ms, mb, false, false)
	}
	start, wire := l.now, l.link
	l.noise.epoch = wire
	var probe time.Duration
	var total int64
	tiny := 0
	l.reordered = 0
	for range count {
		last := l.now
		measuring := l.probe != 0
		n := l.next(ms, mb, false, false)
		if measuring {
			probe += l.now.Sub(last)
		}
		if n < 4096 {
			tiny++
		}
		total += int64(n)
	}
	bandwidth := float64(mb)
	if l.noise.compete {
		var available float64
		for at, end := time.Unix(0, 0), time.Unix(0, int64(l.link.Sub(wire))); at.Before(end); {
			d := min(end.Sub(at), time.Second-time.Duration(at.Nanosecond()))
			available += float64(d) * float64(l.noise.share(at)) / 131072
			at = at.Add(d)
		}
		bandwidth *= available / float64(l.link.Sub(wire))
	}
	ceiling := min(bandwidth, float64(l.slots*l.limit)*8000/(float64(ms)*1e6+float64(l.limit)*8000/bandwidth))
	elapsed := float64(l.now.Sub(start))
	return slotScore{float64(total) * 8000 / float64(l.link.Sub(wire)) / ceiling, float64(probe) / elapsed, float64(tiny) / float64(count), float64(total) / float64(count), l.reordered}
}

func TestExchangeNoise(t *testing.T) {
	for _, v := range []slotNoise{
		{jitter: 5, tail: 1, compete: true},
		{jitter: 20, tail: 5, compete: true, reorder: true},
		{tail: 5, reorder: true},
	} {
		checkSlotNoise(t, v)
	}
}

// Run the complete sweep with -bench ExchangeMatrix -benchtime=1x.
func BenchmarkExchangeMatrixNoise(b *testing.B) {
	for b.Loop() {
		sweepSlotNoise(b)
	}
}

func sweepSlotNoise(t testing.TB) {
	t.Helper()
	var utilization, probing, bytes float64
	groups := 0
	for _, jitter := range []int{0, 5, 20} {
		for _, tail := range []int{0, 1, 5} {
			for _, compete := range []bool{false, true} {
				for _, reorder := range []bool{false, true} {
					v := slotNoise{jitter: jitter, tail: tail, compete: compete, reorder: reorder}
					if v != (slotNoise{}) {
						score := checkSlotNoise(t, v)
						utilization += score.ratio
						probing += score.probe
						bytes += score.bytes
						groups++
					}
				}
			}
		}
	}
	if probing > 0.02*float64(groups) {
		t.Errorf("mean trial time %.3f%%", 100*probing/float64(groups))
	}
	t.Logf("overall utilization=%.5f%% probing=%.5f%% mean=%.1fB", 100*utilization/float64(groups), 100*probing/float64(groups), bytes/float64(groups))
}

func checkSlotNoise(t testing.TB, v slotNoise) slotScore {
	t.Helper()
	var sum slotScore
	var cases int
	for _, down := range []bool{false, true} {
		for _, k := range []int{1, 4, 16} {
			for _, ms := range []int{1, 20, 100, 300} {
				for _, mb := range []int{1, 10, 100, 1000} {
					l := newSlotLink(32768, k, DefaultExchangePieceSize(false), ms, 42)
					l.down, l.noise = down, v
					l.noise.epoch = l.now
					ref := *l
					ref.fixed = true
					r := l.score(ms, mb, 2048)
					full := ref.score(ms, mb, 2048)
					if r.probe > .10 || r.ratio < .95*full.ratio || k <= 4 && r.tiny > 0 {
						t.Errorf("noise=%+v down=%t slots=%d ms=%d mb=%d got=%+v full=%+v", v, down, k, ms, mb, r, full)
					}
					sum.ratio += r.ratio
					sum.probe += r.probe
					sum.bytes += r.bytes
					sum.tiny += r.tiny
					sum.reordered += r.reordered
					cases++
				}
			}
		}
	}
	if v.reorder && sum.reordered == 0 {
		t.Error("no responses reordered")
	}
	scale := 100 / float64(cases)
	t.Logf("jitter=%d tail=%d compete=%t reorder=%t utilization=%.4f%% probing=%.4f%% tiny=%.4f%% mean=%.1fB", v.jitter, v.tail, v.compete, v.reorder, sum.ratio*scale, sum.probe*scale, sum.tiny*scale, sum.bytes/float64(cases))
	return slotScore{ratio: sum.ratio / float64(cases), probe: sum.probe / float64(cases), bytes: sum.bytes / float64(cases)}
}

// Compare the instantaneous target with the link ceiling after a change.
func BenchmarkExchangeMatrixChanges(b *testing.B) {
	for b.Loop() {
		sweepSlotChanges(b)
	}
}

var slotPaths = [][2]int{
	{1, 1}, {1, 10}, {1, 100}, {1, 1000},
	{20, 1}, {20, 10}, {20, 100}, {20, 1000},
	{100, 1}, {100, 10}, {100, 100}, {100, 1000},
	{300, 1}, {300, 10}, {300, 100}, {300, 1000},
}

func sweepSlotChanges(t testing.TB) {
	t.Helper()
	var total [3]int
	for _, k := range []int{1, 4, 16} {
		for _, jitter := range []int{0, 5, 20} {
			var misses [3]int
			for _, down := range []bool{false, true} {
				for _, a := range slotPaths {
					l := newSlotLink(32768, k, DefaultExchangePieceSize(false), a[0], 42)
					l.noise = slotNoise{epoch: l.now, jitter: jitter}
					l.down = down
					for range 512 {
						l.next(a[0], a[1], false, false)
					}
					for _, path := range slotPaths {
						if path == a {
							continue
						}
						x := *l
						ms, mb := path[0], path[1]
						capacity := func(n int) float64 {
							return min(float64(mb), float64(k*n)*8000/(float64(ms)*1e6+float64(n)*8000/float64(mb)))
						}
						previous := -k
						for i, checkpoint := range [...]int{16, 144, 1040} {
							for range checkpoint - previous {
								x.next(ms, mb, false, false)
							}
							previous = checkpoint
							if capacity(x.target) < .90*capacity(x.limit) {
								misses[i]++
								total[i]++
							}
						}
					}
				}
			}
			t.Logf("changes %d %d %d %d %d", k, jitter, misses[0], misses[1], misses[2])
		}
	}
	t.Logf("below 90%% at 16, 144 and 1040 replies: %v", total)
	if total[0] > 308 || total[1] > 20 || total[2] != 0 {
		t.Errorf("slow recovery: %v", total)
	}
}
