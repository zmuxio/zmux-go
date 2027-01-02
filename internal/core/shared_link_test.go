package core

import (
	"slices"
	"testing"
)

// rateWatch follows the rate that a bulk transfer feeds to the candidate
// cache, as the cache keeps it.
type rateWatch struct {
	*flowSim
	last QualityObservation
	got  []int // at each step
}

const rateStep = 5 * Millisecond

func newRateWatch(t *testing.T, rtt Duration, rate float64, cross, counts bool) *rateWatch {
	t.Helper()
	x := newFlowSim(t, rtt/2, rate, counts)
	// Both transfers have windows that fill a queue of 50 ms or a round trip.
	w := uint64(rate * float64(rtt+max(rtt, 50*Millisecond)) / 1e9)
	x.shared = &busyLink{rate: rate, delay: rtt / 2, window: w}
	if cross {
		for range w / 1500 {
			x.shared.cross = append(x.shared.cross, x.now)
		}
	}
	x.end[0].EnableMemberFeedback()
	return &rateWatch{flowSim: x}
}

func (w *rateWatch) step() (rate float64, ok bool) {
	w.run(rateStep)
	for _, o := range w.end[0].TakeQualityUpdates() {
		if o.Rate > 0 && o.At >= w.last.At {
			w.last = o
		}
	}
	w.got = append(w.got, w.flowSim.got)
	return w.last.Rate, w.last.Rate > 0 && w.now < w.last.At.Add(w.last.ValidFor)
}

// delivered is the rate that arrived over the last d.
func (w *rateWatch) delivered(d Duration) float64 {
	n, k := len(w.got)-1, int(d/rateStep)
	return float64(w.got[n]-w.got[n-k]) * 1e9 / float64(d)
}

// A transfer has a rate for the cache although its own limiter holds it back
// or a download keeps the queue of its bottleneck from emptying.
func TestDeliveryRateOnSharedLink(t *testing.T) {
	skipUnderRace(t)
	const rate = 2.5e6
	for _, cross := range []bool{false, true} {
		for _, counts := range []bool{true, false} {
			for _, rtt := range []Duration{5 * Millisecond, 50 * Millisecond, 200 * Millisecond} {
				w := newRateWatch(t, rtt, rate, cross, counts)
				var ratios, ofLink []float64
				var n, has int
				for i := range int(60 * Second / rateStep) {
					v, ok := w.step()
					if i < int(2*Second/rateStep) {
						continue // the start of the transfer
					}
					n++
					if ok {
						has++
						ofLink = append(ofLink, v/rate)
						ratios = append(ratios, v/w.delivered(Second))
					}
				}
				share := float64(has) / float64(n)
				if has == 0 {
					t.Errorf("cross %t counts %t rtt %d ms: no rate", cross, counts, rtt/Millisecond)
					continue
				}
				// While the limiter drains the path to measure it, less arrives
				// than the path takes. Alone, that is the link.
				if !cross {
					ratios = ofLink
				}
				slices.Sort(ratios)
				slices.Sort(ofLink)
				low, mid, high := ratios[len(ratios)/20], ratios[len(ratios)/2], ratios[len(ratios)*19/20]
				top := ofLink[len(ofLink)*19/20]
				t.Logf("cross %t counts %t rtt %d ms: %.1f %% of the time, ratio %.2f %.2f %.2f, up to %.2f of the link", cross, counts, rtt/Millisecond, 100*share, low, mid, high, top)
				// A rate lives until a window of its size can confirm it. It lapses
				// for a few round trips when the limiter needs longer than that to
				// measure the path again.
				if share < 0.8 {
					t.Errorf("a rate for %.1f %% of the time", 100*share)
				}
				// Alone, a window of a round trip is off by a packet at each end.
				// With the download, the two shares change from one round trip to
				// the next. A short reading then differs from the mean of a second,
				// but shows at least half of it and at most the whole link.
				least, most, off := 0.9, 1+max(0.1, 2*1500/float64(bytesAt(rate, rtt))), 0.05
				if cross {
					least, most, off = 0.5, 1, 0.25
				}
				if low < least || top > most || mid < 1-off || mid > 1+off {
					t.Errorf("ratio %.2f %.2f, up to %.2f of the link", low, mid, top)
				}
			}
		}
	}
}

// When a link becomes ten times slower, its old rate is gone once the bytes
// that fill the old windows have passed at the new rate, and a window that
// started before them has closed.
func TestDeliveryRateAfterSlowdown(t *testing.T) {
	skipUnderRace(t)
	const rate = 2.5e6
	for _, cross := range []bool{false, true} {
		for _, counts := range []bool{true, false} {
			for _, rtt := range []Duration{5 * Millisecond, 50 * Millisecond, 200 * Millisecond} {
				w := newRateWatch(t, rtt, rate, cross, counts)
				for range int(20 * Second / rateStep) {
					w.step()
				}
				w.shared.rate /= 10
				from := w.now
				after := Duration(0)
				for range int(30 * Second / rateStep) {
					if v, ok := w.step(); ok && v > 2*rate/10 {
						after = w.now.Sub(from)
					}
				}
				bytes := w.shared.window
				if cross {
					bytes *= 2
				}
				most := Duration(float64(bytes)*1e9/w.shared.rate) + rtt + deliveryWindowTarget
				t.Logf("cross %t counts %t rtt %d ms: gone after %d of %d ms", cross, counts, rtt/Millisecond, after/Millisecond, most/Millisecond)
				if after > most {
					t.Errorf("the old rate lasted %d ms, more than %d ms", after/Millisecond, most/Millisecond)
				}
			}
		}
	}
}
