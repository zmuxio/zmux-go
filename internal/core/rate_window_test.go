package core

import "testing"

// Standalone estimator fixtures have no admission budget.
func (e *rateEst) sample(r float64, bubble, proven bool, epoch uint64, now Time, q *pathQuality) float64 {
	return e.recordRate(&Session{}, r, bubble, proven, epoch, now, q)
}

// TestRateWindow checks the delivery-rate window: R_p is the largest bottleneck
// sample of the last 10 round trips, a round's largest sample expiring 10 s
// after it was taken; a round keeps only its largest sample.
func TestRateWindow(t *testing.T) {
	var e rateEst
	ms := func(n Duration) Time { return Time(0).Add(n * Millisecond) }
	for i, c := range []struct {
		round uint64
		at    Time
		r     float64
		want  float64
	}{
		{0, ms(0), 100, 100},
		{0, ms(10), 150, 150},   // same round trip: its largest
		{1, ms(100), 80, 150},   // the first trip is still within 10 trips
		{11, ms(1100), 50, 80},  // the first trip is 11 trips back: gone
		{12, ms(1200), 60, 60},  // the second trip is gone
		{12, ms(1250), 55, 60},  // a smaller sample of the same trip adds nothing
		{12, ms(11300), 10, 10}, // 10 s after the largest samples of trips 11 and 12: both gone
		{13, ms(11400), 20, 20},
	} {
		e.round = c.round
		e.sample(c.r, false, true, e.blockEpoch, c.at, nil)
		if got := e.value(); got != c.want {
			t.Fatalf("step %d (round %d, %v): R_p %v, want %v", i, c.round, c.at, got, c.want)
		}
		if len(e.samples) > rateRounds+1 {
			t.Fatalf("step %d: %d entries kept", i, len(e.samples))
		}
	}
}
