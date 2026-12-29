package zmuxhttp

import (
	"math"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
)

// A round ends with the first reply to a request sent after the previous
// round. Keep the fastest delivery per slot, not the sum of overlapping
// request rates. Retransmissions give no timing sample.
type pieceSizing struct {
	samples              [core.RateRounds + 1]pieceSample
	round                int
	before               int
	turnaround           time.Duration
	changed              time.Time
	end, baseAt          time.Time
	base                 time.Duration
	target, largestWrite int
}

type pieceSample struct {
	at      time.Time
	rate    float64
	spread  time.Duration
	elapsed time.Duration
	bytes   int
}

func (s *pieceSizing) size(limit int, now time.Time) int {
	if s.target == 0 || now.Sub(s.samples[s.round].at) > time.Duration(core.RateWindow) {
		return limit
	}
	return s.target
}

func (s *pieceSizing) delivered(n, slots, limit int, sent, now time.Time) {
	t := now.Sub(sent)
	if t <= 0 || n == 0 {
		return
	}
	if s.base == 0 || t <= s.base || now.Sub(s.baseAt) > time.Duration(core.MinRTTWindow) {
		s.base, s.baseAt = t, now
	}
	if n != s.size(limit, now) {
		return
	}
	cold := s.target == 0 || now.Sub(s.samples[s.round].at) > time.Duration(core.RateWindow)
	if cold {
		s.before = 0
	}
	if cold || !sent.Before(s.end) {
		s.end = now
		s.round = (s.round + 1) % len(s.samples)
		s.samples[s.round] = pieceSample{}
	}
	rate := float64(n) / float64(t)
	if rate >= s.samples[s.round].rate {
		s.samples[s.round] = pieceSample{now, rate, s.samples[s.round].spread, t, n}
	}
	peak := rate
	var spread time.Duration
	fast, slow := t, t
	for _, x := range &s.samples {
		if now.Sub(x.at) <= time.Duration(core.RateWindow) {
			peak = max(peak, x.rate)
			spread = max(spread, x.spread)
			if x.bytes == n {
				fast = min(fast, x.elapsed)
				slow = max(slow, x.elapsed)
			}
		}
	}
	// A persistent RTT increase can look like a capacity drop. After
	// the old flight drains, two different full sizes separate the
	// common delay from serialization: t = d + n / r.
	if s.before > n && s.changed.IsZero() {
		s.changed = now
	} else if s.before > n && !sent.Before(s.changed) {
		d := fast - time.Duration(float64(s.turnaround-fast)*float64(n)/float64(s.before-n))
		if d > s.base {
			s.base, s.baseAt = min(fast, d), now
		}
		s.before = 0
	}
	// At steady state p = 10*(p/t)*d leaves 1/10 of a single slot idle.
	// With parallel requests, the other slots cover one round trip.
	// Double only while the measured rate still calls for growth.
	gain := 10.0
	floor := max(32<<10, min(128<<10, 2*s.largestWrite))
	if slots > 1 {
		gain = float64(slots) / float64(slots-1)
		floor = (s.largestWrite + slots - 1) / slots
	}
	// A faster response of the same size confirms a transient delay.
	if slow > t {
		s.samples[s.round].spread = slow - t
		spread = max(spread, slow-t)
	}
	base := s.base + spread
	s.target = int(min(float64(limit), max(float64(floor), math.Ceil(peak*float64(base)*gain))))
	if slots > 1 && s.target > n && spread == 0 {
		s.target = min(limit, max(2*n, s.target))
	}
	if s.target != n {
		s.changed = time.Time{}
	}
	if s.target < n && s.before == 0 && !cold {
		s.before, s.turnaround, s.changed = n, slow, time.Time{}
	}
}
