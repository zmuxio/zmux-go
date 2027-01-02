package zmuxhttp

import (
	"math"
	"slices"
	"time"
)

// At a fixed size, compare recent turnarounds. During a trial, collect
// short and long pieces separately. When timing is ambiguous, use the
// body limit until the path settles or shifts again.
type pieceSizing struct {
	writes        [8]int
	pos, write    int
	slots, target int
	full, last    time.Time

	base time.Duration
	cost float64 // nanoseconds per byte

	start, drained time.Time
	since          time.Time     // first full piece since the last restart
	life           time.Duration // how long the size outlasts the last full piece
	ref            time.Duration
	shift, quiet   int        // changed replies, quiet replies still required
	recent         pieceGroup // long samples during a trial
	short, probe   int        // trial sizes, probe is zero outside a trial
	small          pieceGroup
}

// A full turnaround includes max(fixed delay, previous completion
// minus dispatch) and the serialization time of this piece.
type pieceSample struct{ elapsed, backlog time.Duration }

type pieceGroup struct {
	data  [5]pieceSample
	count int
}

func (g *pieceGroup) add(x pieceSample) {
	if g.count == len(g.data) {
		copy(g.data[:], g.data[1:])
		g.count--
	}
	g.data[g.count] = x
	g.count++
}

func (g *pieceGroup) band() (time.Duration, time.Duration, time.Duration) {
	var times [len(g.data)]time.Duration
	for i := range g.count {
		times[i] = g.data[i].elapsed
	}
	slices.Sort(times[:g.count])
	return times[0], times[g.count/2], times[g.count-1]
}

// Use the upper quartile of recent writes.
func (s *pieceSizing) offered(n int) {
	if n <= 0 {
		return
	}
	s.writes[s.pos] = n
	s.pos = (s.pos + 1) % len(s.writes)
	window := s.writes
	slices.Sort(window[:])
	first := 0
	for window[first] == 0 {
		first++
	}
	s.write = window[len(window)-1-(len(window)-first)/4]
}

// A size stands for as long as it has already held, and at least until
// one more piece could confirm it.
func (s *pieceSizing) expired(now time.Time) bool { return now.Sub(s.full) > s.life }

func (s *pieceSizing) size(limit int, now time.Time) int {
	if s.target == 0 || s.expired(now) {
		return limit
	}
	return s.target
}

func (s *pieceSizing) floor() int {
	if s.slots == 1 {
		return max(32<<10, 2*min(64<<10, s.write))
	}
	return 1 + (max(1, s.write)-1)/s.slots
}

// A single slot may leave a tenth of its cycle idle.
// With parallel requests the other slots cover the fixed delay.
func (s *pieceSizing) bulk(limit int) int {
	if s.cost <= 0 {
		return limit
	}
	bdp := float64(s.base) / s.cost
	n := 9 * bdp
	if s.slots > 1 {
		n = bdp / float64(s.slots-1)
	}
	return min(limit, max(s.floor(), int(math.Ceil(min(n, float64(limit))))))
}

// Partial replies can lower the delay bound but cannot establish a rate.
func (s *pieceSizing) partial(sent, now time.Time) {
	t := now.Sub(sent)
	if t > 0 && !sent.Before(s.start) {
		s.last = now
		if s.base == 0 || t < s.base {
			s.base = t
		}
	}
}

func (s *pieceSizing) set(n int, now time.Time) {
	s.target, s.start = n, now
	s.drained = time.Time{}
	s.recent = pieceGroup{}
	s.ref, s.shift, s.probe = 0, 0, 0
}

func (s *pieceSizing) delivered(n, slots, limit int, sent, now time.Time) {
	t := now.Sub(sent)
	if t <= 0 || n == 0 {
		return
	}
	cold := s.target == 0 || s.expired(sent)
	if cold && n != limit {
		s.partial(sent, now)
		return
	}
	x := pieceSample{t, max(0, s.last.Sub(sent))}
	s.last, s.full = now, now
	if cold {
		s.since = now
	}
	s.life = max(t, now.Sub(s.since))
	if sent.Before(s.start) {
		// Bound the short flight while older requests are still returning.
		if s.target == s.short && s.probe != 0 && x.backlog < t {
			s.recent.add(x)
			if s.recent.count == len(s.recent.data) {
				s.target, s.probe = limit, limit
			}
		}
		if !s.drained.IsZero() && s.probe == 0 {
			s.drained, s.ref, s.recent = now, 0, pieceGroup{}
		}
		return
	}
	if cold || slots != s.slots {
		s.slots, s.quiet = slots, 0
		if cold {
			s.cost = 0
			if s.base > 0 && t > s.base {
				s.cost = float64(t-s.base) / float64(n)
			}
		}
		s.set(s.bulk(limit), now)
		if s.cost == 0 {
			s.begin(limit, now)
		}
		return
	}
	if s.probe != 0 {
		if n == s.short || n == s.probe {
			s.measure(n, x, limit, now)
		}
	} else if n == s.target {
		s.observe(x, limit, sent, now)
	}
}

// After the older flight drains, compare raw times at the same size.
func (s *pieceSizing) observe(x pieceSample, limit int, sent, now time.Time) {
	t, n := x.elapsed, s.target
	// A busy short flight may reveal only the service time.
	if s.base == 0 && s.cost > 0 && s.ref == 0 && s.quiet == 0 {
		d := t - time.Duration(s.cost*float64(n))
		if d > x.backlog {
			s.base = d
			s.set(s.bulk(limit), now)
			return
		}
	}
	if x.backlog == t { // same cumulative acknowledgement
		return
	}
	if s.slots > 1 && s.drained.IsZero() {
		s.drained = now
	}
	if sent.Before(s.drained) {
		if t < s.base && s.quiet == 0 {
			s.shift++
			if s.shift >= 2 {
				s.begin(limit, now)
			}
		}
		return
	}
	s.recent.add(x)
	if s.recent.count < 3 {
		return
	}
	lo, mid, hi := s.recent.band()
	if s.ref == 0 {
		s.ref = mid
		if s.quiet == 0 && s.cost > 0 && !s.recent.matches(s.base, time.Duration(float64(n)*s.cost)) {
			s.begin(limit, now)
			return
		}
	}
	if s.quiet > 0 {
		s.recheck(t, lo, mid, hi, limit, now)
		return
	}
	last := s.recent.data[s.recent.count-2].elapsed
	prev := s.recent.data[s.recent.count-3].elapsed
	if last != s.ref && t != s.ref || max(t, prev) < s.ref {
		s.begin(limit, now)
		return
	}
	// Ignore late replies fully explained by the preceding flight.
	if hi > s.ref && t <= s.ref {
		for _, u := range s.recent.data[:s.recent.count] {
			if u.elapsed != max(s.base, u.backlog)+time.Duration(float64(n)*s.cost) {
				s.hold(limit, now)
				return
			}
		}
	}
	if next := s.bulk(limit); next != n {
		s.set(next, now)
	}
}

// Wait for 24 quiet flights or sample windows, whichever takes longer.
func (s *pieceSizing) waitCount() int { return 24 * max(len(s.recent.data), s.slots) }

func (s *pieceSizing) hold(limit int, now time.Time) {
	s.quiet = s.waitCount()
	s.set(limit, now)
}

// Recheck on sustained drift or once timing spread costs at most one write.
func (s *pieceSizing) recheck(t, lo, mid, hi time.Duration, limit int, now time.Time) {
	if t/2 > s.ref || t < s.ref/2 {
		s.shift++
	} else {
		s.shift = 0
	}
	throughput := float64(s.slots) * float64(s.target) / float64(mid)
	if float64(hi-lo)*throughput > float64(s.write) {
		s.quiet = s.waitCount()
	} else {
		s.quiet--
	}
	if s.quiet == 0 || s.shift >= 2*len(s.recent.data) {
		s.quiet, s.cost, s.ref = 0, 0, 0
		s.begin(limit, now)
	}
}

// Compare the fitted cost with one median absolute deviation.
func (g *pieceGroup) matches(base, serial time.Duration) bool {
	var gaps [3]time.Duration
	for i := range gaps {
		u := g.data[i]
		gaps[i] = u.elapsed - max(base, u.backlog)
	}
	slices.Sort(gaps[:])
	return (serial - gaps[1]).Abs() <= min(gaps[1]-gaps[0], gaps[2]-gaps[1])
}

func (s *pieceSizing) begin(limit int, now time.Time) {
	if limit < 2 {
		return
	}
	n := s.target
	a, b := max(s.floor(), n/2), n
	// Drain a busy flight with one write split over the available slots.
	if s.slots > 1 && s.ref > 0 && s.write > s.slots {
		a = min(n, s.floor())
	}
	if a > b/2 && n <= limit/2 {
		a, b = min(a, n), 2*n
	}
	a = min(a, b/2)
	s.set(a, now)
	s.probe, s.short = b, a
	s.small = pieceGroup{}
}

func (s *pieceSizing) measure(n int, x pieceSample, limit int, now time.Time) {
	if n != s.probe {
		if s.small.count == 0 {
			// Reuse the window for long samples.
			s.recent.count = 0
		}
		s.small.add(x)
		if s.slots > 1 || s.small.count >= 3 {
			s.target = s.probe
		}
		return
	}
	if s.small.count == 0 {
		s.target = s.short
		return
	}
	s.recent.add(x)
	if s.recent.count < 3 {
		return
	}
	base, c := s.fit()
	if c <= 0 {
		s.hold(limit, now)
		return
	}
	// Treat identical fits and rate changes below a factor of two as ambiguous.
	unchanged := base != 0 && s.base == base && s.cost == c
	similar := s.cost != c && math.Abs(s.cost-c) < min(s.cost, c)
	s.base, s.cost = base, c
	if unchanged || similar {
		s.hold(limit, now)
	} else {
		s.set(s.bulk(limit), now)
	}
}

func (s *pieceSizing) fit() (time.Duration, float64) {
	a, b := s.short, s.probe
	// Use the median service time per byte across sizes.
	var slopes [len(s.small.data) * len(s.recent.data)]float64
	i := 0
	fast, median, _ := s.small.band()
	for _, u := range s.small.data[:s.small.count] {
		if u.backlog >= fast {
			continue
		}
		for _, v := range s.recent.data[:s.recent.count] {
			c := float64(v.elapsed-u.elapsed) / float64(b-a)
			d := float64(u.elapsed) - c*float64(a)
			// A queued piece reveals only its completion gap.
			if d <= float64(max(v.backlog, u.backlog)) {
				c = float64(v.elapsed-v.backlog) / float64(b)
			}
			slopes[i] = c
			i++
		}
	}
	slices.Sort(slopes[:i])
	c := slopes[i/2]
	if c <= 0 {
		return 0, 0
	}
	t := fast
	if s.slots == 1 {
		t = median
	}
	d := time.Duration(math.Round(float64(t) - c*float64(a)))
	base := time.Duration(0)
	for _, x := range s.small.data[:s.small.count] {
		if x.elapsed == t && x.backlog < d {
			base = d
			break
		}
	}
	return base, c
}
