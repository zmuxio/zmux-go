package core

import (
	"math"
	"testing"
)

// slopeTrain feeds writes of n bytes that left together and arrive as given,
// in milliseconds.
func slopeTrain(s *Session, x *pathState, n uint64, timed bool, arrivals ...Duration) {
	start := s.now
	pos := x.last.pos
	for i, ms := range arrivals {
		pos += n
		at := start.Add(ms * Millisecond)
		x.observe(s, at, &arrival{data: true, timed: timed, clear: i == 0, pos: pos, size: n, sent: start,
			stamp: int64(at) / map[bool]int64{true: Microsecond, false: 1}[timed], rtt: at.Sub(start), uncertainty: Microsecond})
		s.now = at
	}
}

func TestRateFromArrivals(t *testing.T) {
	const n = 20000
	for _, timed := range []bool{true, false} {
		s, x := capacitySession(), new(pathState)
		s.now = Time(Second)
		slopeTrain(s, x, n, timed, 30, 40, 50, 60)
		r := x.service(s.now)
		// The peer's clock times them. The local one includes the way back.
		if r.known != timed || timed && absolute(timeAt(n, r.rate)-10*Millisecond) > Microsecond {
			t.Fatalf("timed %t: %+v", timed, r)
		}
	}
}

// A busy path that did not reach an older reading disproves it, as far as the
// error of the measurement allows.
func TestRateRefutesOldMaximum(t *testing.T) {
	const n = 20000
	for _, c := range []struct {
		u    Duration
		want float64
	}{{0, 2e6}, {15 * Millisecond, 4e6}} {
		s, x := capacitySession(), new(pathState)
		s.now = Time(Second)
		x.re.samples = append(x.re.samples, rateSmp{r: 4e6})
		x.re.r, x.u = 4e6, c.u
		slopeTrain(s, x, n, true, 30)
		x.u = c.u
		x.measure(s, s.now.Add(20*Millisecond), &arrival{data: true, timed: true, pos: 3 * n, size: n, sent: x.last.sent,
			stamp: x.last.stamp + 20000, rtt: 50 * Millisecond}, x.last)
		if got := x.re.value(); got != c.want {
			t.Errorf("error %d ms: rate %g, want %g", c.u/Millisecond, got, c.want)
		}
	}
}

// Arrivals as far apart as the writes show that the path has room, and a gap
// of the sender says nothing of the service.
func TestRateOfRoomAndGaps(t *testing.T) {
	const n = 20000
	s, x := capacitySession(), new(pathState)
	now := Time(Second)
	x.setRate(now, 4e6, true)
	for i := uint64(1); i <= 4; i++ {
		now = now.Add(Second)
		x.observe(s, now, &arrival{data: true, timed: true, clear: i == 1, origin: x.last, pos: i * n, size: n,
			sent: now.Add(-30 * Millisecond), stamp: int64(now) / Microsecond, rtt: 30 * Millisecond, uncertainty: Microsecond})
	}
	if x.re.value() != 4e6 || x.busyAt != 0 || x.openAt != now {
		t.Fatalf("rate %g, busy %d, open %d at %d", x.re.value(), x.busyAt, x.openAt, now)
	}
}

func TestRateArrivalClocks(t *testing.T) {
	a := newAckState(capacitySession())
	a.timed, a.ackTime = true, 3000
	now := Time(Second)
	point := a.arrival(now, 200, true, 1000, 3*Microsecond)
	if !point.trusted || !point.timed || point.pos != 200 || point.peer != 2000 || point.local != now.Add(-Millisecond) || point.uncertainty != 3*Microsecond {
		t.Fatal(point)
	}
	late := a.arrival(now, 200, true, 26000, 0)
	if late.trusted || late.timed || late.hold != a.peerDelay || late.uncertainty != Microsecond {
		t.Fatal(late)
	}
	if a.arrival(now, 200, false, 0, 0).trusted {
		t.Fatal("ambiguous endpoint")
	}
}

// Two readings of one service differ by the error of each.
func TestServiceReadingsNearlyAgree(t *testing.T) {
	for _, c := range []struct{ low, high, want float64 }{{13.4e6, 12.5e6, 12.5e6}, {20e6, 12.5e6, 0}, {10e6, 12.5e6, 10e6}} {
		r := serviceReading{low: c.low, high: math.Inf(1)}
		if r.bound(serviceReading{high: c.high, expires: Never}, 0); r.low != c.want {
			t.Errorf("%g over %g: low %g, want %g", c.low, c.high, r.low, c.want)
		}
	}
}
