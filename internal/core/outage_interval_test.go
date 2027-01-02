package core

import "testing"

// The first delivery after an outage is measured from the write before it. Its
// interval holds the outage, so it must not lower the proven service.
func TestOutageIntervalProvesNothing(t *testing.T) {
	for _, size := range []int{2 << 10, 4 << 10, 64 << 10} {
		x := newSlowSim(t, 25*Millisecond, PolicyAffinity, steadyRate(1.25e6))
		x.send(4<<20, 60*Second)
		x.until(Second, func() bool { return false })
		path := x.pipes[0].path()
		at, proven := x.now.Sub(x.start), path.proven
		x.out = append(x.out, outage{0, at, at + 4*Second})
		x.send(16<<10, 60*Second)
		least, low, high := path.proven, Time(0), Time(0)
		x.placed = func() {
			least = min(least, path.proven)
			if path.proven < proven/4 {
				if low == 0 {
					low = x.now
				}
				high = x.now
			}
		}
		x.send(size, 60*Second) // queued until the outage is acknowledged
		x.until(Second, func() bool { return false })
		t.Logf("%d bytes: least %.0f of %.0f B/s, low for %d ms, %.0f after 1 s", size, least, proven, high.Sub(low)/Millisecond, path.proven)
		// A few records in one round trip show less than a full pipe, but not that little.
		if least < proven/4 {
			t.Errorf("%d bytes: proven fell to %.0f B/s, %.0f before the outage", size, least, proven)
		}
	}
}
