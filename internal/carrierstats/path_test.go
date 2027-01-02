package carrierstats

import (
	"net"
	"runtime"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

type movingConn struct {
	mu            sync.Mutex
	local, remote net.Addr
	rtt           time.Duration
	routes        int
	sent, lost    uint64
}

func (c *movingConn) set(local, remote string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.local, _ = net.ResolveUDPAddr("udp", local)
	c.remote, _ = net.ResolveUDPAddr("udp", remote)
}

func (c *movingConn) sampler() *Sampler {
	return ForQUIC(c, func(c *movingConn) (uint64, uint64) { return c.sent, c.lost }, func(c *movingConn) Route {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.routes++
		return RouteOf(c.local, c.remote, c.rtt)
	})
}

func TestPathMoves(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const rtt = 20 * time.Millisecond
		c := &movingConn{rtt: rtt}
		c.set("192.0.2.1:1000", "198.51.100.1:443")
		s := c.sampler()
		s.CheckPath()
		want := uint64(0)
		for _, step := range []struct {
			name, local, remote string
			moved               bool
		}{
			{"same", "192.0.2.1:1000", "198.51.100.1:443", false},
			{"peer port", "192.0.2.1:1000", "198.51.100.1:444", false},
			{"mapped", "[::ffff:192.0.2.1]:1000", "[::ffff:198.51.100.1]:444", false},
			{"peer address", "192.0.2.1:1000", "198.51.100.2:444", true},
			{"back", "192.0.2.1:1000", "198.51.100.1:444", true},
			{"local port", "192.0.2.1:1001", "198.51.100.1:444", true},
			{"local address", "192.0.2.2:1001", "198.51.100.1:444", true},
			{"unspecified", "0.0.0.0:1001", "198.51.100.1:444", false},
			{"link local", "0.0.0.0:1001", "[fe80::1%1]:444", true},
			{"zone", "0.0.0.0:1001", "[fe80::1%2]:444", true},
		} {
			c.set(step.local, step.remote)
			time.Sleep(rtt + 1)
			if step.moved {
				want++
			}
			var wg sync.WaitGroup
			for range 8 {
				wg.Go(s.CheckPath)
			}
			wg.Wait()
			if got := s.PathVersion(); got != want {
				t.Fatalf("%s: version %d, want %d", step.name, got, want)
			}
		}
		runtime.KeepAlive(c)
	})
}

// Within a round trip the addresses are read once, after a pause at once.
func TestPathCheckInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &movingConn{rtt: 50 * time.Millisecond}
		c.set("192.0.2.1:1000", "198.51.100.1:443")
		s := c.sampler()
		for range 500 {
			s.CheckPath()
			time.Sleep(time.Millisecond)
		}
		if c.routes > 11 {
			t.Fatalf("%d address reads in 10 round trips", c.routes)
		}
		time.Sleep(time.Hour)
		c.set("192.0.2.1:1000", "198.51.100.9:443")
		s.CheckPath()
		if s.PathVersion() != 1 {
			t.Fatal("the first check after a pause missed the move")
		}
		runtime.KeepAlive(c)
	})
}

// Counters of two paths form no loss interval.
func TestPathMoveSplitsLoss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &movingConn{rtt: time.Millisecond, sent: 100}
		c.set("192.0.2.1:1000", "198.51.100.1:443")
		s := c.sampler()
		s.CheckPath()
		Prime(s)
		sample := func() Observation {
			time.Sleep(time.Second)
			s.SampleWith(time.Now, func(query func()) { query() })
			return Cached(s)
		}
		c.sent, c.lost = 200, 10
		first := sample()
		if first.DeltaSent != 100 || first.DeltaLost != 10 {
			t.Fatalf("interval %+v", first)
		}
		c.sent, c.lost = 300, 60
		c.set("192.0.2.1:1000", "198.51.100.2:443")
		time.Sleep(time.Millisecond)
		published := s.Published()
		s.CheckPath()
		moved := Cached(s)
		if moved.Interval != 0 || moved.Generation != first.Generation || moved.LossVersion != first.LossVersion+1 ||
			moved.Sent != 300 || s.Published() == published {
			t.Fatalf("after the move %+v", moved)
		}
		c.sent, c.lost = 400, 61
		if next := sample(); next.DeltaSent != 100 || next.DeltaLost != 1 || next.Generation != moved.Generation {
			t.Fatalf("first interval of the new path %+v", next)
		}
		runtime.KeepAlive(c)
	})
}
