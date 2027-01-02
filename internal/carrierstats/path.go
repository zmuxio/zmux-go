package carrierstats

import (
	"math"
	"net"
	"net/netip"
	"time"
)

// Route is the network path a connection uses at present.
type Route struct {
	Local, Remote netip.AddrPort
	RTT           time.Duration // the connection's own smoothed round trip
}

// RouteOf reads the addresses of a UDP-based connection.
//
//goland:noinspection GoUnusedExportedFunction // used by the QUIC adapter module
func RouteOf(local, remote net.Addr, rtt time.Duration) Route {
	return Route{Local: addrPort(local), Remote: addrPort(remote), RTT: rtt}
}

func addrPort(a net.Addr) netip.AddrPort {
	if u, ok := a.(*net.UDPAddr); ok && u != nil {
		return u.AddrPort()
	}
	return netip.AddrPort{}
}

// movedFrom reports whether r is another network path than was. Another port
// of the same peer is a NAT that forgot its mapping on the same path, and an
// unspecified address tells nothing.
func (r Route) movedFrom(was Route) bool {
	remote, old := r.Remote.Addr().Unmap(), was.Remote.Addr().Unmap()
	if remote.IsValid() && old.IsValid() && remote != old {
		return true
	}
	local, old := r.Local.Addr().Unmap(), was.Local.Addr().Unmap()
	if !local.IsValid() || !old.IsValid() {
		return false
	}
	return r.Local.Port() != was.Local.Port() || local != old && !local.IsUnspecified() && !old.IsUnspecified()
}

// started is the origin of the monotonic routeDue.
var started = time.Now()

// follow makes the connection movable. The first CheckPath reads where it is.
func (s *Sampler) follow(route func() Route) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.route == nil {
		s.route = route
		s.routeDue.Store(math.MinInt64)
	}
}

// PathVersion counts the moves of the connection to another network path that
// CheckPath has found. Reading it takes no lock.
func (s *Sampler) PathVersion() uint64 { return s.Native().paths.Load() }

// CheckPath looks for a move at most once in a round trip of the connection:
// reading the addresses takes the connection's own lock. The first check after
// a longer pause always reads them. The caller holds no session lock.
func (s *Sampler) CheckPath() {
	n := s.Native()
	due := n.routeDue.Load()
	if due == 0 || int64(time.Since(started)) < due {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	now := time.Since(started)
	if int64(now) < n.routeDue.Load() {
		return // another user of the connection was first
	}
	next := n.route()
	n.routeDue.Store(int64(now+next.RTT) + 1)
	if !next.Remote.IsValid() {
		return // the connection is gone
	}
	was := n.path
	n.path = next
	if !next.movedFrom(was) {
		return
	}
	n.paths.Add(1)
	// What was lost between two samples on different paths describes neither.
	// The next interval starts here.
	if n.last.At.IsZero() {
		return
	}
	if n.last.Interval > 0 {
		n.last.LossVersion++
	}
	n.last.Interval, n.last.DeltaSent, n.last.DeltaLost = 0, 0, 0
	n.last.At, n.last.Readout = time.Now(), n.read()
	n.since = n.last.At
	n.published.Add(1)
}
