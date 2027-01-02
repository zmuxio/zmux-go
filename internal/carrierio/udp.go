package carrierio

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"syscall"
	"time"
)

// DialPacket resolves addr (host:port; the host may not be empty, as a
// dial needs a destination) within ctx, opens an unconnected UDP socket
// bound by default to the wildcard of the destination's family and calls dial with
// it and the destination; a loopback destination gets a socket bound to
// the loopback address of its family instead. Darwin may give a wildcard
// socket the port of another socket bound to a loopback address, and then
// delivers a local server's replies to that socket; a socket bound to the
// loopback address cannot get such a port. DialPacket owns the socket: it closes it when dial
// fails, else once the returned connection's Context ends (after the
// connection's last write). The returned channel closes after the socket
// closes.
func DialPacket[C interface{ Context() context.Context }](ctx context.Context, addr string, d *net.Dialer, dial func(context.Context, net.PacketConn, net.Addr) (C, error)) (C, <-chan struct{}, error) {
	var zero C
	resolver := net.DefaultResolver
	if d != nil {
		if d.Resolver != nil {
			resolver = d.Resolver
		}
		deadline := d.Deadline
		if d.Timeout != 0 {
			if limit := time.Now().Add(d.Timeout); deadline.IsZero() || limit.Before(deadline) {
				deadline = limit
			}
		}
		if !deadline.IsZero() {
			var cancel context.CancelFunc
			ctx, cancel = context.WithDeadline(ctx, deadline)
			defer cancel()
		}
	}
	ips, port, err := resolveUDP(ctx, addr, resolver)
	if err != nil {
		return zero, nil, fmt.Errorf("resolve %s: %w", addr, err)
	}
	return dialResolved(ctx, addr, ips, port, d, dial)
}

// RaceStagger separates consecutive starts while an earlier dial is pending.
const RaceStagger = 250 * time.Millisecond

const errLocalFamily = "no destination address matches the local address family"

type packetResult[C any] struct {
	conn   C
	socket *net.UDPConn
	err    error
}

func dialResolved[C interface{ Context() context.Context }](ctx context.Context, addr string, ips []netip.Addr, port uint16, d *net.Dialer, dial func(context.Context, net.PacketConn, net.Addr) (C, error)) (C, <-chan struct{}, error) {
	var zero C
	attempt := func(ctx context.Context, ip netip.Addr) packetResult[C] {
		if err := ctx.Err(); err != nil {
			return packetResult[C]{err: err}
		}
		dst := netip.AddrPortFrom(ip.Unmap(), port)
		socket, err := udpSocket(ctx, dst, d)
		if err != nil {
			return packetResult[C]{err: fmt.Errorf("bind for %s: %w", addr, err)}
		}
		if ctx.Err() == nil {
			var c C
			c, err = dial(ctx, socket, net.UDPAddrFromAddrPort(dst))
			if err == nil {
				return packetResult[C]{conn: c, socket: socket}
			}
		} else {
			err = ctx.Err()
		}
		_ = socket.Close()
		return packetResult[C]{err: fmt.Errorf("dial %s (%s): %w", addr, dst, err)}
	}
	if d != nil {
		if bind, _ := d.LocalAddr.(*net.UDPAddr); bind != nil {
			if len(bind.IP) != 0 && !bind.IP.IsUnspecified() {
				ips = sameFamily(ips, bind.IP.To4() != nil)
				if len(ips) == 0 {
					return zero, nil, fmt.Errorf("dial %s: %w", addr, &net.AddrError{Err: errLocalFamily, Addr: bind.String()})
				}
			}
			if bind.Port != 0 {
				ips, attempt = serialFamilies(ips, attempt)
			}
		}
	}
	r := racePackets(ctx, ips, attempt)
	if err := ctx.Err(); err != nil {
		if r.socket != nil {
			_ = r.socket.Close()
		}
		return zero, nil, err
	}
	if r.err != nil {
		return zero, nil, r.err
	}
	done := make(chan struct{})
	context.AfterFunc(r.conn.Context(), func() { _ = r.socket.Close(); close(done) })
	return r.conn, done, nil
}

func sameFamily(ips []netip.Addr, v4 bool) []netip.Addr {
	return slices.DeleteFunc(slices.Clone(ips), func(ip netip.Addr) bool { return ip.Unmap().Is4() != v4 })
}

// serialFamilies returns the first address of each family and an attempt
// that tries all addresses of that family in turn: sockets of one family
// cannot share a fixed local port. As in net.Dialer, each address gets an
// equal share of the time left, but at least two seconds.
func serialFamilies[C any](ips []netip.Addr, attempt func(context.Context, netip.Addr) packetResult[C]) ([]netip.Addr, func(context.Context, netip.Addr) packetResult[C]) {
	var heads []netip.Addr
	for _, v4 := range []bool{ips[0].Unmap().Is4(), !ips[0].Unmap().Is4()} {
		if family := sameFamily(ips, v4); len(family) > 0 {
			heads = append(heads, family[0])
		}
	}
	return heads, func(ctx context.Context, head netip.Addr) (r packetResult[C]) {
		family := sameFamily(ips, head.Unmap().Is4())
		for i, ip := range family {
			share, cancel := ctx, context.CancelFunc(func() {})
			if deadline, ok := ctx.Deadline(); ok {
				left := time.Until(deadline) / time.Duration(len(family)-i)
				share, cancel = context.WithTimeout(ctx, max(left, 2*time.Second))
			}
			r = attempt(share, ip)
			cancel()
			if r.err == nil || ctx.Err() != nil {
				break
			}
		}
		return r
	}
}

func racePackets[C any](ctx context.Context, ips []netip.Addr, attempt func(context.Context, netip.Addr) packetResult[C]) packetResult[C] {
	if len(ips) == 1 {
		return attempt(ctx, ips[0])
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make(chan packetResult[C])
	timer := time.NewTimer(0)
	defer timer.Stop()
	pending := 0
	for {
		select {
		case <-ctx.Done():
			return packetResult[C]{err: ctx.Err()}
		case r := <-results:
			pending--
			if r.err == nil || pending == 0 && len(ips) == 0 {
				return r
			}
			if len(ips) == 0 {
				continue
			}
		case <-timer.C:
		}
		if err := ctx.Err(); err != nil {
			return packetResult[C]{err: err}
		}
		ip := ips[0]
		ips = ips[1:]
		pending++
		go func() {
			r := attempt(ctx, ip)
			// Only the winner transfers socket ownership to the caller.
			select {
			case results <- r:
			case <-ctx.Done():
				if r.socket != nil {
					_ = r.socket.Close()
				}
			}
		}()
		if len(ips) > 0 {
			timer.Reset(RaceStagger)
		} else {
			timer.Stop()
		}
	}
}

func resolveUDP(ctx context.Context, addr string, resolver *net.Resolver) ([]netip.Addr, uint16, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, 0, err
	}
	if host == "" {
		return nil, 0, &net.AddrError{Err: "missing host", Addr: addr}
	}
	pn, err := strconv.ParseUint(port, 10, 16)
	if err != nil {
		n, lerr := resolver.LookupPort(ctx, "udp", port)
		if lerr != nil {
			return nil, 0, lerr
		}
		pn = uint64(n)
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		return []netip.Addr{ip}, uint16(pn), nil
	}
	ips, err := resolver.LookupNetIP(ctx, "ip", host)
	if err == nil && len(ips) == 0 {
		err = &net.DNSError{Err: "no addresses", Name: host, IsNotFound: true}
	}
	return ips, uint16(pn), err
}

func udpSocket(ctx context.Context, dst netip.AddrPort, d *net.Dialer) (*net.UDPConn, error) {
	ip := dst.Addr()
	network, local := "udp4", &net.UDPAddr{IP: net.IPv4zero}
	if ip.Is6() {
		network, local = "udp6", &net.UDPAddr{IP: net.IPv6unspecified}
	}
	switch {
	case ip.IsLoopback() && ip.Is4():
		local.IP = net.IPv4(127, 0, 0, 1)
	case ip.IsLoopback():
		local.IP = net.IPv6loopback
	}
	if d != nil && d.LocalAddr != nil {
		bind, ok := d.LocalAddr.(*net.UDPAddr)
		if !ok {
			return nil, &net.AddrError{Err: "mismatched local address type", Addr: d.LocalAddr.String()}
		}
		if bind != nil {
			// As in net.Dialer, a wildcard local address accepts either peer family.
			// ListenPacket validates a concrete bind against the selected network.
			if bind.IP.IsUnspecified() {
				local = &net.UDPAddr{Port: bind.Port, Zone: bind.Zone}
			} else {
				local = bind
			}
		}
	}
	var lc net.ListenConfig
	if d != nil && (d.ControlContext != nil || d.Control != nil) {
		lc.Control = func(network, _ string, raw syscall.RawConn) error {
			if d.ControlContext != nil {
				return d.ControlContext(ctx, network, dst.String(), raw)
			}
			return d.Control(network, dst.String(), raw)
		}
	}
	pc, err := lc.ListenPacket(ctx, network, local.String())
	if err != nil {
		return nil, err
	}
	return pc.(*net.UDPConn), nil
}
