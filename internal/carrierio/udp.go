package carrierio

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"time"
)

// DialPacket resolves addr (host:port; the host may not be empty, as a
// dial needs a destination) within ctx, opens an unconnected UDP socket
// bound to the wildcard of the destination's family and calls dial with
// it and the destination; a loopback destination gets a socket bound to
// the loopback address of its family instead. Darwin may give a wildcard
// socket the port of another socket bound to a loopback address, and then
// delivers a local server's replies to that socket; a socket bound to the
// loopback address cannot get such a port. DialPacket owns the socket: it closes it when dial
// fails, else once the returned connection's Context ends (after the
// connection's last write). The returned channel closes after the socket
// closes.
func DialPacket[C interface{ Context() context.Context }](ctx context.Context, addr string, dial func(context.Context, net.PacketConn, net.Addr) (C, error)) (C, <-chan struct{}, error) {
	var zero C
	ips, port, err := resolveUDP(ctx, addr)
	if err != nil {
		return zero, nil, fmt.Errorf("resolve %s: %w", addr, err)
	}
	return dialResolved(ctx, addr, ips, port, dial)
}

func dialResolved[C interface{ Context() context.Context }](ctx context.Context, addr string, ips []netip.Addr, port uint16, dial func(context.Context, net.PacketConn, net.Addr) (C, error)) (C, <-chan struct{}, error) {
	var zero C
	var err error
	for i, ip := range ips {
		if ctx.Err() != nil {
			return zero, nil, ctx.Err()
		}
		dst := netip.AddrPortFrom(ip.Unmap(), port)
		var socket *net.UDPConn
		socket, err = udpSocket(dst.Addr())
		if err != nil {
			err = fmt.Errorf("bind for %s: %w", addr, err)
			continue
		}
		if ctx.Err() != nil {
			_ = socket.Close()
			return zero, nil, ctx.Err()
		}
		var c C
		// A UDP handshake can consume the whole deadline on an unreachable
		// family. Share the remaining time with every untried destination.
		attempt := ctx
		var cancel context.CancelFunc
		if end, ok := ctx.Deadline(); ok && i+1 < len(ips) {
			attempt, cancel = context.WithTimeout(ctx, time.Until(end)/time.Duration(len(ips)-i))
		}
		c, err = dial(attempt, socket, net.UDPAddrFromAddrPort(dst))
		if cancel != nil {
			cancel()
		}
		if err != nil || ctx.Err() != nil {
			_ = socket.Close()
			if ctx.Err() != nil {
				return zero, nil, ctx.Err()
			}
			err = fmt.Errorf("dial %s (%s): %w", addr, dst, err)
			continue
		}
		done := make(chan struct{})
		context.AfterFunc(c.Context(), func() { _ = socket.Close(); close(done) })
		return c, done, nil
	}
	return zero, nil, err
}

func resolveUDP(ctx context.Context, addr string) ([]netip.Addr, uint16, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, 0, err
	}
	if host == "" {
		return nil, 0, &net.AddrError{Err: "missing host", Addr: addr}
	}
	pn, err := strconv.ParseUint(port, 10, 16)
	if err != nil {
		n, lerr := net.DefaultResolver.LookupPort(ctx, "udp", port)
		if lerr != nil {
			return nil, 0, lerr
		}
		pn = uint64(n)
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		return []netip.Addr{ip}, uint16(pn), nil
	}
	ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	if err == nil && len(ips) == 0 {
		err = &net.DNSError{Err: "no addresses", Name: host, IsNotFound: true}
	}
	return ips, uint16(pn), err
}

func udpSocket(ip netip.Addr) (*net.UDPConn, error) {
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
	return net.ListenUDP(network, local)
}
