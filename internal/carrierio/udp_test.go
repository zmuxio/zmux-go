package carrierio

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"
)

type ctxConn struct{ ctx context.Context }

func (c ctxConn) Context() context.Context { return c.ctx }

// closedSocket reports whether pc was closed.
func closedSocket(pc net.PacketConn) bool {
	_, err := pc.WriteTo([]byte{0}, pc.LocalAddr())
	return errors.Is(err, net.ErrClosed)
}

// DialPacket refuses an address with no host, and closes the socket when
// the dial fails and once a dialled connection ends.
func TestDialPacketOwnsSocket(t *testing.T) {
	ctx := t.Context()
	_, _, err := DialPacket(ctx, ":443", func(context.Context, net.PacketConn, net.Addr) (ctxConn, error) {
		t.Fatal("dialled with no host")
		return ctxConn{}, nil
	})
	if err == nil {
		t.Fatal("an address with no host")
	}
	errDial := errors.New("dial failed")
	var sock net.PacketConn
	_, _, err = DialPacket(ctx, "127.0.0.1:9", func(_ context.Context, pc net.PacketConn, _ net.Addr) (ctxConn, error) {
		sock = pc
		return ctxConn{}, errDial
	})
	if !errors.Is(err, errDial) {
		t.Fatal(err)
	}
	if !closedSocket(sock) {
		t.Fatal("the socket of a failed dial is open")
	}
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	_, done, err := DialPacket(cctx, "127.0.0.1:9", func(_ context.Context, pc net.PacketConn, dst net.Addr) (ctxConn, error) {
		if !pc.LocalAddr().(*net.UDPAddr).IP.Equal(net.IPv4(127, 0, 0, 1)) || dst.String() != "127.0.0.1:9" {
			t.Errorf("socket %v for %v", pc.LocalAddr(), dst)
		}
		sock = pc
		return ctxConn{cctx}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if closedSocket(sock) {
		t.Error("the socket of a live connection is closed")
	}
	cancel()
	<-done
	if !closedSocket(sock) {
		t.Fatal("the socket of an ended connection is open")
	}
}

// A loopback destination gets a socket bound to the loopback address of
// its family, any other destination the wildcard of its family.
func TestDialPacketLoopbackLocal(t *testing.T) {
	for _, tc := range []struct{ dst, local string }{
		{"127.0.0.1:9", "127.0.0.1"},
		{"127.0.0.2:9", "127.0.0.1"},
		{"[::1]:9", "::1"},
		{"192.0.2.1:9", "0.0.0.0"},
	} {
		socket, err := udpSocket(netip.MustParseAddrPort(tc.dst).Addr())
		if err != nil {
			if tc.local == "::1" {
				t.Logf("%s: %v (no IPv6 loopback)", tc.dst, err)
				continue
			}
			t.Fatal(err)
		}
		got := socket.LocalAddr().(*net.UDPAddr).IP
		_ = socket.Close()
		if !got.Equal(net.ParseIP(tc.local)) {
			t.Errorf("%s: local %v, want %s", tc.dst, got, tc.local)
		}
	}
}

func TestDialPacketCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var late net.PacketConn
	_, _, err := DialPacket(ctx, net.JoinHostPort("localhost", "0"), func(_ context.Context, pc net.PacketConn, _ net.Addr) (ctxConn, error) {
		late = pc
		cancel()
		return ctxConn{ctx}, nil
	})
	if !errors.Is(err, context.Canceled) || late == nil || !closedSocket(late) {
		t.Fatalf("late socket %v: %v", late, err)
	}
}

func TestDialPacketFallback(t *testing.T) {
	ips, port, err := resolveUDP(t.Context(), net.JoinHostPort("localhost", "0"))
	if err != nil || port != 0 || len(ips) == 0 {
		t.Fatal(ips, port, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var previous net.PacketConn
	_, done, err := dialResolved(ctx, "localhost", []netip.Addr{ips[0], ips[0]}, port, func(_ context.Context, pc net.PacketConn, _ net.Addr) (ctxConn, error) {
		if previous == nil {
			previous = pc
			return ctxConn{}, net.ErrClosed
		}
		if !closedSocket(previous) {
			t.Error("first socket still open")
		}
		return ctxConn{ctx}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	<-done
}
