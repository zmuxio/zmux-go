package carrierio

import (
	"context"
	"errors"
	"net"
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
	_, _, err := DialPacket(ctx, ":443", func(net.PacketConn, net.Addr) (ctxConn, error) {
		t.Fatal("dialled with no host")
		return ctxConn{}, nil
	})
	if err == nil {
		t.Fatal("an address with no host")
	}
	errDial := errors.New("dial failed")
	var sock net.PacketConn
	_, _, err = DialPacket(ctx, "127.0.0.1:9", func(pc net.PacketConn, _ net.Addr) (ctxConn, error) {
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
	_, done, err := DialPacket(cctx, "127.0.0.1:9", func(pc net.PacketConn, dst net.Addr) (ctxConn, error) {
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
		socket, _, err := udpSocket(t.Context(), tc.dst)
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
