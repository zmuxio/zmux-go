package carrierstats

import (
	"net"
	"testing"
)

// layer is a host's wrapper that names the connection beneath it.
type layer struct{ net.Conn }

func (l layer) NetConn() net.Conn { return l.Conn }

// named is a carrier half that names its connection by CarrierConn, as a
// WebSocket carrier does, under a wrapper whose NetConn is nil.
type named struct{ c net.Conn }

func (n named) CarrierConn() any { return n.c }

type nilConn struct{ named }

func (nilConn) NetConn() net.Conn { return nil }

// self is a wrapper that names itself.
type self struct{ net.Conn }

func (s *self) NetConn() net.Conn { return s }

type carrierSlice []any

func (s carrierSlice) CarrierConn() any { return s[0] }

// TCPConnOf finds the socket under any stack of NetConn layers, and stops at
// a layer that names itself.
func TestTCPConnOfLayers(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	tcp := c.(*net.TCPConn)
	var nested net.Conn = tcp
	for range 64 {
		nested = &layer{nested}
	}
	if got := TCPConnOf(nested); got != tcp {
		t.Fatalf("64 layers: %v", got)
	}
	if got := TCPConnOf(nilConn{named{layer{tcp}}}); got != tcp {
		t.Fatalf("a CarrierConn under a nil NetConn: %v", got)
	}
	a, b := &layer{}, &layer{}
	a.Conn, b.Conn = b, a
	if got := TCPConnOf(a); got != nil {
		t.Fatalf("a two-layer cycle: %v", got)
	}
	cycle := make(carrierSlice, 1)
	cycle[0] = cycle
	if got := TCPConnOf(cycle); got != nil {
		t.Fatalf("a slice wrapper cycle: %v", got)
	}
	if got := TCPConnOf((*layer)(nil)); got != nil {
		t.Fatalf("a nil wrapper: %v", got)
	}
	if got := TCPConnOf(&self{tcp}); got != nil {
		t.Fatalf("a self-naming layer: %v", got)
	}
}
