package zmux

import (
	"net"
	"testing"
)

// sharedHalf is a half over a socket that other traffic shares (an HTTP/2
// connection).
type sharedHalf struct{ c net.Conn }

func (h sharedHalf) Write(b []byte) (int, error) { return h.c.Write(b) }
func (h sharedHalf) CarrierSampleConn() any      { return h.c }
func (sharedHalf) CarrierSocketShared() bool     { return true }

// TestSealedBootstrapReachesSocket: a sealed half names the carrier below
// it, so the bootstrap pipe of a sealed session finds the TCP socket (its
// low-water mark, unsent count and minimum RTT) as a sealed join does.
func TestSealedBootstrapReachesSocket(t *testing.T) {
	a, b := tcpPair(t)
	defer func() { _ = a.Close(); _ = b.Close() }()
	w := &sealedWriter{lower: carrierHalves{W: a}}
	if tcpOf(w).rc == nil {
		t.Fatal("sealed half hides its TCP socket")
	}
}

// TestSharedSocketGetsNoLowWater: a half that reports a shared socket is
// still measured (the socket is found) but never marked.
func TestSharedSocketGetsNoLowWater(t *testing.T) {
	a, b := tcpPair(t)
	defer func() { _ = a.Close(); _ = b.Close() }()
	h := sharedHalf{a}
	if tcpOf(h).rc == nil {
		t.Fatal("shared half hides its socket")
	}
	if !socketShared(h) {
		t.Fatal("shared socket not reported")
	}
	if socketShared(a) {
		t.Fatal("a plain TCP connection reported shared")
	}
}

// TestLowWaterChange keeps a mark through changes of at most 25 %.
func TestLowWaterChange(t *testing.T) {
	for _, c := range []struct {
		set, want uint64
		change    bool
	}{
		{32 << 10, 32 << 10, false},
		{32 << 10, 40 << 10, false},
		{32 << 10, 41 << 10, true},
		{1 << 20, 768 << 10, false},
		{1 << 20, 767 << 10, true},
	} {
		if got := lowWaterChange(c.set, c.want); got != c.change {
			t.Errorf("lowWaterChange(%d, %d) = %v", c.set, c.want, got)
		}
	}
}
