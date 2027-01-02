package zmuxquic

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/zmuxio/zmux-go"
)

// A QUIC connection that moves keeps its session. An end counts a move when
// its own socket or the peer's address changes, not for another peer port.
func TestQUICPathMoves(t *testing.T) {
	for _, tc := range []struct {
		name         string
		ip           net.IP // of the second socket
		idle, back   bool
		client, peer uint64 // moves each end counts
	}{
		{name: "port", ip: net.IPv4(127, 0, 0, 1), client: 1},
		{name: "address", ip: net.IPv4(127, 0, 0, 2), client: 1, peer: 1},
		{name: "there and back", ip: net.IPv4(127, 0, 0, 2), back: true, client: 2, peer: 2},
		{name: "idle", ip: net.IPv4(127, 0, 0, 2), idle: true, client: 1, peer: 1},
	} {
		t.Run(tc.name, func(t *testing.T) { testQUICPathMove(t, tc.ip, tc.idle, tc.back, tc.client, tc.peer) })
	}
}

func testQUICPathMove(t *testing.T, ip net.IP, idle, back bool, wantClient, wantPeer uint64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	transport := func(ip net.IP) (*quic.Transport, error) {
		udp, err := net.ListenUDP("udp4", &net.UDPAddr{IP: ip})
		if err != nil {
			return nil, err
		}
		tr := &quic.Transport{Conn: udp}
		t.Cleanup(func() { _ = tr.Close(); _ = udp.Close() })
		return tr, nil
	}
	second, err := transport(ip)
	if err != nil {
		t.Skip("one loopback address only:", err)
	}
	first, err := transport(net.IPv4(127, 0, 0, 1))
	if err != nil {
		t.Fatal(err)
	}
	e := newEnv(t, mpConfig())
	qc, err := first.Dial(ctx, e.ln.Addr(), e.cli, testQUIC(nil))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = qc.CloseWithError(0, "") })
	pio, err := OpenPipe(ctx, qc, zmux.OpenRequest{})
	if err != nil {
		t.Fatal(err)
	}
	c, err := zmux.Start(ctx, pio, zmux.RoleClient, mpConfig())
	if err != nil {
		t.Fatal(err)
	}
	s, err := e.lst.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = c.Close()
		_ = s.Close()
		_ = c.Wait()
		_ = s.Wait()
	}()
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() { echo(t, c, s, 2<<20) })
	}
	wg.Wait()
	if sendLanes(c) < 2 {
		t.Fatal("no lanes were opened")
	}
	e.tl.mu.Lock()
	peer := ConnectionSampler(e.tl.conns[0])
	e.tl.mu.Unlock()
	client := ConnectionSampler(qc)
	if idle {
		time.Sleep(time.Second)
	}
	path, err := qc.AddPath(second)
	if err != nil {
		t.Fatal(err)
	}
	if err := path.Probe(ctx); err != nil {
		t.Fatal(err)
	}
	if client.PathVersion() != 0 || peer.PathVersion() != 0 {
		t.Fatal("a probe counted as a move")
	}
	// Switch takes effect in the connection's own loop.
	switchTo := func(to *quic.Transport, p *quic.Path) {
		t.Helper()
		if err := p.Switch(); err != nil {
			t.Fatal(err)
		}
		for qc.LocalAddr().String() != to.Conn.LocalAddr().String() {
			if ctx.Err() != nil {
				t.Fatal("no switch")
			}
			time.Sleep(time.Millisecond)
		}
	}
	// Sessions look once in a round trip of the connection, which starts at
	// 100 ms on a new path.
	settle := func(client0, peer0 uint64) {
		t.Helper()
		for client.PathVersion() < client0 || peer.PathVersion() < peer0 {
			if ctx.Err() != nil {
				t.Fatalf("client saw %d moves, peer %d", client.PathVersion(), peer.PathVersion())
			}
			echo(t, c, s, 1<<10)
			time.Sleep(10 * time.Millisecond)
		}
	}
	switchTo(second, path)
	if idle {
		time.Sleep(200 * time.Millisecond) // longer than a round trip
		echo(t, c, s, 1)
		if client.PathVersion() != 1 {
			t.Fatal("the first write after a pause went out on an unchecked path")
		}
	}
	settle(1, min(wantPeer, 1))
	if back {
		time.Sleep(200 * time.Millisecond)
		path, err := qc.AddPath(first)
		if err != nil {
			t.Fatal(err)
		}
		if err := path.Probe(ctx); err != nil {
			t.Fatal(err)
		}
		switchTo(first, path)
		settle(wantClient, wantPeer)
	}
	echo(t, c, s, 1<<20)
	time.Sleep(200 * time.Millisecond)
	echo(t, c, s, 1<<10)
	// Each pipe starts anew once for a move, whatever number of lanes it has.
	generation := func(c *zmux.Conn) uint64 { return allPipes(c)[0].Generation }
	if got, seen := generation(c), generation(s); got != wantClient || seen != wantPeer {
		t.Fatalf("client counted %d moves, want %d; peer %d, want %d", got, wantClient, seen, wantPeer)
	}
}
