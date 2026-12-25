package seal_test

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/seal"
)

// mutedConn takes the client's first message and holds back the Finish.
type mutedConn struct {
	net.Conn
	writes int
}

func (c *mutedConn) Write(b []byte) (int, error) {
	if c.writes++; c.writes == 1 {
		return c.Conn.Write(b)
	}
	return len(b), nil
}

// Clients that stop before the Finish hold offers. The next client still
// authenticates and gets its session.
func TestUnfinishedHandshakesLeaveRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		b := zmux.NewMemoryBudget(64 << 20)
		l, err := zmux.NewListener(&zmux.ListenerConfig{WrapPipe: &f.server, MemoryBudget: b, Config: &zmux.Config{}})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = l.Close(); synctest.Sleep(time.Minute) }()
		open := func(i int, muted bool) (zmux.PipeIO, error) {
			x, y := net.Pipe()
			t.Cleanup(func() { _ = x.Close() })
			src := netip.AddrPortFrom(netip.AddrFrom4([4]byte{10, 0, 0, byte(i)}), 1)
			go func() { _ = l.HandlePipe(t.Context(), zmux.NetPipe(y), zmux.PipeHint{Source: src}) }()
			if muted {
				x = &mutedConn{Conn: x}
			}
			return seal.Establish(t.Context(), zmux.NetPipe(x), &f.client)
		}
		const stalled = 40
		for i := range stalled {
			if _, err := open(i, true); err != nil {
				t.Fatalf("handshake %d: %v", i, err)
			}
		}
		synctest.Wait()
		t.Logf("%d unfinished handshakes hold %d of %d", stalled, b.Used(), b.Limit())
		if b.Pressure() || b.Limit()-b.Used() < b.Limit()/4 {
			t.Errorf("pressure %v, used %d", b.Pressure(), b.Used())
		}
		p, err := open(stalled, false)
		if err != nil {
			t.Fatal(err)
		}
		c, err := zmux.Start(t.Context(), p, zmux.RoleClient, nil)
		if err != nil {
			t.Fatal(err)
		}
		s, err := l.Accept(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		c.Abort(0, "")
		s.Abort(0, "")
		_, _ = c.Wait(), s.Wait()
	})
}

// The answer of Commit does not depend on whether message 2 had room for
// the parameters. Other failures stay silent without them.
func TestCommitRefusalWithoutOffer(t *testing.T) {
	for _, told := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			f := newFixture(t)
			cause := errors.New("refused")
			if told {
				cause = &zmux.RefusalError{Code: 7, Reason: "policy"}
			}
			f.server.Gate = refusingGate{gate: f.server.Gate.(*gate), err: cause}
			b := zmux.NewMemoryBudget(256 << 10) // classification only
			l, err := zmux.NewListener(&zmux.ListenerConfig{WrapPipe: &f.server, MemoryBudget: b, Config: &zmux.Config{}})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = l.Close() }()
			x, y := net.Pipe()
			done := make(chan error, 1)
			go func() { done <- l.HandlePipe(t.Context(), zmux.NetPipe(y), zmux.PipeHint{}) }()
			p, err := seal.Establish(t.Context(), zmux.NetPipe(x), &f.client)
			if err != nil {
				t.Fatal(err)
			}
			c, err := zmux.Start(t.Context(), p, zmux.RoleClient, nil)
			if err == nil {
				<-c.Done()
				err = context.Cause(c.Context())
			}
			ae, ok := errors.AsType[*zmux.ApplicationError](err)
			if ok != told || told && (ae.ErrorCode != 7 || ae.ErrorMessage != "policy" || !ae.Remote) {
				t.Errorf("told %v: client %v", told, err)
			}
			if err := <-done; err == nil {
				t.Error("refused client accepted")
			}
			synctest.Wait()
			if b.Used() != 0 {
				t.Errorf("left %d", b.Used())
			}
		})
	}
}
