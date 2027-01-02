package seal_test

import (
	"context"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/seal"
	"github.com/zmuxio/zmux-go/seal/proto"
)

// slowGate looks credentials up in another system.
type slowGate struct {
	*gate
	wait time.Duration
}

func (g slowGate) Credential(ctx context.Context, r seal.CredentialRequest) (*proto.Credential, error) {
	select {
	case <-time.After(g.wait):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return g.gate.Credential(ctx, r)
}

// After a restart every client behind one proxy reconnects at the same
// moment, each with several pipes, while the host looks credentials up
// slowly and another source keeps every slot it can get. Each client gets
// its session and all its pipes at the first attempt.
func TestReconnectStorm(t *testing.T) {
	const (
		clients  = 300
		joins    = 3
		lookup   = 200 * time.Millisecond
		hostile  = 1200 // more than MaxPending
		deadline = 5 * time.Second
	)
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		f := newFixture(t)
		f.server.Gate = slowGate{f.server.Gate.(*gate), lookup}
		cfg := bubbleConfig()
		cfg.Multipath.SteadyAttachments = joins + 1
		cfg.Multipath.AuthorizeJoin = func(ctx context.Context, _ zmux.JoinAuthorization) (zmux.JoinVerdict, error) {
			select {
			case <-time.After(lookup):
				return zmux.JoinPermit, nil
			case <-ctx.Done():
				return zmux.JoinDeny, ctx.Err()
			}
		}
		l, err := zmux.NewListener(&zmux.ListenerConfig{Config: cfg, WrapPipe: &f.server, MemoryBudget: zmux.NewMemoryBudget(-1),
			OnReject: func(zmux.RejectInfo) zmux.RejectAction { return zmux.RejectClose }})
		if err != nil {
			t.Fatal(err)
		}
		carrier := func(source netip.AddrPort) (zmux.PipeIO, <-chan struct{}) {
			a, b := net.Pipe()
			done := make(chan struct{})
			go func() {
				defer close(done)
				_ = l.HandlePipe(ctx, zmux.NetPipe(b), zmux.PipeHint{Source: source})
			}()
			return zmux.NetPipe(a), done
		}
		var work sync.WaitGroup
		attacker := netip.MustParseAddrPort("198.51.100.1:1")
		for range hostile {
			work.Go(func() {
				for ctx.Err() == nil {
					p, done := carrier(attacker)
					<-done
					zmux.ClosePipeIO(p)
					time.Sleep(10 * time.Millisecond)
				}
			})
		}
		synctest.Wait()

		start := time.Now()
		proxy := netip.MustParseAddrPort("192.0.2.1:1")
		var sessions, pipes atomic.Int32
		var storm sync.WaitGroup
		opened := make([]*zmux.Conn, clients)
		for i := range clients {
			storm.Go(func() {
				p, _ := carrier(proxy)
				dialed, stop := context.WithTimeout(ctx, deadline)
				defer stop()
				p, err := seal.Establish(dialed, p, &f.client)
				if err != nil {
					return
				}
				c, err := zmux.Start(dialed, p, zmux.RoleClient, &zmux.Config{Runtime: cfg.Runtime,
					Multipath: zmux.MultipathConfig{SteadyAttachments: joins + 1}})
				if err != nil {
					return
				}
				opened[i] = c
				sessions.Add(1)
				for range joins {
					// Dialling takes time. The clock moves once the listener has
					// given back the slot of the carrier before, so the clients
					// hold one each, within their source's share.
					time.Sleep(time.Millisecond)
					p, _ := carrier(proxy)
					if _, err := c.AddPipe(dialed, p, zmux.PipeOptions{}); err == nil {
						pipes.Add(1)
					}
				}
			})
		}
		storm.Wait()
		if s, p := sessions.Load(), pipes.Load(); s != clients || p != clients*joins {
			t.Errorf("%d of %d clients have a session and %d of %d further pipes joined: %+v", s, clients, p, clients*joins, l.Stats())
		}
		// Each lookup runs once per carrier, one after the other.
		if took := time.Since(start); took > (joins+1)*lookup+time.Second {
			t.Errorf("the clients were back after %v", took)
		}
		for _, c := range opened {
			if c == nil {
				continue
			}
			_ = c.Close()
			accept, stop := context.WithTimeout(ctx, deadline)
			served, err := l.Accept(accept)
			stop()
			if err != nil {
				t.Errorf("Accept: %v", err)
				continue
			}
			_ = served.Close()
		}
		cancel()
		_ = l.Close()
		work.Wait()
		time.Sleep(deadline) // the closes linger
	})
}
