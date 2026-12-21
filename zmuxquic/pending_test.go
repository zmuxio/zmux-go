package zmuxquic

import (
	"context"
	"errors"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
	"github.com/quic-go/quic-go"
	"github.com/zmuxio/zmux-go"
)

type blockedAccept struct{ entered chan struct{} }

func (ln blockedAccept) Accept(ctx context.Context) (*quic.Conn, error) {
	close(ln.entered)
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestServeStopsAcceptOnListenerClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		l := mustNewListener(nil)
		ln := blockedAccept{make(chan struct{})}
		done := make(chan error, 1)
		go func() { done <- Serve(ctx, l, ln) }()
		<-ln.entered
		_ = l.Close()
		synctest.Wait()
		if len(done) == 0 {
			t.Error("Accept still waiting on a stopped listener")
			cancel()
		}
		if err := <-done; !errors.Is(err, net.ErrClosed) {
			t.Errorf("Serve: %v", err)
		}
	})
}

type oneAcceptedConn struct{ conn *quic.Conn }

func (ln *oneAcceptedConn) Accept(context.Context) (*quic.Conn, error) {
	if ln.conn == nil {
		return nil, net.ErrClosed
	}
	qc := ln.conn
	ln.conn = nil
	return qc, nil
}

func TestServePendingOwnership(t *testing.T) {
	srv, cli := tlsConfigs(t)
	ln, err := quic.ListenAddr(net.JoinHostPort(cli.ServerName, "0"), srv, QUICConfig(nil))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	for _, end := range []string{"before adoption", "cancel", "listener", "accept loop exit"} {
		t.Run(end, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			client, err := dialLoopback(ctx, ln.Addr().String(), cli, QUICConfig(nil), false)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = client.CloseWithError(0, "") }()
			qc, err := ln.Accept(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = qc.CloseWithError(0, "") }()
			clk := timeshim.NewFake(time.Unix(1, 0))
			l := mustNewListener(&zmux.ListenerConfig{Config: &zmux.Config{Runtime: zmux.RuntimeConfig{ClockDomain: zmux.NewClockDomain(clk)}}})
			defer func() { _ = l.Close() }()
			setup, stop := context.WithCancel(t.Context())
			defer stop()
			if end == "accept loop exit" {
				if err := Serve(setup, l, &oneAcceptedConn{qc}); !errors.Is(err, net.ErrClosed) {
					t.Fatal(err)
				}
				select {
				case <-qc.Context().Done():
				case <-ctx.Done():
					t.Fatal("accept loop abandoned a pending connection")
				}
				return
			}
			if end == "before adoption" {
				stop()
			}
			service, err := adoptConn(setup, l, qc, true)
			if end == "before adoption" {
				if !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				if err := clk.WaitDeadline(ctx, clk.Now().Add(l.Adapter().FirstRecordTimeout())); err != nil {
					t.Fatal(err)
				}
				if end == "listener" {
					_ = l.Close()
				} else {
					stop()
				}
				if err := service.Wait(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if qc.Context().Err() == nil {
				t.Fatal("unclaimed connection still open after setup ended")
			}
		})
	}
}

// The arrival can observe listener stop before the setup context's
// AfterFunc runs. Keep that context live through the ownership decision.
func TestBorrowedConnListenerStop(t *testing.T) {
	srv, cli := tlsConfigs(t)
	ln, err := quic.ListenAddr(net.JoinHostPort(cli.ServerName, "0"), srv, QUICConfig(nil))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	for _, first := range []bool{false, true} {
		t.Run(map[bool]string{false: "handshake", true: "first stream"}[first], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			client, err := dialLoopback(ctx, ln.Addr().String(), cli, QUICConfig(nil), false)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = client.CloseWithError(0, "") }()
			qc, err := ln.Accept(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = qc.CloseWithError(0, "") }()
			clk := timeshim.NewFake(time.Unix(1, 0))
			adm := &zmux.Admission{PeekTimeout: time.Second, Decide: func(context.Context, zmux.CarrierInfo, []byte) zmux.Decision {
				return zmux.Decision{Verdict: zmux.VerdictAccept}
			}}
			l := mustNewListener(&zmux.ListenerConfig{Config: &zmux.Config{Runtime: zmux.RuntimeConfig{ClockDomain: zmux.NewClockDomain(clk)}}, Admission: adm})
			defer func() { _ = l.Close() }()
			a, err := l.Adapter().Arrive(addrPort(qc.RemoteAddr()), addrPort(qc.RemoteAddr()))
			if err != nil {
				t.Fatal(err)
			}
			if !first {
				_ = l.Close()
			}
			done := make(chan struct{})
			go func() {
				defer close(done)
				serveArrival(ctx, ctx, cancel, cancel, &pendingConn{qc: qc}, a, l.Adapter())
			}()
			if first {
				if err := clk.WaitDeadline(ctx, clk.Now().Add(adm.PeekTimeout)); err != nil {
					t.Fatal(err)
				}
				_ = l.Close()
			}
			select {
			case <-done:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if qc.Context().Err() != nil {
				t.Fatal("listener stop closed borrowed connection")
			}
		})
	}
}
