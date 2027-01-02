package zmuxquic

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/carrier"
)

// The handshake and the credit wait each inspect Done.
type creditWait struct {
	context.Context
	waiting chan struct{}
	calls   atomic.Int32
	at      int32
}

func (w *creditWait) Done() <-chan struct{} {
	if w.calls.Add(1) == w.at {
		close(w.waiting)
	}
	return w.Context.Done()
}

func TestCredentialWaiters(t *testing.T) {
	for _, stage := range []string{"prefix", "credit"} {
		t.Run(stage, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			srv, cli := tlsConfigs(t)
			ln, err := quic.ListenAddr("127.0.0.1:0", srv, &quic.Config{MaxIncomingStreams: 1})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = ln.Close() }()
			cred := &gatedCred{entered: make(chan struct{}), gate: make(chan struct{})}
			p := NewConnPool(ln.Addr().String(), cli, nil, zmux.DialOptions{Credential: cred}, carrier.PoolLimits{})
			defer p.Shutdown()
			l, err := p.pool.Get(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer l.Release()
			pc := l.Conn
			peer, err := ln.Accept(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = peer.CloseWithError(0, "") }()
			leader := make(chan error, 1)
			open := func(ctx context.Context) error {
				pipe, err := p.open(ctx, pc)
				if err == nil {
					pipe.W.(*qStream).Abort(nil)
				}
				return err
			}
			if stage == "prefix" {
				go func() { leader <- open(ctx) }()
				<-cred.entered
			} else {
				cred.calls.Store(1)
				first, err := p.open(ctx, pc)
				if err != nil {
					t.Fatal(err)
				}
				defer first.W.(*qStream).Abort(nil)
				wait := &creditWait{Context: ctx, at: 3, waiting: make(chan struct{})}
				go func() { leader <- open(wait) }()
				<-wait.waiting
			}
			if !pc.mu.TryLock() {
				t.Error("connection lock held across " + stage)
			} else {
				pc.mu.Unlock()
				done := make(chan error, 7)
				for range cap(done) {
					child, stop := context.WithCancel(ctx)
					wait := &creditWait{Context: child, at: 1, waiting: make(chan struct{})}
					if stage == "credit" {
						wait.at = 3
					}
					go func() { done <- open(wait) }()
					<-wait.waiting
					stop()
				}
				for range cap(done) {
					select {
					case e := <-done:
						if !errors.Is(e, context.Canceled) {
							t.Errorf("waiter: %v", e)
						}
					case <-ctx.Done():
						t.Fatal("waiters blocked")
					}
				}
			}
			_ = pc.qc.CloseWithError(0, "")
			close(cred.gate)
			if err := <-leader; err == nil {
				t.Error("blocked open succeeded")
			}
		})
	}
}

type largePrefix struct{ gatedCred }

func (*largePrefix) Prefix(*zmux.CarrierInfo) ([]byte, error) { return make([]byte, 1<<16), nil }

func TestCredentialWriteCancellation(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	srv, cli := tlsConfigs(t)
	ln, err := quic.ListenAddr("127.0.0.1:0", srv, &quic.Config{InitialStreamReceiveWindow: 1, MaxStreamReceiveWindow: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	pool := NewConnPool(ln.Addr().String(), cli, nil, zmux.DialOptions{Credential: &largePrefix{}}, carrier.PoolLimits{})
	defer pool.Shutdown()
	child, cancel := context.WithCancel(ctx)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		pipe, e := pool.OpenPipe(child)
		if e == nil {
			pipe.W.(*qStream).Abort(nil)
		}
		result <- e
	}()
	peer, err := ln.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = peer.CloseWithError(0, "") }()
	// One byte of credit lets the peer see the stream but blocks the prefix.
	if _, err = peer.AcceptStream(ctx); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err = <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("credential write: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("credential write ignored cancellation")
	}
}

func TestPoolSessionsShareCache(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cfg := mpConfig()
	e := newEnv(t, cfg)
	p := NewConnPool(e.ln.Addr().String(), e.cli, nil, zmux.DialOptions{}, carrier.PoolLimits{})
	defer p.Shutdown()
	cache, err := zmux.NewCarrierCache(zmux.CarrierCacheOptions{})
	if err != nil {
		t.Fatal(err)
	}
	candidate := Candidate(e.ln.Addr().String(), e.cli, nil, nil)
	candidate.ID = "shared"
	candidate.CacheKey = "pool"
	groups := make(chan uint64, 2)
	candidate.Opener = func(ctx context.Context, _ zmux.OpenRequest) ([]zmux.PipeIO, error) {
		pipe, openErr := p.OpenPipe(ctx)
		if openErr != nil {
			return nil, openErr
		}
		groups <- pipe.FateGroup
		return []zmux.PipeIO{pipe}, nil
	}
	ctl, err := zmux.NewSessionController(zmux.ControllerOptions{Domain: t.Name(), Cache: cache, Candidates: []zmux.Candidate{candidate}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = ctl.Close()
		select {
		case <-ctl.Done():
		case <-ctx.Done():
			t.Error("controller cleanup blocked")
		}
	}()
	type pair struct{ client, server *zmux.Conn }
	var sessions []pair
	defer func() {
		for _, s := range sessions {
			_ = s.client.Close()
			_ = s.server.Close()
			_ = s.client.Wait()
			_ = s.server.Wait()
		}
	}()
	for range 2 {
		c, _, openErr := ctl.Open(ctx, cfg, zmux.SessionTarget{})
		if openErr != nil {
			t.Fatal(openErr)
		}
		s, acceptErr := e.lst.Accept(ctx)
		if acceptErr != nil {
			_ = c.Close()
			t.Fatal(acceptErr)
		}
		sessions = append(sessions, pair{c, s})
	}
	if a, b := <-groups, <-groups; a == 0 || a != b {
		t.Fatalf("groups %d, %d", a, b)
	}
	p.Shutdown()
	_ = sessions[0].client.Close()
	_ = sessions[0].server.Close()
	_ = sessions[0].client.Wait()
	_ = sessions[0].server.Wait()
	echo(t, sessions[1].client, sessions[1].server, 1024)
}
