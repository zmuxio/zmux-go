package zmux

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
)

// A listener that refuses a new session by policy, while draining or with
// its backlog full, sends CONNECTION_REFUSED after its own parameters.
// The refusal must reach a client still writing its first records.
func TestListenerRefusesWithConnectionRefused(t *testing.T) {
	for _, tc := range []struct {
		setup func(*Listener) func()
		name  string
	}{
		{name: "draining", setup: func(l *Listener) func() {
			l.Drain("draining")
			return func() {}
		}},
		{name: "backlog", setup: func(l *Listener) func() {
			// The one backlog slot is taken by a session nobody accepts.
			a, b := tcpPair(t)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			queued := make(chan error, 1)
			go func() { queued <- l.HandlePipe(ctx, NetPipe(b), PipeHint{}) }()
			c, err := Start(ctx, NetPipe(a), RoleClient, nil)
			if err != nil {
				t.Fatalf("first session: %v", err)
			}
			if err := <-queued; err != nil {
				t.Fatal(err)
			}
			return func() { _ = c.Close(); cancel() }
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := mustNewListener(&ListenerConfig{Backlog: 1})
			defer func() { _ = l.Close() }()
			defer tc.setup(l)()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			a, b := tcpPair(t)
			// Keep the server's half-close pending until setup has returned.
			g := &gatedWrite{Conn: b, gate: make(chan struct{}), blocked: make(chan struct{}), nth: -1}
			open := sync.OnceFunc(func() { close(g.gate) })
			defer open()
			handled := make(chan error, 1)
			go func() { handled <- l.HandlePipe(ctx, NetPipe(g), PipeHint{}) }()
			peer := make(chan error, 1)
			go func() {
				c, err := Start(ctx, NetPipe(a), RoleClient, nil)
				if err == nil {
					err = c.Wait()
				}
				peer <- err
			}()
			select {
			case err := <-handled:
				if !errors.Is(err, errRefused) {
					t.Fatalf("HandlePipe: %v", err)
				}
			case <-ctx.Done():
				t.Fatal("HandlePipe waited for the refused session's half-close")
			}
			l.pmu.Lock()
			pending := l.pending.Total()
			l.pmu.Unlock()
			if pending != 1 {
				t.Fatalf("pending during refusal flush: %d", pending)
			}
			open()
			err := <-peer
			var te *TransportError
			if !errors.As(err, &te) || !te.Remote || te.ErrorCode != TransportConnectionRefused {
				t.Fatalf("session ended with %v, want a remote CONNECTION_REFUSED", err)
			}
			if n := l.Stats().Refused; n != 1 {
				t.Fatalf("refused: %d", n)
			}
		})
	}
}

func TestDrainRefusalDuringMultipathBootstrap(t *testing.T) {
	for _, tc := range []struct {
		name string
		hook bool
	}{
		{name: "no hook"},
		{name: "BeforeActive", hook: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				called := make(chan struct{}, 1)
				cfg := mpConfig()
				cfg.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
				if tc.hook {
					cfg.Hooks.BeforeActive = func(ctx context.Context, _ ActivePoint) error {
						called <- struct{}{}
						<-ctx.Done()
						return ctx.Err()
					}
				}
				l := mustNewListener(&ListenerConfig{Config: cfg})
				defer func() { _ = l.Close() }()
				l.Drain("DRAIN")

				a, b := net.Pipe()
				handled := make(chan error, 1)
				go func() { handled <- l.HandlePipe(t.Context(), NetPipe(b), PipeHint{}) }()
				ccfg := mpConfig()
				ccfg.Runtime.ClockDomain = cfg.Runtime.ClockDomain
				c, err := Start(t.Context(), NetPipe(a), RoleClient, ccfg)
				if err == nil {
					err = c.Wait()
				}
				if herr := <-handled; !errors.Is(herr, errRefused) {
					t.Fatalf("HandlePipe: %v", herr)
				}
				var te *TransportError
				if !errors.Is(err, ErrConnectionRefused) || !errors.As(err, &te) || !te.Remote || te.ErrorMessage != "DRAIN" {
					t.Fatalf("session ended with %v, want a remote CONNECTION_REFUSED (DRAIN)", err)
				}
				synctest.Wait()
				select {
				case <-called:
					t.Fatal("a refused bootstrap ran BeforeActive")
				default:
				}
				if s := l.Stats(); s.Refused != 1 || s.Sessions != 0 {
					t.Fatalf("listener stats: %+v", s)
				}
			})
		})
	}
}

// Classification commits acceptance before the host selects the session.
func TestDrainPolicyAtClassification(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered, release := make(chan struct{}), make(chan struct{})
		l := mustNewListener(&ListenerConfig{Config: bubbleConfig(), SessionConfig: func(ctx context.Context, _ *SessionRequest) (*Config, error) {
			close(entered)
			<-release
			return nil, ctx.Err()
		}})
		defer func() { _ = l.Close() }()
		a, b := net.Pipe()
		handled := make(chan error, 1)
		go func() { handled <- l.HandlePipe(t.Context(), NetPipe(b), PipeHint{}) }()
		client, err := Start(t.Context(), NetPipe(a), RoleClient, bubbleConfig())
		if err != nil {
			t.Fatal(err)
		}
		defer client.Abort(0, "")
		<-entered
		l.Drain("late")
		close(release)
		if err := <-handled; err != nil {
			t.Fatal(err)
		}
		server, err := l.Accept(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		server.Abort(0, "")
		if s := l.Stats(); s.Sessions != 1 || s.Refused != 0 {
			t.Fatal(s)
		}
	})
}

// HS-31.
func TestDrainAllowsResume(t *testing.T) {
	cfg := mpConfig()
	cfg.Multipath.ResumeTimeout = time.Minute
	e := newMPEnv(t, cfg, cfg)
	e.lst.Drain("resume elsewhere")
	p := e.addPipe(t, PipeOptions{})
	boot, _ := e.client.Pipe(0)
	_ = boot.Abort()
	_ = p.Abort()
	e.addPipe(t, PipeOptions{})
	echoOnce(t, t.Context(), e.client, e.server)
}
