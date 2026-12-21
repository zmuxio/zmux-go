package seal_test

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/seal"
	"github.com/zmuxio/zmux-go/seal/proto"
)

// panickyCredential is a Gate whose Credential panics.
type panickyCredential struct{ seal.Gate }

func (panickyCredential) Credential(context.Context, seal.CredentialRequest) (*proto.Credential, error) {
	panic("host bug")
}

// A host callback that panics before the client is authenticated is a
// gate_error rejection under a listener too: it reaches OnReject, and the
// unauthenticated client sees the stall, not an early close.
func TestUnauthenticatedPanicStalls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const stallBound = time.Second
		f := newFixture(t)
		f.server.Gate = panickyCredential{f.server.Gate}
		got := make(chan zmux.RejectInfo, 1)
		l, err := zmux.NewListener(&zmux.ListenerConfig{Limits: zmux.ListenerLimits{HandshakeTimeout: stallBound}, Config: &zmux.Config{}, WrapPipe: &f.server,
			OnReject: func(i zmux.RejectInfo) zmux.RejectAction { got <- i; return zmux.RejectStall }})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = l.Close() }()
		a, b := net.Pipe()
		served := make(chan struct{})
		go func() {
			defer close(served)
			_ = l.HandlePipe(t.Context(), zmux.NetPipe(b), zmux.PipeHint{})
		}()
		start := time.Now()
		if p, err := seal.Establish(t.Context(), zmux.NetPipe(a), &f.client); err == nil {
			zmux.ClosePipeIO(p)
			t.Fatal("Establish succeeded against a panicking gate")
		}
		if elapsed := time.Since(start); elapsed != stallBound {
			t.Fatalf("closed at virtual time %v, want %v", elapsed, stallBound)
		}
		<-served
		select {
		case i := <-got:
			if i.Reason != "gate_error" {
				t.Fatalf("%+v", i)
			}
		default:
			t.Fatal("no OnReject")
		}
	})
}

// seal authenticates the client only after message 3: while the client
// has not sent it, no session exists to select or accept.
func TestNoSessionBeforeMessage3(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		var selected, held atomic.Bool
		l, err := zmux.NewListener(&zmux.ListenerConfig{Config: bubbleConfig(), WrapPipe: &f.server,
			SessionConfig: func(_ context.Context, r *zmux.SessionRequest) (*zmux.Config, error) {
				selected.Store(true)
				return r.Offered, nil
			}})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = l.Close() }()
		a, b := net.Pipe()
		go func() { _ = l.HandlePipe(t.Context(), zmux.NetPipe(b), zmux.PipeHint{}) }()
		f.client.AppData = func(_ context.Context, req seal.AppDataRequest) ([]byte, error) {
			if req.Message == 3 {
				held.Store(true)
				synctest.Wait()
				ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
				defer cancel()
				if s, err := l.Accept(ctx); !errors.Is(err, context.DeadlineExceeded) || selected.Load() {
					t.Errorf("before message 3: session %v, %v, selected %v", s, err, selected.Load())
				}
			}
			return nil, nil
		}
		p, err := seal.Establish(t.Context(), zmux.NetPipe(a), &f.client)
		if err != nil {
			t.Fatal(err)
		}
		c, err := zmux.Start(t.Context(), p, zmux.RoleClient, bubbleConfig())
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			c.Abort(0, "")
			_, _ = a.Close(), b.Close()
			synctest.Wait()
		}()
		s, err := l.Accept(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		s.Abort(0, "")
		if !held.Load() || !selected.Load() {
			t.Fatalf("held at message 3 %v, session selected %v", held.Load(), selected.Load())
		}
	})
}
