package zmux

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go/internal/leakcheck"
)

// A WrapPipe error closes the carrier and counts a setup failure. An
// ordinary WrapPipe shares the first record's interval: one that outlasts
// FirstRecordTimeout closes the carrier, counted as timed out.
func TestWrapPipeFailure(t *testing.T) {
	leakcheck.Check(t)
	for _, mode := range []string{"error", "timeout"} {
		t.Run(mode, func(t *testing.T) {
			cfg := mpConfig()
			wrap := func(_ context.Context, p PipeIO, _ PipeHint) (PipeIO, error) {
				if mode == "error" {
					return PipeIO{}, errors.New("refused")
				}
				var b [1]byte
				_, err := p.R.Read(b[:]) // ignores ctx: ends when p is closed
				return PipeIO{}, err
			}
			lst := mustNewListener(&ListenerConfig{Config: cfg, Limits: ListenerLimits{FirstRecordTimeout: 200 * time.Millisecond}, WrapPipe: WrapPipeFunc(wrap)})
			defer func() { _ = lst.Close() }()
			a, b := net.Pipe()
			done := make(chan error, 1)
			go func() { done <- lst.HandlePipe(context.Background(), NetPipe(a), PipeHint{}) }()
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("HandlePipe succeeded")
				}
			case <-time.After(5 * time.Second):
				t.Fatal("WrapPipe not bounded")
			}
			var x [1]byte
			if _, err := b.Read(x[:]); err == nil {
				t.Fatal("carrier not closed")
			}
			_ = b.Close()
			want := ListenerStats{SetupFailures: 1}
			if mode == "timeout" {
				want = ListenerStats{TimedOut: 1}
			}
			if st := lst.Stats(); st.SetupFailures != want.SetupFailures || st.TimedOut != want.TimedOut {
				t.Fatalf("stats %+v", st)
			}
		})
	}
}

// peerReader is a read half on which an ordinary transform reports the
// peer it authenticated.
type peerReader struct {
	io.ReadCloser
	peer any
}

func (r *peerReader) CarrierPeer() any { return r.peer }

// The CarrierPeer of an ordinary WrapPipe is the session's admitted
// value: SessionConfig, AdmittedAs and the Principal of a Join see it.
func TestWrapPipeCarrierPeer(t *testing.T) {
	const peer = "carrier-peer"
	selected := make(chan any, 1)
	principals := make(chan any, 1)
	scfg := mpConfig()
	scfg.Multipath.AuthorizeJoin = func(_ context.Context, a JoinAuthorization) (JoinVerdict, error) {
		principals <- a.Principal
		return JoinPermit, nil
	}
	e := newMemMPEnvOn(t, mpConfig(), &ListenerConfig{Config: scfg,
		WrapPipe: WrapPipeFunc(func(_ context.Context, p PipeIO, _ PipeHint) (PipeIO, error) {
			p.R = &peerReader{ReadCloser: p.R, peer: peer}
			return p, nil
		}),
		SessionConfig: func(_ context.Context, r *SessionRequest) (*Config, error) {
			selected <- r.Admitted
			return scfg.Clone(), nil
		}})
	if got := <-selected; got != peer {
		t.Fatalf("SessionConfig admitted %v, want %v", got, peer)
	}
	if got, _ := AdmittedAs[string](e.server); got != peer {
		t.Fatalf("AdmittedAs %q, want %q", got, peer)
	}
	p, err := e.pipeDialer()(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.client.AddPipe(t.Context(), p, PipeOptions{ReturnOnReply: true}); err != nil {
		t.Fatal(err)
	}
	if got := <-principals; got != peer {
		t.Fatalf("Join principal %v, want %v", got, peer)
	}
}
