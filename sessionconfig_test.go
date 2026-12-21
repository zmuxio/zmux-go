package zmux

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go/internal/leakcheck"
	"github.com/zmuxio/zmux-go/shaping"
)

func TestSessionConfigSharesListenerCopy(t *testing.T) {
	base := &Config{MaxIncomingStreams: 8}
	lst := mustNewListener(&ListenerConfig{Config: base})
	defer func() { _ = lst.Close() }()
	base.MaxIncomingStreams = 16
	for range 2 {
		cfg, err := lst.sessionConfig(t.Context(), CarrierIdentity{}, lst.newBootstrap(newAttachment(lst, false)))
		if err != nil {
			t.Fatal(err)
		}
		if cfg != lst.cfg.Config || cfg.MaxIncomingStreams != 8 {
			t.Fatal("session did not get the listener's private Config")
		}
	}
}

// One listener, two kinds of session chosen per carrier before its
// parameters are sent: PipeAuth.Exporter where TLS ends here,
// PipeAuth.DeferredPSK otherwise. SessionConfig keeps the offered
// parameters and adds its own ShapingLimits; each joins with its own secret.
func TestSessionConfigMixed(t *testing.T) {
	leakcheck.Check(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	scfg, ccfg := selfSignedTLS(t)
	tlsLim, plainLim := coverLimits(shaping.Account{Ceiling: 1, Initial: 1}), coverLimits(shaping.Account{Ceiling: 2, Initial: 2})
	lst := mustNewListener(&ListenerConfig{Config: mpConfig(), OfferConfig: func(_ context.Context, r *OfferRequest) *Config {
		if r.Info.TLS != nil {
			return exporterConfig()
		}
		return deferredConfig()
	}, SessionConfig: func(_ context.Context, r *SessionRequest) (*Config, error) {
		c := r.Offered
		if c == nil {
			return nil, errors.New("no offered parameters")
		}
		c.Shaping.Limits = plainLim
		if r.Info.TLS != nil {
			c.Shaping.Limits = tlsLim
		}
		return c, nil
	}})
	defer func() { _ = lst.Close() }()
	tlsPair := func() *tls.Conn {
		a, b := tcpPair(t)
		go func() { _ = lst.HandlePipe(ctx, NetPipe(tls.Server(a, scfg)), PipeHint{}) }()
		return tls.Client(b, ccfg)
	}
	plainPair := func() PipeIO {
		a, b := tcpPair(t)
		go func() { _ = lst.HandlePipe(ctx, NetPipe(a), PipeHint{}) }()
		return NetPipe(b)
	}
	ce, err := Start(ctx, NetPipe(tlsPair()), RoleClient, exporterConfig())
	if err != nil {
		t.Fatal(err)
	}
	se, err := lst.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ce.Close(); _ = se.Close(); waitDone(t, ce); waitDone(t, se) }()
	echoOnce(t, ctx, ce, se)
	cd, err := Start(ctx, plainPair(), RoleClient, deferredConfig())
	if err != nil {
		t.Fatal(err)
	}
	sd, err := lst.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cd.Close(); _ = sd.Close(); waitDone(t, cd); waitDone(t, sd) }()
	echoOnce(t, ctx, cd, sd)
	if !reflect.DeepEqual(se.Shaping().Limits(), tlsLim) || !reflect.DeepEqual(sd.Shaping().Limits(), plainLim) {
		t.Fatalf("limits %+v, %+v", se.Shaping().Limits(), sd.Shaping().Limits())
	}
	if se.Info().JoinPending || !sd.Info().JoinPending {
		t.Fatal("PipeAuth not per session")
	}
	if err := se.Security().SetJoinSecret(joinSecret); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("SetJoinSecret on the exporter session: %v", err)
	}
	if _, err := ce.AddPipe(ctx, NetPipe(tlsPair()), PipeOptions{}); err != nil {
		t.Fatalf("exporter join: %v", err)
	}
	mustSet(t, cd, joinSecret)
	mustSet(t, sd, joinSecret)
	if _, err := cd.AddPipe(ctx, plainPair(), PipeOptions{}); err != nil {
		t.Fatalf("deferred join: %v", err)
	}
	echoOnce(t, ctx, ce, se)
	echoOnce(t, ctx, cd, sd)
}

// nil selects Config; an error, a panic and a Config that breaks the
// listener's constraints or is invalid reject the carrier; an error and a
// panic reach the listener's Logger.
func TestSessionConfigOutcomes(t *testing.T) {
	leakcheck.Check(t)
	other := timeshim.Or(nil)
	for _, x := range []struct {
		f    func() (*Config, error)
		name string
		ok   bool
	}{
		{name: "nil", f: func() (*Config, error) { return nil, nil }, ok: true}, //nolint:nilnil // the case under test: no config and no error
		{name: "error", f: func() (*Config, error) { return nil, errors.New("no") }, ok: false},
		{name: "panic", f: func() (*Config, error) { panic("no") }, ok: false},
		{name: "clock", f: func() (*Config, error) { c := mpConfig(); c.Runtime.ClockDomain = NewClockDomain(other); return c, nil }, ok: false},
		{name: "invalid", f: func() (*Config, error) {
			c := mpConfig()
			c.Multipath.PipeAuth = PipeAuth{DeferredPSK: true, PSK: joinSecret}
			return c, nil
		}, ok: false},
	} {
		t.Run(x.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var log bytes.Buffer
			var abandoned atomic.Int32
			lst := mustNewListener(&ListenerConfig{Config: mpConfig(), Logger: slog.New(slog.NewTextHandler(&log, nil)), SessionConfig: func(context.Context, *SessionRequest) (*Config, error) {
				return x.f()
			}, OnAbandon: func(CarrierIdentity, error) { abandoned.Add(1) }})
			defer func() { _ = lst.Close() }()
			a, b := tcpPair(t)
			done := make(chan error, 1)
			go func() { done <- lst.HandlePipe(ctx, NetPipe(a), PipeHint{}) }()
			c, err := Start(ctx, NetPipe(b), RoleClient, mpConfig())
			if err == nil {
				defer func() { _ = c.Close(); waitDone(t, c) }()
			} else if x.ok {
				t.Fatal(err)
			}
			if x.ok {
				s, err := lst.Accept(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = s.Close(); waitDone(t, s) }()
				echoOnce(t, ctx, c, s)
				_ = lst.Close()
				if n := abandoned.Load(); n != 0 {
					t.Fatalf("accepted session abandoned %d times", n)
				}
				return
			}
			if err := <-done; err == nil {
				t.Fatal("carrier accepted")
			}
			if st := lst.Stats(); st.Rejected != 1 || st.Sessions != 0 || abandoned.Load() != 1 {
				t.Fatalf("stats %+v, abandoned %d", st, abandoned.Load())
			}
			logged := strings.Contains(log.String(), "ListenerConfig.SessionConfig")
			if want := x.name == "error" || x.name == "panic"; logged != want {
				t.Fatalf("logged %v: %q", logged, log.String())
			}
		})
	}
}
