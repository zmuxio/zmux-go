package zmux

import (
	"bytes"
	"context"
	"errors"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/leakcheck"
)

var joinSecret = bytes.Repeat([]byte{9}, 32)

func deferredConfig() *Config {
	c := mpConfig()
	c.Multipath.PipeAuth = PipeAuth{DeferredPSK: true, EndToEnd: true}
	return c
}

// tryPipe joins a carrier to the client within d.
func (e *mpEnv) tryPipe(d time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	nc, err := e.dial(ctx)
	if err != nil {
		return err
	}
	if _, err := e.client.AddPipe(ctx, NetPipe(nc), PipeOptions{}); err != nil {
		_ = nc.Close()
		return err
	}
	return nil
}

func mustSet(t *testing.T, c *Conn, psk []byte) {
	t.Helper()
	if err := c.Security().SetJoinSecret(psk); err != nil {
		t.Fatal(err)
	}
}

// The client supplies the secret first: its join is held at the server
// until the server supplies it, then accepted.
func TestJoinSecretServerLate(t *testing.T) {
	leakcheck.Check(t)
	synctest.Test(t, func(t *testing.T) {
		e := newMemMPEnv(t, deferredConfig(), deferredConfig())
		mustSet(t, e.client, joinSecret)
		done := make(chan error, 1)
		go func() { done <- e.tryPipe(5 * time.Second) }()
		synctest.Wait()
		if n := e.server.Diagnostics().Joins.WaitedForKeys; n != 1 {
			t.Fatalf("%d pending joins, want 1", n)
		}
		mustSet(t, e.server, joinSecret)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if st := e.server.Diagnostics().Joins; st.NotAuthentic != 0 || st.WaitedForKeys != 1 {
			t.Fatalf("stats %+v", st)
		}
	})
}

// The server supplies it first: the client's joins fail with
// ErrJoinPending until it supplies its own.
func TestJoinSecretClientLate(t *testing.T) {
	leakcheck.Check(t)
	e := newMPEnv(t, deferredConfig(), deferredConfig())
	mustSet(t, e.server, joinSecret)
	if err := e.tryPipe(time.Second); !errors.Is(err, ErrJoinPending) {
		t.Fatalf("join before the client's secret: %v", err)
	}
	if e.client.Adapter().JoinReady() {
		t.Fatal("JoinReady while the secret is pending")
	}
	mustSet(t, e.client, joinSecret)
	if err := e.tryPipe(5 * time.Second); err != nil {
		t.Fatal(err)
	}
}

// Different secrets: the join fails authentication.
func TestJoinSecretMismatch(t *testing.T) {
	leakcheck.Check(t)
	e := newMPEnv(t, deferredConfig(), deferredConfig())
	mustSet(t, e.client, joinSecret)
	mustSet(t, e.server, bytes.Repeat([]byte{8}, 32))
	if err := e.tryPipe(time.Second); err == nil {
		t.Fatal("join with a different secret succeeded")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	waitTestEvent(t, ctx, e.server, "join authentication failure", func(ev Event) bool { return ev.Kind == EventJoinAuthFailed })
	if n := e.server.Diagnostics().Joins.NotAuthentic; n != 1 {
		t.Fatalf("%d authentication failures, want 1", n)
	}
}

// A deferred PSK and a static PSK of the same bytes interoperate.
func TestJoinSecretDeferredAndStatic(t *testing.T) {
	leakcheck.Check(t)
	scfg := mpConfig()
	scfg.Multipath.PipeAuth.PSK = joinSecret
	e := newMPEnv(t, deferredConfig(), scfg)
	if e.server.Info().JoinPending {
		t.Fatal("static end pending")
	}
	mustSet(t, e.client, joinSecret)
	if err := e.tryPipe(5 * time.Second); err != nil {
		t.Fatal(err)
	}
}

// Secret Flags that differ close the session: a deferred PSK is never dropped for the
// exporter alone.
func TestJoinSecretFlagsDiffer(t *testing.T) {
	leakcheck.Check(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	scfg := exporterConfig()
	lst := mustNewListener(&ListenerConfig{Config: scfg})
	defer func() { _ = lst.Close() }()
	ck, sk := kmPair("s0")
	go func() { _ = lst.HandlePipe(ctx, PipeIO{R: sk, W: sk}, PipeHint{}) }()
	ccfg := exporterConfig()
	ccfg.Multipath.PipeAuth.DeferredPSK = true
	c, err := Start(ctx, PipeIO{R: ck, W: ck}, RoleClient, ccfg)
	if err != nil {
		if !strings.Contains(err.Error(), "TRANSPORT_PARAMETER_ERROR") {
			t.Fatal(err)
		}
		return
	}
	defer func() { _ = c.Close(); waitDone(t, c) }()
	if err := c.Wait(); err == nil || !strings.Contains(err.Error(), "TRANSPORT_PARAMETER_ERROR") {
		t.Fatalf("session end: %v", err)
	}
}

// Exporter and deferred PSK on both ends: the keys combine both, so that
// a join verifies only once both supplied the same secret.
func TestJoinSecretWithExporter(t *testing.T) {
	leakcheck.Check(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cfg := func() *Config { c := exporterConfig(); c.Multipath.PipeAuth.DeferredPSK = true; return c }
	lst := mustNewListener(&ListenerConfig{Config: cfg()})
	defer func() { _ = lst.Close() }()
	ck, sk := kmPair("s0")
	go func() { _ = lst.HandlePipe(ctx, PipeIO{R: sk, W: sk}, PipeHint{}) }()
	c, err := Start(ctx, PipeIO{R: ck, W: ck}, RoleClient, cfg())
	if err != nil {
		t.Fatal(err)
	}
	s, err := lst.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close(); _ = s.Close(); waitDone(t, c); waitDone(t, s) }()
	echoOnce(t, ctx, c, s)
	if !c.Info().JoinPending {
		t.Fatal("not pending")
	}
	mustSet(t, c, joinSecret)
	mustSet(t, s, joinSecret)
	if n := ck.calls.Load(); n != 1 {
		t.Fatalf("exporter read %d times", n)
	}
	cj, sj := kmPair("j")
	go func() { _ = lst.HandlePipe(ctx, PipeIO{R: sj, W: sj}, PipeHint{}) }()
	if _, err := c.AddPipe(ctx, PipeIO{R: cj, W: cj}, PipeOptions{}); err != nil {
		t.Fatal(err)
	}
}

// A held join is closed silently at the join timeout.
func TestJoinSecretHoldTimeout(t *testing.T) {
	leakcheck.Check(t)
	synctest.Test(t, func(t *testing.T) {
		scfg := deferredConfig()
		scfg.Timeouts.JoinTimeout = 300 * time.Millisecond
		e := newMemMPEnv(t, deferredConfig(), scfg)
		mustSet(t, e.client, joinSecret)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		nc, err := e.dial(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var read atomic.Int64
		got := &recorded{}
		counted := countingConn{Conn: nc, n: &read, got: got}
		start := time.Now()
		if _, err := e.client.AddPipe(ctx, NetPipe(counted), PipeOptions{}); err == nil {
			t.Fatal("held join was accepted")
		}
		if d := time.Since(start); d != scfg.Timeouts.JoinTimeout {
			t.Fatalf("held join ended after %v, want %v", d, scfg.Timeouts.JoinTimeout)
		}
		// The listener's parameters lead the carrier (SPEC.md Section 13.2
		// rule 7); nothing answers the held join after them.
		if b := got.bytes(); len(b) > 0 {
			if cl, n := core.Classify(b, MaxRecordSize); cl != core.ClassSession || n != len(b) {
				t.Fatalf("the held join was answered with %d bytes beyond the parameters", len(b)-n)
			}
		}
		if st := e.server.Diagnostics().Joins; st.WaitedForKeys != 1 || st.NotAuthentic != 0 {
			t.Fatalf("stats %+v", st)
		}
	})
}

type countingConn struct {
	net.Conn
	n   *atomic.Int64
	got *recorded // may be nil
}

func (c countingConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	c.n.Add(int64(n))
	if c.got != nil {
		c.got.add(b[:n])
	}
	return n, err
}

// recorded collects what a countingConn read.
type recorded struct {
	b  []byte
	mu sync.Mutex
}

func (r *recorded) add(b []byte) {
	r.mu.Lock()
	r.b = append(r.b, b...)
	r.mu.Unlock()
}

func (r *recorded) bytes() []byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.b)
}

// Configuration errors.
func TestJoinSecretConfig(t *testing.T) {
	leakcheck.Check(t)
	for _, a := range []PipeAuth{
		{DeferredPSK: true, PSK: joinSecret},
	} {
		cfg := mpConfig()
		cfg.Multipath.PipeAuth = a
		c1, c2 := net.Pipe()
		_, err := Start(context.Background(), NetPipe(c1), RoleClient, cfg)
		_ = c1.Close()
		_ = c2.Close()
		if !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("%+v: %v", a, err)
		}
	}
	e := newMPEnv(t, mpConfig(), mpConfig())
	if err := e.client.Security().SetJoinSecret(joinSecret); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("without DeferredPSK: %v", err)
	}
	e2 := newMPEnv(t, deferredConfig(), deferredConfig())
	if err := e2.client.Security().SetJoinSecret(joinSecret[:15]); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("short: %v", err)
	}
	_ = e2.client.Close()
	waitDone(t, e2.client)
	if err := e2.client.Security().SetJoinSecret(joinSecret); err == nil {
		t.Fatal("SetJoinSecret on a closed session")
	}
}
