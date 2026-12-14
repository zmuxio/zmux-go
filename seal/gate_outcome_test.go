package seal_test

import (
	"bytes"
	"context"
	"crypto/ecdh"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/internal/carrierio"
	"github.com/zmuxio/zmux-go/seal"
	"github.com/zmuxio/zmux-go/seal/proto"
)

// resolveGate is a gate whose Resolve answers with a fixed outcome.
type resolveGate struct {
	gate
	res seal.Resolution
	err error
}

func (g *resolveGate) Resolve(context.Context, []byte, netip.AddrPort) (seal.Resolution, error) {
	return g.res, g.err
}

func serverReason(t *testing.T, f *fixture, g seal.Gate) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	sc := f.server
	sc.Gate = g
	a, b := net.Pipe()
	_, _, cerr, serr := establishPair(t, ctx, &f.client, &sc, zmux.NetPipe(a), zmux.NetPipe(b))
	if !errors.Is(cerr, seal.ErrNoReply) {
		t.Errorf("client %v, want no reply", cerr)
	}
	var rej *zmux.RejectError
	if !errors.As(serr, &rej) {
		t.Fatalf("server %v, want a RejectError", serr)
	}
	return rej.Reason
}

// Resolve's three outcomes are distinct local reasons: an unknown Handle
// (ErrUnknownHandle, also wrapped) is unknown_handle, any other error is
// gate_error.
func TestResolveOutcomes(t *testing.T) {
	f := newFixture(t)
	for _, c := range []struct {
		err  error
		want string
	}{
		{seal.ErrUnknownHandle, "unknown_handle"},
		{fmt.Errorf("lookup: %w", seal.ErrUnknownHandle), "unknown_handle"},
		{errors.New("store unreachable"), "gate_error"},
	} {
		if got := serverReason(t, f, &resolveGate{err: c.err}); got != c.want {
			t.Errorf("Resolve error %v: reason %q, want %q", c.err, got, c.want)
		}
	}
}

func zeroKey(t *testing.T) *ecdh.PrivateKey {
	t.Helper()
	k, err := ecdh.X25519().NewPrivateKey(make([]byte, 32))
	if err != nil {
		t.Skipf("crypto/ecdh refuses an all-zero X25519 scalar: %v", err)
	}
	return k
}

// A static key whose scalar is all zero is gate_error from Resolve and the
// configuration error as ServerConfig.StaticKey.
func TestZeroStaticKeyRefused(t *testing.T) {
	f := newFixture(t)
	zero := zeroKey(t)
	g := &resolveGate{res: seal.Resolution{PSK: f.psk, StaticKey: zero}}
	if got := serverReason(t, f, g); got != "gate_error" {
		t.Errorf("Resolve with an all-zero key: reason %q, want gate_error", got)
	}
	sc := f.server
	sc.StaticKey = zero
	if err := sc.Validate(); !errors.Is(err, proto.ErrInvalidConfig) {
		t.Errorf("Validate with an all-zero StaticKey: %v", err)
	}
}

// slowCommit commits only after the handshake deadline expired, and
// records whether the commit point was passed before it ran.
type slowCommit struct {
	gate
	passed *atomic.Bool
	before bool
}

func (g *slowCommit) Commit(ctx context.Context, _ seal.CommitRequest) (any, error) {
	g.before = g.passed.Load()
	<-ctx.Done()
	return "late", nil
}

// Commit is the last step that can fail: the commit point is passed
// before it (the caller's interruption is disarmed), a deadline that
// expires while it runs reaches it only through its context, and a value
// it returns accepts the carrier.
func TestCommitPastDeadlineAccepted(t *testing.T) {
	f := newFixture(t)
	var passed atomic.Bool
	g := &slowCommit{gate: gate{handle: f.handle, psk: f.psk}, passed: &passed} //nolint:modernize // embedlit: the go1.27 compiler rejects the elided form
	f.server.Gate = g
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	sctx := carrierio.WithCommitPoint(ctx, func() bool { passed.Store(true); return true })
	a, b := net.Pipe()
	type res struct {
		p   zmux.PipeIO
		err error
	}
	ch := make(chan res, 1)
	go func() {
		p, err := f.server.WrapPipe(sctx, zmux.NetPipe(b), zmux.PipeHint{})
		ch <- res{p, err}
	}()
	cctx, ccancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer ccancel()
	if _, err := seal.Establish(cctx, zmux.NetPipe(a), &f.client); err != nil {
		t.Fatalf("Establish: %v", err)
	}
	r := <-ch
	if r.err != nil {
		t.Fatalf("WrapPipe after a late Commit: %v", r.err)
	}
	if !g.before {
		t.Fatal("Commit ran before the commit point")
	}
	if ctx.Err() == nil {
		t.Fatal("the deadline did not expire during Commit")
	}
}

// lateCommit commits well after the handshake deadline.
type lateCommit struct {
	gate
	clk *timeshim.Fake
}

func (g *lateCommit) Commit(ctx context.Context, _ seal.CommitRequest) (any, error) {
	g.clk.Advance(1100 * time.Millisecond)
	if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return nil, errors.New("commit did not see the carrier deadline")
	}
	return "late", nil
}

// The session started on an accepted carrier is charged its handshake
// timeout from the commit point, not from message 2: a slow Commit does
// not time the session out.
func TestSessionHandshakeStartsAtCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	f := newFixture(t)
	clk := timeshim.NewFake(time.Unix(1, 0))
	g := &lateCommit{clk: clk}
	g.handle, g.psk = f.handle, f.psk
	f.server.Gate = g
	// Commit also outlasts the entire first-record interval. Both
	// clocks must still have their full interval when Seal returns.
	lc := &zmux.ListenerConfig{
		WrapPipe: &f.server, FirstRecordTimeout: 250 * time.Millisecond,
		Config: &zmux.Config{ClockDomain: zmux.NewClockDomain(clk), HandshakeTimeout: 500 * time.Millisecond},
	}
	l, addr := listen(t, ctx, lc)
	p, err := seal.Establish(ctx, zmux.NetPipe(dial(t, addr)), &f.client)
	if err != nil {
		t.Fatalf("Establish: %v", err)
	}
	c, err := zmux.Start(ctx, p, zmux.RoleClient, nil)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = c.Close() }()
	s, err := l.Accept(ctx)
	if err != nil {
		t.Fatalf("Accept: %v", err)
	}
	_ = s.Close()
}

// A pre-shared key from Resolve of the wrong length is gate_error, like a
// bad static key from the same Resolution, not the local invalid_config.
func TestResolveWrongPSKLengthIsGateError(t *testing.T) {
	f := newFixture(t)
	for _, n := range []int{0, 16, len(f.psk) + 1} {
		g := &resolveGate{res: seal.Resolution{PSK: make([]byte, n)}}
		if got := serverReason(t, f, g); got != "gate_error" {
			t.Errorf("%d-byte PSK: reason %q, want gate_error", n, got)
		}
	}
}

// zeroingConn zeroes the host's PSK buffer when the server reads its
// Bound exporter, which happens after Resolve returned and before message
// 1 is read: a host rotating a cached key in place.
type zeroingConn struct {
	secureConn
	buf []byte
}

func (c *zeroingConn) ExportKeyingMaterial(label string, ctx []byte, n int) ([]byte, error) {
	clear(c.buf)
	return c.secureConn.ExportKeyingMaterial(label, ctx, n)
}

// The server owns the PSK it took from Resolve: the host may change its
// buffer once Resolve has returned without affecting the handshake.
func TestResolvePSKIsCopied(t *testing.T) {
	f := newFixture(t)
	buf := bytes.Clone(f.psk)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cc := f.client
	cc.RecordMode = zmux.RecordBound
	sc := f.server
	sc.Gate = &resolveGate{handle: f.handle, psk: f.psk, res: seal.Resolution{PSK: buf}}
	sc.AllowRecordMode = anyMode
	a, b := net.Pipe()
	exp := bytes.Repeat([]byte{7}, 32)
	cp, sp, cerr, serr := establishPair(t, ctx, &cc, &sc,
		zmux.NetPipe(&secureConn{Conn: a, exp: exp}), zmux.NetPipe(&zeroingConn{Conn: b, exp: exp, buf: buf}))
	if cerr != nil || serr != nil {
		t.Fatalf("client %v, server %v", cerr, serr)
	}
	if !bytes.Equal(buf, make([]byte, len(buf))) {
		t.Fatal("the exporter was not read: the test did not change the buffer")
	}
	_ = cp.R.Close()
	_ = sp.R.Close()
}
