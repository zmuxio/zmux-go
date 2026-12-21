package zmux

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"errors"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go/internal/leakcheck"
	"github.com/zmuxio/zmux-go/internal/wire"
)

// kmConn is a carrier with an exporter of its own (a transform that ran a
// handshake): sha256(secret, label, context). It records how many bytes
// had been read when the exporter was first read.
type kmConn struct {
	net.Conn
	fail       error
	secret     string
	read       atomic.Int64
	readAtCall atomic.Int64
	calls      atomic.Int32
}

func (k *kmConn) Read(b []byte) (int, error) {
	n, err := k.Conn.Read(b)
	k.read.Add(int64(n))
	return n, err
}

func (k *kmConn) ExportKeyingMaterial(label string, ctx []byte, n int) ([]byte, error) {
	if k.calls.Add(1) == 1 {
		k.readAtCall.Store(k.read.Load())
	}
	if k.fail != nil {
		return nil, k.fail
	}
	h := sha256.Sum256([]byte(k.secret + "\x00" + label + "\x00" + string(ctx)))
	return h[:n], nil
}

// CarrierSecure declares that the carrier meets the Bound contract.
func (k *kmConn) CarrierSecure() bool { return true }

// secureTLS is a TLS carrier its host declares fit for Bound.
type secureTLS struct{ *tls.Conn }

// CarrierSecure declares that the carrier meets the Bound contract.
func (secureTLS) CarrierSecure() bool { return true }

// kmPair is a connected pair of exporting carriers sharing secret.
func kmPair(secret string) (*kmConn, *kmConn) {
	a, b := net.Pipe()
	return &kmConn{Conn: a, secret: secret}, &kmConn{Conn: b, secret: secret}
}

func exporterConfig() *Config {
	return &Config{Multipath: MultipathConfig{SteadyAttachments: 4, PipeAuth: PipeAuth{Exporter: true, EndToEnd: true}}, Security: SecurityConfig{AllowRecordMode: func(RecordPolicyInput, RecordMode, any) bool { return true }}, Scheduling: Scheduling{Probation: -1}}
}

// A transform's own exporter keys the session: read once, by the bootstrap
// reader after the carrier delivered the peer's first bytes, and a
// Bound join over a further such carrier succeeds, while one whose
// exporter differs does not.
func TestExporterTransform(t *testing.T) {
	leakcheck.Check(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	lst := mustNewListener(&ListenerConfig{Config: exporterConfig()})
	defer func() { _ = lst.Close() }()
	serve := func(k *kmConn) { go func() { _ = lst.HandlePipe(ctx, PipeIO{R: k, W: k}, PipeHint{}) }() }
	ck, sk := kmPair("s0")
	serve(sk)
	c, err := Start(ctx, PipeIO{R: ck, W: ck}, RoleClient, exporterConfig())
	if err != nil {
		t.Fatal(err)
	}
	s, err := lst.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close(); _ = s.Close(); waitDone(t, c); waitDone(t, s) }()
	echoOnce(t, ctx, c, s)
	for _, k := range []*kmConn{ck, sk} {
		if n := k.calls.Load(); n != 1 {
			t.Fatalf("exporter read %d times", n)
		}
		if k.readAtCall.Load() == 0 {
			t.Fatal("exporter read before the carrier delivered anything")
		}
	}
	cj, sj := kmPair("j1")
	serve(sj)
	if _, err := c.AddPipe(ctx, PipeIO{R: cj, W: cj}, PipeOptions{RecordMode: Set(RecordBound)}); err != nil {
		t.Fatalf("Bound join: %v", err)
	}
	echoOnce(t, ctx, c, s)
	cb, sb := kmPair("j2")
	sb.secret = "other"
	serve(sb)
	jctx, jcancel := context.WithTimeout(ctx, time.Second)
	defer jcancel()
	if _, err := c.AddPipe(jctx, PipeIO{R: cb, W: cb}, PipeOptions{RecordMode: Set(RecordBound)}); err == nil {
		t.Fatal("join with a different exporter succeeded")
	}
}

// PipeAuth.Exporter on a TLS client whose handshake has not run yet (it
// runs on the session's first write): the exporter is read once the
// handshake completed, and a Bound join over TLS verifies.
func TestExporterTLSBeforeHandshake(t *testing.T) {
	leakcheck.Check(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	scfg, ccfg := selfSignedTLS(t)
	lst := mustNewListener(&ListenerConfig{Config: exporterConfig()})
	defer func() { _ = lst.Close() }()
	pair := func() *tls.Conn {
		a, b := tcpPair(t)
		go func() { _ = lst.HandlePipe(ctx, NetPipe(secureTLS{tls.Server(a, scfg)}), PipeHint{}) }()
		return tls.Client(b, ccfg)
	}
	c, err := Start(ctx, NetPipe(pair()), RoleClient, exporterConfig())
	if err != nil {
		t.Fatal(err)
	}
	s, err := lst.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close(); _ = s.Close(); waitDone(t, c); waitDone(t, s) }()
	echoOnce(t, ctx, c, s)
	// A Bound join over a TLS client whose handshake has not
	// run: AddPipe runs it before reading the exporter.
	jc := pair()
	if _, err := c.AddPipe(ctx, NetPipe(secureTLS{jc}), PipeOptions{RecordMode: Set(RecordBound)}); err != nil {
		t.Fatalf("Bound join: %v", err)
	}
	echoOnce(t, ctx, c, s)
	// A failing handshake fails the join.
	a, b := tcpPair(t)
	go func() { _ = lst.HandlePipe(ctx, NetPipe(tls.Server(a, scfg)), PipeHint{}) }()
	bad := tls.Client(b, &tls.Config{ServerName: "elsewhere.invalid"})
	if _, err := c.AddPipe(ctx, NetPipe(secureTLS{bad}), PipeOptions{RecordMode: Set(RecordBound)}); err == nil ||
		!strings.Contains(err.Error(), "carrier handshake") {
		t.Fatalf("join over a failing handshake: %v", err)
	}
}

// earlyKM is a server carrier whose join arrived as early data: its
// exporter fails until the handshake completed.
type earlyKM struct {
	*kmConn
	done    chan struct{}
	waiting chan struct{}
	once    sync.Once
}

func (e *earlyKM) UsedEarlyData() bool { return true }
func (e *earlyKM) HandshakeComplete() <-chan struct{} {
	e.once.Do(func() { close(e.waiting) })
	return e.done
}
func (e *earlyKM) ExportKeyingMaterial(label string, ctx []byte, n int) ([]byte, error) {
	select {
	case <-e.done:
		return e.kmConn.ExportKeyingMaterial(label, ctx, n)
	default:
		return nil, errors.New("handshake incomplete")
	}
}

// A listener reads a Bound join's exporter only once the
// handshake of a carrier that delivered it as early data completed.
func TestExporterEarlyJoin(t *testing.T) {
	leakcheck.Check(t)
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cfg := exporterConfig()
		cfg.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
		lst := mustNewListener(&ListenerConfig{Config: cfg})
		defer func() { _ = lst.Close() }()
		ck, sk := kmPair("s0")
		go func() { _ = lst.HandlePipe(ctx, PipeIO{R: sk, W: sk}, PipeHint{}) }()
		c, err := Start(ctx, PipeIO{R: ck, W: ck}, RoleClient, cfg)
		if err != nil {
			t.Fatal(err)
		}
		s, err := lst.Accept(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close(); _ = s.Close(); waitDone(t, c); waitDone(t, s) }()
		cj, sj := kmPair("j1")
		ej := &earlyKM{kmConn: sj, done: make(chan struct{}), waiting: make(chan struct{})}
		go func() { _ = lst.HandlePipe(ctx, PipeIO{R: ej, W: ej}, PipeHint{}) }()
		done := make(chan error, 1)
		go func() {
			_, err := c.AddPipe(ctx, PipeIO{R: cj, W: cj}, PipeOptions{RecordMode: Set(RecordBound)})
			done <- err
		}()
		select {
		case <-ej.waiting:
		case err := <-done:
			t.Fatalf("join ended before exporter became available: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("join ended while waiting for the handshake: %v", err)
		default:
		}
		close(ej.done)
		if err := <-done; err != nil {
			t.Fatalf("Bound join: %v", err)
		}
		synctest.Wait()
		if n := len(s.Observation().PipeStats()); n != 2 {
			t.Fatalf("server has %d pipes after the join", n)
		}
	})
}

// A failed exporter read closes the session with INTERNAL_ERROR.
func TestExporterReadFails(t *testing.T) {
	leakcheck.Check(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	lst := mustNewListener(&ListenerConfig{Config: exporterConfig()})
	defer func() { _ = lst.Close() }()
	ck, sk := kmPair("s0")
	ck.fail = errors.New("handshake incomplete")
	go func() { _ = lst.HandlePipe(ctx, PipeIO{R: sk, W: sk}, PipeHint{}) }()
	c, err := Start(ctx, PipeIO{R: ck, W: ck}, RoleClient, exporterConfig())
	if err == nil {
		_ = c.Close()
		t.Fatal("session started without its exporter")
	}
	if !strings.Contains(err.Error(), "exporter: handshake incomplete") {
		t.Fatalf("error %v", err)
	}
}

// A carrier without an exporter cannot start a session with
// PipeAuth.Exporter.
func TestExporterMissing(t *testing.T) {
	a, b := net.Pipe()
	defer func() { _ = b.Close() }()
	_, err := Start(context.Background(), NetPipe(a), RoleClient, exporterConfig())
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("error %v", err)
	}
}

// exportOnly is a half with an exporter and no TLS state (a transform
// that terminates a handshake of its own and forwards no lower state).
type exportOnly struct {
	net.Conn
	km *kmConn
}

func (e *exportOnly) ExportKeyingMaterial(l string, c []byte, n int) ([]byte, error) {
	return e.km.ExportKeyingMaterial(l, c, n)
}

// stateForward is a transparent transform that forwards the TLS state of
// the connection below.
type stateForward struct {
	net.Conn
	below *tls.Conn
}

func (s *stateForward) ConnectionState() tls.ConnectionState { return s.below.ConnectionState() }

// Exporter finds a transform's own exporter before any TLS state, adapts
// a forwarded terminated TLS state, finds a *tls.Conn before its handshake
// (read late: failing until it completed) and nothing on a forwarded state
// whose handshake has not completed.
func TestExporterSources(t *testing.T) {
	leakcheck.Check(t)
	scfg, ccfg := selfSignedTLS(t)
	scfg.MinVersion, ccfg.MinVersion = tls.VersionTLS13, tls.VersionTLS13
	a, b := tcpPair(t)
	sc, cc := tls.Server(a, scfg), tls.Client(b, ccfg)
	defer func() { _ = sc.Close(); _ = cc.Close() }()
	early, ok := Exporter(NetPipe(cc))
	if !ok {
		t.Fatal("no exporter on a TLS connection before its handshake")
	}
	if _, err := early.ExportKeyingMaterial("l", nil, 32); err == nil {
		t.Fatal("exporter read before the TLS handshake")
	}
	if fw := (&stateForward{Conn: cc, below: cc}); func() bool { _, ok := Exporter(PipeIO{R: fw, W: fw}); return ok }() {
		t.Fatal("exporter on a forwarded state before the handshake")
	}
	sources := (PipeIO{R: &capHalf{}, W: cc}).protocols()
	if st, ok := sources.tlsState(); !ok || st.ServerName != "cap" {
		t.Fatal("incomplete writer handshake hid the reader's TLS state")
	}
	done := make(chan error, 1)
	go func() { done <- sc.Handshake() }()
	if err := cc.Handshake(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	st := cc.ConnectionState()
	if got, ok := sources.tlsState(); !ok || got.Version != st.Version {
		t.Fatal("completed writer handshake did not take precedence")
	}
	want, _ := st.ExportKeyingMaterial("l", nil, 32)
	fw := &stateForward{Conn: cc, below: cc}
	e, ok := Exporter(PipeIO{R: fw, W: fw})
	if !ok {
		t.Fatal("no exporter through a forwarded TLS state")
	}
	if got, _ := e.ExportKeyingMaterial("l", nil, 32); !bytes.Equal(got, want) {
		t.Fatal("forwarded exporter differs from the TLS one")
	}
	if got, err := early.ExportKeyingMaterial("l", nil, 32); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("exporter found before the handshake reads %x, %v", got, err)
	}
	own := &exportOnly{Conn: cc, km: &kmConn{secret: "own"}}
	if _, ok := TerminatedTLS(PipeIO{R: own, W: own}); ok {
		t.Fatal("TerminatedTLS on a transform that forwards no TLS state")
	}
	e, ok = Exporter(PipeIO{R: own, W: own})
	if !ok {
		t.Fatal("no exporter on the transform")
	}
	if got, _ := e.ExportKeyingMaterial("l", nil, 32); bytes.Equal(got, want) {
		t.Fatal("transform exporter is the lower TLS one")
	}
}

// A split bootstrap with two different exporters keys the session with the
// uplink's followed by the downlink's; one exporter on both halves counts
// once.
func TestExporterSplit(t *testing.T) {
	up, down := &kmConn{secret: "up"}, &kmConn{secret: "down"}
	u, _ := up.ExportKeyingMaterial(wire.ExporterSession, nil, 32)
	d, _ := down.ExportKeyingMaterial(wire.ExporterSession, nil, 32)
	up.calls.Store(0)
	down.calls.Store(0)
	for _, tc := range []struct {
		name      string
		want      []byte
		p         PipeIO
		initiator bool
	}{
		{name: "initiator", p: PipeIO{W: up, R: down}, initiator: true, want: slices.Concat(u, d)},
		{name: "responder", p: PipeIO{R: up, W: down}, initiator: false, want: slices.Concat(u, d)},
		{name: "one", p: PipeIO{R: up, W: up}, initiator: true, want: u},
		{name: "uplink only", p: PipeIO{W: up, R: &net.TCPConn{}}, initiator: true, want: u},
	} {
		e := bootExporters(tc.p, tc.initiator)
		if e == nil {
			t.Fatalf("%s: no exporter", tc.name)
		}
		if _, err := e.value(); err == nil {
			t.Fatalf("%s: value before load", tc.name)
		}
		e.load()
		got, err := e.value()
		if err != nil || !bytes.Equal(got, tc.want) {
			t.Fatalf("%s: %x %v", tc.name, got, err)
		}
	}
}

// Conn.Security().ExportKeyingMaterial: both ends of a TLS carrier and of a
// transform's exporter obtain the same value; a carrier without an
// exporter and a zmux label fail.
func TestConnExportKeyingMaterial(t *testing.T) {
	leakcheck.Check(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	check := func(name string, c, s *Conn) {
		t.Helper()
		ce, err := c.Security().ExportKeyingMaterial("EXPORTER-app", []byte("x"), 32)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		se, err := s.Security().ExportKeyingMaterial("EXPORTER-app", []byte("x"), 32)
		if err != nil || !bytes.Equal(ce, se) || len(ce) != 32 {
			t.Fatalf("%s: %x / %x, %v", name, ce, se, err)
		}
		if _, err := c.Security().ExportKeyingMaterial(wire.ExporterSession, nil, 32); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("%s: zmux label: %v", name, err)
		}
		if _, err := c.Security().ExportKeyingMaterial("EXPORTER-app", nil, -1); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("%s: negative length: %v", name, err)
		}
	}
	// A transform's exporter.
	ck, sk := kmPair("k")
	ch := make(chan *Conn, 1)
	go func() { s, _ := Start(ctx, PipeIO{R: sk, W: sk}, RoleServer, nil); ch <- s }()
	c, err := Start(ctx, PipeIO{R: ck, W: ck}, RoleClient, nil)
	if err != nil {
		t.Fatal(err)
	}
	s := <-ch
	check("transform", c, s)
	_ = c.Close()
	_ = s.Close()
	waitDone(t, c)
	waitDone(t, s)
	// TLS.
	scfg, ccfg := selfSignedTLS(t)
	ta, tb := tcpPair(t)
	tc, ts := tls.Client(ta, ccfg), tls.Server(tb, scfg)
	go func() { s, _ := Start(ctx, NetPipe(ts), RoleServer, nil); ch <- s }()
	c, err = Start(ctx, NetPipe(tc), RoleClient, nil)
	if err != nil {
		t.Fatal(err)
	}
	s = <-ch
	check("tls", c, s)
	_ = c.Close()
	_ = s.Close()
	waitDone(t, c)
	waitDone(t, s)
	// No exporter.
	a, b := net.Pipe()
	c, _ = pair(t, a, b, nil, nil)
	if _, err := c.Security().ExportKeyingMaterial("EXPORTER-app", nil, 32); !errors.Is(err, ErrNoExporter) {
		t.Fatalf("plain carrier: %v", err)
	}
}

// SessionBinding is the same at both ends, differs between sessions and
// is nil without multipath.
func TestSessionBinding(t *testing.T) {
	leakcheck.Check(t)
	var prev []byte
	for range 2 {
		e := newMPEnv(t, mpConfig(), mpConfig())
		cb, sb := e.client.Security().SessionBinding(), e.server.Security().SessionBinding()
		if len(cb) != 32 || !bytes.Equal(cb, sb) || bytes.Equal(cb, prev) {
			t.Fatalf("bindings %x / %x, previous %x", cb, sb, prev)
		}
		prev = cb
	}
	a, b := net.Pipe()
	c, _ := pair(t, a, b, nil, nil)
	if c.Security().SessionBinding() != nil {
		t.Fatal("binding without multipath")
	}
}
