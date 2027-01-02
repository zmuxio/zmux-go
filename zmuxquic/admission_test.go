package zmuxquic

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"os"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/djylb/timeshim"
	"github.com/quic-go/quic-go"
	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/admit"
	"github.com/zmuxio/zmux-go/carrier"
	"github.com/zmuxio/zmux-go/internal/prefixtest"
)

func serveAdmissionFixture(t *testing.T, cfg *zmux.Config, adm *zmux.Admission) (*zmux.Listener, string, *tls.Config, context.Context) {
	t.Helper()
	srv, cli := tlsConfigs(t)
	ln, err := quic.ListenAddr("127.0.0.1:0", srv, QUICConfig(nil))
	if err != nil {
		t.Fatal(err)
	}
	lst := mustNewListener(&zmux.ListenerConfig{Config: cfg, Admission: adm})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	listener := &trackedListener{ConnListener: ln}
	done := make(chan struct{})
	go func() { _ = Serve(ctx, lst, listener); close(done) }()
	t.Cleanup(func() {
		cancel()
		_ = ln.Close()
		_ = lst.Close()
		<-done
		listener.closeAll()
	})
	return lst, ln.Addr().String(), cli, ctx
}

// TestServeAdmission admits connections whose first stream starts with a
// valid prefix token, from Dial and a ConnPool with a CarrierCredential.
func TestServeAdmission(t *testing.T) {
	auth, v, _ := prefixtest.New(t, admit.PrefixCarrierOptions{BindTLS: true}, zmux.VerdictClose)
	adm := v.Admission()
	adm.PeekTimeout = -1
	lst, addr, cli, ctx := serveAdmissionFixture(t, mpConfig(), adm)

	// A valid carrier: Dial presents the credential on its first stream.
	cfg := mpConfig()

	c, err := Connect(ctx, addr, cli, nil, zmux.DialOptions{Credential: auth}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	s, err := lst.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	echo(t, c, s, 1<<16)
	_ = c.Close()
	_ = s.Close()
	_ = c.Wait()
	_ = s.Wait()

	// A pool presents it on the first stream of each connection: a
	// bootstrap, a join on its connection, a join on a second connection.
	pool := NewConnPool(addr, cli, nil, zmux.DialOptions{Credential: auth}, carrier.PoolLimits{MaxPipesPerConnection: 2})
	defer pool.Shutdown()
	first, err := pool.OpenPipe(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if c, err = zmux.Start(ctx, first, zmux.RoleClient, mpConfig()); err != nil {
		t.Fatal(err)
	}
	if s, err = lst.Accept(ctx); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		pio, err := pool.OpenPipe(ctx)
		if err != nil {
			t.Fatal(err)
		}
		joined, err := c.AddPipe(ctx, pio, zmux.PipeOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if err := joined.WaitAttached(ctx); err != nil {
			t.Fatal(err)
		}
	}
	echo(t, c, s, 1<<16)
	if n := len(allPipes(c)); n != 3 {
		t.Fatalf("%d pipes", n)
	}
	_ = c.Close()
	_ = s.Close()
	_ = c.Wait()
	_ = s.Wait()
}

func TestServeAdmissionInvalidTokenStalls(t *testing.T) {
	_, v, _ := prefixtest.New(t, admit.PrefixCarrierOptions{BindTLS: true}, zmux.VerdictStall)
	clk := timeshim.NewFake(time.Now())
	conf := mpConfig()
	conf.Runtime.ClockDomain = zmux.NewClockDomain(clk)
	const stall = 20 * time.Millisecond
	adm := v.Admission()
	adm.PeekTimeout, adm.StallMin, adm.StallMax = -1, stall, stall
	lst, addr, cli, ctx := serveAdmissionFixture(t, conf, adm)

	qc, err := dialLoopback(ctx, addr, cli, QUICConfig(nil))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = qc.CloseWithError(0, "") }()
	p, err := OpenPipe(ctx, qc, zmux.OpenRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.W.Write(make([]byte, admit.PrefixTokenLen)); err != nil {
		t.Fatal(err)
	}
	if err := clk.WaitDeadline(ctx, clk.Now().Add(stall)); err != nil {
		t.Fatalf("rejected carrier did not stall: %v", err)
	}
	clk.Advance(stall)
	deadline, _ := ctx.Deadline()
	r := p.R.(*qReader)
	if err := r.SetReadDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	if n, err := r.Read(make([]byte, 1)); n != 0 || err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("rejected carrier read %d bytes, %v", n, err)
	}
	select {
	case <-qc.Context().Done():
		cause := context.Cause(qc.Context())
		if err, ok := errors.AsType[*quic.ApplicationError](cause); !ok || !err.Remote {
			t.Fatalf("rejected carrier closed for %v", cause)
		}
	case <-ctx.Done():
		t.Fatal("the connection was not closed")
	}
	if got := lst.Stats().Admission.Stalled; got != 1 {
		t.Fatalf("stalled carriers = %d, want 1", got)
	}
}

// oneWayConn delivers what a client sends and none of the answers, which is
// all that someone who replays a recorded first flight can do.
type oneWayConn struct{ net.PacketConn }

func (c oneWayConn) ReadFrom(b []byte) (int, net.Addr, error) {
	for {
		if n, addr, err := c.PacketConn.ReadFrom(b); err != nil {
			return n, addr, err
		}
	}
}

// A connection that used 0-RTT is admitted once its handshake completes,
// its first stream included. A replayed flight never completes one: its
// stream is not read and Decide does not run.
func TestServeAdmissionEarlyData(t *testing.T) {
	for _, replayed := range []bool{false, true} {
		t.Run(map[bool]string{false: "client", true: "replay"}[replayed], func(t *testing.T) {
			srv, cli := tlsConfigs(t)
			ln, err := quic.ListenAddrEarly("127.0.0.1:0", srv, QUICConfig(&quic.Config{Allow0RTT: true}))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = ln.Close() }()
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			clk := timeshim.NewFake(time.Now())
			cfg := mpConfig()
			cfg.Runtime.ClockDomain = zmux.NewClockDomain(clk)
			var decided atomic.Int32
			lst := mustNewListener(&zmux.ListenerConfig{Config: cfg, Admission: &zmux.Admission{Peek: 4, PeekTimeout: -1,
				Decide: func(_ context.Context, _ zmux.CarrierInfo, prefix []byte) zmux.Decision {
					decided.Add(1)
					if string(prefix) != "host" {
						return zmux.Decision{Verdict: zmux.VerdictClose}
					}
					return zmux.Decision{Verdict: zmux.VerdictAccept, Skip: 4}
				}}})
			defer func() { _ = lst.Close() }()

			warm, err := dialLoopback(ctx, ln.Addr().String(), cli, QUICConfig(nil))
			if err != nil {
				t.Fatal(err)
			}
			waitTicket(t, ctx, cli)
			_ = warm.CloseWithError(0, "")
			if _, err := ln.Accept(ctx); err != nil {
				t.Fatal(err)
			}

			udp, err := net.ListenPacket("udp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = udp.Close() }()
			tr := &quic.Transport{Conn: udp}
			if replayed {
				tr.Conn = oneWayConn{udp}
			}
			early, err := tr.DialEarly(ctx, ln.Addr(), cli, QUICConfig(nil))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = early.CloseWithError(0, "") }()
			st, err := early.OpenStream()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := st.Write([]byte("host")); err != nil {
				t.Fatal(err)
			}
			qc, err := ln.Accept(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if err := ServeConn(ctx, lst, qc); err != nil {
				t.Fatal(err)
			}
			if !replayed {
				c, err := zmux.Start(ctx, (&qStream{qc: early, s: st}).pipe(), zmux.RoleClient, mpConfig())
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = c.Close() }()
				s, err := lst.Accept(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = s.Close() }()
				echo(t, c, s, 1<<12)
				if !qc.ConnectionState().Used0RTT || decided.Load() != 1 {
					t.Fatalf("0-RTT used: %v, decisions: %d", qc.ConnectionState().Used0RTT, decided.Load())
				}
				return
			}
			// The replayed stream arrived, and the listener left it alone.
			if _, err := qc.AcceptStream(ctx); err != nil {
				t.Fatal(err)
			}
			clk.Advance(10 * time.Second) // the handshake timeout
			select {
			case <-qc.Context().Done():
			case <-ctx.Done():
				t.Fatal("the connection was not closed at the handshake timeout")
			}
			if n := decided.Load(); n != 0 || !qc.ConnectionState().Used0RTT {
				t.Fatalf("0-RTT used: %v, decisions: %d", qc.ConnectionState().Used0RTT, n)
			}
		})
	}
}

// A QUIC first stream that begins with a host header is read with
// VerdictMore and accepted past it; the session runs on the rest.
func TestServeAdmissionMore(t *testing.T) {
	srv, cli := tlsConfigs(t)
	ln, err := quic.ListenAddr("127.0.0.1:0", srv, QUICConfig(nil))
	if err != nil {
		t.Fatal(err)
	}
	header := append([]byte{0x01, 20}, make([]byte, 18)...)
	adm := &zmux.Admission{Peek: 2, MaxPeek: 64, PeekTimeout: -1,
		Decide: func(_ context.Context, _ zmux.CarrierInfo, prefix []byte) zmux.Decision {
			if c, _ := admit.ClassifyFirstBytes(prefix, zmux.FramingByteStream); c != admit.FirstBytesOther || prefix[0] != 0x01 {
				return zmux.Decision{Verdict: zmux.VerdictClose}
			}
			if len(prefix) < int(prefix[1]) {
				return zmux.Decision{Verdict: zmux.VerdictMore, Need: int(prefix[1])}
			}
			return zmux.Decision{Verdict: zmux.VerdictAccept, Skip: int(prefix[1]), Variant: "q"}
		}}
	lst := mustNewListener(&zmux.ListenerConfig{Config: mpConfig(), Admission: adm})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() { _ = Serve(ctx, lst, ln); close(done) }()
	defer func() { cancel(); _ = ln.Close(); _ = lst.Close(); <-done }()
	qc, err := dialLoopback(ctx, ln.Addr().String(), cli, QUICConfig(nil))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = qc.CloseWithError(0, "") }()
	p, err := OpenPipe(ctx, qc, zmux.OpenRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.W.Write(header); err != nil {
		t.Fatal(err)
	}
	c, err := zmux.Start(ctx, p, zmux.RoleClient, mpConfig())
	if err != nil {
		t.Fatal(err)
	}
	s, err := lst.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	echo(t, c, s, 1<<12)
	_ = c.Close()
	_ = s.Close()
	_ = c.Wait()
	_ = s.Wait()
	if vs := lst.VariantStats(); !slices.Contains(vs, zmux.VariantStat{Name: "q", Accepted: 1}) {
		t.Fatalf("variants %+v", vs)
	}
}

// The first stream and the prefix decision use the same peek budget.
func TestQUICFirstStreamPeekDeadline(t *testing.T) {
	for _, send := range []bool{false, true} {
		name := "no stream"
		if send {
			name = "late stream"
		}
		t.Run(name, func(t *testing.T) {
			clk := timeshim.NewFake(time.Unix(1, 0))
			cfg := &zmux.Config{Runtime: zmux.RuntimeConfig{ClockDomain: zmux.NewClockDomain(clk)}} // the default 10s handshake
			entered := make(chan time.Time, 1)
			adm := &zmux.Admission{Peek: 1, PeekTimeout: 2 * time.Second, Decide: func(ctx context.Context, _ zmux.CarrierInfo, _ []byte) zmux.Decision {
				dl, _ := ctx.Deadline()
				entered <- dl
				<-ctx.Done()
				return zmux.Decision{}
			}}
			l, addr, cli, ctx := serveAdmissionFixture(t, cfg, adm)
			qc, err := dialLoopback(ctx, addr, cli, QUICConfig(nil))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = qc.CloseWithError(0, "") }()
			due := clk.Now().Add(adm.PeekTimeout)
			if err := clk.WaitDeadline(ctx, due); err != nil {
				t.Fatal(err)
			}
			clk.Advance(1500 * time.Millisecond)
			if send {
				stream, err := qc.OpenStreamSync(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := stream.Write([]byte{1}); err != nil {
					t.Fatal(err)
				}
				select {
				case dl := <-entered:
					if !dl.Equal(due) {
						t.Fatalf("decision deadline %v, want %v", dl, due)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			clk.AdvanceTo(due)
			select {
			case <-qc.Context().Done():
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if got := l.Stats().Admission; got != (zmux.AdmissionStats{PeekTimedOut: 1}) {
				t.Fatalf("admission %+v", got)
			}
		})
	}
}
