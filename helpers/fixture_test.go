package helpers

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/djylb/netx"
	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/internal/carrierio"
	"github.com/zmuxio/zmux-go/internal/streamref"
	"github.com/zmuxio/zmux-go/internal/testcert"
	"github.com/zmuxio/zmux-go/internal/testpeer"
	"github.com/zmuxio/zmux-go/internal/testscale"
	"github.com/zmuxio/zmux-go/shaping"
	"github.com/zmuxio/zmux-go/varint"
	"github.com/zmuxio/zmux-go/zmuxtest"
)

func waitStreamStop(ctx context.Context, s *zmux.Stream) error {
	defer runtime.KeepAlive(s)
	return streamref.Get(s).WaitStop(ctx)
}

func mustNewListener(cfg *zmux.ListenerConfig) *zmux.Listener {
	l, err := zmux.NewListener(cfg)
	if err != nil {
		panic(err)
	}
	return l
}

func listenerFor(cfg *zmux.Config) *zmux.ListenerConfig {
	cfg = cfg.Clone()
	lc := &zmux.ListenerConfig{Config: cfg, Limits: zmux.ListenerLimits{HandshakeTimeout: cfg.Timeouts.HandshakeTimeout}}
	cfg.Timeouts.HandshakeTimeout = 0
	return lc
}

func waitTestSignal(t *testing.T, signal <-chan struct{}, what string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	select {
	case <-signal:
	case <-ctx.Done():
		t.Fatalf("waiting for %s: %v", what, ctx.Err())
	}
}

func waitTestAttachment(t *testing.T, ctx context.Context, p *zmux.Pipe, peer *zmux.Conn) *zmux.Pipe {
	t.Helper()
	if err := p.WaitAttached(ctx); err != nil {
		t.Fatal(err)
	}
	joined, ok := peer.Pipe(p.ID())
	if !ok {
		t.Fatalf("peer acknowledged pipe %d but has no handle for it", p.ID())
	}
	return joined
}

func bubbleConfig() *zmux.Config {
	return &zmux.Config{Runtime: zmux.RuntimeConfig{ClockDomain: zmux.NewClockDomain(timeshim.Real)}}
}

func pair(t testing.TB, a, b net.Conn, ccfg, scfg *zmux.Config) (*zmux.Conn, *zmux.Conn) {
	t.Helper()
	c, s := startTestPair(t, a, b, ccfg, scfg)
	t.Cleanup(func() {
		_ = c.Close()
		_ = s.Close()
		waitDone(t, c)
		waitDone(t, s)
	})
	return c, s
}

func startTestPair(t testing.TB, a, b net.Conn, ccfg, scfg *zmux.Config) (*zmux.Conn, *zmux.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testscale.D(5*time.Second))
	defer cancel()
	type res struct {
		c   *zmux.Conn
		err error
	}
	ch := make(chan res, 1)
	go func() {
		s, err := zmux.Start(ctx, zmux.NetPipe(b), zmux.RoleServer, scfg)
		ch <- res{s, err}
	}()
	c, err := zmux.Start(ctx, zmux.NetPipe(a), zmux.RoleClient, ccfg)
	if err != nil {
		_ = a.Close()
		_ = b.Close()
		if peer := <-ch; peer.c != nil {
			waitDone(t, peer.c)
		}
		t.Fatal(err)
	}
	r := <-ch
	if r.err != nil {
		_ = a.Close()
		_ = b.Close()
		waitDone(t, c)
		t.Fatal(r.err)
	}
	return c, r.c
}

func waitDone(t testing.TB, c *zmux.Conn) {
	t.Helper()
	done := make(chan struct{})
	go func() { _ = c.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(testscale.D(10 * time.Second)):
		t.Fatal("session did not end")
	}
}

func tcpPair(t testing.TB) (net.Conn, net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	ch := make(chan net.Conn, 1)
	go func() {
		c, _ := ln.Accept()
		ch <- c
	}()
	a, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	return a, <-ch
}

func mustSetShaper(t testing.TB, c *zmux.Conn, f zmux.ShaperFactory, budget func() shaping.Budget) {
	t.Helper()
	var policy *zmux.ShapingPolicy
	if f != nil || budget != nil {
		policy = &zmux.ShapingPolicy{Factory: f, Budget: budget}
	}
	if err := c.Shaping().SetShaper(policy); err != nil {
		t.Fatal(err)
	}
}

func fundedBudget() shaping.Budget {
	return windowBudget(1_000_000, 1<<20, 2*time.Millisecond)
}

type recConn struct {
	net.Conn
	out  []byte
	mu   sync.Mutex
	from int
}

func (c *recConn) Write(b []byte) (int, error) {
	c.mu.Lock()
	c.out = append(c.out, b...)
	c.mu.Unlock()
	return c.Conn.Write(b)
}

func (c *recConn) start() {
	c.mu.Lock()
	c.from = len(c.out)
	c.mu.Unlock()
}

type fnShaper struct {
	plan  func(*shaping.RecordView, *shaping.RecordPlan)
	event func(*shaping.Event, *shaping.Effects)
	caps  shaping.Caps
}

func (f *fnShaper) Capabilities() shaping.Caps { return f.caps }

func (f *fnShaper) BeginRecords() shaping.RecordCursor { return shaping.RecordFunc(f.sample) }

func (f *fnShaper) sample(v shaping.RecordView) (p shaping.RecordPlan) {
	if f.plan != nil {
		f.plan(&v, &p)
	}
	return p
}

func (f *fnShaper) OnEvent(e *shaping.Event, r *shaping.Effects) {
	if f.event != nil {
		f.event(e, r)
	}
}

func planShaper(f func(*shaping.RecordPlan)) zmux.ShaperFactory {
	return func(zmux.ShapedPipe) shaping.Shaper {
		return &fnShaper{caps: shaping.CapPlan, plan: func(_ *shaping.RecordView, p *shaping.RecordPlan) { f(p) }}
	}
}

func wireLen(n int) int { return n + varint.SizeVarint(uint64(n)) }

func paddedWire(n, z int) int { return wireLen(n) - wireLen(n-z) }

type mpEnv struct {
	ln     net.Listener
	dial   func(context.Context) (net.Conn, error) // connects to ln
	lst    *zmux.Listener
	client *zmux.Conn
	server *zmux.Conn
	cancel context.CancelFunc
}

func mpConfig() *zmux.Config {
	return &zmux.Config{Multipath: zmux.MultipathConfig{SteadyAttachments: 4, PipeAuth: zmux.PipeAuth{PSK: bytes.Repeat([]byte{7}, 32), EndToEnd: true}}, Scheduling: zmux.Scheduling{Probation: -1}}
}

func newMemMPEnv(t *testing.T, ccfg, scfg *zmux.Config) *mpEnv {
	t.Helper()
	lc := listenerFor(scfg)
	lc.InstanceID = []byte("instance")
	return newMemMPEnvOn(t, ccfg, lc)
}

func newMemMPEnvOn(t *testing.T, ccfg *zmux.Config, lcfg *zmux.ListenerConfig) *mpEnv {
	t.Helper()
	if ccfg.Runtime.ClockDomain == nil {
		ccfg.Runtime.ClockDomain = zmux.NewClockDomain(timeshim.Real)
	}
	if lcfg.Config.Runtime.ClockDomain == nil {
		lcfg.Config.Runtime.ClockDomain = ccfg.Runtime.ClockDomain
	}
	ln := netx.NewChanListener(nil, 0)
	return startMPEnv(t, ccfg, lcfg, ln,
		func(ctx context.Context) (net.Conn, error) { return ln.Dial(ctx, nil) })
}

func startMPEnv(t testing.TB, ccfg *zmux.Config, lcfg *zmux.ListenerConfig, ln net.Listener, dial func(context.Context) (net.Conn, error)) *mpEnv {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	e := &mpEnv{ln: ln, dial: dial, lst: mustNewListener(lcfg), cancel: cancel}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() { _ = e.lst.HandlePipe(ctx, zmux.NetPipe(c), zmux.PipeHint{}) }()
		}
	}()
	dctx, dcancel := context.WithTimeout(ctx, 60*time.Second)
	defer dcancel()
	nc, err := dial(dctx)
	if err != nil {
		t.Fatal(err)
	}
	e.client, err = zmux.Start(dctx, zmux.NetPipe(nc), zmux.RoleClient, ccfg)
	if err != nil {
		t.Fatal(err)
	}
	e.server, err = e.lst.Accept(dctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = e.client.Close()
		_ = e.server.Close()
		waitDone(t, e.client)
		waitDone(t, e.server)
		_ = ln.Close()
		_ = e.lst.Close()
		cancel()
	})
	return e
}

func (e *mpEnv) addRelayedPipe(t testing.TB, o zmux.PipeOptions) (*zmux.Pipe, *zmuxtest.Relay) {
	t.Helper()
	ln := netx.NewChanListener(nil, 0)
	rl := zmuxtest.NewRelayOn(ln, e.dial, zmuxtest.RelayOptions{})
	t.Cleanup(func() { _ = rl.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	nc, err := ln.Dial(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	p, err := e.client.AddPipe(ctx, zmux.NetPipe(nc), o)
	if err != nil {
		t.Fatal(err)
	}
	return p, rl
}

func selfSignedTLS(t testing.TB) (srv, cli *tls.Config) {
	t.Helper()
	cert, trust := testcert.Local(t)
	return &tls.Config{Certificates: []tls.Certificate{cert}},
		&tls.Config{RootCAs: trust, ServerName: testcert.LocalName}
}

type preferPipe zmux.PipeID

func (id preferPipe) Pick(reqs []zmux.PickRequest, pipes []zmux.PickPipe, out []zmux.PickAnswer) {
	at := 0
	for i, p := range pipes {
		if p.PipeID == zmux.PipeID(id) {
			at = i
		}
	}
	for i := range reqs {
		out[i] = zmux.PickAnswer{Index: at}
	}
}

type chanConn struct {
	net.Conn
	peer  *chanConn
	demux carrierio.ChannelDemux
	id    uint64
	limit int
	max   atomic.Int64
	sent  atomic.Int64
	drop  atomic.Bool // lose every channel datagram
}

func (c *chanConn) ChannelStreamID() (uint64, bool) { return c.id, true }

func (c *chanConn) ChannelDatagramCapacity() (limit, room int) {
	return c.limit, int(c.max.Load())
}

func (c *chanConn) SendChannelDatagram(b []byte) error {
	if len(b) > int(c.max.Load()) {
		return errors.New("too large")
	}
	c.sent.Add(1)
	if !c.drop.Load() {
		c.peer.demux.Deliver(bytes.Clone(b))
	}
	return nil
}

func (c *chanConn) ReceiveChannelDatagrams(deliver func([]byte)) func() {
	return c.demux.Register(c.id, deliver)
}

func newChanPair(a, b net.Conn) (*chanConn, *chanConn) {
	const maxSize = 1200
	ca, cb := &chanConn{Conn: a, id: 4, limit: maxSize}, &chanConn{Conn: b, id: 4, limit: maxSize}
	ca.peer, cb.peer = cb, ca
	ca.max.Store(int64(maxSize))
	cb.max.Store(int64(maxSize))
	return ca, cb
}

func dgramCfg() *zmux.Config { return &zmux.Config{EnableDatagrams: true} }

func openPackets(t *testing.T, ctx context.Context, client, server *zmux.Conn) (*zmux.Stream, *zmux.Stream) {
	t.Helper()
	cs, err := client.OpenBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := cs.SetPreamble([]byte("packets")); err != nil {
		t.Fatal(err)
	}
	if err := cs.Flush(); err != nil {
		t.Fatal(err)
	}
	ss, err := server.AcceptBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return cs, ss
}

func mustPackets(t *testing.T, st *zmux.Stream, o *zmux.PacketOptions) *zmux.PacketStream {
	t.Helper()
	p, err := zmux.WrapPacketStream(st, o)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func startPeer(t *testing.T, args ...string) *testpeer.Process {
	t.Helper()
	return startPeerEnv(t, "ZMUX_INTEROP_PEER", args...)
}

func startPeerEnv(t *testing.T, env string, args ...string) *testpeer.Process {
	t.Helper()
	return testpeer.Start(t, testpeer.Command(t, env, args...), env == "ZMUX_INTEROP_PEER")
}
func windowBudget(ppm uint32, floor uint64, delay time.Duration) shaping.Budget {
	b := shaping.Lightweight()
	b.MaxAddedDelay = delay
	b.Accounts["ongoing"] = shaping.Account{Kind: shaping.KindWindow, WindowSeconds: 10, ExtraBytesPPM: ppm, FloorBytes: floor}
	return b
}
