package zmux

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/djylb/netx"
	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go/internal/leakcheck"
)

// mpEnv is a listener on TCP (newMPEnv) or in memory (newMemMPEnv, for
// tests in a testing/synctest bubble) and a client session dialled to it.
type mpEnv struct {
	ln     net.Listener
	dial   func(context.Context) (net.Conn, error) // connects to ln
	lst    *Listener
	client *Conn
	server *Conn
	cancel context.CancelFunc
}

func mpConfig() *Config {
	return &Config{Multipath: MultipathConfig{SteadyAttachments: 4, PipeAuth: PipeAuth{PSK: bytes.Repeat([]byte{7}, 32), EndToEnd: true}}, Scheduling: Scheduling{Probation: -1}}
}

func newMPEnv(t testing.TB, ccfg, scfg *Config) *mpEnv {
	t.Helper()
	lc := listenerFor(scfg)
	lc.InstanceID = []byte("instance")
	return newMPEnvOn(t, ccfg, lc)
}

func newMPEnvOn(t testing.TB, ccfg *Config, lcfg *ListenerConfig) *mpEnv {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return startMPEnv(t, ccfg, lcfg, ln, func(ctx context.Context) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "tcp", ln.Addr().String())
	})
}

// newMemMPEnv is newMPEnv over in-memory pipes. Configs without a clock
// use timeshim.Real so that synctest also drives the session on Windows.
func newMemMPEnv(t testing.TB, ccfg, scfg *Config) *mpEnv {
	t.Helper()
	lc := listenerFor(scfg)
	lc.InstanceID = []byte("instance")
	return newMemMPEnvOn(t, ccfg, lc)
}

func newMemMPEnvOn(t testing.TB, ccfg *Config, lcfg *ListenerConfig) *mpEnv {
	t.Helper()
	if ccfg.Runtime.ClockDomain == nil {
		ccfg.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
	}
	if lcfg.Config.Runtime.ClockDomain == nil {
		lcfg.Config.Runtime.ClockDomain = ccfg.Runtime.ClockDomain
	}
	ln := netx.NewChanListener(nil, 0)
	return startMPEnv(t, ccfg, lcfg, ln,
		func(ctx context.Context) (net.Conn, error) { return ln.Dial(ctx, nil) })
}

// pipeDialer opens an attachment to e's listener.
func (e *mpEnv) pipeDialer() func(context.Context) (PipeIO, error) {
	return func(ctx context.Context) (PipeIO, error) {
		nc, err := e.dial(ctx)
		if err != nil {
			return PipeIO{}, err
		}
		return NetPipe(nc), nil
	}
}

func startMPEnv(t testing.TB, ccfg *Config, lcfg *ListenerConfig, ln net.Listener, dial func(context.Context) (net.Conn, error)) *mpEnv {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	e := &mpEnv{ln: ln, dial: dial, lst: mustNewListener(lcfg), cancel: cancel}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() { _ = e.lst.HandlePipe(ctx, NetPipe(c), PipeHint{}) }()
		}
	}()
	dctx, dcancel := context.WithTimeout(ctx, 60*time.Second)
	defer dcancel()
	nc, err := dial(dctx)
	if err != nil {
		t.Fatal(err)
	}
	e.client, err = Start(dctx, NetPipe(nc), RoleClient, ccfg)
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

func (e *mpEnv) addPipe(t testing.TB, o PipeOptions) *Pipe {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	nc, err := e.dial(ctx)
	if err != nil {
		t.Fatal(err)
	}
	p, err := e.client.AddPipe(ctx, NetPipe(nc), o)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestMultipathTransferAndFailover(t *testing.T) {
	leakcheck.Check(t)
	placed := make(chan struct{})
	signalPlaced := sync.OnceFunc(func() { close(placed) })
	var secondBytes uint64 // only the tracer callback updates it
	cfg := mpConfig()
	cfg.Hooks.Tracer = &Tracer{StreamEvents: true, Event: func(_ SessionID, ev Event) {
		if ev.Kind == EventStreamPlaced && ev.PipeID != 0 {
			secondBytes += ev.StreamLength
			if secondBytes >= 1<<16 {
				signalPlaced()
			}
		}
	}}
	e := newMPEnv(t, cfg, mpConfig())
	if st := e.client.Info(); !st.Multipath {
		t.Fatal("multipath not negotiated")
	}
	p2 := e.addPipe(t, PipeOptions{})
	if err := e.client.Tuning().SetScheduler(DirectionSendOnly, SchedulerSpreadRoundRobin()); err != nil {
		t.Fatal(err)
	}

	payload := make([]byte, 4<<20)
	_, _ = rand.Read(payload)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	done := make(chan []byte, 1)
	go func() {
		s, err := e.server.AcceptBi(ctx)
		if err != nil {
			done <- nil
			return
		}
		b, _ := io.ReadAll(s)
		done <- b
	}()
	s, err := e.client.OpenBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	half := len(payload) / 2
	// Both pipes carry data; then the added pipe fails in the middle and
	// its unacknowledged data is reinjected. The turns go to the pipes with
	// room, so the first one alone can take any fixed amount while the
	// writer of the other waits for the processor.
	const most = 64 << 20 // 12 MiB is the most seen with 16 processes on 4 cores
	var want []byte
	for both := false; !both; {
		if len(want) >= most {
			t.Fatalf("the joined pipe carried too little of %d bytes\nclient %+v\n%+v\nserver %+v\n%+v",
				len(want), e.client.Stats(), allPipes(e.client), e.server.Stats(), allPipes(e.server))
		}
		if _, err := s.Write(payload[:half]); err != nil {
			t.Fatal(err)
		}
		want = append(want, payload[:half]...)
		select {
		case <-placed:
			both = true
		default:
		}
	}
	want = append(want, payload[half:]...)
	if err := p2.Abort(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(payload[half:]); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	got := <-done
	if !bytes.Equal(got, want) {
		t.Fatalf("received %d bytes, want %d intact", len(got), len(want))
	}
	var used int
	for _, ps := range allPipes(e.client) {
		if ps.Send.BytesSent > 1<<16 {
			used++
		}
	}
	if used < 1 {
		t.Fatalf("no pipe carried data: %+v", allPipes(e.client))
	}
	// The abort is one failure of the two attachments; whatever it
	// reinjected went again as copies of the stream.
	cs, cd := e.client.Stats(), e.client.Diagnostics()
	if cs.Pipes.Added != 2 || cs.Pipes.Failed != 1 || cd.Reinjections > 1 {
		t.Fatalf("added %d, failures %d, reinjections %d", cs.Pipes.Added, cs.Pipes.Failed, cd.Reinjections)
	}
	// What went again earned nothing the second time.
	if m := e.client.Shaping().Meters(); m.EarnedBytes == 0 || m.EarnedBytes+cd.BytesReinjected+cd.BytesRedundant > cs.Send.BytesSent {
		t.Fatalf("earned %d of %d sent, %d again, %d copies", m.EarnedBytes, cs.Send.BytesSent, cd.BytesReinjected, cd.BytesRedundant)
	}
	if st := p2.Stats(); st.Failure == nil {
		t.Fatalf("the failed pipe: %+v", st)
	}
	if ss := s.Stats(); ss.Send.BytesWritten != uint64(len(want)) || ss.Send.BytesSent < ss.Send.BytesWritten {
		t.Fatalf("stream stats %+v", ss)
	}
}

func TestMultipathEventsAndStats(t *testing.T) {
	leakcheck.Check(t)
	e := newMPEnv(t, mpConfig(), mpConfig())
	w := uint64(3)
	p := e.addPipe(t, PipeOptions{Weight: Set(w), Label: "second"})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	seen := map[EventKind]bool{}
	for !seen[EventPipeJoined] {
		ev, err := e.client.NextEvent(ctx)
		if err != nil {
			t.Fatal(err)
		}
		seen[ev.Kind] = true
	}
	st := pipeStat(t, p)
	if st.Label != "second" || st.Send.Weight != 3 || st.Send.State != OutboundActive {
		t.Fatalf("stats %+v", st)
	}
	if lanes := p.Lanes(); !st.JoinedLocally || len(lanes.Send) != 1 || len(lanes.Receive) != 1 {
		t.Fatalf("own attachment without further lanes: %+v, %+v", st, lanes)
	}
	// Revalidation completes when the acknowledgement covers its PIPE_PING.
	if err := p.Revalidate(); err != nil {
		t.Fatal(err)
	}
	for st := pipeStat(t, p); st.Revalidating; st = pipeStat(t, p) {
		waitTestEvent(t, ctx, e.client, "acknowledged pipe probe", func(ev Event) bool {
			return ev.Kind == EventPipeHealthChanged && ev.PipeID == p.ID() && ev.Direction == DirectionSendOnly
		})
	}
	if st := pipeDetails(t, p); st.PingsSent == 0 || st.PingsAnswered == 0 || st.PingsAnswered > st.PingsSent {
		t.Fatalf("probe counters: %+v", st)
	}
	if cs := e.client.Stats(); cs.Pipes.Active != 2 || cs.Pipes.Added != 2 {
		t.Fatalf("pipes active %d, added %d, want 2, 2", cs.Pipes.Active, cs.Pipes.Added)
	}
	for _, ps := range allPipes(e.server) {
		if ps.PipeID != 0 && ps.JoinedLocally {
			t.Fatalf("the acceptor reports the peer's join as its own: %+v", ps)
		}
	}
	if err := p.Update(PipeUpdate{SendPriority: Set[uint64](5)}); err != nil {
		t.Fatal(err)
	}
	for {
		ev, err := e.client.NextEvent(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if ev.Kind == EventPipePriorityChanged {
			if ev.PipeID != p.ID() || ev.Priority != 5 || ev.Source != "local" {
				t.Fatalf("event %+v", ev)
			}
			break
		}
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	for {
		ev, err := e.client.NextEvent(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if ev.Kind == EventPipeClosed && ev.PipeID == p.ID() ||
			ev.Kind == EventPipesRetired && slices.Contains(ev.Last, p.ID()) {
			break
		}
	}
}

// TestStreamPipeBound checks the companion of StreamStats.PipeID: an
// unbound sending direction reports PipeBound false, and one that the
// affinity scheduler bound to pipe 0, whose ID is also the zero value,
// reports PipeBound true.
func TestStreamPipeBound(t *testing.T) {
	leakcheck.Check(t)
	e := newMPEnv(t, mpConfig(), mpConfig())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s, err := e.client.OpenBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st := s.Stats(); st.Send.PipeBound || st.Send.PipeID != 0 {
		t.Fatalf("before any data: %+v", st)
	}
	if _, err := s.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	peer, err := e.server.AcceptBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(peer, make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	if st := s.Stats(); !st.Send.PipeBound || st.Send.PipeID != 0 {
		t.Fatalf("binding after delivery: %+v", st)
	}
	s.Reset(0)
}

// TestClearRedundant checks that ClearRedundant hands a stream's
// redundancy back to the session: an urgent stream with redundancy
// turned off sends no copies, and once cleared it follows the session's
// default (on for urgency 0 to 2) and sends copies on the second pipe.
func TestClearRedundant(t *testing.T) {
	leakcheck.Check(t)
	e := newMPEnv(t, mpConfig(), mpConfig())
	e.addPipe(t, PipeOptions{})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	redundant := func() (n uint64) {
		for _, d := range allDetails(e.client) {
			n += d.BytesRedundant
		}
		return n
	}
	s, err := e.client.OpenBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	s.SetPriority(1, false)
	s.SetRedundant(false)
	rs := make(chan *Stream, 1)
	go func() {
		r, err := e.server.AcceptBi(ctx)
		if err != nil {
			rs <- nil
			return
		}
		rs <- r
	}()
	chunk := make([]byte, 16<<10)
	exchange := func(r *Stream) {
		t.Helper()
		if _, err := s.Write(chunk); err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadFull(r, make([]byte, len(chunk))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Write(chunk); err != nil {
		t.Fatal(err)
	}
	r := <-rs
	if r == nil {
		t.Fatal("no stream accepted")
	}
	if _, err := io.ReadFull(r, make([]byte, len(chunk))); err != nil {
		t.Fatal(err)
	}
	if n := redundant(); n != 0 {
		t.Fatalf("%d redundant bytes with redundancy off", n)
	}
	s.ClearRedundant()
	for redundant() == 0 {
		if ctx.Err() != nil {
			t.Fatal("no redundant copies after ClearRedundant")
		}
		exchange(r)
	}
	s.Reset(0)
	r.Stop(0)
}

// TestPipeStatsAbsentDirection checks a pipe with one direction: the other one
// reads zero at both ends, and the present one keeps its values.
func TestPipeStatsAbsentDirection(t *testing.T) {
	leakcheck.Check(t)
	e := newMPEnv(t, mpConfig(), mpConfig())
	p := e.addPipe(t, PipeOptions{Direction: DirectionSendOnly})
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	var peer PipeStats
	for {
		var found bool
		for _, ps := range allPipes(e.server) {
			if ps.PipeID == p.ID() && ps.Receive.State == InboundOpen && ps.Receive.BytesReceived > 0 {
				peer, found = ps, true
			}
		}
		if found {
			break
		}
		if _, err := e.server.NextEvent(ctx); err != nil {
			t.Fatalf("the peer never saw pipe %d open: %v", p.ID(), err)
		}
	}
	remote, ok := e.server.Pipe(p.ID())
	if !ok {
		t.Fatal("pipe gone at the peer")
	}
	if peer.Send != (PipeSend{}) || peer.RTT != (PipeRTT{}) {
		t.Fatalf("receive-only pipe at the peer: %+v", peer)
	}
	if h := remote.Stats().Health; h.Send != (DirectionHealth{}) {
		t.Fatal("receive-only pipe has send health")
	}
	if lanes := remote.Lanes(); peer.Receive.BytesReceived == 0 || len(lanes.Receive) == 0 || len(lanes.Send) != 0 {
		t.Fatalf("the present inbound direction reads 0: %+v", peer)
	}
	own := pipeStat(t, p)
	details := pipeDetails(t, p)
	if own.Receive != (PipeReceive{}) || details.RecordsReceived != 0 || details.PriorityRequested != 0 || details.RequestSeq != 0 {
		t.Fatalf("send-only pipe at the joiner: %+v, %+v", own, details)
	}
	if own.Send.State == OutboundNone || own.Send.BytesSent == 0 || own.Send.Weight == 0 || details.PrioritySource != SettingDefault {
		t.Fatalf("the present outbound direction reads 0: %+v, %+v", own, details)
	}
}

// Wait for protocol retirement without consuming the events under test.
// A failed pipe can finish its carrier work before the abandon exchange.
func waitPipeRetirement(t *testing.T, p *Pipe) {
	t.Helper()
	for {
		var changed <-chan struct{}
		p.c.peek(func() {
			if _, _, ok := p.c.s.PipeState(p.id); ok {
				changed = p.c.s.WatchCapacity()
			}
		})
		if changed == nil {
			return
		}
		waitTestSignal(t, changed, "pipe retirement")
	}
}

// TestRetiredPipeHandle checks a handle after retirement: its reads
// report the end, and its operations fail with ErrPipeGone.
func TestRetiredPipeHandle(t *testing.T) {
	leakcheck.Check(t)
	e := newMPEnv(t, mpConfig(), mpConfig())
	p := e.addPipe(t, PipeOptions{})
	if !p.Stats().EndedAt.IsZero() {
		t.Fatal("a live pipe reads as gone")
	}
	if err := p.Abort(); err != nil {
		t.Fatal(err)
	}
	waitPipeRetirement(t, p)
	if p.Stats().EndedAt.IsZero() {
		t.Fatal("retired pipe still in session")
	}
	for name, err := range map[string]error{"SetWeight": p.Update(PipeUpdate{Weight: Set[uint64](2)}), "SetSendPriority": p.Update(PipeUpdate{SendPriority: Set[uint64](1)}),
		"Revalidate": p.Revalidate(), "Close": p.Close(), "Abort": p.Abort()} {
		if !errors.Is(err, ErrPipeGone) {
			t.Errorf("%s on a retired pipe: %v", name, err)
		}
	}
}

// TestPipesRetiredEvent checks retirement through the session: a pipe
// that fails and retires while nobody reads events leaves no event of
// its own, only an EventPipesRetired that names it and counts its unread
// failure; no EventPipeClosed stands for the retirement.
func TestPipesRetiredEvent(t *testing.T) {
	leakcheck.Check(t)
	e := newMPEnv(t, mpConfig(), mpConfig())
	p := e.addPipe(t, PipeOptions{})
	if err := p.Abort(); err != nil {
		t.Fatal(err)
	}
	waitPipeRetirement(t, p)
	if p.Stats().EndedAt.IsZero() {
		t.Fatal("retired pipe still in session")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	var sum *Event
	for {
		ev, err := e.client.NextEvent(ctx)
		if err != nil {
			break
		}
		if ev.PipeID == p.ID() && pipeEvent(ev.Kind) {
			t.Fatalf("event %v of the retired pipe", ev.Kind)
		}
		if ev.Kind == EventPipesRetired {
			sum = &ev
			break
		}
	}
	if sum == nil || sum.Retired != 1 || sum.Failed != 1 || !slices.Equal(sum.Last, []PipeID{p.ID()}) {
		t.Fatalf("summary %+v", sum)
	}
}

// EventPipePriorityChanged names where the priority comes from: a setting
// of this endpoint is "local", the peer's request "peer", and the source
// agrees with PipeStats.SendPrioritySource.
func TestPriorityChangedSource(t *testing.T) {
	leakcheck.Check(t)
	e := newMPEnv(t, mpConfig(), mpConfig())
	p := e.addPipe(t, PipeOptions{})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	next := func(c *Conn, prio uint64) Event {
		t.Helper()
		for {
			ev, err := c.NextEvent(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if ev.Kind == EventPipePriorityChanged && ev.PipeID == p.ID() && ev.Priority == prio {
				return ev
			}
		}
	}
	// The client requests a priority of the server's outbound direction.
	if err := p.Update(PipeUpdate{ReceivePriority: Set[uint64](6)}); err != nil {
		t.Fatal(err)
	}
	if ev := next(e.server, 6); ev.Source != "peer" {
		t.Fatalf("the peer's request reported as %q", ev.Source)
	}
	if d := detailsOf(t, e.server, p.ID()); d.PrioritySource != SettingPeer {
		t.Fatalf("diagnostics say %q", d.PrioritySource)
	}
	// A local setting wins over the request.
	if err := p.Update(PipeUpdate{SendPriority: Set[uint64](2)}); err != nil {
		t.Fatal(err)
	}
	if ev := next(e.client, 2); ev.Source != "local" {
		t.Fatalf("a local setting reported as %q", ev.Source)
	}
}
