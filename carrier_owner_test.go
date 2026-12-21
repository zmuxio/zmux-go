package zmux

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"

	"github.com/djylb/netx"
	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go/internal/join"
)

// countingCarrier is one carrier used as both halves: Read blocks until it
// is closed, and Close counts its calls.
type countingCarrier struct {
	done   chan struct{}
	closes atomic.Int32
	writes atomic.Int32 // non-empty writes: a late carrier must carry none (no Join)
	once   sync.Once
}

func newCountingCarrier() *countingCarrier { return &countingCarrier{done: make(chan struct{})} }

func (c *countingCarrier) Read([]byte) (int, error) {
	<-c.done
	return 0, io.EOF
}

func (c *countingCarrier) Write(b []byte) (int, error) {
	select {
	case <-c.done:
		return 0, io.ErrClosedPipe
	default:
		if len(b) > 0 {
			c.writes.Add(1)
		}
		return len(b), nil
	}
}

func (c *countingCarrier) Close() error {
	c.closes.Add(1)
	c.once.Do(func() { close(c.done) })
	return nil
}

func (c *countingCarrier) pipe() PipeIO { return PipeIO{R: c, W: c} }

func (c *countingCarrier) checkOnce(t *testing.T) {
	t.Helper()
	if n := c.closes.Load(); n != 1 {
		t.Fatalf("carrier closed %d times, want once", n)
	}
}

// The first-record timeout closes the carrier to end the read, and the
// rejection that follows does not close it again.
func TestFirstRecordTimeoutClosesCarrierOnce(t *testing.T) {
	clk := timeshim.NewFake(time.Unix(1, 0))
	cfg := mpConfig()
	cfg.Runtime.ClockDomain = NewClockDomain(clk)
	lst := mustNewListener(&ListenerConfig{Config: cfg, Limits: ListenerLimits{FirstRecordTimeout: 10 * time.Millisecond}})
	defer func() { _ = lst.Close() }()
	cc := newCountingCarrier()
	result := make(chan error, 1)
	go func() { result <- lst.HandlePipe(t.Context(), cc.pipe(), PipeHint{}) }()
	waitClockDeadline(t, clk, clk.Now().Add(10*time.Millisecond))
	clk.Advance(10*time.Millisecond - time.Nanosecond)
	if cc.closes.Load() != 0 {
		t.Fatal("closed before the first-record timeout")
	}
	clk.Advance(time.Nanosecond)
	advancePresentationDrain(t, clk)
	if err := <-result; err == nil {
		t.Fatal("a silent carrier was taken")
	}
	cc.checkOnce(t)
}

// TestHandlePipeClosesOnEveryFailure: HandlePipe owns the carrier from the
// call on and closes it exactly once on each failure (audit item 7).
func TestHandlePipeClosesOnEveryFailure(t *testing.T) {
	for _, why := range []string{"pending-slots", "admission", "canceled", "first-record", "closed"} {
		t.Run(why, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk := timeshim.NewFake(time.Unix(1, 0))
				cfg := mpConfig()
				cfg.Runtime.ClockDomain = NewClockDomain(clk)
				lcfg := &ListenerConfig{Config: cfg, Limits: ListenerLimits{FirstRecordTimeout: time.Second}}
				switch why {
				case "pending-slots":
					lcfg.Limits.MaxPending = 1
				case "admission":
					lcfg.Admission = &Admission{PeekTimeout: time.Second, Decide: func(context.Context, CarrierInfo, []byte) Decision {
						return Decision{Verdict: VerdictClose}
					}}
				}
				lst := mustNewListener(lcfg)
				defer func() { _ = lst.Close() }()
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var holder *countingCarrier
				if why == "pending-slots" {
					holder = newCountingCarrier()
					go func() { _ = lst.HandlePipe(ctx, holder.pipe(), PipeHint{}) }()
					synctest.Wait()
				}
				switch why {
				case "canceled":
					cancel()
				case "closed":
					_ = lst.Close()
				}
				cc := newCountingCarrier()
				result := make(chan error, 1)
				go func() { result <- lst.HandlePipe(ctx, cc.pipe(), PipeHint{}) }()
				advanceClock(clk, 2*time.Second)
				if err := <-result; err == nil {
					t.Fatal("the carrier was taken")
				}
				cc.checkOnce(t)
				if holder != nil {
					cancel()
					synctest.Wait()
					holder.checkOnce(t)
				}
			})
		})
	}
}

// TestListenerCloseKeepsLiveStreams: closing the listener leaves a handed
// off session and its streams working, and refuses new Joins (audit item 7).
func TestListenerCloseKeepsLiveStreams(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(c *Config) { c.Timeouts.MaxIdleTimeout = -1 })
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		cs, err := env.client.TryOpenBi()
		if err != nil {
			t.Fatal(err)
		}
		half := []byte("first half;")
		if _, err := cs.Write(half); err != nil {
			t.Fatal(err)
		}
		ss, err := env.server.AcceptBi(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, len(half))
		if _, err := io.ReadFull(ss, buf); err != nil {
			t.Fatal(err)
		}
		_ = env.lst.Close()
		synctest.Wait()
		rest := []byte("second half")
		if _, err := cs.Write(rest); err != nil {
			t.Fatal(err)
		}
		_ = cs.Close()
		if _, err := ss.Write([]byte("reply")); err != nil {
			t.Fatal(err)
		}
		_ = ss.Close()
		got, err := io.ReadAll(ss)
		if err != nil || !bytes.Equal(got, rest) {
			t.Fatalf("server read %q, %v", got, err)
		}
		reply, err := io.ReadAll(cs)
		if err != nil || string(reply) != "reply" {
			t.Fatalf("client read %q, %v", reply, err)
		}
		a, b := net.Pipe()
		go func() { _ = env.lst.HandlePipe(t.Context(), NetPipe(b), PipeHint{}) }()
		if _, err := env.client.AddPipe(t.Context(), NetPipe(a), PipeOptions{}); err == nil {
			t.Fatal("a closed listener took a new pipe")
		}
		if env.client.closingNow() || env.server.closingNow() {
			t.Fatal("a session ended with the listener")
		}
		if _, err := env.client.Observation().Ping(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

// A WrapPipe layer that closes its PipeConn when the first-record bound ends
// it shares the carrier's closer with the bound and the failure path.
func TestWrapPipeBoundAndLayerCloseCarrierOnce(t *testing.T) {
	cfg := mpConfig()
	lst := mustNewListener(&ListenerConfig{Config: cfg, Limits: ListenerLimits{FirstRecordTimeout: 10 * time.Millisecond},
		WrapPipe: WrapPipeFunc(func(ctx context.Context, p PipeIO, _ PipeHint) (PipeIO, error) {
			nc := PipeConn(p)
			<-ctx.Done()
			_ = nc.Close()
			return PipeIO{}, ctx.Err()
		})})
	defer func() { _ = lst.Close() }()
	cc := newCountingCarrier()
	if err := lst.HandlePipe(context.Background(), cc.pipe(), PipeHint{}); err == nil {
		t.Fatal("a failed WrapPipe was taken")
	}
	cc.checkOnce(t)
}

// Both calls of a split handoff finish while the carrier is live. Cancelling
// their setup contexts leaves the session able to use the bootstrap and join.
func TestHandlePipeHandoff(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	l := mustNewListener(&ListenerConfig{Config: mpConfig()})
	defer func() { _ = l.Close() }()
	setup, stop := context.WithCancel(ctx)
	defer stop()
	completed := make(chan error, 3)
	up, read := net.Pipe()
	write, down := net.Pipe()
	const token = "AAAAAAAAAAAAAAAAAAAAAA"
	go func() { completed <- l.HandlePipe(setup, PipeIO{R: read}, PipeHint{Pair: token, Uplink: true}) }()
	go func() { completed <- l.HandlePipe(setup, PipeIO{W: write}, PipeHint{Pair: token}) }()
	c, err := Start(ctx, PipeIO{R: down, W: up}, RoleClient, mpConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close(); waitDone(t, c) }()
	s, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close(); waitDone(t, s) }()
	waitHandoff := func() {
		t.Helper()
		select {
		case err := <-completed:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal("HandlePipe still waiting on a live carrier")
		}
	}
	waitHandoff()
	waitHandoff()
	stop()
	if _, err := c.Observation().Ping(ctx); err != nil {
		t.Fatalf("bootstrap after handoff: %v", err)
	}

	// The pair stays reserved after both handlers return.
	dup := newCountingCarrier()
	if err := l.HandlePipe(ctx, PipeIO{R: dup}, PipeHint{Pair: token, Uplink: true}); !errors.Is(err, errRejected) {
		t.Fatalf("duplicate half: %v", err)
	}
	dup.checkOnce(t)

	joinCtx, stopJoin := context.WithCancel(ctx)
	defer stopJoin()
	a, b := net.Pipe()
	go func() { completed <- l.HandlePipe(joinCtx, NetPipe(b), PipeHint{}) }()
	if _, err := c.AddPipe(ctx, NetPipe(a), PipeOptions{}); err != nil {
		t.Fatal(err)
	}
	waitHandoff()
	stopJoin()
	boot, _ := c.Pipe(0)
	if err := boot.Abort(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Observation().Ping(ctx); err != nil {
		t.Fatalf("joined pipe after handoff: %v", err)
	}
}

// Prefix replay leaves the close of a shared carrier on the write half,
// including for the record-framed carriers used by WebSocket.
func TestHandlePipeReplaySharesClose(t *testing.T) {
	for _, framing := range []Framing{FramingByteStream, FramingRecords} {
		cc := newCountingCarrier()
		p := cc.pipe()
		p.Framing = framing
		p = PrefixedPipe(p, []byte{1})
		_ = p.R.Close()
		if cc.closes.Load() != 0 {
			t.Fatalf("framing %v: the reader closed the shared carrier", framing)
		}
		_ = p.W.Close()
		cc.checkOnce(t)
	}
}

// Serve cancellation ends a pending setup and leaves the accepted session usable.
func TestServeCancelAfterHandoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := timeshim.NewFake(time.Unix(1, 0))
		cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(clk)}}
		ctx := t.Context()
		ln := netx.NewChanListener(nil, 0)
		l := mustNewListener(&ListenerConfig{Config: cfg})
		defer func() { _ = l.Close() }()
		serving, stop := context.WithCancel(ctx)
		defer stop()
		result := make(chan error, 1)
		go func() { result <- l.Serve(serving, ln) }()
		nc, err := ln.Dial(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		c, err := Start(ctx, NetPipe(nc), RoleClient, &Config{Runtime: RuntimeConfig{ClockDomain: cfg.Runtime.ClockDomain}})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close(); advanceClock(clk, time.Minute); waitDone(t, c) }()
		s, err := l.Accept(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close(); advanceClock(clk, time.Minute); waitDone(t, s) }()
		pending, err := ln.Dial(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = pending.Close() }()
		synctest.Wait()
		stop()
		if err := <-result; !errors.Is(err, context.Canceled) {
			t.Fatalf("Serve: %v", err)
		}
		// The carrier got the listener's parameters (SPEC.md Section 13.2
		// rule 7), then CONNECTION_CLOSE(NO_ERROR), then its end.
		var got []byte
		read := make(chan struct{})
		go func() {
			defer close(read)
			got, err = io.ReadAll(pending)
		}()
		synctest.Wait()
		advancePresentationDrain(t, clk)
		<-read
		if err != nil {
			t.Fatalf("pending setup: %v", err)
		}
		cl, n := core.Classify(got, MaxRecordSize)
		if cl != core.ClassSession || n == 0 || len(got) < n+3 || got[n+1] != 0x1c || got[n+2] != 0 {
			t.Fatalf("pending setup read %x", got)
		}
		if _, err := c.Observation().Ping(ctx); err != nil {
			t.Fatalf("accepted session: %v", err)
		}
	})
}

// Take waits for the attached join even after its setup context is cancelled,
// then releases the runner while the bootstrap still carries the session.
func TestListenerTakeWaitsForJoin(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	l := mustNewListener(&ListenerConfig{Config: mpConfig()})
	defer func() { _ = l.Close() }()
	a, b := net.Pipe()
	handed := make(chan error, 1)
	go func() { handed <- l.HandlePipe(ctx, NetPipe(b), PipeHint{}) }()
	c, err := Start(ctx, NetPipe(a), RoleClient, mpConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close(); waitDone(t, c) }()
	s, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close(); waitDone(t, s) }()
	if err := <-handed; err != nil {
		t.Fatal(err)
	}
	arrival, err := l.Adapter().Arrive(netip.AddrPort{}, netip.AddrPort{})
	if err != nil {
		t.Fatal(err)
	}
	defer arrival.Release()
	a, b = net.Pipe()
	setup, stop := context.WithCancel(ctx)
	defer stop()
	run, err := arrival.Take(setup, NetPipe(b), PipeHint{})
	if err != nil {
		t.Fatal(err)
	}
	go func() { handed <- run(setup) }()
	p, err := c.AddPipe(ctx, NetPipe(a), PipeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	stop()
	if _, err := s.Observation().Ping(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-handed:
		t.Fatalf("runner returned on live pipe: %v", err)
	default:
	}
	if err := p.Abort(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-handed:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("runner waited for the entire session")
	}
	if _, err := s.Observation().Ping(ctx); err != nil {
		t.Fatal(err)
	}
}

// helloCarrier delivers one prepared first record, then reads block until
// it is closed; Close counts its calls.
type helloCarrier struct {
	*countingCarrier
	hello []byte
	sent  atomic.Bool
}

func (c *helloCarrier) Read(b []byte) (int, error) {
	if !c.sent.Swap(true) {
		return copy(b, c.hello), nil
	}
	return c.countingCarrier.Read(b)
}

// The unknown-Suite row of TestHandlePipeClosesOnEveryFailure. A Hello
// that names a live session needs its keys, which the attack environment
// provides (it runs on sockets, so outside synctest; no timer is involved).
func TestHandlePipeClosesUnknownSuiteJoin(t *testing.T) {
	e := newAtkEnv(t, atkOpts{})
	su, psk, loc := e.keyOf()
	j, err := join.NewJoiner(join.JoinerConfig{Suite: su, Group: atkGroup, Mode: join.Sealed, Framing: join.Stream, Locator: loc, PSK: psk})
	if err != nil {
		t.Fatal(err)
	}
	hello, err := j.WriteHello(nil, join.HelloPayload{Pipe: join.Pipe{ID: 44, Direction: 2}})
	if err != nil {
		t.Fatal(err)
	}
	hello[1] = 62 // a Suite outside the implementation
	cc := &helloCarrier{countingCarrier: newCountingCarrier(), hello: hello}
	if err := e.lst.HandlePipe(e.ctx, PipeIO{R: cc, W: cc}, PipeHint{}); err == nil {
		t.Fatal("an unknown Suite was taken")
	}
	cc.checkOnce(t)
	e.alive(e.s)
}
