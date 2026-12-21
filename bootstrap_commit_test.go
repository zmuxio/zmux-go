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

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go/shaping"
)

// deliverBeforeReturn lets the peer act on the parameters while the
// sender still has no verdict for its write.
type deliverBeforeReturn struct {
	net.Conn
	release chan struct{}
	fail    bool
}

func (w *deliverBeforeReturn) Write(b []byte) (int, error) {
	n, err := w.Conn.Write(b)
	if w.release != nil {
		<-w.release
		if w.fail {
			return n, io.ErrClosedPipe
		}
	}
	return n, err
}

func (*deliverBeforeReturn) PreferFlatWrite() {}

func TestJoinWaitsForBootstrapPublication(t *testing.T) {
	for _, fail := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			cfg := mpConfig()
			cfg.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
			var calls atomic.Int32
			cfg.Multipath.AuthorizeJoin = func(context.Context, JoinAuthorization) (JoinVerdict, error) {
				calls.Add(1)
				return JoinPermit, nil
			}
			l := mustNewListener(&ListenerConfig{Config: cfg})
			defer func() { _ = l.Close() }()
			a, b := net.Pipe()
			w := &deliverBeforeReturn{Conn: b, release: make(chan struct{}), fail: fail}
			release := sync.OnceFunc(func() { close(w.release) })
			defer release()
			setup := make(chan error, 1)
			go func() { setup <- l.HandlePipe(t.Context(), NetPipe(w), PipeHint{}) }()
			client, err := Start(t.Context(), NetPipe(a), RoleClient, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				release()
				client.Abort(0, "")
				_ = client.Wait()
			}()
			synctest.Wait()
			if len(l.registry.snapshot(false)) != 1 || len(l.accept) != 0 {
				t.Fatal("bootstrap did not reach the unpublished driver")
			}
			x, y := net.Pipe()
			join := make(chan error, 1)
			go func() { join <- l.HandlePipe(t.Context(), NetPipe(y), PipeHint{}) }()
			added := make(chan error, 1)
			go func() { _, e := client.AddPipe(t.Context(), NetPipe(x), PipeOptions{}); added <- e }()
			synctest.Wait()
			if calls.Load() != 0 || len(added) != 0 {
				t.Errorf("before commit: %d authorizations, %d completed joins", calls.Load(), len(added))
			}
			release()
			s, j, add := <-setup, <-join, <-added
			switch {
			case fail:
				if s == nil || j == nil || add == nil || calls.Load() != 0 || l.Stats().Joins != 0 {
					t.Errorf("failed bootstrap: %v, %v, %v, %d authorizations", s, j, add, calls.Load())
				}
			case s != nil || j != nil || add != nil || calls.Load() != 1 || l.Stats().Joins != 1:
				t.Errorf("successful bootstrap: %v, %v, %v, %d authorizations", s, j, add, calls.Load())
			default:
				server, err := l.Accept(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				server.Abort(0, "")
				_ = server.Wait()
			}
		})
	}
}

func TestSetupCancelAfterReaderHandoff(t *testing.T) {
	for _, stopListener := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			l := mustNewListener(&ListenerConfig{Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}}})
			defer func() { _ = l.Close() }()
			a, b := net.Pipe()
			defer func() { _ = a.Close() }()
			w := &deliverBeforeReturn{Conn: b, release: make(chan struct{})}
			release := sync.OnceFunc(func() { close(w.release) })
			defer release()
			setup := make(chan error, 1)
			go func() { setup <- l.HandlePipe(ctx, NetPipe(w), PipeHint{}) }()
			readParamsRecord(t, a)
			if _, err := a.Write(peerParameters(t)); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			if len(l.registry.snapshot(false)) != 1 || len(l.accept) != 0 {
				t.Fatal("missing unpublished bootstrap")
			}
			if stopListener {
				_ = l.Close()
			} else {
				cancel()
			}
			synctest.Wait()
			release()
			var got [5]byte
			if _, err := io.ReadFull(a, got[:]); err != nil || got != [5]byte{4, 0x1c, 0, 0, 0} {
				t.Errorf("transport NO_ERROR: %x, %v", got, err)
			}
			_ = a.Close()
			if err := <-setup; err == nil {
				t.Error("cancelled setup succeeded")
			}
		})
	}
}

// A different timer clock models a deadline whose callback has not run.
type lateReadClock struct {
	timeshim.Clock
	now time.Time
}

func (c *lateReadClock) Now() time.Time { return c.now }

type lateFirstRecord struct {
	io.ReadCloser
	clk      *lateReadClock
	deadline time.Time
}

func (r *lateFirstRecord) Read(p []byte) (int, error) {
	r.clk.now = r.deadline
	return r.ReadCloser.Read(p)
}

func TestFirstReadCompletionAtDeadline(t *testing.T) {
	clk := &lateReadClock{Clock: timeshim.NewFake(time.Unix(1, 0)), now: time.Unix(1, 0)}
	due := clk.Now().Add(time.Second)
	raw := newCountingCarrier()
	p := raw.pipe()
	p.R = &lateFirstRecord{io.NopCloser(bytes.NewReader(peerParameters(t))), clk, due}
	p = owned(p)
	defer closePipe(p)
	first, _, err := readFirstWithin(t.Context(), context.Background(), clk, due, boundHandshake.err(), p, dispatchEstablish, &bootstrap{owner: newAttachment(nil, false)})
	if err == nil {
		first.release()
	}
	if !errors.Is(err, ErrHandshakeTimeout) || raw.writes.Load() != 0 || raw.closes.Load() != 1 {
		t.Errorf("first record at expiry: %v, writes %d, closes %d", err, raw.writes.Load(), raw.closes.Load())
	}
}

type panicEarlyServer struct{ *countingCarrier }

func (*panicEarlyServer) UsedEarlyData() bool                { panic("early verdict") }
func (*panicEarlyServer) HandshakeComplete() <-chan struct{} { return closedChan }

func delayedBootstrapListener() *Listener {
	return mustNewListener(&ListenerConfig{Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}, Shaping: ShapingConfig{Shaper: &ShapingPolicy{Factory: func(ShapedPipe) shaping.Shaper {
		return &fnShaper{caps: shaping.CapPlan, plan: func(_ *shaping.RecordView, p *shaping.RecordPlan) { p.Delay = time.Millisecond }}
	}}}}})
}

// Setup can fail to reserve the reader after selecting a session with a
// planned write. No caller cancellation is needed to revoke the plan.
func TestBootstrapReceiveFailureWithdrawsPlan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := delayedBootstrapListener()
		defer func() { _ = l.Close() }()
		raw := newCountingCarrier()
		wait := newAttachment(l, true)
		wait.clock.outerComplete(l.clk.Now()) // the carrier handshake completed
		wait.pipe, wait.boot = owned(raw.pipe()), l.newBootstrap(wait)
		defer func() {
			wait.boot.discardTest()
			wait.release()
			<-wait.done
			raw.checkOnce(t)
			if raw.writes.Load() != 0 || l.budget.Used() != 0 {
				t.Errorf("writes %d, held %d", raw.writes.Load(), l.budget.Used())
			}
		}()
		if err := wait.boot.sendShared(t.Context(), wait); err != nil {
			t.Fatal(err)
		}
		if err := wait.boot.establish(t.Context(), wait, CarrierIdentity{}); err != nil {
			t.Fatal(err)
		}
		if err := l.cfg.MemoryBudget.SetLimit(l.cfg.MemoryBudget.Used()); err != nil {
			t.Fatal(err)
		}
		err := l.startSession(t.Context(), wait.pipe, nil, nil, wait)
		if !errors.Is(err, ErrMemoryBudget) || l.Stats().Refused != 1 {
			t.Fatalf("setup after receive limit: %v, stats %+v", err, l.Stats())
		}
	})
}

func TestBootstrapRollbackWithdrawsPlannedWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := delayedBootstrapListener()
		defer func() { _ = l.Close() }()
		raw := &panicEarlyServer{newCountingCarrier()}
		p := PipeIO{R: io.NopCloser(bytes.NewReader(peerParameters(t))), W: raw}
		err := l.HandlePipe(t.Context(), p, PipeHint{})
		synctest.Wait()
		if err == nil || raw.writes.Load() != 0 || l.budget.Used() != 0 {
			t.Errorf("rollback: %v, writes %d, held %d", err, raw.writes.Load(), l.budget.Used())
		}
		raw.checkOnce(t)
		checkPendingEmpty(t, l)
	})
}

type stoppingChannel struct {
	*chanConn
	stop, release chan struct{}
}

func (*stoppingChannel) RecordMode() RecordMode { return RecordTrusted }
func (*stoppingChannel) ExportKeyingMaterial(_ string, _ []byte, n int) ([]byte, error) {
	return make([]byte, n), nil
}
func (c *stoppingChannel) ReceiveChannelDatagrams(func([]byte)) func() {
	return func() { close(c.stop); <-c.release }
}

func TestProvisionalDriverOwnsPhysicalCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := mustNewListener(&ListenerConfig{Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}, EnableDatagrams: true}})
		defer func() { _ = l.Close() }()
		a, err := l.Adapter().Arrive(netip.AddrPort{}, netip.AddrPort{})
		if err != nil {
			t.Fatal(err)
		}
		defer a.Release()
		x, y := net.Pipe()
		defer func() { _ = x.Close() }()
		_, right := newChanPair(x, y)
		carrier := &stoppingChannel{right, make(chan struct{}), make(chan struct{})}
		release := sync.OnceFunc(func() { close(carrier.release) })
		defer release()
		run, err := a.Take(t.Context(), NetPipe(carrier), PipeHint{})
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- run(t.Context()) }()
		readParamsRecord(t, x)
		_ = x.Close()
		<-carrier.stop
		synctest.Wait()
		l.pmu.Lock()
		pending := l.pending.Total()
		l.pmu.Unlock()
		if len(done) != 0 || pending != 1 {
			t.Errorf("while receiver stop blocked: returned %d, pending %d", len(done), pending)
		}
		release()
		if err := <-done; err == nil {
			t.Error("accepted missing first record")
		}
		checkPendingEmpty(t, l)
	})
}

// A shutdown decision can reach the unpublished driver while setup's
// context and the listener are still live.
func TestSetupCancelBeforeSharedDispatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := delayedBootstrapListener()
		defer func() { _ = l.Close() }()
		a, b := net.Pipe()
		defer func() { _ = a.Close() }()
		w := newCountingCarrier()
		setup := make(chan error, 1)
		go func() { setup <- l.HandlePipe(t.Context(), PipeIO{R: b, W: w}, PipeHint{}) }()
		if _, err := a.Write(peerParameters(t)); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		cs := l.registry.snapshot(false)
		if len(cs) != 1 || cs[0].Info().Established || w.writes.Load() != 0 {
			t.Fatal("expected an adopted driver with a delayed plan")
		}
		cs[0].cancelSetup()
		if err := <-setup; err == nil {
			t.Fatal("cancelled setup succeeded")
		}
		_ = cs[0].Wait()
		synctest.Wait()
		if w.writes.Load() != 0 || l.budget.Used() != 0 {
			t.Errorf("writes %d, held %d", w.writes.Load(), l.budget.Used())
		}
		w.checkOnce(t)
		checkPendingEmpty(t, l)
	})
}

func TestBootstrapEarlyHandleReportsOnlyCommittedFeatures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := mpConfig()
		cfg.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
		cfg.EnableDatagrams = true
		cfg.MaxIncomingStreams = -1
		early := cfg.Clone()
		early.Security.EarlyData.ReturnBeforeEstablished = true
		a, b := net.Pipe()
		w := &deliverBeforeReturn{Conn: a, release: make(chan struct{})}
		release := sync.OnceFunc(func() { close(w.release) })
		defer release()
		c, err := Start(t.Context(), NetPipe(w), RoleClient, early)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { release(); c.Abort(0, ""); _ = c.Wait() }()
		l := mustNewListener(&ListenerConfig{Config: cfg})
		defer func() { _ = l.Close() }()
		if err := l.HandlePipe(t.Context(), NetPipe(b), PipeHint{}); err != nil {
			t.Fatal(err)
		}
		s, err := l.Accept(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { s.Abort(0, ""); _ = s.Wait() }()
		synctest.Wait()
		if st := c.Info(); st.Established || st.Multipath || st.Resume || st.JoinPending || st.PeerIsZmux || c.Security().SessionBinding() != nil || c.Stats().PipesActive != 0 {
			t.Fatalf("premature negotiation results: %+v", st)
		}
		if path := c.DatagramPath(); path != (DatagramPath{}) {
			t.Errorf("premature datagram limits: %+v", path)
		}
		provisional, err := c.TryOpenBi()
		if err != nil {
			t.Fatalf("provisional open: %v", err)
		}
		defer provisional.Stop(0)
		defer provisional.Reset(0)
		st, err := c.TryOpenUni()
		if err != nil {
			t.Fatal(err)
		}
		defer st.Reset(0)
		if id, err := st.PinID(); !errors.Is(err, ErrNotEstablished) {
			t.Errorf("premature stream ID %v, error %v", id, err)
		}
		ids := &DuplicateOptions{LocalID: []byte("a"), PeerID: []byte("b")}
		if _, err := ResolveDuplicate(c, s, ids); !errors.Is(err, ErrDuplicateUndecided) {
			t.Fatalf("premature duplicate resolution: %v", err)
		}
		release()
		if err := c.waitEstablished(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		_, err = c.TryOpenBi()
		if _, ok := errors.AsType[*StreamLimitReachedError](err); !ok {
			t.Fatalf("opening after credit took effect: %v", err)
		}
		if c.DatagramPath().MaxPayload == 0 || testPinID(t, st) == 0 {
			t.Fatal("missing datagram limits or stream ID")
		}
		if st := c.Info(); !st.Established || !st.Multipath || !st.PeerIsZmux || len(c.Security().SessionBinding()) != 32 || !bytes.Equal(c.Security().SessionBinding(), s.Security().SessionBinding()) || c.Stats().PipesActive != 1 {
			t.Fatalf("missing negotiation results: %+v", st)
		}
	})
}

type failedBootstrapChannel struct {
	*stoppingChannel
	writes atomic.Int32
}

func (*failedBootstrapChannel) ReceiveChannelDatagrams(func([]byte)) func() { panic("register") }

func (c *failedBootstrapChannel) Write(p []byte) (int, error) {
	c.writes.Add(1)
	return c.Conn.Write(p)
}

func TestProvisionalDriverRegistrationFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := mustNewListener(&ListenerConfig{Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}, EnableDatagrams: true}})
		defer func() { _ = l.Close() }()
		a, err := l.Adapter().Arrive(netip.AddrPort{}, netip.AddrPort{})
		if err != nil {
			t.Fatal(err)
		}
		defer a.Release()
		x, y := net.Pipe()
		defer func() { _ = x.Close() }()
		_, right := newChanPair(x, y)
		carrier := &failedBootstrapChannel{stoppingChannel: &stoppingChannel{chanConn: right}}
		run, err := a.Take(t.Context(), NetPipe(carrier), PipeHint{})
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- run(t.Context()) }()
		_, _ = x.Write(peerParameters(t))
		if err := <-done; err == nil {
			t.Fatal("adopted a failed driver")
		}
		synctest.Wait()
		if len(l.registry.snapshot(false)) != 0 || l.budget.Used() != 0 || carrier.writes.Load() != 0 {
			t.Errorf("after failed registration: held %d, writes %d", l.budget.Used(), carrier.writes.Load())
		}
		checkPendingEmpty(t, l)
	})
}

// A failed setup can spend its full linger interval sending a close. A
// Join waiting on its pending locator has already lost at that point.
func TestPublicationRefusalReleasesWaitersBeforeLinger(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		l := mustNewListener(&ListenerConfig{Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}}})
		defer func() { _ = l.Close() }()
		a, b := net.Pipe()
		defer func() { _ = a.Close() }()
		w := &deliverBeforeReturn{Conn: b, release: make(chan struct{})}
		release := sync.OnceFunc(func() { close(w.release) })
		defer release()
		setup := make(chan error, 1)
		go func() { setup <- l.HandlePipe(ctx, NetPipe(w), PipeHint{}) }()
		readParamsRecord(t, a)
		if _, err := a.Write(peerParameters(t)); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		cs := l.registry.snapshot(false)
		if len(cs) != 1 {
			t.Fatal("no provisional session")
		}
		wait := make(chan error, 1)
		go func() { wait <- cs[0].waitPublication(t.Context()) }()
		synctest.Wait()
		if len(wait) != 0 {
			t.Fatal("publication completed early")
		}
		cancel()
		synctest.Wait()
		if len(wait) == 0 {
			t.Error("publication waiter still tied to the writer")
		}
		release()
		_ = a.Close()
		if err := <-wait; err == nil {
			t.Error("accepted a rejected presentation")
		}
		if err := <-setup; err == nil {
			t.Error("setup succeeded after cancellation")
		}
		_ = cs[0].Wait()
	})
}

// A carrier may finish while the clock's timer callback is still pending.
func TestBootstrapOuterHandshakeDeadline(t *testing.T) {
	clk := &skewClock{Fake: timeshim.NewFake(time.Unix(1, 0))}
	l := mustNewListener(&ListenerConfig{Limits: ListenerLimits{HandshakeTimeout: time.Second}, Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(clk)}}})
	defer func() { _ = l.Close() }()
	h := &handshakeGate{countingCarrier: newCountingCarrier(), handshake: func(context.Context) error {
		clk.skew.Store(int64(time.Second))
		return nil
	}}
	p := owned(PipeIO{R: h, W: h})
	defer closePipe(p)
	if _, err := l.carrierHandshake(t.Context(), p, clk.Now().Add(time.Second), nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("outer handshake ended at its deadline: %v", err)
	}
}

// Deliver a queued expiry synchronously during timer cleanup.
type cleanupClock struct{ *timeshim.Fake }

func (c cleanupClock) AfterFunc(d time.Duration, f func()) timeshim.Timer {
	return cleanupTimer{c.Fake.AfterFunc(d, f), func() { c.Advance(d) }}
}

type cleanupTimer struct {
	timeshim.Timer
	expire func()
}

func (t cleanupTimer) Stop() bool {
	t.expire()
	return t.Timer.Stop()
}

func TestFirstReadBeforeTimerCleanup(t *testing.T) {
	clk := cleanupClock{timeshim.NewFake(time.Unix(1, 0))}
	raw := newCountingCarrier()
	p := raw.pipe()
	p.R = io.NopCloser(bytes.NewReader(peerParameters(t)))
	p = owned(p)
	defer closePipe(p)
	first, _, err := readFirstWithin(t.Context(), context.Background(), clk, clk.Now().Add(time.Second), boundHandshake.err(), p, dispatchEstablish, &bootstrap{owner: newAttachment(nil, false)})
	if err != nil {
		t.Fatal(err)
	}
	first.release()
}

func TestPeekBeforeTimerCleanup(t *testing.T) {
	clk := cleanupClock{timeshim.NewFake(time.Unix(1, 0))}
	cfg := mpConfig()
	cfg.Runtime.ClockDomain = NewClockDomain(clk)
	l := mustNewListener(&ListenerConfig{Config: cfg})
	defer func() { _ = l.Close() }()
	a, err := l.Adapter().Arrive(loop, loop)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Release()
	p := PipeIO{R: io.NopCloser(bytes.NewReader([]byte("abcd")))}
	prefix, fired, _, failed := a.peekPipe(t.Context(), p, nil, 4, clk.Now().Add(time.Second), false)
	if fired || failed || string(prefix) != "abcd" {
		t.Fatalf("prefix %q, fired %v, failed %v", prefix, fired, failed)
	}
}
