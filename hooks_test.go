package zmux

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"

	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/leakcheck"
)

func TestTracerSeesEstablishedAndClosed(t *testing.T) {
	leakcheck.Check(t)
	var mu sync.Mutex
	var got []string
	closed := make(chan error, 1)
	tr := &Tracer{
		Established: func(SessionID) { mu.Lock(); got = append(got, "est"); mu.Unlock() },
		Closed:      func(_ SessionID, err error) { closed <- err },
	}
	a, b := tcpPair(t)
	c, s := pair(t, a, b, &Config{Hooks: Hooks{Tracer: tr}}, nil)
	_ = s
	c.Abort(3, "bye")
	select {
	case err := <-closed:
		var ae *ApplicationError
		if err == nil || !errors.As(err, &ae) || ae.ErrorCode != 3 {
			t.Fatalf("closed with %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Closed not called")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 {
		t.Fatalf("events %v", got)
	}
}

// pickSecond sends every chunk on the last pipe of the view.
type pickLast struct{ calls atomic.Int32 }

func (p *pickLast) Pick(_ []PickRequest, pipes []PickPipe, out []PickAnswer) {
	p.calls.Add(1)
	for i := range out {
		out[i] = PickAnswer{Index: len(pipes) - 1}
	}
}

// TestCustomPolicy: the policy's answer places the data, over the tiers
// (pipe 2 is a lower tier, the affinity fallback's choice is pipe 0). The
// bubble keeps the session clock still while the decision goroutine is
// runnable, so the answer always comes before the fallback deadline.
func TestCustomPolicy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pol := &pickLast{}
		ccfg := mpConfig()
		ccfg.Scheduling.Scheduler = SchedulerCustom(pol)
		e := newMemMPEnv(t, ccfg, mpConfig())
		p2 := e.addPipe(t, PipeOptions{SendPriority: Set[uint64](1)})
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		received := make(chan error, 1)
		go func() {
			s, err := e.server.AcceptBi(ctx)
			if err == nil {
				_, err = io.Copy(io.Discard, s)
			}
			received <- err
		}()
		s, err := e.client.OpenBi(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Write(make([]byte, 256<<10)); err != nil {
			t.Fatal(err)
		}
		_ = s.Close()
		if err := <-received; err != nil {
			t.Fatal(err)
		}
		if st := pipeStat(t, p2); st.Send.BytesSent <= 200<<10 {
			t.Fatalf("pipe 2 carried %d bytes; policy called %d times, %d fallbacks",
				st.Send.BytesSent, pol.calls.Load(), e.client.Diagnostics().SchedulerFallbacks)
		}
	})
}

// TestTracerMayWait: Tracer callbacks may call Wait and Done; neither they
// nor another Wait deadlock.
func TestTracerMayWait(t *testing.T) {
	var c *Conn
	ready := make(chan struct{})
	waited := make(chan struct{}, 2)
	tr := &Tracer{
		Event: func(SessionID, Event) { <-ready; <-c.Done() },
		Closed: func(SessionID, error) {
			<-ready
			_ = c.Wait()
			waited <- struct{}{}
			<-c.Done()
			waited <- struct{}{}
		},
	}
	a, b := tcpPair(t)
	c, _ = pair(t, a, b, &Config{Hooks: Hooks{Tracer: tr}}, nil)
	close(ready)
	c.Abort(3, "bye")
	waitDone(t, c)
	for range 2 {
		select {
		case <-waited:
		case <-time.After(10 * time.Second):
			t.Fatal("Wait inside Tracer.Closed blocked")
		}
	}
}

// gatedPick answers every chunk with the last pipe; it reports each call's
// streams on asked and holds the first call until gate is closed.
type gatedPick struct {
	asked chan []StreamID
	gate  chan struct{}
	first atomic.Bool
}

func newGatedPick(held bool) *gatedPick {
	p := &gatedPick{asked: make(chan []StreamID, 64), gate: make(chan struct{})}
	if !held {
		close(p.gate)
	}
	return p
}

func (p *gatedPick) Pick(reqs []PickRequest, pipes []PickPipe, out []PickAnswer) {
	ids := make([]StreamID, len(reqs))
	for i := range reqs {
		ids[i] = reqs[i].Stream
		out[i] = PickAnswer{Index: len(pipes) - 1}
	}
	select {
	case p.asked <- ids:
	default:
	}
	if !p.first.Swap(true) {
		<-p.gate
	}
}

// writeAndWaitPick writes one byte before letting virtual time advance to
// the scheduler's fallback deadline.
func (p *gatedPick) writeAndWaitPick(t *testing.T, s *Stream, what string) {
	t.Helper()
	if _, err := s.Write([]byte{0}); err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
	for {
		select {
		case ids := <-p.asked:
			if slices.Contains(ids, testPinID(t, s)) {
				return
			}
		default:
			t.Fatalf("Pick not asked %s", what)
		}
	}
}

// TestSlowTracerDoesNotDelayPick: a Tracer blocked in a callback delays
// none of the scheduler's decisions: the policy is asked while the Tracer
// stays blocked.
func TestSlowTracerDoesNotDelayPick(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pol := newGatedPick(false)
		release := make(chan struct{})
		defer close(release)
		ccfg := mpConfig()
		ccfg.Scheduling.Scheduler = SchedulerCustom(pol)
		ccfg.Hooks.Tracer = &Tracer{Established: func(SessionID) { <-release }, Event: func(SessionID, Event) { <-release }}
		e := newMemMPEnv(t, ccfg, mpConfig())
		_ = e.addPipe(t, PipeOptions{})
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		got := make(chan int64, 1)
		go func() {
			s, err := e.server.AcceptBi(ctx)
			var n int64
			if err == nil {
				n, _ = io.Copy(io.Discard, s)
			}
			got <- n
		}()
		s, err := e.client.OpenBi(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Write(make([]byte, 64<<10)); err != nil {
			t.Fatal(err)
		}
		pol.writeAndWaitPick(t, s, "while the Tracer was blocked")
		const want = int64(64<<10 + 1)
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if n := <-got; n != want {
			t.Fatalf("the peer read %d bytes of %d while the Tracer was blocked", n, want)
		}
	})
}

// TestPickAskedAgainAfterWithdrawnQuestion: a direction whose question the
// fallback made moot (all its data went before the policy ran) asks the
// policy again for its next data instead of staying a miss, and a stream
// asked about before its opening frame is named by its own identifier.
func TestPickAskedAgainAfterWithdrawnQuestion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pol := newGatedPick(true)
		free := sync.OnceFunc(func() { close(pol.gate) })
		defer free()
		ccfg := mpConfig()
		ccfg.Scheduling.Scheduler = SchedulerCustom(pol)
		e := newMemMPEnv(t, ccfg, mpConfig())
		_ = e.addPipe(t, PipeOptions{})
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		readB := make(chan struct{})
		signalB := sync.OnceFunc(func() { close(readB) })
		go func() {
			for range 3 {
				s, err := e.server.AcceptBi(ctx)
				if err != nil {
					return
				}
				go func() {
					buf := make([]byte, 512)
					for {
						n, err := s.Read(buf)
						if testPinID(t, s) == 4 && n > 0 {
							signalB()
						}
						if err != nil {
							return
						}
					}
				}()
			}
		}()
		open := func() *Stream {
			s, err := e.client.OpenBi(ctx)
			if err != nil {
				t.Fatal(err)
			}
			return s
		}
		// The first call (stream a) holds the policy.
		a := open()
		pol.writeAndWaitPick(t, a, "for the first stream")
		// Stream b asks meanwhile; the fallback carries all its data.
		b := open()
		if testPinID(t, b) != 4 {
			t.Fatalf("stream b is %d", testPinID(t, b))
		}
		if _, err := b.Write([]byte("b")); err != nil {
			t.Fatal(err)
		}
		select {
		case <-readB:
		case <-ctx.Done():
			t.Fatalf("fallback delivery to stream b: %v", ctx.Err())
		}
		// Release the policy; new stream c is asked about only after b's
		// question was taken with nothing of b left to place.
		free()
		synctest.Wait()
		c := open()
		pol.writeAndWaitPick(t, c, "for a new stream")
		pol.writeAndWaitPick(t, b, "for data after a withdrawn question")
		for _, s := range []*Stream{a, b, c} {
			_ = s.Close()
		}
	})
}

// TestTracerNamesTheSession: one Tracer shared by both ends of a pair is
// told which session each record belongs to.
func TestTracerNamesTheSession(t *testing.T) {
	var mu sync.Mutex
	est := map[SessionID]int{}
	closed := make(chan SessionID, 2)
	tr := &Tracer{
		Established: func(id SessionID) { mu.Lock(); est[id]++; mu.Unlock() },
		Closed:      func(id SessionID, _ error) { closed <- id },
	}
	a, b := tcpPair(t)
	c, s := pair(t, a, b, &Config{Hooks: Hooks{Tracer: tr}}, &Config{Hooks: Hooks{Tracer: tr}})
	if c.ID() == s.ID() || c.ID() == 0 || s.ID() == 0 {
		t.Fatalf("ids %d %d", c.ID(), s.ID())
	}
	c.Abort(0, "")
	waitDone(t, c)
	waitDone(t, s)
	got := map[SessionID]bool{}
	for range 2 {
		select {
		case id := <-closed:
			got[id] = true
		case <-time.After(5 * time.Second):
			t.Fatal("no Closed")
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if !got[c.ID()] || !got[s.ID()] || est[c.ID()] != 1 || est[s.ID()] != 1 {
		t.Fatalf("closed %v established %v for %d and %d", got, est, c.ID(), s.ID())
	}
}

// traceCalls records the calls of a Tracer.
type traceCalls struct {
	calls []string
	mu    sync.Mutex
}

func (r *traceCalls) add(s string) {
	r.mu.Lock()
	r.calls = append(r.calls, s)
	r.mu.Unlock()
}

func (r *traceCalls) get() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.calls)
}

// A host that wants to follow a burst chooses the backlog.
func TestTraceBacklogSize(t *testing.T) {
	const size = traceBacklog + 100
	h := &hooks{tr: &Tracer{Backlog: size}}
	h.trace(traceItem{est: true})
	for range size + 3 {
		h.trace(traceItem{})
	}
	if h.nev != size || h.q[len(h.q)-1].lost != 3 {
		t.Fatalf("%d events queued, then %+v", h.nev, h.q[len(h.q)-1])
	}
}

// The tracer's backlog is 256 events per session by default: established takes no
// room and is first, the count of lost events stands where they would
// have stood (before the next event the backlog accepts, or before
// closed), and closed is last, with nothing after it.
func TestTraceBacklogOrder(t *testing.T) {
	h := &hooks{tr: &Tracer{}}
	ev := func(i int) traceItem { return traceItem{ev: Event{Kind: EventCapacityBelow, Capacity: uint64(i)}} }
	h.trace(ev(0)) // before established: held back
	if _, ok := h.next(); ok {
		t.Fatal("an event is delivered before established")
	}
	h.trace(traceItem{est: true})
	for i := 1; i < traceBacklog+5; i++ {
		h.trace(ev(i)) // 255 more fill the backlog; 5 are lost
	}
	var got []string
	take := func() {
		it, ok := h.next()
		if !ok {
			t.Fatal("nothing to deliver")
		}
		switch {
		case it.est:
			got = append(got, "est")
		case it.closed:
			got = append(got, "closed")
		case it.lost > 0:
			got = append(got, fmt.Sprintf("dropped %d", it.lost))
		default:
			got = append(got, fmt.Sprintf("ev %d", it.ev.Capacity))
		}
	}
	take() // est
	take() // ev 0: one slot is free again
	h.trace(ev(1000))
	h.trace(ev(1001)) // the backlog is full again: this one is lost with ...
	h.trace(traceItem{closed: true})
	h.trace(ev(1002)) // nothing follows closed
	h.trace(traceItem{est: true})
	for h.qh < len(h.q) {
		take()
	}
	n := len(got)
	// est, ev 0, then ev 1..255, the 5 lost, ev 1000, the one lost, closed.
	want := []string{"est", "ev 0"}
	for i := 1; i < traceBacklog; i++ {
		want = append(want, fmt.Sprintf("ev %d", i))
	}
	want = append(want, "dropped 5", "ev 1000", "dropped 1", "closed")
	if !slices.Equal(got, want) {
		t.Fatalf("calls (%d): %v", n, got)
	}
	if h.nev != 0 {
		t.Fatalf("backlog fill %d after everything was delivered", h.nev)
	}
}

// A Tracer that blocks: it gets established first, the first 256 of the
// events the session reported (those it produced itself before the test
// froze its queue, then the test's 300), every lost event counted in one
// dropped call before closed, and closed last.
func TestTraceBlockedTracerSession(t *testing.T) {
	leakcheck.Check(t)
	var rec traceCalls
	started, release := make(chan struct{}), make(chan struct{})
	closed := make(chan struct{})
	tr := &Tracer{
		Established: func(SessionID) { rec.add("est"); close(started); <-release },
		Event: func(_ SessionID, ev Event) {
			if ev.Kind == EventCapacityBelow {
				rec.add(fmt.Sprintf("ev %d", ev.Capacity))
			} else {
				rec.add("own")
			}
		},
		Dropped: func(_ SessionID, n uint64) { rec.add(fmt.Sprintf("dropped %d", n)) },
		Closed:  func(SessionID, error) { rec.add("closed"); close(closed) },
	}
	a, b := tcpPair(t)
	c, _ := pair(t, a, b, &Config{Hooks: Hooks{Tracer: tr}}, nil)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("Established not called")
	}
	const sent = 300
	var own int // events the session traced itself before the freeze
	c.locked(func() {
		// Every earlier critical section has traced its events by now; the
		// freeze keeps later ones out.
		c.events.freeze()
		c.hk.mu.Lock()
		own = c.hk.nev
		c.hk.mu.Unlock()
		for i := range sent {
			c.hk.trace(traceItem{ev: Event{Kind: EventCapacityBelow, Capacity: uint64(i)}})
		}
	})
	c.Abort(1, "end")
	<-c.Done()
	close(release)
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Closed not called")
	}
	want := []string{"est"}
	for range own {
		want = append(want, "own")
	}
	for i := range traceBacklog - own {
		want = append(want, fmt.Sprintf("ev %d", i))
	}
	want = append(want, fmt.Sprintf("dropped %d", sent-(traceBacklog-own)), "closed")
	if got := rec.get(); !slices.Equal(got, want) {
		t.Fatalf("calls: %d, first %v, last %v", len(got), got[:min(3, len(got))], got[max(0, len(got)-3):])
	}
}

// slowHandler is a slog.Handler that blocks its first record until
// released and counts the records it gets.
type slowHandler struct {
	drained chan struct{}
	first   chan struct{}
	release chan struct{}
	n       atomic.Int64
	once    sync.Once
}

func (*slowHandler) Enabled(_ context.Context, _ slog.Level) bool { return true }
func (h *slowHandler) Handle(_ context.Context, _ slog.Record) error {
	h.once.Do(func() { close(h.first); <-h.release })
	if h.n.Add(1) == 1+warnQueueMax {
		close(h.drained)
	}
	return nil
}
func (h *slowHandler) WithAttrs(_ []slog.Attr) slog.Handler { return h }
func (h *slowHandler) WithGroup(_ string) slog.Handler      { return h }

// A Logger that blocks: the session queues 256 warnings, drops the ones
// arriving at the full queue and counts them in LogLinesDropped; nothing
// else counts them.
func TestLogLinesDropped(t *testing.T) {
	leakcheck.Check(t)
	h := &slowHandler{first: make(chan struct{}), release: make(chan struct{}), drained: make(chan struct{})}
	release := sync.OnceFunc(func() { close(h.release) })
	defer release()
	a, b := tcpPair(t)
	c, _ := pair(t, a, b, &Config{Hooks: Hooks{Logger: slog.New(h)}}, nil)
	if n := c.Diagnostics().LogLinesDropped; n != 0 {
		t.Fatalf("%d lines dropped before any", n)
	}
	c.locked(func() { c.hk.warn("first") })
	select {
	case <-h.first: // the logger holds the line: the queue is empty again
	case <-time.After(5 * time.Second):
		t.Fatal("Logger not called")
	}
	const sent = warnQueueMax + 44
	c.locked(func() {
		for range sent {
			c.hk.warn("line")
		}
	})
	if n := c.Diagnostics().LogLinesDropped; n != sent-warnQueueMax {
		t.Fatalf("%d lines dropped, want %d", n, sent-warnQueueMax)
	}
	release()
	waitTestSignal(t, h.drained, "the queued log lines")
	if n := c.Diagnostics().LogLinesDropped; n != sent-warnQueueMax {
		t.Fatalf("%d lines dropped after delivery", n)
	}
}

func TestTracerStreamPlacement(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(strconv.FormatBool(enabled), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			cfg := mpConfig()
			events := make(chan Event, 1)
			done := make(chan struct{})
			cfg.Hooks.Tracer = &Tracer{
				StreamEvents: enabled,
				Event: func(_ SessionID, ev Event) {
					if ev.Kind == EventStreamPlaced {
						select {
						case events <- ev:
						default:
						}
					}
				},
				Closed: func(SessionID, error) { close(done) },
			}
			env := newMemMPEnv(t, cfg, mpConfig())
			c, srv := env.client, env.server
			st, err := c.OpenBi(ctx)
			if err != nil {
				t.Fatal(err)
			}
			payload := []byte("test data")
			if _, err := st.Write(payload); err != nil {
				t.Fatal(err)
			}
			remote, err := srv.AcceptBi(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := io.ReadFull(remote, make([]byte, len(payload))); err != nil {
				t.Fatal(err)
			}
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
			select {
			case <-done:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			select {
			case ev := <-events:
				if !enabled || ev.Direction != DirectionSendOnly || ev.PipeID != 0 || ev.StreamID != testPinID(t, st) || ev.StreamOffset != 0 ||
					ev.StreamLength < uint64(len(payload)) || ev.StreamAt.IsZero() {
					t.Fatalf("unexpected stream trace event %+v", ev)
				}
			default:
				if enabled {
					t.Fatal("no placement event delivered")
				}
			}
		})
	}
}

func TestTraceStreamGenerationRequiresEventCallback(t *testing.T) {
	for _, tr := range []*Tracer{nil, {StreamEvents: true}} {
		cfg := &Config{Hooks: Hooks{Tracer: tr}}
		got, err := cfg.coreConfig(core.RoleInitiator, core.RoleInitiator)
		if err != nil {
			t.Fatal(err)
		}
		if got.TraceStreams {
			t.Fatal("trace-only work enabled with no callback")
		}
	}
}
