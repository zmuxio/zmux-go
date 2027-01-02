package zmux

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go/internal/carrierio"
)

func waitClockDeadline(t *testing.T, clk *timeshim.Fake, due time.Time) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := clk.WaitDeadline(ctx, due); err != nil {
		t.Fatalf("deadline %v missing, armed %v", due, clk.Deadlines())
	}
}

func advancePresentationDrain(t *testing.T, clk *timeshim.Fake) {
	t.Helper()
	due := clk.Now().Add(carrierio.Linger(carrierio.UnknownRTT))
	waitClockDeadline(t, clk, due)
	clk.AdvanceTo(due)
}

func TestFirstRecordIncludesWrapPipe(t *testing.T) {
	clk := timeshim.NewFake(time.Unix(1, 0))
	cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(clk)}}
	var wrapped time.Time
	l := mustNewListener(&ListenerConfig{Config: cfg, Limits: ListenerLimits{FirstRecordTimeout: 2 * time.Second},
		Admission: &Admission{PeekTimeout: 5 * time.Second, Decide: func(context.Context, CarrierInfo, []byte) Decision {
			clk.Advance(3 * time.Second)
			return Decision{}
		}},
		WrapPipe: WrapPipeFunc(func(ctx context.Context, p PipeIO, _ PipeHint) (PipeIO, error) {
			wrapped, _ = ctx.Deadline()
			clk.Advance(time.Second)
			return p, nil
		})})
	defer func() { _ = l.Close() }()
	a, err := l.Adapter().Arrive(netip.AddrPort{}, netip.AddrPort{})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Release()
	lim := l.Limits()
	lim.FirstRecordTimeout = time.Minute
	if err := l.SetLimits(lim); err != nil {
		t.Fatal(err)
	}
	x, y := net.Pipe()
	defer func() { _ = y.Close() }()
	r := &firstReadConn{Conn: x, reading: make(chan struct{})}
	done := make(chan error, 1)
	due := clk.Now().Add((3 + 2) * time.Second)
	go func() { done <- a.HandlePipe(t.Context(), PipeIO{R: r}, PipeHint{}) }()
	waitTestSignal(t, r.reading, "first read")
	if !wrapped.Equal(due) || atDeadline(clk, due) != 1 {
		t.Fatalf("wrap deadline %v, want %v, read timers %v, want %v", wrapped, due, clk.Deadlines(), due)
	}
	clk.AdvanceTo(due)
	if err := <-done; !errors.Is(err, errTimedOut) {
		t.Fatal(err)
	}
}

// slowHandshakeHalf is a half whose handshake the listener runs; the
// handshake takes took on the fake clock.
type slowHandshakeHalf struct {
	*firstReadConn
	clk      *timeshim.Fake
	took     time.Duration
	deadline time.Time
}

func (h *slowHandshakeHalf) HandshakeContext(ctx context.Context) error {
	h.deadline, _ = ctx.Deadline()
	h.clk.Advance(h.took)
	return nil
}

// A half that WrapPipe returns unhandshaken is a handshake phase: it runs
// under HandshakeTimeout from arrival, and the first record then gets its
// whole FirstRecordTimeout.
func TestWrapPipeHandshakeRestartsFirstRecord(t *testing.T) {
	clk := timeshim.NewFake(time.Unix(1, 0))
	const handshake, first = 10 * time.Second, 2 * time.Second
	x, y := net.Pipe()
	defer func() { _ = y.Close() }()
	half := &slowHandshakeHalf{firstReadConn: &firstReadConn{Conn: x, reading: make(chan struct{})}, clk: clk, took: handshake - time.Second/2}
	l := mustNewListener(&ListenerConfig{Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(clk)}}, Limits: ListenerLimits{HandshakeTimeout: handshake, FirstRecordTimeout: first},
		WrapPipe: WrapPipeFunc(func(context.Context, PipeIO, PipeHint) (PipeIO, error) {
			return PipeIO{R: half}, nil
		})})
	defer func() { _ = l.Close() }()
	arrival := clk.Now()
	due := arrival.Add(half.took + first)
	done := make(chan error, 1)
	go func() {
		done <- l.HandlePipe(t.Context(), PipeIO{R: &firstReadConn{Conn: x, reading: make(chan struct{})}}, PipeHint{})
	}()
	waitTestSignal(t, half.reading, "first read")
	if !half.deadline.Equal(arrival.Add(handshake)) || atDeadline(clk, due) != 1 {
		t.Fatalf("handshake deadline %v, want %v, read timers %v, want %v", half.deadline, arrival.Add(handshake), clk.Deadlines(), due)
	}
	clk.AdvanceTo(due)
	if err := <-done; !errors.Is(err, errTimedOut) {
		t.Fatal(err)
	}
}

type activeHalf struct {
	net.Conn
	started  chan struct{} // closed by the only expected call
	calls    int
	deadline time.Time
}

func (h *activeHalf) HandshakeContext(ctx context.Context) error {
	h.calls++
	h.deadline, _ = ctx.Deadline()
	if h.calls == 1 {
		close(h.started)
	}
	return nil
}

func TestAdmissionWaitsForBothHandshakes(t *testing.T) {
	for _, outcome := range []string{"complete", "failed", "timeout"} {
		t.Run(outcome, func(t *testing.T) {
			clk := timeshim.NewFake(time.Unix(1, 0))
			cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(clk)}}
			const handshake = 10 * time.Second
			l := mustNewListener(&ListenerConfig{Limits: ListenerLimits{HandshakeTimeout: handshake}, Config: cfg, Admission: &Admission{Peek: 1, PeekTimeout: time.Second,
				Decide: func(context.Context, CarrierInfo, []byte) Decision { t.Error("unexpected decision"); return Decision{} }}})
			defer func() { _ = l.Close() }()
			x, y := net.Pipe()
			defer func() { _ = y.Close() }()
			r := &activeHalf{Conn: x, started: make(chan struct{})}
			w := newEarlyExporterConn(x)
			done := make(chan error, 1)
			due := clk.Now().Add(handshake)
			go func() { done <- l.HandlePipe(t.Context(), PipeIO{R: r, W: w}, PipeHint{}) }()
			waitClockDeadline(t, clk, due)
			waitTestSignal(t, r.started, "active handshake")
			clk.Advance(3 * time.Second)
			switch outcome {
			case "complete":
				w.completeHandshake()
				peek := clk.Now().Add(time.Second)
				waitClockDeadline(t, clk, peek)
				clk.AdvanceTo(peek)
			case "failed":
				close(w.failed)
			case "timeout":
				clk.AdvanceTo(due)
			}
			if err := <-done; err == nil {
				t.Fatal("carrier accepted")
			}
			want := AdmissionStats{HandshakeFailed: 1}
			if outcome == "complete" {
				want = AdmissionStats{PeekTimedOut: 1}
			}
			if got := l.Stats().Admission; got != want || r.calls != 1 || !r.deadline.Equal(due) {
				t.Fatalf("admission %+v, active calls %d deadline %v", got, r.calls, r.deadline)
			}
		})
	}
}

func TestAdmissionEitherHalfCanFail(t *testing.T) {
	clk := timeshim.NewFake(time.Unix(1, 0))
	cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(clk)}}
	const handshake = 10 * time.Second
	l := mustNewListener(&ListenerConfig{Limits: ListenerLimits{HandshakeTimeout: handshake}, Config: cfg, Admission: &Admission{Peek: 1, PeekTimeout: time.Second,
		Decide: func(context.Context, CarrierInfo, []byte) Decision { t.Error("unexpected decision"); return Decision{} }}})
	defer func() { _ = l.Close() }()
	x, y := net.Pipe()
	defer func() { _ = y.Close() }()
	r, w := newEarlyExporterConn(x), newEarlyExporterConn(x)
	done := make(chan error, 1)
	go func() { done <- l.HandlePipe(t.Context(), PipeIO{R: r, W: w}, PipeHint{}) }()
	waitClockDeadline(t, clk, clk.Now().Add(handshake))
	clk.Advance(2 * time.Second)
	close(r.failed) // the write half never completes
	if err := <-done; err == nil || l.Stats().Admission != (AdmissionStats{HandshakeFailed: 1}) {
		t.Fatalf("carrier error %v, stats %+v", err, l.Stats())
	}
}

func TestSharedCarrierHasNoSessionClockBeforeClassification(t *testing.T) {
	// The first-record clock starts at outer readiness. There is no
	// session clock until the peer's first record identifies a bootstrap.
	const sessionTimeout = 10 * time.Second
	clk := timeshim.NewFake(time.Unix(1, 0))
	cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(clk)}}
	l := mustNewListener(&ListenerConfig{Limits: ListenerLimits{HandshakeTimeout: sessionTimeout, FirstRecordTimeout: 6 * time.Second}, Config: cfg,
		SessionConfig: func(context.Context, *SessionRequest) (*Config, error) {
			t.Error("selected session before classification")
			return &Config{}, nil
		}})
	defer func() { _ = l.Close() }()
	x, y := net.Pipe()
	defer func() { _ = y.Close() }()
	r := &firstReadConn{Conn: x, reading: make(chan struct{})}
	h := newEarlyExporterConn(r)
	done := make(chan error, 1)
	go func() { done <- l.HandlePipe(t.Context(), NetPipe(h), PipeHint{}) }()
	// A full parameters write can complete before the input gate opens.
	readParamsRecord(t, y)
	clk.Advance(3 * time.Second)
	h.completeHandshake()
	waitTestSignal(t, r.reading, "post-handshake read")
	if atDeadline(clk, clk.Now().Add(sessionTimeout)) != 0 || atDeadline(clk, clk.Now().Add(6*time.Second)) != 1 {
		t.Fatalf("session and first record timers %v", clk.Deadlines())
	}
	_ = y.Close()
	if err := <-done; err == nil {
		t.Fatal("accepted empty input")
	}
}

func TestPresentationCloseSharesWriterDeadline(t *testing.T) {
	e := newFakeEnv(t, nil, 3*time.Second)
	waitClockDeadline(t, e.clk, e.clk.Now().Add(3*time.Second))
	// No peer read: the parameter write blocks. Advance must return
	// before the writer can stop and before the next deadline fires.
	e.clk.Advance(3 * time.Second)
	due := e.clk.Now().Add(time.Second)
	waitClockDeadline(t, e.clk, due)
	e.clk.AdvanceTo(due)
	e.ended(t)
	if got := e.lst.Stats().TimedOut; got != 1 {
		t.Fatalf("timeouts %d", got)
	}
}
