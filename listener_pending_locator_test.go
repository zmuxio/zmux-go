package zmux

import (
	"context"
	"errors"
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/djylb/timeshim"
)

// heldRead holds a carrier's reads until release: the listener has sent
// its parameters on it but has not read the first record. fail makes the
// held read fail instead.
type heldRead struct {
	net.Conn
	release chan struct{}
	fail    bool
}

func (h *heldRead) Read(p []byte) (int, error) {
	<-h.release
	if h.fail {
		return 0, errors.New("dropped")
	}
	return h.Conn.Read(p)
}

// pendingEnv starts a client session on a listener carrier whose first
// record the listener has not read yet: the client established from the
// listener's early parameters, which carry the Locator.
func pendingEnv(t *testing.T, lc ListenerConfig, fail bool) (*Listener, *heldRead, func() (*Pipe, error)) {
	t.Helper()
	lc.Limits.FirstRecordTimeout = time.Hour
	l := mustNewListener(&lc)
	t.Cleanup(func() { _ = l.Close() })
	ctx := t.Context()
	a, b := tcpPair(t)
	h := &heldRead{Conn: b, release: make(chan struct{}), fail: fail}
	go func() { _ = l.HandlePipe(ctx, NetPipe(h), PipeHint{}) }()
	ccfg := mpConfig() // the client's own clock and timeouts
	ccfg.Timeouts.HandshakeTimeout = time.Minute
	c, err := Start(ctx, NetPipe(a), RoleClient, ccfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	join := func() (*Pipe, error) {
		x, y := tcpPair(t)
		go func() { _ = l.HandlePipe(ctx, NetPipe(y), PipeHint{}) }()
		return c.AddPipe(ctx, NetPipe(x), PipeOptions{})
	}
	return l, h, join
}

// A join naming a Locator the listener presented but has not registered
// yet (its session's first record unread) waits for the registration and
// then succeeds (SPEC.md Section 6.1, after rule 4).
func TestJoinWaitsForPresentedLocator(t *testing.T) {
	l, h, join := pendingEnv(t, ListenerConfig{Config: mpConfig(), Limits: ListenerLimits{HandshakeTimeout: time.Minute}}, false)
	res := make(chan error, 1)
	go func() { _, err := join(); res <- err }()
	waitPendingJoin(t, l)
	close(h.release)
	select {
	case err := <-res:
		if err != nil {
			t.Fatalf("join: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("join did not complete")
	}
}

// A presentation dropped (the first record never arrives) refuses the
// joins that wait for it at once, not at their handshake timeout.
func TestJoinRefusedWhenPresentationDropped(t *testing.T) {
	l, h, join := pendingEnv(t, ListenerConfig{Config: mpConfig(), Limits: ListenerLimits{HandshakeTimeout: time.Minute}}, true)
	res := make(chan error, 1)
	go func() { _, err := join(); res <- err }()
	waitPendingJoin(t, l)
	close(h.release)
	select {
	case err := <-res:
		if err == nil {
			t.Fatal("a join of a dropped presentation succeeded")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("join not refused promptly")
	}
}

// A pending Locator consumes the listener's PendingJoinTimeout, independent
// of the much longer handshake timeout and of the session's JoinTimeout.
func TestJoinPendingLocatorTimesOut(t *testing.T) {
	clk := timeshim.NewFake(time.Unix(1, 0))
	cfg := mpConfig()
	cfg.Runtime.ClockDomain = NewClockDomain(clk)
	cfg.Timeouts.JoinTimeout = time.Minute
	const pending = 3 * time.Second
	l, h, join := pendingEnv(t, ListenerConfig{Config: cfg, Limits: ListenerLimits{HandshakeTimeout: 30 * time.Second, PendingJoinTimeout: pending}}, false)
	defer close(h.release)
	due := clk.Now().Add(pending) // the waiting join's deadline
	res := make(chan error, 1)
	go func() { _, err := join(); res <- err }()
	waitPendingJoin(t, l)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := clk.WaitDeadline(ctx, due); err != nil {
		t.Fatalf("the join's timer is not armed: %v", err)
	}
	armed := atDeadline(clk, due)
	clk.Advance(pending - time.Nanosecond)
	// The tick is taken: the timers due by then ran within Advance (some
	// re-arm to the same deadline), and the join's is still pending at its
	// deadline, its wait not ended.
	if n := atDeadline(clk, due); n < armed || l.st.pendingJoins.Load() != 1 {
		t.Fatalf("after the tick: %d timers at the join's deadline (want at least %d), %d joins waiting", n, armed, l.st.pendingJoins.Load())
	}
	select {
	case err := <-res:
		t.Fatalf("join ended before its join timeout: %v", err)
	default:
	}
	clk.Advance(time.Nanosecond)
	select {
	case err := <-res:
		if err == nil {
			t.Fatal("a join of an unconfirmed presentation succeeded")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("join did not fail at its join timeout")
	}
}

// A late publication leaves only the unspent Join budget for authorization.
func TestJoinDeadlineSurvivesPublication(t *testing.T) {
	clk := timeshim.NewFake(time.Unix(1, 0))
	cfg := mpConfig()
	cfg.Runtime.ClockDomain = NewClockDomain(clk)
	const pending = 3 * time.Second
	authorized := make(chan time.Time, 1)
	cfg.Multipath.AuthorizeJoin = func(ctx context.Context, _ JoinAuthorization) (JoinVerdict, error) {
		due, _ := ctx.Deadline()
		authorized <- due
		<-ctx.Done()
		return JoinDeny, ctx.Err()
	}
	l, h, join := pendingEnv(t, ListenerConfig{Config: cfg, Limits: ListenerLimits{PendingJoinTimeout: pending}}, false)
	due := clk.Now().Add(pending)
	result := make(chan error, 1)
	go func() { _, err := join(); result <- err }()
	waitPendingJoin(t, l)
	clk.Advance(2 * time.Second)
	close(h.release)
	select {
	case got := <-authorized:
		if !got.Equal(due) {
			t.Errorf("authorization deadline %v, want %v", got, due)
		}
		clk.AdvanceTo(got)
	case err := <-result:
		t.Fatalf("join ended before authorization: %v", err)
	}
	if err := <-result; err == nil {
		t.Fatal("join survived the deadline")
	}
}

// waitPendingJoin waits until a join waits for a presented Locator.
func waitPendingJoin(t *testing.T, l *Listener) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for l.st.pendingJoins.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("no join waits for the presented Locator")
		}
		runtime.Gosched()
	}
}

// atDeadline counts clk's pending timers due at t.
func atDeadline(clk *timeshim.Fake, t time.Time) int {
	n := 0
	for _, d := range clk.Deadlines() {
		if d.Equal(t) {
			n++
		}
	}
	return n
}
