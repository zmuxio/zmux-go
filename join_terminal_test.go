package zmux

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/core"
)

// A ready channel is a wakeup. Neither the wakeup selected nor a late
// timeout callback can override the setup's cancellation and deadline.
func TestParameterWriteWaitVerdict(t *testing.T) {
	for _, cancelled := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			clk := &skewClock{Fake: timeshim.NewFake(time.Time{})}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			w := &parameterWrite{done: make(chan struct{}), err: io.ErrClosedPipe}
			due := clk.Now().Add(time.Second)
			done := make(chan error, 1)
			go func() { done <- w.wait(ctx, clk, due) }()
			synctest.Wait()
			clk.skew.Store(int64(time.Second))
			want := errTimedOut
			if cancelled {
				cancel()
				want = context.Canceled
			}
			close(w.done)
			if got := <-done; !errors.Is(got, want) {
				t.Errorf("result %v, want %v", got, want)
			}
		})
	}
}

func TestJoinPendingLocatorCancelled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newMemMPEnv(t, mpConfig(), mpConfig())
		rejected := make(chan string, 1)
		l := mustNewListener(&ListenerConfig{Config: mpConfig(), OnReject: func(i RejectInfo) RejectAction {
			rejected <- i.Reason
			return RejectClose
		}})
		defer func() { _ = l.Close() }()
		var locator string
		e.client.peek(func() { p, _ := e.client.s.PeerParams(); locator = string(p.Locator) })
		pending := l.registry.presented(locator)
		defer pending.drop()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		x, y := net.Pipe()
		done, added := make(chan error, 1), make(chan error, 1)
		go func() { done <- l.HandlePipe(ctx, NetPipe(y), PipeHint{}) }()
		go func() { _, err := e.client.AddPipe(t.Context(), NetPipe(x), PipeOptions{}); added <- err }()
		synctest.Wait()
		if l.st.pendingJoins.Load() != 1 {
			t.Fatal("not waiting for a pending locator")
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("cancelled Join returned %v", err)
		}
		if err := <-added; err == nil {
			t.Error("Join succeeded")
		}
		if l.st.pendingJoins.Load() != 0 || l.Stats().Rejected != 1 || len(rejected) != 0 {
			t.Errorf("pending %d, stats %+v, callbacks %d", l.st.pendingJoins.Load(), l.Stats(), len(rejected))
		}
		checkPendingEmpty(t, l)
	})
}

type joinFailureConn struct {
	net.Conn
	reply bool
	wrote bool
	err   error
}

func (f *joinFailureConn) Write(p []byte) (int, error) {
	if cls, _ := core.Classify(p, MaxRecordSize); cls == core.ClassSession {
		return f.Conn.Write(p)
	}
	if f.reply {
		return 0, f.err
	}
	f.wrote = true
	return f.Conn.Write(p)
}
func (f *joinFailureConn) Read(p []byte) (int, error) {
	if f.wrote {
		return 0, f.err
	}
	return f.Conn.Read(p)
}

func TestAuthorizedJoinCarrierFailure(t *testing.T) {
	for _, phase := range []string{"reply", "confirm"} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				reports := make(chan error, 2)
				rejected := make(chan string, 1)
				cfg := mpConfig()
				cfg.Hooks.JoinReport = func(_ *Conn, r JoinReport) { reports <- r.Err }
				e := newMemMPEnvOn(t, mpConfig(), &ListenerConfig{Config: cfg, OnReject: func(i RejectInfo) RejectAction {
					rejected <- i.Reason
					return RejectClose
				}})
				e.lst.Drain("")
				x, y := net.Pipe()
				failure := errors.New("carrier failed during Join")
				p := NetPipe(&joinFailureConn{Conn: y, reply: phase == "reply", err: failure})
				done := make(chan error, 1)
				go func() { done <- e.lst.HandlePipe(t.Context(), p, PipeHint{}) }()
				_, _ = e.client.AddPipe(t.Context(), NetPipe(x), PipeOptions{})
				got := <-done
				synctest.Wait()
				if len(reports) != 1 {
					t.Fatalf("got %d reports", len(reports))
				}
				report := <-reports
				if !errors.Is(got, failure) || !errors.Is(report, failure) || errors.Is(report, ErrJoinRefused) || len(rejected) != 0 {
					t.Errorf("HandlePipe %v, JoinReport %v, callbacks %d", got, report, len(rejected))
				}
				if st := e.lst.Stats(); st.Rejected != 1 || st.Refused != 0 || st.Joins != 0 || st.TimedOut != 0 {
					t.Errorf("stats %+v", st)
				}
				checkPendingEmpty(t, e.lst)
			})
		})
	}
}

// preparePipe samples the carrier after ReadConfirm and before publication.
type delayedAttachConn struct {
	net.Conn
	expire func()
}

func (c *delayedAttachConn) CarrierSampler() *carrierstats.Sampler {
	c.expire()
	return nil
}

func TestAcceptedConfirmBeforeAttachment(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := timeshim.NewFake(time.Now())
		due := clk.Now().Add(time.Second)
		cfg := mpConfig()
		cfg.Runtime.ClockDomain = NewClockDomain(clk)
		cfg.Timeouts.JoinTimeout = time.Second
		e := newMemMPEnv(t, mpConfig(), cfg)
		cleanupFakeMPEnv(t, e, clk)
		x, y := net.Pipe()
		done := make(chan error, 1)
		go func() {
			done <- e.lst.HandlePipe(t.Context(), NetPipe(&delayedAttachConn{y, func() { clk.AdvanceTo(due) }}), PipeHint{})
		}()
		_, err := e.client.AddPipe(t.Context(), NetPipe(x), PipeOptions{})
		if got := <-done; got != nil || err != nil || clk.Now().Before(due) {
			t.Fatalf("handle %v, add %v, time %v", got, err, clk.Now())
		}
	})
}
