//go:build zmux_interop

package zmux

import (
	"context"
	"errors"
	"io"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
)

// Stream data from the peer, the idle and stall detectors' evidence, sits in a
// reader when the clock jumps past the idle deadline: it is applied before
// the timer firing in that instant judges the deadline, and the session
// stays up. Not parallel: the reader hook is package-wide.
func TestTimerAppliesReceivedInputFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Each end has its own clock: only the client's jumps.
		edit := func(c *Config) {
			c.Timeouts.MaxIdleTimeout = time.Hour
			c.Scheduling.Liveness.KeepAlivePeriod = -1
		}
		clk, cc, _ := fakeConfigs(edit)
		sclk, sc, _ := fakeConfigs(edit)
		e := newMemMPEnv(t, cc, sc)
		cleanupFakeMPEnv(t, e, clk)
		t.Cleanup(func() { advanceClock(sclk, time.Hour) })
		advanceBoth(clk, sclk, 30*time.Minute)

		cs, err := e.client.TryOpenBi()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cs.Write([]byte("ping")); err != nil {
			t.Fatal(err)
		}
		advanceBoth(clk, sclk, time.Second)
		ss, err := e.server.AcceptBi(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadFull(ss, make([]byte, 4)); err != nil {
			t.Fatal(err)
		}
		advanceBoth(clk, sclk, time.Second) // the server's acknowledgement delay

		// Hold the client's read that completes the next record between
		// its arrival and its application. The carrier is a net.Pipe: the
		// record's first byte arrives in a read of its own.
		var armed atomic.Bool
		armed.Store(true)
		held, release := make(chan struct{}), make(chan struct{})
		hook := func(c *Conn, _ uint64, n int) {
			if c == e.client && n > 1 && armed.CompareAndSwap(true, false) {
				close(held)
				<-release
			}
		}
		testHookInputAnnounced.Store(&hook)
		defer testHookInputAnnounced.Store(nil)
		if _, err := ss.Write([]byte("pong")); err != nil {
			t.Fatal(err)
		}
		<-held
		synctest.Wait()

		// The clock jumps past the client's idle deadline while the reply
		// waits in the reader; the timer fires in that instant.
		clk.Advance(61 * time.Minute)
		synctest.Wait()
		close(release)
		synctest.Wait()
		if e.client.closingNow() {
			t.Fatalf("a verdict ran before the received reply: %v", e.client.closedErr())
		}
		// An unreachable stream is reset.
		runtime.KeepAlive(cs)
		runtime.KeepAlive(ss)
	})
}

// advanceBoth advances two ends' clocks in lockstep, a second at a time,
// so that neither sees the other stand still.
func advanceBoth(a, b *timeshim.Fake, d time.Duration) {
	for ; d > 0; d -= time.Second {
		step := min(d, time.Second)
		advanceClock(a, step)
		advanceClock(b, step)
	}
}

// Readers that keep announcing new input do not hold off a deferred
// verdict: a timer firing waits only for the input announced before it,
// each such reader passing the lock once.
func TestDeferredVerdictNotStarvedByNewInput(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		// Only the client's clock moves.
		edit := func(c *Config) {
			c.Timeouts.MaxIdleTimeout = time.Hour
			c.Scheduling.Liveness.KeepAlivePeriod = -1
		}
		clk, cc, _ := fakeConfigs(edit)
		sclk, sc, _ := fakeConfigs(edit)
		e := newMemMPEnv(t, cc, sc)
		cleanupFakeMPEnv(t, e, clk)
		t.Cleanup(func() { advanceClock(sclk, time.Hour) })
		c := e.client
		synctest.Wait()

		// Reader a holds input when the idle deadline fires.
		a := c.announceInput()
		clk.Advance(2 * time.Hour)
		synctest.Wait()
		if !lockedValue(c, func() bool { return c.timerOwed }) {
			t.Fatal("the due verdict did not wait for announced input")
		}
		// Readers a and b alternate, each announcing again before the
		// other applies; neither input is activity.
		b := c.announceInput()
		for pass := range 8 {
			c.locked(func() { c.inputAppliedLocked(a) })
			if pass == 0 && !c.closingNow() {
				t.Fatal("the verdict waited past the input announced before it")
			}
			a, b = b, c.announceInput()
		}
		c.locked(func() { c.inputAppliedLocked(a) })
		c.locked(func() { c.inputAppliedLocked(b) })
		if !errors.Is(c.closedErr(), ErrIdleTimeout) {
			t.Fatalf("ended with %v", c.closedErr())
		}
	})
}
