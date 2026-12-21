package zmux

import (
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/streamref"
)

// TestClockAfterFuncAt checks that session-time timers on an external clock
// are armed for the core time itself: advancing exactly to it fires, a passed
// time is due at once, and resetAt moves the target.
func TestClockAfterFuncAt(t *testing.T) {
	fake := timeshim.NewFake(time.Unix(1000, 0))
	clk := newClock(NewClockDomain(fake))
	at := clk.now().Add(core.Duration(time.Second))
	fired := 0
	tm := clk.afterFuncAt(at, func() { fired++ })
	fake.AdvanceTo(clk.wall(at))
	if fired != 1 {
		t.Fatalf("fired %d times at the target, want 1", fired)
	}
	clk.resetAt(tm, at) // passed: due at once
	fake.Advance(0)
	if fired != 2 {
		t.Fatalf("passed target fired %d times, want 2", fired)
	}
	next := clk.now().Add(core.Duration(time.Minute))
	clk.resetAt(tm, next)
	fake.AdvanceTo(clk.wall(next).Add(-time.Nanosecond))
	if fired != 2 {
		t.Fatal("fired before the reset target")
	}
	fake.AdvanceTo(clk.wall(next))
	if fired != 3 {
		t.Fatalf("reset target fired %d times, want 3", fired)
	}
	never := clk.afterFuncAt(core.Never, func() { t.Error("Never fired") })
	fake.Advance(24 * time.Hour)
	if !never.Stop() {
		t.Error("Never timer not pending")
	}
}

// TestDeadlineAtTarget checks both directions, moving and clearing an
// armed entry, and the absence of per-deadline notification channels.
func TestDeadlineAtTarget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fake := timeshim.NewFake(time.Unix(1000, 0))
		cfg := fpConfig()
		cfg.Runtime.ClockDomain = NewClockDomain(fake)
		a, b := net.Pipe()
		c, _ := pair(t, a, b, cfg, cfg)
		st, err := c.OpenBi(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer st.Stop(0)
		defer st.Reset(0)
		at := fake.Now().Add(time.Second)
		synctest.Wait()
		_ = st.SetDeadline(at)
		_ = st.SetWriteDeadline(at.Add(time.Second))
		h := streamref.Get(st)
		fake.AdvanceTo(at.Add(-time.Nanosecond))
		synctest.Wait() // Earlier ACK timers can publish input for this session.
		if h.ReadDeadlinePassed() {
			t.Fatal("early read expiry")
		}
		fake.AdvanceTo(at)
		synctest.Wait() // Apply already announced input before observing expiry.
		if !h.ReadDeadlinePassed() || h.WriteDeadlinePassed() {
			t.Fatal("wrong expiry at target")
		}
		_ = st.SetDeadline(time.Time{})
		fake.Advance(time.Second)
		if h.ReadDeadlinePassed() || h.WriteDeadlinePassed() {
			t.Fatal("stale expiry")
		}
		synctest.Wait()
		slot := c.announceInput()
		_ = st.SetDeadline(at)
		if h.ReadDeadlinePassed() || h.WriteDeadlinePassed() {
			t.Fatal("expiry ran ahead of announced input")
		}
		_ = st.SetReadDeadline(time.Time{})
		_ = st.SetWriteDeadline(fake.Now().Add(time.Second))
		c.locked(func() { c.inputAppliedLocked(slot) })
		if h.ReadDeadlinePassed() || h.WriteDeadlinePassed() {
			t.Fatal("deferred expiry used a stale generation")
		}
		_ = st.SetDeadline(at)
		if !h.ReadDeadlinePassed() || !h.WriteDeadlinePassed() {
			t.Fatal("passed deadline did not fire")
		}
		c.peek(func() {
			if h.rsig.C != nil || h.wsig.C != nil || c.streamTimers.Next() != core.Never {
				t.Error("deadline resources still live")
			}
		})
		due := fake.Now().Add(time.Hour)
		_ = st.SetDeadline(due)
		st.Stop(0)
		_ = st.SetReadDeadline(at)
		c.peek(func() {
			if h.ReadDeadlinePassed() || c.streamTimers.Next() == core.Never {
				t.Error("read cancel affected wrong direction")
			}
		})
		st.Reset(0)
		c.peek(func() {
			if c.streamTimers.Next() != core.Never {
				t.Error("cancel left an armed deadline")
			}
		})
	})
}
