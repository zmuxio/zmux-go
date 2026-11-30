package zmux

import (
	"testing"
	"time"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go/internal/core"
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

// TestDeadlineAtTarget checks the net.Conn deadline: a passed deadline closes
// at once and a future one closes on the advance that reaches it exactly.
func TestDeadlineAtTarget(t *testing.T) {
	fake := timeshim.NewFake(time.Unix(1000, 0))
	var d deadline
	at := fake.Now().Add(time.Second)
	d.set(at, fake)
	ch := d.wait()
	fake.AdvanceTo(at.Add(-time.Nanosecond))
	select {
	case <-ch:
		t.Fatal("closed before the deadline")
	default:
	}
	fake.AdvanceTo(at)
	select {
	case <-ch:
	default:
		t.Fatal("not closed at the deadline")
	}
	d.set(at, fake)
	select {
	case <-d.wait():
	default:
		t.Fatal("passed deadline not closed at once")
	}
}
