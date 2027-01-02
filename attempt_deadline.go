package zmux

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go/internal/core"
)

// attemptDeadline is shared by the opener, Join and the confirmation fence.
// The session owner writes the deadline and publishes its terminal state.
type attemptDeadline struct {
	values context.Context
	cancel context.CancelCauseFunc
	done   chan struct{}
	at     atomic.Pointer[time.Time]
	err    error // published by closing done
}

func newAttemptDeadline(parent context.Context, deadline time.Time) *attemptDeadline {
	values, cancel := context.WithCancelCause(context.WithoutCancel(parent))
	ctx := &attemptDeadline{values: values, cancel: cancel, done: make(chan struct{})}
	ctx.at.Store(&deadline)
	return ctx
}

func (ctx *attemptDeadline) Deadline() (time.Time, bool) { return *ctx.at.Load(), true }
func (ctx *attemptDeadline) Done() <-chan struct{}       { return ctx.done }
func (ctx *attemptDeadline) Value(key any) any           { return ctx.values.Value(key) }

func (ctx *attemptDeadline) Err() error {
	select {
	case <-ctx.done:
		return ctx.err
	default:
		return nil
	}
}

// AfterFunc propagates Err to context children after the cause is published.
func (ctx *attemptDeadline) AfterFunc(f func()) func() bool {
	return context.AfterFunc(ctx.values, func() {
		<-ctx.done
		f()
	})
}

func (ctx *attemptDeadline) end(err error) {
	ctx.err = err
	ctx.cancel(err)
	close(ctx.done)
}

func boundedAttemptDeadline(ctx context.Context, origin, reservedAt time.Time, timeout time.Duration) time.Time {
	const latest = core.Never - 1
	end := core.Time(reservedAt.Sub(origin)).Add(core.Duration(timeout))
	deadline := origin.Add(time.Duration(min(end, latest)))
	if caller, ok := ctx.Deadline(); ok {
		deadline = earlierDeadline(deadline, caller)
	}
	return deadline
}

func (c *Conn) attemptDeadlineLocked(tx *CapacityChange, reservedAt time.Time) (time.Time, error) {
	now := c.clk.source().Now()
	due := boundedAttemptDeadline(tx.ctx, c.clk.base, reservedAt, tx.trialTimeout)
	if tx.cause != AttemptRecovery {
		due = earlierDeadline(due, tx.deadline)
	}
	if grace := c.s.RecoveryGraceDeadline(); grace != core.Never {
		due = earlierDeadline(due, c.clk.wall(grace.Add(-core.Duration(c.clk.domain.resolution()))))
	}
	if !due.After(now) {
		return time.Time{}, context.DeadlineExceeded
	}
	return due, nil
}

func (a *Attempt) deadlineAt() time.Time {
	deadline, _ := a.ctx.Deadline()
	return deadline
}

func (a *Attempt) armDeadlineLocked() {
	c := a.tx.c
	deadline := a.deadlineAt()
	if a.deadlineTimer != nil {
		a.deadlineTimer.Stop()
	}
	a.deadlineTimer = timeshim.AfterFuncAt(c.clk.source(), deadline, func() {
		c.locked(func() {
			if a.done || !a.deadlineAt().Equal(deadline) {
				return
			}
			// Early firing guard of the verdict's own timer.
			if c.clk.source().Now().Before(deadline) {
				a.armDeadlineLocked()
				return
			}
			// A confirmation already received is applied first.
			c.timerVerdictLocked(func() {
				if !a.done && a.deadlineAt().Equal(deadline) {
					a.finishLocked(ReasonDeadline, context.DeadlineExceeded, 0)
				}
			})
		})
	})
}

// armOverdueLocked has the controller told when the answer is overdue.
func (a *Attempt) armOverdueLocked(at time.Time) {
	c := a.tx.c
	if a.overdueTimer != nil {
		a.overdueTimer.Stop()
	}
	a.overdueAt = at
	a.overdueTimer = timeshim.AfterFuncAt(c.clk.source(), at, func() {
		c.locked(func() {
			if a.done || a.overdue || !a.overdueAt.Equal(at) {
				return
			}
			if c.clk.source().Now().Before(at) {
				a.armOverdueLocked(at)
				return
			}
			a.overdue = true
			a.observer.attemptOverdueLocked(a)
		})
	})
}

// An attempt can keep its earlier bound through any subsequent resume.
func (c *Conn) tightenAttemptDeadlinesLocked(grace core.Time) {
	if grace == core.Never {
		return
	}
	end := grace.Add(-core.Duration(c.clk.domain.resolution()))
	deadline := c.clk.wall(end)
	for _, tx := range c.activeChanges() {
		for _, a := range tx.attempts {
			if a == nil || a.done || !deadline.Before(a.deadlineAt()) {
				continue
			}
			a.ctx.at.Store(&deadline)
			// The Joins' own deadlines tighten too, due or not; when the
			// bound is already due, the re-armed timer fires at once and
			// its verdict, after input already read, ends the attempt.
			for _, attachment := range a.view.Attachments {
				if attachment.Pipe != UnassignedPipeID {
					c.s.TightenJoinDeadline(uint64(attachment.Pipe), end)
				}
			}
			a.armDeadlineLocked()
			if a.overdueTimer != nil && !a.overdue {
				a.armOverdueLocked(a.work.key.tighten(deadline))
			}
		}
	}
}

func earlierDeadline(d, limit time.Time) time.Time {
	if limit.Before(d) {
		return limit
	}
	return d
}
