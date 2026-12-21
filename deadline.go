package zmux

import (
	"sync/atomic"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
)

// Each direction has one indexed entry, updated and removed under sessMu.
// The low bit of the generation marks expiry. helpers.Splice can inspect that bit
// outside the lock. A delayed wake is only a hint to reread the current
// generation, never a verdict about an earlier one.
type streamDeadline struct {
	entry core.Deadline[*handle]
	state atomic.Uint64
}
type deadlines struct{ r, w streamDeadline }

func (h *handle) ReadDeadlinePassed() bool {
	d := h.dl.Load()
	return d != nil && d.r.state.Load()&1 != 0
}
func (h *handle) WriteDeadlinePassed() bool {
	d := h.dl.Load()
	return d != nil && d.w.state.Load()&1 != 0
}

func (h *handle) setDeadline(read, write bool, t time.Time) {
	c := h.c
	c.locked(func() {
		r, w := h.st.AppDirections()
		read, write = read && r, write && w
		if c.closing || !read && !write {
			return
		}
		d := h.dl.Load()
		if d == nil {
			if t.IsZero() {
				return
			}
			d = new(deadlines)
			d.r.entry.Value, d.w.entry.Value = h, h
			h.dl.Store(d)
		}
		at := core.Never
		if !t.IsZero() {
			at = core.Time(t.Sub(c.clk.base))
		}
		set := func(x *streamDeadline) {
			gen := (x.state.Load() >> 1) + 1
			x.state.Store(gen << 1)
			c.streamTimers.Set(&x.entry, at)
		}
		if read {
			set(&d.r)
		}
		if write {
			set(&d.w)
		}
		if now := c.clk.now(); at <= now {
			c.timeoutLocked(now)
		}
	})
}

func (h *handle) cancelReleasedDeadlines(read, write bool) {
	if d := h.dl.Load(); d != nil {
		if !read {
			h.c.streamTimers.Cancel(&d.r.entry)
		}
		if !write {
			h.c.streamTimers.Cancel(&d.w.entry)
		}
	}
}

// A due entry can move or disappear while announced input drains. Pop
// only at verdict time, so the queue supplies the current generation.
func (c *Conn) expireStreamsLocked(now core.Time) {
	for {
		e := c.streamTimers.PopDue(now)
		if e == nil {
			return
		}
		h := e.Value
		d := h.dl.Load()
		if e == &d.r.entry {
			d.r.state.Or(1)
			c.s.WakeSignal(&h.rsig)
			c.s.WakeSignal(h.dsig)
		} else {
			d.w.state.Or(1)
			c.s.WakeSignal(&h.wsig)
		}
	}
}

func (c *Conn) applyTimeoutLocked(now core.Time) {
	if now >= c.coreTimerAt {
		c.s.HandleTimeout(now)
	}
	c.expireStreamsLocked(now)
}

// Input already read is applied before any verdict.
func (c *Conn) timeoutLocked(now core.Time) {
	switch {
	case c.timerOwed:
		c.nextCore = true
	case c.deferVerdictsLocked(now >= c.coreTimerAt && c.s.InputTimeoutDue(now)):
		c.owedCore = true
	default:
		c.applyTimeoutLocked(now)
	}
}
