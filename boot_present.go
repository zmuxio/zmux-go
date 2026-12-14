package zmux

import (
	"context"
	"time"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go/internal/carrierio"
	"github.com/zmuxio/zmux-go/internal/core"
)

// The session a listener's bidirectional carrier would start is made
// before a byte of the carrier is read (SPEC.md Section 6.1 rule 4,
// Section 13.2 rule 7): its bootstrap writer sends the parameters record,
// the session's own first record (shaped like any), beside the read of the
// carrier's first record. A new session goes on with it (adoptBootLocked);
// a Join or a lane has the writer stopped and the session discarded
// (discardBoot); a carrier refused or abandoned gets CONNECTION_CLOSE with
// NO_ERROR after the parameters (closeUnstarted), a layer's refusal its
// refusal close.

// awaitBoot waits for done under the session lock, up to deadline or
// the end of the session.
func (c *Conn) awaitBoot(deadline time.Time, done func() bool) bool {
	t := timeshim.NewTimerAt(c.clk.source(), deadline)
	defer t.Stop()
	for {
		var ok bool
		var ch chan struct{}
		c.peek(func() {
			if ok = done(); ok {
				return
			}
			if c.bootWait == nil {
				c.bootWait = make(chan struct{})
			}
			ch = c.bootWait
		})
		if ok {
			return true
		}
		select {
		case <-ch:
		case <-c.done:
			return false
		case <-t.C:
			return false
		}
	}
}

// stopBootWriter stops the bootstrap writer and waits up to deadline
// for it to release the carrier's sending half.
func (c *Conn) stopBootWriter(deadline time.Time) bool {
	var wdone chan struct{}
	c.peek(func() {
		pd := c.pipes.get(0)
		if pd == nil {
			return
		}
		pd.wstop = true
		pd.writer.wake.FireLocked()
		if pd.writer.running {
			if pd.wdone == nil {
				pd.wdone = make(chan struct{})
			}
			wdone = pd.wdone
		}
	})
	if wdone == nil {
		return true
	}
	t := timeshim.NewTimerAt(c.clk.source(), deadline)
	defer t.Stop()
	select {
	case <-wdone:
		return true
	case <-t.C:
		return false
	}
}

// discardBoot ends a presented session whose carrier is not its own: once
// its parameters record is out, the writer stops, the carrier is
// detached untouched, and the session ends at once, releasing its budget
// and its shaper. It reports false when the record or the writer did not
// finish by the deadline: the carrier is then unusable.
func (c *Conn) discardBoot(deadline time.Time) bool {
	ok := c.awaitBoot(deadline, func() bool {
		return c.s.BootParamsWritten() || c.s.State() >= core.StateClosing
	})
	ok = c.stopBootWriter(deadline) && ok
	c.locked(func() {
		c.detachBootLocked()
		c.s.SetNow(c.clk.now())
		c.s.Discard()
	})
	return ok
}

// detachBootLocked forgets the bootstrap pipe without closing its carrier.
func (c *Conn) detachBootLocked() {
	pd := c.pipes.get(0)
	if pd == nil {
		return
	}
	pd.wstop = true
	pd.writer.wake.FireLocked()
	pd.endChannel()
	if pd.accountSegment != nil {
		pd.accountSegment.retire()
	}
	c.pipes.remove(0)
}

// closeUnstarted lets the bootstrap writer finish its parameters, then
// hand off CONNECTION_CLOSE before releasing the carrier: NO_ERROR, or the
// refusal of a layer that carried the parameters (refuse non-nil). It is
// the one writer of an unstarted session's close.
func (c *Conn) closeUnstarted(p PipeIO, readDone <-chan struct{}, refuse *carrierio.UnstartedCloseError) {
	bound := min(c.cfg.handshakeTimeout(), time.Duration(core.CloseLimit))
	deadline := c.clk.source().Now().Add(bound)
	var params bool
	c.awaitBoot(deadline, func() bool {
		params = c.s.BootParamsWritten()
		return !c.s.BootParamsPending()
	})
	sent := false
	if params {
		c.locked(func() {
			c.s.SetNow(c.clk.now())
			// A presenting bootstrap writes CONNECTION_CLOSE after its
			// parameters through the ordinary close path; the hold needs
			// no release for it.
			switch {
			case refuse == nil:
				c.s.CloseNoError()
			case refuse.App:
				c.s.Close(refuse.Code, []byte(refuse.Reason))
			default:
				c.s.Refuse("")
			}
		})
		sent = c.awaitBoot(deadline, c.s.CloseHandedOff)
	}
	stopped := c.stopBootWriter(deadline)
	var half *halfCloser
	c.locked(func() {
		if pd := c.pipes.get(0); pd != nil {
			half = pd.hc
		}
		c.detachBootLocked()
		c.s.SetNow(c.clk.now())
		c.s.Discard()
	})
	if sent && stopped && half != nil {
		drainPresentation(c.clk.source(), p, half, readDone)
	} else {
		closePipe(p)
	}
}

// drainPresentation keeps the receiving half alive after the final write
// so a TCP close with unread data cannot reset away the close record.
func drainPresentation(clk timeshim.Clock, p PipeIO, half *halfCloser, readDone <-chan struct{}) {
	ctx, cancel := timeshim.WithTimeout(context.Background(), clk, carrierio.Linger(0))
	defer cancel()
	defer closePipe(p)
	stop := interruptOnCancel(ctx, func() { closePipe(p) })
	defer stop()
	half.shutdownWrite()
	if readDone != nil {
		select {
		case <-readDone:
		case <-ctx.Done():
			return
		}
	}
	if p.Framing == FramingRecords {
		for {
			m, err := readMessage(p.R, MaxRecordSize)
			if err != nil {
				break
			}
			end := m.end
			m.Release()
			if end != nil {
				break
			}
		}
	} else {
		discard(p.R)
	}
}
