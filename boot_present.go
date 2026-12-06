package zmux

import (
	"context"
	"time"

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

// awaitBoot waits, within bound in the process's own time, until done
// holds under the session lock; false when the bound passed or the session
// ended first.
func (c *Conn) awaitBoot(bound time.Duration, done func() bool) bool {
	t := time.NewTimer(bound)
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

// stopBootWriter stops the bootstrap writer and waits, within bound, until
// it released the carrier's sending half.
func (c *Conn) stopBootWriter(bound time.Duration) bool {
	var wdone chan struct{}
	c.peek(func() {
		pd := c.pipes[0]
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
	t := time.NewTimer(bound)
	defer t.Stop()
	select {
	case <-wdone:
		return true
	case <-t.C:
		return false
	}
}

// discardBoot ends a presented session whose carrier is not its own: once
// its parameters record is out (bound), the writer stops, the carrier is
// detached untouched, and the session ends at once, releasing its budget
// and its shaper. It reports false when the record or the writer did not
// finish within bound: the carrier is then unusable.
func (c *Conn) discardBoot(bound time.Duration) bool {
	ok := c.awaitBoot(bound, func() bool {
		return c.s.BootParamsWritten() || c.s.State() >= core.StateClosing
	})
	ok = c.stopBootWriter(bound) && ok
	c.locked(func() {
		c.detachBootLocked()
		c.s.SetNow(c.clk.now())
		c.s.Discard()
	})
	return ok
}

// detachBootLocked forgets the bootstrap pipe without closing its carrier.
func (c *Conn) detachBootLocked() {
	pd := c.pipes[0]
	if pd == nil {
		return
	}
	pd.wstop = true
	pd.writer.wake.FireLocked()
	pd.endChannel()
	if pd.accountSegment != nil {
		pd.accountSegment.retire()
	}
	delete(c.pipes, 0)
}

// closeUnstarted lets the bootstrap writer finish its parameters, then
// hand off CONNECTION_CLOSE before releasing the carrier: NO_ERROR, or the
// refusal of a layer that carried the parameters (refuse non-nil). It is
// the one writer of an unstarted session's close.
func (c *Conn) closeUnstarted(p PipeIO, readDone <-chan struct{}, refuse *carrierio.UnstartedCloseError) {
	bound := min(c.cfg.handshakeTimeout(), time.Duration(core.CloseLimit))
	deadline := time.Now().Add(bound)
	var params bool
	c.awaitBoot(bound, func() bool {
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
		sent = c.awaitBoot(time.Until(deadline), c.s.CloseHandedOff)
	}
	stopped := c.stopBootWriter(time.Until(deadline))
	var half *halfCloser
	c.locked(func() {
		if pd := c.pipes[0]; pd != nil {
			half = pd.hc
		}
		c.detachBootLocked()
		c.s.SetNow(c.clk.now())
		c.s.Discard()
	})
	if sent && stopped && half != nil {
		drainPresentation(p, half, readDone)
	} else {
		closePipe(p)
	}
}

// drainPresentation keeps the receiving half alive after the final write
// so a TCP close with unread data cannot reset away the close record.
func drainPresentation(p PipeIO, half *halfCloser, readDone <-chan struct{}) {
	ctx, cancel := context.WithTimeout(context.Background(), carrierio.Linger(0))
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
