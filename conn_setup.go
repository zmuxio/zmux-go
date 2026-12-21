package zmux

import (
	"context"
	"net"

	"github.com/zmuxio/zmux-go/internal/core"
)

// connSetup is what a session needs only while it is being set up: a
// listener session's registry ticket until publication, a responder's
// bootstrap activation hold until released, the shared parameters write
// until its terminal observation and the wake of setup waiters. The
// session drops it (Conn.setup nil) once nothing in it remains; a session
// that never had any of these never has one.
type connSetup struct {
	ticket *sessionTicket  // unpublished listener session; nil once published
	hold   *bootActive     // a responder's bootstrap hold for BeforeActive
	write  *parameterWrite // the shared parameters writer
	// wake is closed by the next unlock: a listener waits on it for the
	// bootstrap writer to send the final close during setup.
	wake chan struct{}
}

// bootActive holds a responder's bootstrap pipe for Config.Hooks.BeforeActive.
type bootActive struct {
	release           chan struct{}
	started, released bool
}

func (c *Conn) setupLocked() *connSetup {
	if c.setup == nil {
		c.setup = &connSetup{}
	}
	return c.setup
}

// releaseHold lets the bootstrap reader go on before BeforeActive starts,
// which then never does.
func (s *connSetup) releaseHold() {
	if s != nil && s.hold != nil && !s.hold.started {
		s.hold.releaseLocked()
	}
}

// releaseLocked lets the bootstrap reader go on, once.
func (b *bootActive) releaseLocked() {
	if !b.released {
		b.released = true
		close(b.release)
	}
}

// holdBootstrapLocked starts the activation hold of a responder's
// bootstrap pipe before its first record.
func (c *Conn) holdBootstrapLocked() {
	c.setupLocked().hold = &bootActive{release: make(chan struct{})}
	c.s.HoldBootstrap()
}

// setupDueLocked advances the setup at the end of a drive. Closing refuses
// publication, withdraws any unsubmitted offer and releases a hold whose
// BeforeActive has not started. Once the listener published the session
// (or without a listener), the bootstrap activation point starts
// BeforeActive.
func (c *Conn) setupDueLocked() {
	s := c.setup
	if c.s.State() >= core.StateClosing {
		s.ticket.reject()
		s.ticket = nil
		s.write.withdraw()
		s.releaseHold()
	} else if b := s.hold; b != nil && !b.started && s.ticket == nil && c.s.BootstrapActiveDue() {
		b.started = true
		c.startBeforeActive(b)
	}
	if s.ticket == nil && s.write == nil && s.wake == nil && (s.hold == nil || s.hold.released) {
		c.setup = nil
	}
}

// startBeforeActive calls BeforeActive for the bootstrap pipe and then
// releases its hold.
func (c *Conn) startBeforeActive(b *bootActive) {
	admitted := c.admitted
	go func() {
		err := c.beforeActive(ActivePoint{Admitted: admitted, Session: c.id, Bootstrap: true})
		c.locked(func() {
			c.s.SetNow(c.clk.now())
			if err != nil {
				c.s.FailActive(0, "BeforeActive: "+err.Error())
			} else {
				c.s.ReleaseActive(0)
			}
			b.releaseLocked()
		})
	}()
}

func (c *Conn) releaseSetupWakeLocked() {
	if s := c.setup; s != nil && s.wake != nil {
		close(s.wake)
		s.wake = nil
	}
}

// waitPublication waits for the listener to publish or refuse the
// session: a lane can find it before the bootstrap reached the backlog.
func (c *Conn) waitPublication(ctx context.Context) error {
	if c.lst == nil {
		return nil
	}
	var t *sessionTicket
	c.peek(func() {
		if c.setup != nil {
			t = c.setup.ticket
		}
	})
	if t == nil {
		return nil
	}
	switch v := t.wait(ctx, nil, c.lst.done, c.ctx.Done()); v.state {
	case ticketPublished:
		return nil
	case ticketPending:
	default:
		return v.err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-c.lst.done:
		return net.ErrClosed
	default:
	}
	return c.closedErr()
}
