package zmux

import (
	"context"
	"net"

	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/wire"
)

// firstRTTResult lives on the attachment handle, including after retirement.
// The session lock serializes the first RTT with all terminal events.
type firstRTTResult struct {
	done chan struct{}
	err  error
	set  bool
}

func (r *firstRTTResult) resolve(err error) {
	if r.set {
		return
	}
	r.set, r.err = true, err
	if r.done != nil {
		close(r.done)
	}
}

func (r *firstRTTResult) end(cause error) {
	if cause == nil {
		cause = ErrPipeGone
	}
	r.resolve(cause)
}

func (c *Conn) endFirstRTTLocked() {
	e := c.s.Err()
	cause := sessionErr(e)
	if !c.aborted && e != nil && (e.Kind == core.CloseTransport || e.Kind == core.CloseApplication) &&
		e.Code == wire.NoError && e.Reason == "" {
		cause = nil
	}
	for _, pd := range c.pipes.all {
		pd.end.firstRTT.end(cause)
	}
}

// WaitFirstRTT waits for this attachment's first send-direction protocol
// RTT sample. Each call has its own cancellation. The attachment retains
// the first sample or terminal cause for subsequent calls. A session
// without PIPE_ACK never has a sample: the call fails at once with
// ErrNotNegotiated.
func (p *Pipe) WaitFirstRTT(ctx context.Context) error {
	if p == nil || p.c == nil {
		return net.ErrClosed
	}
	if p.end == goneEnd {
		return ErrPipeGone
	}
	r := &p.end.firstRTT
	var done <-chan struct{}
	var err error
	p.c.peek(func() {
		f := p.c.s.Features()
		acked := f.Acked()
		switch {
		case p.end.options().Direction == DirectionReceiveOnly:
			err = ErrPipeDirection
		case r.set:
			err = r.err
		case p.c.s.State() != core.StateEstablishing && !acked:
			err = ErrNotNegotiated
		default:
			if r.done == nil {
				r.done = make(chan struct{})
			}
			done = r.done
		}
	})
	if done == nil {
		return err
	}
	select {
	case <-done:
		return r.err
	case <-ctx.Done():
		p.c.peek(func() {
			err = ctx.Err()
			if r.set {
				err = r.err
			}
		})
		return err
	}
}
