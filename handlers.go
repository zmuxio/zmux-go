package zmux

import (
	"net"

	"github.com/zmuxio/zmux-go/internal/core"
)

type streamHandler struct {
	call           func(*handle)
	limit, running int
}

type connHandlers struct {
	event                          func(Event)
	bidi, uni                      streamHandler
	eventsRegistered, eventRunning bool
}

func (h *connHandlers) stream(bidi bool) *streamHandler {
	if bidi {
		return &h.bidi
	}
	return &h.uni
}

func (c *Conn) handlersLocked() *connHandlers {
	if c.handlers == nil {
		c.handlers = new(connHandlers)
	}
	return c.handlers
}

// HandleStreams assigns queued and future peer bidirectional streams to f in
// accept order, including queued streams during a peer close. Each call
// runs in its own goroutine, with at most maxConcurrent
// calls outstanding. The callback owns its stream and may retain it after return. A panic cancels
// both directions with StreamCancelled. Registration is permanent and excludes
// AcceptBi. Repeated registration and blocked or later AcceptBi calls
// return ErrHandlerRegistered. Wait does not wait for callbacks.
func (c *Conn) HandleStreams(f func(*Stream), maxConcurrent int) error {
	if !c.ok() {
		return net.ErrClosed
	}
	if f == nil {
		return configError("HandleStreams needs a function")
	}
	if maxConcurrent < 1 {
		return configError("maxConcurrent=%d: use at least 1", maxConcurrent)
	}
	return c.registerStreams(true, maxConcurrent, func(h *handle) {
		st := newStream(h)
		if hostCall(c.cfg.Logger, "HandleStreams", func() error { f(st); return nil }) != nil {
			st.Stop(StreamCancelled)
			st.Reset(StreamCancelled)
		}
	})
}

// HandleUniStreams is HandleStreams for incoming unidirectional streams. It
// activates staged uni credit as AcceptUni does and excludes that method.
// A panic cancels the read direction with StreamCancelled.
func (c *Conn) HandleUniStreams(f func(*ReceiveStream), maxConcurrent int) error {
	if !c.ok() {
		return net.ErrClosed
	}
	if f == nil {
		return configError("HandleUniStreams needs a function")
	}
	if maxConcurrent < 1 {
		return configError("maxConcurrent=%d: use at least 1", maxConcurrent)
	}
	return c.registerStreams(false, maxConcurrent, func(h *handle) {
		st := newReceiveStream(h)
		if hostCall(c.cfg.Logger, "HandleUniStreams", func() error { f(st); return nil }) != nil {
			st.Stop(StreamCancelled)
		}
	})
}

func (c *Conn) registerStreams(bidi bool, limit int, call func(*handle)) error {
	return lockedError(c, func() error {
		if c.handlers != nil && c.handlers.stream(bidi).limit != 0 {
			return ErrHandlerRegistered
		}
		if c.closing || c.ending != nil || c.s.State() >= core.StateClosing && !c.s.HasAccept(bidi) {
			return c.errLocked()
		}
		h := c.handlersLocked().stream(bidi)
		h.call, h.limit = call, limit
		c.s.WakeAcceptWaiters(bidi)
		return nil
	})
}

func (c *Conn) collectStreamsLocked() (work []func()) {
	for _, bidi := range [...]bool{true, false} {
		h := c.handlers.stream(bidi)
		for h.running < h.limit {
			st, ok := c.s.TryAccept(bidi)
			if !ok {
				break
			}
			handle, call := c.newHandle(st), h.call
			h.running++
			work = append(work, func() {
				defer c.locked(func() { h.running-- })
				call(handle)
			})
		}
	}
	return work
}

// HandleEvents exclusively consumes NextEvent's keyed queue. It calls f
// serially, removing one event immediately before each call. A panic consumes
// that event and delivery continues. After close, buffered events can still be
// claimed and drained. Once the frozen queue is empty, a first registration
// returns the terminal error. Repeated registration and blocked or later NextEvent
// calls return ErrHandlerRegistered. Wait does not wait for f.
func (c *Conn) HandleEvents(f func(Event)) error {
	if !c.ok() {
		return net.ErrClosed
	}
	if f == nil {
		return configError("HandleEvents needs a function")
	}
	return lockedError(c, func() error {
		if c.handlers != nil && c.handlers.eventsRegistered {
			return ErrHandlerRegistered
		}
		if c.events.frozen && c.events.head == nil && len(c.events.held) == 0 {
			return c.errLocked()
		}
		h := c.handlersLocked()
		h.event, h.eventsRegistered = f, true
		c.s.EnablePathAdvice()
		return nil
	})
}

// StopEvents unregisters HandleEvents and releases the advice subscription
// established by NextEvent. A dispatched callback may finish, and the keyed
// queue remains available. A new NextEvent or HandleEvents call subscribes again.
// An independently configured tracer keeps receiving advice.
func (c *Conn) StopEvents() error {
	if !c.ok() {
		return net.ErrClosed
	}
	return lockedError(c, func() error {
		c.events.pollAdvice = false
		if h := c.handlers; h != nil {
			h.event, h.eventsRegistered = nil, false
		}
		if c.cfg.Tracer == nil || c.cfg.Tracer.Event == nil {
			c.s.DisablePathAdvice()
		}
		return nil
	})
}

func (c *Conn) prepareEventsLocked() bool {
	h := c.handlers
	if h == nil || h.event == nil {
		return false
	}
	if c.events.head == nil {
		if c.events.frozen && len(c.events.held) == 0 {
			h.event = nil
		}
		return false
	}
	if h.eventRunning {
		return false
	}
	h.eventRunning = true
	return true
}

func (c *Conn) deliverEvents() {
	// Goexit in a callback also returns the worker slot. The unlock checks
	// the queue again while deciding whether to start a successor.
	defer c.locked(func() { c.handlers.eventRunning = false })
	for {
		var f func(Event)
		var ev Event
		ok := lockedValue(c, func() bool {
			f = c.handlers.event
			if f == nil {
				return false
			}
			var ok bool
			ev, ok = c.events.pop()
			return ok
		})
		if !ok {
			return
		}
		_ = hostCall(c.cfg.Logger, "HandleEvents", func() error { f(ev); return nil })
	}
}
