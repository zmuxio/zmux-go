package zmux

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go/internal/core"
)

// setupPhase is the step of an inbound carrier's setup that the current
// deadline bounds. The classifier and the admission advance it; readers
// only ask for the deadline of the phase in force.
type setupPhase uint8

const (
	clockArrival   setupPhase = iota // outer handshake: the carrier bound, or an earlier pending peek
	clockAdmission                   // outer handshake complete, admission deciding: the peek bound
	clockFirst                       // first-record interval: ordinary transforms and classification
	clockHandshake                   // a transform's handshake, until it ends: the carrier bound
	clockPairing                     // split half waiting for its partner
	clockSelect                      // new session identified: selection and presentation
	clockEstablish                   // presented Establish session reading its first record
	clockJoin                        // a Join, until it is confirmed or refused
	clockTakeover                    // admission took the carrier: the carrier bound until handoff
)

// setupBound names the limit that sets a deadline, and so the error and
// statistic its expiry reports.
type setupBound uint8

const (
	boundNone setupBound = iota
	boundCarrier
	boundPeek
	boundFirst
	boundPairing
	boundHandshake
	boundJoin
)

// err is the error of a carrier whose first read expired at b.
func (b setupBound) err() error {
	if b == boundHandshake {
		return &HandshakeTimeoutError{}
	}
	return errTimedOut
}

// setupClock is the one source of an inbound carrier's setup deadlines.
// It fixes the listener limits on arrival, so every absolute deadline is
// known as soon as its origin is. Each phase has one origin. Every
// handshake phase (the outer handshake, a transform's declared handshake,
// the handshake of a half a transform introduces) is bounded by arrival
// plus HandshakeTimeout; its end restarts the first record and the
// exchange, as split pairing does. Writers, readers and waiters share the
// clock rather than copies of a deadline.
type setupClock struct {
	mu        sync.Mutex
	phase     setupPhase
	deciding  bool            // an admission decision is pending
	handshake time.Duration   // inbound handshake timeout fixed on arrival
	first     time.Duration   // first-record timeout fixed on arrival
	peekAfter time.Duration   // the admission's peek timeout
	carrier   time.Time       // arrival plus handshake; a pair takes the earlier
	peek      time.Time       // admission bound, zero when none is pending
	exchange  time.Time       // session handshake origin: the end of a handshake phase, pairing
	firstAt   time.Time       // first-record origin
	join      time.Time       // join bound
	watchers  []*phaseContext // contexts that end at the deadline in force
}

func (c *setupClock) start(now time.Time, lim *ListenerLimits, adm *Admission) {
	c.handshake, c.first = lim.handshake(), lim.firstRecord()
	c.carrier = now.Add(c.handshake)
	if adm != nil {
		c.deciding, c.peekAfter = true, adm.r.peekTimeout
	}
}

// bounds lists the phase's limits, the one that reports expiry first.
func (c *setupClock) bounds() (a, b setupBound) {
	switch c.phase {
	case clockArrival:
		if !c.peek.IsZero() {
			return boundPeek, boundCarrier
		}
		return boundCarrier, boundNone
	case clockAdmission:
		return boundPeek, boundNone
	case clockFirst:
		return boundFirst, boundNone
	case clockHandshake, clockTakeover:
		return boundCarrier, boundNone
	case clockPairing:
		return boundPairing, boundNone
	case clockSelect:
		return boundHandshake, boundNone
	case clockEstablish:
		return boundHandshake, boundFirst
	default:
		return boundJoin, boundNone
	}
}

func (c *setupClock) at(b setupBound) time.Time {
	switch b {
	case boundCarrier:
		return c.carrier
	case boundPeek:
		return c.peek
	case boundFirst:
		return c.firstAt.Add(c.first)
	case boundPairing, boundHandshake:
		return c.exchange.Add(c.handshake)
	default:
		return c.join
	}
}

// Deadline is the earliest bound of the current phase and the limit that
// sets it.
func (c *setupClock) Deadline() (time.Time, setupBound) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.deadlineLocked()
}

func (c *setupClock) deadlineLocked() (time.Time, setupBound) {
	a, b := c.bounds()
	d := c.at(a)
	if b != boundNone && c.at(b).Before(d) {
		return c.at(b), b
	}
	return d, a
}

// expired reports the limit of the current phase that has passed at now,
// boundNone while the phase is still in time.
func (c *setupClock) expired(now time.Time) setupBound {
	c.mu.Lock()
	defer c.mu.Unlock()
	a, b := c.bounds()
	switch {
	case !now.Before(c.at(a)):
		return a
	case b != boundNone && !now.Before(c.at(b)):
		return b
	}
	return boundNone
}

func (c *setupClock) current() setupPhase {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.phase
}

// outerComplete ends the outer handshake if it completed in time. The same
// sample starts the session handshake and, unless an admission still
// decides, the first-record interval.
func (c *setupClock) outerComplete(now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.phase != clockArrival {
		return true
	}
	if d, _ := c.deadlineLocked(); !now.Before(d) {
		return false
	}
	c.exchange = now
	if !c.deciding {
		c.proceedLocked(now)
		return true
	}
	c.phase = clockAdmission
	if c.peek.IsZero() {
		c.peek = now.Add(c.peekAfter)
	}
	c.rearmLocked()
	return true
}

// startPeek starts an admission decision on an upgrade's head, before the
// outer handshake completes. A deferred decision keeps it across both.
func (c *setupClock) startPeek(origin time.Time) {
	c.mu.Lock()
	if c.peek.IsZero() {
		c.peek = origin.Add(c.peekAfter)
		c.rearmLocked()
	}
	c.mu.Unlock()
}

// decided ends the admission's part in the carrier's deadlines: it
// accepted an upgrade on its head or the arrival was accepted already. The
// first-record interval starts at outer handshake completion, past or
// future.
func (c *setupClock) decided() {
	c.mu.Lock()
	c.deciding, c.peek = false, time.Time{}
	if c.phase == clockAdmission {
		c.proceedLocked(c.exchange)
	}
	c.rearmLocked()
	c.mu.Unlock()
}

// takeover hands the carrier to the admission's Fallback. After the outer
// handshake only the response before the handoff remains, under the
// carrier bound. A takeover on an upgrade's head still waits for the
// outer handshake and then for the first carrier, as decided does.
func (c *setupClock) takeover() {
	c.mu.Lock()
	c.deciding, c.peek = false, time.Time{}
	if c.phase == clockAdmission {
		c.phase = clockTakeover
	}
	c.rearmLocked()
	c.mu.Unlock()
}

// startFirst starts the first-record interval when the admission accepts.
func (c *setupClock) startFirst(now time.Time) {
	c.mu.Lock()
	if c.phase <= clockAdmission {
		c.deciding, c.peek = false, time.Time{}
		c.proceedLocked(now)
	}
	c.mu.Unlock()
}

// proceedLocked starts the first-record interval at origin, the end of
// the outer handshake and admission.
func (c *setupClock) proceedLocked(origin time.Time) {
	c.phase, c.firstAt = clockFirst, origin
	c.rearmLocked()
}

// beginHandshake enters a transform's handshake phase: one it declares
// (secure Establish) or that of a half it introduces. The carrier bound
// applies until the phase ends. A phase already expired at now stays.
func (c *setupClock) beginHandshake(now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if d, _ := c.deadlineLocked(); now.Before(d) {
		c.phase = clockHandshake
		c.rearmLocked()
	}
}

// awaitPartner starts a split half's wait for its partner.
func (c *setupClock) awaitPartner(now time.Time) {
	c.mu.Lock()
	c.phase, c.exchange = clockPairing, now
	c.rearmLocked()
	c.mu.Unlock()
}

// pair joins the partner's arrival bound and restarts the exchange.
func (c *setupClock) pair(partner *setupClock, now time.Time) {
	partner.mu.Lock()
	carrier := partner.carrier
	partner.mu.Unlock()
	c.mu.Lock()
	if carrier.Before(c.carrier) {
		c.carrier = carrier
	}
	c.restartLocked(now)
	c.mu.Unlock()
}

// endHandshake ends a transform's handshake phase at now: the first
// record and the session handshake start there. A secure Commit ends it
// whether it accepts or refuses, and so does the bound of the close
// behind a refusal. Outside a handshake phase it does nothing.
func (c *setupClock) endHandshake(now time.Time) {
	c.mu.Lock()
	if c.phase == clockHandshake {
		c.restartLocked(now)
	}
	c.mu.Unlock()
}

// restartLocked restarts the exchange and the first record at now.
func (c *setupClock) restartLocked(now time.Time) {
	c.exchange = now
	c.proceedLocked(now)
}

// identify marks the carrier as a new session: selection and presentation
// run under the session handshake deadline.
func (c *setupClock) identify() { c.enter(clockSelect) }

// awaitFirst bounds the first read of a presented Establish session by the
// earlier of its first-record and session handshake deadlines.
func (c *setupClock) awaitFirst() { c.enter(clockEstablish) }

// enterJoin bounds a Join from its classification.
func (c *setupClock) enterJoin(deadline time.Time) {
	c.mu.Lock()
	c.phase, c.join = clockJoin, deadline
	c.rearmLocked()
	c.mu.Unlock()
}

func (c *setupClock) enter(p setupPhase) {
	c.mu.Lock()
	c.phase = p
	c.rearmLocked()
	c.mu.Unlock()
}

// handshakeDeadline hands the session handshake deadline to the session,
// which judges it once installed.
func (c *setupClock) handshakeDeadline() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.at(boundHandshake)
}

// carrierDeadline is the carrier bound, arrival plus HandshakeTimeout,
// which also caps a refused transform's stall.
func (c *setupClock) carrierDeadline() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.carrier
}

// closeBound bounds a refusal's pending write and close.
func (c *setupClock) closeBound() time.Duration {
	return min(c.handshake, time.Duration(core.CloseLimit))
}

// phaseContext ends with its parent, or with context.DeadlineExceeded
// once the deadline of the carrier's setup phase in force passes on clk;
// every phase change moves that deadline. Cancellation propagates as for
// context.WithCancelCause; a child sees an expiry as context.Canceled with
// the cause context.DeadlineExceeded.
type phaseContext struct {
	context.Context
	cancel context.CancelCauseFunc
	clock  *setupClock
	clk    timeshim.Clock
	timer  timeshim.Timer
	// stopped is set under the clock's mu once the watch is released, so
	// that a timer already running cannot rearm it.
	stopped bool
}

func (p *phaseContext) Deadline() (time.Time, bool) {
	d, _ := p.clock.Deadline()
	return d, true
}

func (p *phaseContext) Err() error {
	err := p.Context.Err()
	if errors.Is(err, context.Canceled) && errors.Is(context.Cause(p.Context), context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	return err
}

// watch returns a context that ends with parent, or with
// context.DeadlineExceeded once the deadline of the phase in force passes
// on clk; every phase change moves it. stop releases the watch.
func (c *setupClock) watch(parent context.Context, clk timeshim.Clock) (ctx context.Context, stop func()) {
	p := &phaseContext{clock: c, clk: clk}
	p.Context, p.cancel = context.WithCancelCause(parent)
	c.mu.Lock()
	d, _ := c.deadlineLocked()
	p.timer = timeshim.AfterFuncAt(clk, d, func() { c.fire(p) })
	c.watchers = append(c.watchers, p)
	c.mu.Unlock()
	return p, func() {
		c.mu.Lock()
		c.watchers = slices.DeleteFunc(c.watchers, func(x *phaseContext) bool { return x == p })
		p.stopped = true
		p.timer.Stop()
		c.mu.Unlock()
		p.cancel(context.Canceled)
	}
}

// fire ends p once the deadline in force has passed; a timer that raced a
// phase change waits for the new deadline, and one that raced stop does
// nothing.
func (c *setupClock) fire(p *phaseContext) {
	now := p.clk.Now()
	c.mu.Lock()
	if p.stopped {
		c.mu.Unlock()
		return
	}
	d, _ := c.deadlineLocked()
	if now.Before(d) {
		timeshim.ResetAt(p.clk, p.timer, d)
		c.mu.Unlock()
		return
	}
	c.mu.Unlock()
	p.cancel(context.DeadlineExceeded)
}

func (c *setupClock) rearmLocked() {
	if len(c.watchers) == 0 {
		return
	}
	d, _ := c.deadlineLocked()
	for _, p := range c.watchers {
		timeshim.ResetAt(p.clk, p.timer, d)
	}
}
