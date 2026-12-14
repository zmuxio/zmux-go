package zmux

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"time"
)

// JoinRef identifies one Join of a session in JoinReport: unique within
// the session, increasing, kept across Resume. Zero means none.
type JoinRef uint64

// JoinReport is the terminal result of one Join, reported exactly once for
// each authorized inbound Join and each outbound Join. A nil Err means the
// pipe is attached and, for an inbound Join, released by BeforeActive.
// Attempt, Index and Cause identify a controller attempt member (Attempt
// is zero for an explicit AddPipe). Pipe is UnassignedPipeID when an
// outbound Join failed before its ID was allocated.
type JoinReport struct {
	Err      error
	Admitted any // the carrier's PipeHint.Admitted (inbound)
	Ref      JoinRef
	Pipe     PipeID
	Attempt  AttemptID
	Index    int
	Cause    AttemptCause
	Inbound  bool
}

// ActivePoint describes an attached inbound pipe on which no zmux I/O has
// been released yet.
type ActivePoint struct {
	Admitted  any // the pipe's Admitted value
	Session   SessionID
	Pipe      PipeID
	Ref       JoinRef // the Join's reference; zero for the bootstrap pipe
	Bootstrap bool
}

// defaultBeforeActiveTimeout bounds a BeforeActive call when
// Config.BeforeActiveTimeout is zero.
const defaultBeforeActiveTimeout = 10 * time.Second

// A join owns one immutable result and its absolute confirmation deadline.
// All competitors settle under the session lock. Hook delivery owns no
// session worker and releases its private event keys on return.
type joinOutcome struct {
	deadline         time.Time
	parent           context.Context
	err              error
	attempt          *Attempt
	keys             *joinEventHold
	c                *Conn
	end              *pipeEnd
	done             chan struct{}
	cancellation     func() error
	admitted         any
	index            int
	ref              JoinRef
	id               PipeID
	settled, inbound bool
	published        bool
}

type joinEventHold struct {
	queue           eventQueue
	retired, failed bool
}

func (c *Conn) newJoinOutcome(parent context.Context, id PipeID, inbound bool, deadline time.Time, ref JoinRef) *joinOutcome {
	return &joinOutcome{c: c, id: id, parent: parent, inbound: inbound, done: make(chan struct{}), deadline: deadline,
		ref: ref}
}

func (c *Conn) nextJoinRef() JoinRef { return JoinRef(c.joinRefs.Add(1)) }
func (o *joinOutcome) holdLocked(id uint64, end *pipeEnd) {
	o.id, o.end, end.join = PipeID(id), end, o
	if o.c.cfg.JoinReport == nil {
		return
	}
	if o.c.events.held == nil {
		o.c.events.held = make(map[uint64]*joinEventHold)
	}
	o.keys = new(joinEventHold)
	o.c.events.held[id] = o.keys
}
func (o *joinOutcome) deadlineAt() time.Time {
	if o.attempt != nil {
		return o.attempt.deadlineAt()
	}
	return o.deadline
}

// reasonLocked settles a join whose awaited event (attach, reply) the
// caller has already observed when err is nil: the core judged its join
// deadline when it applied that input, so the clock is not read again; a
// late checker must not turn it into a timeout. A failure is still
// attributed to the deadline when it ends past it.
func (o *joinOutcome) reasonLocked(err error) error {
	var now time.Time
	if err != nil {
		now = o.c.clk.source().Now()
	}
	return o.reasonAtLocked(err, now)
}

func (o *joinOutcome) reasonAtLocked(err error, now time.Time) error {
	c := o.c
	switch {
	case o.inbound && c.lst != nil && c.lst.stopCtx.Err() != nil:
		return net.ErrClosed
	case c.closing || c.s.Err() != nil:
		return c.errLocked()
	}
	if o.cancellation != nil {
		if cancel := o.cancellation(); cancel != nil {
			return cancel
		}
	}
	switch {
	case o.parent != nil && o.parent.Err() != nil:
		err = o.parent.Err()
	case errors.Is(err, ErrJoinTimeout) || !now.IsZero() && !now.Before(o.deadlineAt()):
		err = fmt.Errorf("%w: %w", ErrJoinTimeout, context.DeadlineExceeded)
	}

	return err
}

// testHookJoinSucceeded, when set, runs under the session lock when a
// join is settled by its success event, before the verdict (tests).
var testHookJoinSucceeded atomic.Pointer[func(*joinOutcome)]

func (o *joinOutcome) settleLocked(err error) error {
	if !o.settled {
		if h := testHookJoinSucceeded.Load(); h != nil && err == nil {
			(*h)(o)
		}
		err = o.reasonLocked(err)
		o.finishLocked(err)
	}
	return o.err
}
func (o *joinOutcome) finishLocked(err error) {
	if err != nil && o.end != nil && !o.inbound {
		o.c.s.AbortUnconfirmed(uint64(o.id))
	}
	o.publishLocked(err)
}

// publishLocked records the result without changing protocol state.
func (o *joinOutcome) publishLocked(err error) {
	o.decideLocked(err)
	o.releaseLocked()
}

// decideLocked settles the result: no competitor can change it any more.
// An activation failure may still rewrite it before releaseLocked.
func (o *joinOutcome) decideLocked(err error) {
	o.settled, o.err, o.parent, o.cancellation = true, err, nil, nil
}

// releaseLocked publishes the settled result once.
func (o *joinOutcome) releaseLocked() {
	if o.published {
		return
	}
	o.published = true
	if o.end != nil && o.err != nil {
		o.end.firstRTT.resolve(o.err)
	}
	close(o.done)
	if o.attempt != nil {
		o.attempt.attachedLocked(o.index, o.err)
	}
	if o.c.cfg.JoinReport != nil {
		r := JoinReport{Err: o.err, Admitted: o.admitted, Ref: o.ref, Pipe: o.id, Index: o.index, Inbound: o.inbound}
		if a := o.attempt; a != nil {
			r.Attempt, r.Cause = a.view.ID, a.view.Cause
		}
		go o.deliver(r)
	}
}

// A reply-only caller releases its context at handoff. The pipe keeps
// the original deadline even without an observer.
func (o *joinOutcome) repliedLocked() error {
	if o.settled {
		return o.err
	}
	if err := o.reasonLocked(nil); err != nil {
		o.finishLocked(err)
		return err
	}
	o.parent = nil
	return nil
}
func (o *joinOutcome) deliver(r JoinReport) {
	c := o.c
	if keys := o.keys; keys != nil {
		defer c.locked(func() {
			q := &c.events
			delete(q.held, uint64(o.id))
			o.keys = nil
			for n := keys.queue.head; n != nil; n = n.next {
				if n.health != nil {
					restored, _ := q.touch(n.key)
					restored.health = n.health
				} else {
					q.merge(n.key, n.event())
				}
			}
			if keys.retired {
				q.foldRetired(uint64(o.id), keys.failed)
			}
			for _, w := range q.waiters {
				w.Fire()
			}
			clear(q.waiters)
			q.waiters = q.waiters[:0]
		})
	}
	safeLog(c.cfg.Logger, "Config.JoinReport", func() { c.cfg.JoinReport(c, r) })
}
