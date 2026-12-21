package zmux

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
	"github.com/zmuxio/zmux-go/varint"
)

// A parameter write has one irreversible boundary. Only the winner of
// planned -> submitted can touch the carrier. Withdrawal wakes the timer
// owner. Closing done publishes the terminal result in either case.
const (
	writePlanned uint32 = iota
	writeSubmitted
	writeWithdrawn
)

type parameterWrite struct {
	mu      sync.Mutex
	state   uint32
	clock   *setupClock // the carrier's setup deadlines, whatever the phase
	outer   []handshakeSignals
	stop    chan struct{}
	done    chan struct{}
	err     error
	writer  *core.OfferWriter
	receipt core.OfferedRecord
	totals  RecordTotals
}

func newParameterWrite(clock *setupClock) *parameterWrite {
	return &parameterWrite{done: make(chan struct{}), stop: make(chan struct{}), clock: clock}
}

func (w *parameterWrite) withdraw() bool {
	if w == nil {
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.withdrawLocked()
}

// submitted reports whether the write has passed its irreversible boundary.
func (w *parameterWrite) submitted() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.state == writeSubmitted
}

func (w *parameterWrite) withdrawLocked() bool {
	if w.state == writePlanned {
		w.state = writeWithdrawn
		close(w.stop)
	}
	return w.state == writeWithdrawn
}

// submit commits the write unless setup stopped, the deadline of the
// carrier's current setup phase passed or its outer handshake failed.
func (w *parameterWrite) submit(ctx context.Context, l *Listener) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.state != writePlanned {
		return context.Canceled
	}
	now := l.clk.Now()
	var err error
	switch {
	case l.stopCtx.Err() != nil:
		err = l.stopCtx.Err()
	case ctx.Err() != nil:
		err = ctx.Err()
	case w.clock.expired(now) != boundNone:
		err = errTimedOut
	default:
		for _, h := range w.outer {
			if h.failedBeforeCompletion() {
				err = ErrHandshakeFailed
				break
			}
		}
	}
	if err != nil {
		w.withdrawLocked()
		return err
	}
	w.state = writeSubmitted
	w.receipt.DispatchedAt = &now
	return nil
}

// sharedWrite is the standalone write of the offer, nil for none or a
// delivered Reply.
func (bp *bootstrap) sharedWrite() *parameterWrite {
	if bp == nil || bp.offer == nil {
		return nil
	}
	return bp.offer.write
}

// takeShared removes the standalone write from a handed-off bootstrap. The
// Join owns withdrawal or the wait for the submitted result.
func (bp *bootstrap) takeShared() *parameterWrite {
	if bp == nil || bp.offer == nil {
		return nil
	}
	w := bp.offer.write
	bp.offer = nil
	return w
}

func (w *parameterWrite) record() *core.OfferedRecord {
	if w == nil {
		return nil
	}
	return &w.receipt
}

// writeOffered submits exactly one record. Preserve both the accepted
// prefix and the error, including a complete write with a terminal error.
func writeOffered(p PipeIO, record []byte, r *core.OfferedRecord) (RecordTotals, error) {
	var n int
	var err error
	if p.Framing == FramingRecords {
		n, err = writeMessageUnit(p.W, record)
	} else {
		err = observeWrite(func() error {
			var writeErr error
			n, writeErr = p.W.Write(record)
			return writeErr
		})
	}
	_, r.Unknown = errors.AsType[*unknownWriteError](err)
	if n < 0 || n > len(record) {
		n, r.Unknown = 0, true
	}
	if n != len(record) && err == nil {
		err = io.ErrShortWrite
	}
	r.Written = n
	if progress, ok := errors.AsType[*recordWriteError](err); ok && !progress.complete {
		return RecordTotals{PartialBytes: progress.bytes, Imprecise: r.Unknown}, err
	}
	if n != len(record) {
		return RecordTotals{PartialBytes: uint64(n), Imprecise: r.Unknown}, err
	}
	if p.Framing == FramingRecords {
		n += varint.SizeVarint(uint64(n))
	}
	return RecordTotals{Bytes: uint64(n), Records: 1}, err
}

func (bp *bootstrap) sendShared(ctx context.Context, wait *attachment) error {
	bp.dropCandidate()
	p := wait.pipe
	w := newParameterWrite(&wait.clock)
	offer := &parameterOffer{write: w, mode: RecordUnmanaged, framing: p.Framing, channel: channelOf(p), kind: offerStandalone}
	if ok, err := bp.planRecord(ctx, offer, nil); !ok {
		return err
	}
	if err := bp.prepareReceiver(offer); err != nil {
		return err
	}
	bp.offer, bp.phase = offer, bootOffered
	// A write planned before the outer handshake completes also stops on
	// its failure; a completed handshake never reports one.
	w.outer = pendingSignals(p)
	var planned time.Time
	offer.record, planned = w.plan(bp, p, offer.record)
	return w.dispatch(ctx, bp.l, p, offer.record, planned, wait)
}

// plan shapes a standalone record. No direction has been selected: use
// the candidate's local limits and the implicit budget.
func (w *parameterWrite) plan(bp *bootstrap, p PipeIO, record []byte) ([]byte, time.Time) {
	planned := bp.l.clk.Now()
	w.writer = bp.offerWriter(p, planned)
	return w.writer.Plan(record, &w.receipt, planned), planned
}

// offerWriter shapes the records of a carrier no session owns under the
// selected policy; nil without one.
func (bp *bootstrap) offerWriter(p PipeIO, origin time.Time) *core.OfferWriter {
	policy := bp.cfg.Shaping.Shaper
	if policy == nil || policy.Factory == nil {
		return nil
	}
	info := core.CarrierInfo{Framing: core.Framing(p.Framing), WriteOverhead: p.WriteOverhead, MaxRecord: carrierRecordLimit(p)}
	factory := func(id uint64, kind uint8, over int) shaping.Shaper {
		return policy.Factory(ShapedPipe{PipeID: PipeID(id), Carrier: CarrierKind(kind), WriteOverhead: over, Variant: p.Variant})
	}
	return core.NewOfferWriter(info, uint8(p.Carrier), factory, bp.cfg.Shaping.Limits, origin)
}

// dispatch writes record once, after its planned delay, unless withdrawn
// first. The carrier writer owns an immediate request before
// classification starts.
func (w *parameterWrite) dispatch(ctx context.Context, l *Listener, p PipeIO, record []byte, planned time.Time, wait *attachment) error {
	clk, stopped := l.clk, l.stopCtx
	submit := func() bool {
		if err := w.submit(ctx, l); err != nil {
			w.writer.Withdraw()
			w.err = err
			return false
		}
		return true
	}
	immediate := w.receipt.Delay == 0
	if immediate && !submit() {
		close(w.done)
		return w.err
	}
	if wait != nil {
		wait.reserve()
	}
	go func() {
		// Whoever waits for the write finds the slots returned.
		defer close(w.done)
		if wait != nil {
			defer wait.release()
		}
		if !immediate {
			timer := timeshim.NewTimerAt(clk, planned.Add(w.receipt.Delay))
			select {
			case <-timer.C:
			case <-ctx.Done():
			case <-stopped.Done():
			case <-w.stop:
			}
			timer.Stop()
			if !submit() {
				return
			}
		}
		w.writer.Submit()
		w.totals, w.err = writeOffered(p, record, &w.receipt)
		w.writer.Finish(&w.receipt)
		if w.err != nil {
			p.own.CloseUnreleased()
		}
	}()
	return nil
}

// attachRecord fixes the position for ordering and ACK validation. A
// delivered Reply already has a terminal result. The standalone writer
// provides its result to resumeBootstrapLocked after dispatch.
func (offer *parameterOffer) attachRecord(s *core.Session, info core.CarrierInfo, writer *core.WriteSignal) {
	size := s.ReserveParameters(info, writer, len(offer.record), offer.write.record())
	if offer.kind == offerReply {
		s.CompleteParameters(core.ParameterResult{Bytes: size})
	}
}

func (w *parameterWrite) wait(ctx context.Context, clk timeshim.Clock, deadline time.Time) error {
	t := timeshim.NewTimerAt(clk, deadline)
	defer t.Stop()
	select {
	case <-w.done:
	case <-ctx.Done():
	case <-t.C:
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !clk.Now().Before(deadline) {
		return errTimedOut
	}
	return w.err
}

// awaitWrite waits, within the setup deadline of the Join or lane that
// took the carrier, for the write of the parameters setup planned for it.
// The advertised locator names no session, even while the write is still
// in progress.
func (bp *bootstrap) awaitWrite(ctx context.Context) error {
	w := bp.sharedWrite()
	if w == nil {
		return nil
	}
	// ConfirmJoin will take the receipt when it accepts this carrier.
	deadline, _ := w.clock.Deadline()
	err := w.wait(ctx, bp.l.clk, deadline)
	if err != nil {
		w.withdraw()
	}
	return err
}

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
			su := c.setupLocked()
			if su.wake == nil {
				su.wake = make(chan struct{})
			}
			ch = su.wake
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

// discard uses ordinary physical retirement, including the last worker
// and receiver stop. The setup closer still owns the actual halves.
func (d *bootstrapDriver) discard() {
	c := d.c
	c.locked(func() {
		d.pd.wstop = true
		d.pd.writer.wake.FireLocked()
		c.s.SetNow(c.clk.now())
		c.s.Discard()
	})
	d.pd.closeAll()
}

// Any submitted record must complete before the writer can send a refusal,
// within bound of the carrier's setup.
func (d *bootstrapDriver) rollback(p PipeIO, readDone <-chan struct{}, refuse *closeReason, bound time.Duration) {
	defer d.discard()
	c := d.c
	deadline := c.clk.source().Now().Add(bound)
	var params bool
	c.awaitBoot(deadline, func() bool {
		params = c.s.BootParamsWritten()
		if c.s.BootParamsPending() {
			return false
		}
		// No write was submitted. Stop a queued ordinary writer before
		// leaving the lock so that it cannot start during retirement.
		if !params {
			d.pd.wstop = true
		}
		return true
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
				c.s.CancelSetup()
			case refuse.app:
				c.s.Close(refuse.code, []byte(refuse.reason))
			case refuse.code == wire.ConnectionRefused:
				c.s.Refuse(refuse.reason)
			default:
				c.s.CloseTransport(refuse.code)
			}
		})
		sent = c.awaitBoot(deadline, c.s.CloseHandedOff)
	}
	if sent && c.stopBootWriter(deadline) {
		drainPresentation(c.clk.source(), p, d.pd.hc, readDone)
		// The graceful path has closed the carrier. Retirement must
		// not also request a host Abort.
		d.pd.hc.closeAll(false, nil)
	}
}
