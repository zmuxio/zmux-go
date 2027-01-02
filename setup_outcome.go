package zmux

import (
	"context"
	"errors"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go/internal/carrierio"
	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/varint"
)

// bootPhase is how far the setup of an inbound carrier has taken a new
// session. It names who owns the parameters, the receive grant and the
// close, so finish needs no other state to end the setup. It only moves
// forward. The zero phase is a candidate: nothing offered or selected. A
// Join or a lane taking the carrier is no phase: setupHandoff ends the setup.
type bootPhase uint8

const (
	bootOffered    bootPhase = iota + 1 // offer holds the record: planned standalone, or a delivered Reply
	bootIdentified                      // a new session: an Establish commit, or its first record
	bootSelected                        // the session's settings are final (cc), funded or not
	bootInstalled                       // driver owns the grant, any standalone write and the close
	bootAdopted                         // the session owns the carrier; setup only publishes it
)

// setupKind is how the setup of an inbound carrier ends.
type setupKind uint8

const (
	// setupPublish: the new session took its place in the Accept queue.
	setupPublish setupKind = iota + 1
	// setupHandoff: a Join or a lane took the carrier, with any parameters
	// already planned for it. The recipient counts its own result.
	setupHandoff
	// setupSilent: the carrier closes without another byte (an expired
	// session handshake; a carrier that failed before any parameters).
	setupSilent
	// setupRefuse: the parameters this new session is owed (a planned or
	// delivered record, or a standalone record now), then CONNECTION_CLOSE.
	setupRefuse
	// setupClose: CONNECTION_CLOSE behind parameters already committed,
	// a silent close when none were. A cancellation sends NO_ERROR.
	setupClose
)

// setupOutcome is the one decision that ends a carrier's setup.
type setupOutcome struct {
	close *closeReason // setupRefuse, setupClose: nil is NO_ERROR
	err   error        // the cause: HandlePipe's result and its count
	kind  setupKind
}

func silentOutcome(err error) setupOutcome { return setupOutcome{kind: setupSilent, err: err} }

func closeOutcome(reason *closeReason, err error) setupOutcome {
	return setupOutcome{kind: setupClose, close: reason, err: err}
}

func refuseOutcome(reason *closeReason, err error) setupOutcome {
	return setupOutcome{kind: setupRefuse, close: reason, err: err}
}

func connectionRefusal(reason string, err error) setupOutcome {
	return refuseOutcome(&closeReason{code: wire.ConnectionRefused, reason: reason}, err)
}

// lapseOutcome ends a carrier whose first read was abandoned: a session
// handshake expiry is silent; a first-record expiry or a stop
// closes behind any committed parameters.
func (bp *bootstrap) lapseOutcome(err error) setupOutcome {
	if errors.Is(err, ErrHandshakeTimeout) {
		return silentOutcome(err)
	}
	return bp.failureOutcome(err, err)
}

// failureOutcome ends a new session that setup could not start: a
// cancellation closes with NO_ERROR, a panic of a configuration callback
// with INTERNAL_ERROR, a RefusalError with its application close, and a
// session the listener cannot fund is refused after its parameters. Any
// other failure is CONNECTION_REFUSED behind committed parameters.
func (bp *bootstrap) failureOutcome(err, cancelled error) setupOutcome {
	refusal := hostRefusal(err)
	switch {
	case cancelled != nil:
		if bp.phase == bootInstalled {
			if reason, ok := bp.l.shutdownCancellation(cancelled); ok {
				return connectionRefusal(reason, errRefused)
			}
		}
		return closeOutcome(nil, err)
	case refusal != nil:
		// The host's answer must not depend on whether an offer was funded.
		return refuseOutcome(refusal, err)
	case errors.Is(err, errConfigPanic):
		return closeOutcome(&closeReason{code: wire.InternalError}, err)
	case errors.Is(err, ErrMemoryBudget), errors.Is(err, errRefused):
		return connectionRefusal(bp.owner.policy.drainReason, err)
	}
	return closeOutcome(&closeReason{code: wire.ConnectionRefused}, err)
}

// setupFailedError marks a carrier that never became a pipe input
// (ListenerStats.SetupFailures): a failed outer or inbound transform.
type setupFailedError struct{ err error }

func (e *setupFailedError) Error() string { return e.err.Error() }
func (e *setupFailedError) Unwrap() error { return e.err }

func setupFailed(err error) error {
	if err == nil {
		return nil
	}
	return &setupFailedError{err}
}

// decide fixes o as the outcome unless one was fixed before, and at once
// withdraws a planned standalone write that o does not keep, so that a
// write racing the decision cannot start after it. It reports whether o
// was fixed. finish carries out the outcome fixed first.
func (bp *bootstrap) decide(o setupOutcome) bool {
	bp.mu.Lock()
	defer bp.mu.Unlock()
	if bp.outcome.kind != 0 {
		return false
	}
	bp.outcome = o
	if o.kind == setupSilent || o.kind == setupClose {
		bp.sharedWrite().withdraw()
	}
	return true
}

// decided is the outcome fixed so far; zero for none.
func (bp *bootstrap) decided() setupOutcome {
	bp.mu.Lock()
	defer bp.mu.Unlock()
	return bp.outcome
}

// finish ends the carrier's setup with its outcome: o, unless decide fixed
// one before. It is the one place that closes or refuses a carrier before
// a session owns it, gives back what setup holds for the new session,
// calls OnAbandon for a new session that never reaches Accept and counts
// the input. p is the carrier as setup sees it now; readDone, if set, ends
// when a first read still in progress returns. Only the first call acts.
func (bp *bootstrap) finish(p PipeIO, o setupOutcome, readDone <-chan struct{}) {
	if o.kind != 0 {
		bp.decide(o)
	}
	bp.mu.Lock()
	if bp.finished {
		bp.mu.Unlock()
		return
	}
	bp.finished = true
	o = bp.outcome
	bp.mu.Unlock()
	// phase is read without mu: only the setup goroutine writes it
	// (identified, install, adopt and a Reply's Commit run on it, and
	// WrapPipe runs synchronously there), and finish runs concurrently with
	// it only while the first record is read, when nothing writes phase.
	phase := bp.phase
	switch o.kind {
	case setupPublish, setupHandoff:
	default:
		switch phase {
		case bootAdopted:
			// The session closes itself.
		case bootInstalled:
			bp.owner.rollback()
			bp.unwind(p, o, readDone)
		default:
			// Unless a stall, a fallback or a cancellation took it.
			if bp.owner.rollback() {
				bp.closeUnowned(p, o, readDone)
			}
		}
	}
	if o.kind == setupHandoff {
		// The recipient keeps any write; the advertised locator names no
		// session even while that write is in progress.
		bp.locatorDone()
		bp.cc.ReleaseReserved()
	} else {
		bp.dropCandidate()
	}
	if o.kind != setupPublish && o.kind != setupHandoff && phase >= bootIdentified {
		bp.abandon(o.err)
	}
	if o.kind != setupPublish && o.kind != setupHandoff && !bp.owner.settle() {
		return // it gave way
	}
	bp.l.count(o)
}

// unwind ends a provisional session: an expiry discards it silently; any
// other outcome lets it close behind the parameters it committed.
func (bp *bootstrap) unwind(p PipeIO, o setupOutcome, readDone <-chan struct{}) {
	d := bp.driver
	bp.driver = nil
	withdrawn := bp.sharedWrite().withdraw()
	if o.kind == setupSilent || withdrawn {
		d.discard()
		if o.kind == setupSilent {
			closePipe(p)
		}
		return
	}
	d.rollback(p, readDone, o.close, bp.owner.clock.closeBound())
}

// closeUnowned ends a carrier no session owns. A delivered Reply, a committed
// standalone write and, for a refusal, a planned one or the standalone
// record of selected settings are followed by CONNECTION_CLOSE; without any
// the carrier closes silently. The host's own refusal can come before the
// selection and then uses the base settings.
func (bp *bootstrap) closeUnowned(p PipeIO, o setupOutcome, readDone <-chan struct{}) {
	var w *parameterWrite
	switch {
	case o.kind == setupSilent:
		closePipe(p)
		return
	case bp.replied():
		w = bp.closeWriter(p)
	case bp.offer != nil:
		w = bp.offer.write
		if o.kind != setupRefuse && w.withdraw() {
			closePipe(p)
			return
		}
	case o.kind == setupRefuse && (bp.phase >= bootSelected || o.close != nil && o.close.app && bp.refusalSettings() == nil):
		if w = bp.sendStandalone(p); w == nil {
			closePipe(p)
			return
		}
	default:
		closePipe(p)
		return
	}
	// A refusal keeps the pending slot until the close and linger finish.
	// A delayed offer still needs setup's context until submission.
	if o.kind == setupRefuse && o.close != nil && !o.close.app && o.close.code == wire.ConnectionRefused && w.submitted() {
		a := bp.owner
		a.reserve()
		go func() {
			defer a.release()
			w.closeAfter(a.listener, p, o.close, readDone)
		}()
		return
	}
	w.closeAfter(bp.l, p, o.close, readDone)
}

// abandon tells the host that a new session it may hold state for never
// reaches Accept.
func (bp *bootstrap) abandon(err error) {
	if f := bp.l.cfg.OnAbandon; f != nil {
		id := bp.l.identity(bp.owner)
		safeLog(bp.l.cfg.Logger, "ListenerConfig.OnAbandon", func() { f(id, err) })
	}
}

// abandonment is OnAbandon for the published session, called if Accept
// never returns it; nil without OnAbandon.
func (bp *bootstrap) abandonment() func(error) {
	f := bp.l.cfg.OnAbandon
	if f == nil {
		return nil
	}
	id, log := bp.l.identity(bp.owner), bp.l.cfg.Logger
	return func(err error) {
		safeLog(log, "ListenerConfig.OnAbandon", func() { f(id, err) })
	}
}

// count records the outcome of a pipe input in ListenerStats. A handoff
// is counted by the Join or lane that took the carrier.
func (l *Listener) count(o setupOutcome) {
	switch o.kind {
	case setupPublish:
		l.st.sessions.Add(1)
	case setupHandoff:
	default:
		l.rejectedBy(o.err)
	}
}

// sendStandalone writes the standalone record of the selected settings
// for a refusal, on a carrier that can take one. It reserves nothing: the
// carrier never reaches a session.
func (bp *bootstrap) sendStandalone(p PipeIO) *parameterWrite {
	if p.R == nil || p.W == nil || bp.cfg.Runtime.Accounting.checkPipe(p) != nil {
		return nil
	}
	if mode, secure := secureFirstMode(p); secure {
		secureFirstConfig(&bp.cc, mode)
	} else if !bp.unmanagedAllowed(p) {
		return nil
	}
	record, err := paramsRecordBytes(&bp.cc.Local, core.Framing(p.Framing))
	if err != nil {
		return nil
	}
	w := newParameterWrite(&bp.owner.clock)
	record, planned := w.plan(bp, p, record)
	if w.dispatch(context.Background(), bp.l, p, record, planned, nil) != nil {
		return nil
	}
	return w
}

// closeWriter is the writer of the close behind a delivered Reply: it
// has no record of its own and shapes only the close.
func (bp *bootstrap) closeWriter(p PipeIO) *parameterWrite {
	w := newParameterWrite(&bp.owner.clock)
	now := bp.l.clk.Now()
	w.writer = bp.offerWriter(p, now)
	// The Reply is already written, whether or not it fits the budget.
	_ = w.writer.AdmitHandshake(p.HandshakeWrites, now)
	w.state = writeSubmitted
	close(w.done)
	return w
}

// closeAfter writes CONNECTION_CLOSE once the write has completed, within
// one bound for both, and lingers so that the peer can read it. It is the
// one writer of a close no session sends.
func (w *parameterWrite) closeAfter(l *Listener, p PipeIO, reason *closeReason, readDone <-chan struct{}) {
	clk := l.clk
	deadline := clk.Now().Add(w.clock.closeBound())
	if w.wait(context.Background(), clk, deadline) != nil {
		closePipe(p)
		return
	}
	frame := closeFrame(reason)
	if p.Framing != FramingRecords {
		frame = append(varint.AppendVarint(nil, uint64(len(frame))), frame...)
	}
	ctx, cancel := timeshim.WithDeadline(context.Background(), clk, deadline)
	defer cancel()
	stop := interruptOnCancel(ctx, func() { closePipe(p) })
	var receipt core.OfferedRecord
	planned := clk.Now()
	frame = w.writer.Plan(frame, &receipt, planned)
	if receipt.Delay > 0 {
		timer := timeshim.NewTimerAt(clk, planned.Add(receipt.Delay))
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
		}
	}
	if carrierio.CheckDeadline(ctx, clk) != nil {
		w.writer.Withdraw()
		stop()
		closePipe(p)
		return
	}
	w.writer.Submit()
	_, err := writeOffered(p, frame, &receipt)
	w.writer.Finish(&receipt)
	if !stop() || err != nil {
		closePipe(p)
		return
	}
	drainPresentation(clk, p, newHalfCloser(p), readDone)
}

// closeFrame is the CONNECTION_CLOSE frame of reason: NO_ERROR when nil.
func closeFrame(reason *closeReason) []byte {
	if reason == nil {
		return wire.AppendClose(nil, false, wire.NoError, 0, nil)
	}
	var phrase []byte
	if reason.reason != "" {
		phrase = []byte(wire.TruncateReason(reason.reason))
	}
	return wire.AppendClose(nil, reason.app, reason.code, 0, phrase)
}

// drainPresentation keeps the receiving half alive after the final write
// so a TCP close with unread data cannot reset away the close record. No
// session measured a round trip yet.
func drainPresentation(clk timeshim.Clock, p PipeIO, half *halfCloser, readDone <-chan struct{}) {
	ctx, cancel := timeshim.WithTimeout(context.Background(), clk, carrierio.Linger(carrierio.UnknownRTT))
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
