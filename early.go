package zmux

import (
	"context"
	"errors"
	"io"

	"github.com/zmuxio/zmux-go/internal/carrierio"
	"github.com/zmuxio/zmux-go/internal/labels"
	"github.com/zmuxio/zmux-go/internal/wire"
)

// EarlyClientCarrier is a carrier that reports the verdict on its 0-RTT
// attempt, and can restart the bootstrap if the carrier rejected it.
type EarlyClientCarrier interface {
	// SendsEarlyData reports whether the initial bytes go out as carrier 0-RTT.
	SendsEarlyData() bool
	// EarlyAccepted waits for the carrier handshake's verdict for this pipe's
	// initial bytes. Return true if they remain usable, including bytes sent
	// only after the handshake. Return false only when those bytes were
	// invalidated and RestartEarly must supply their replacement stream.
	// What the pipe reads reaches the session only after the verdict has
	// been applied, so the verdict must not depend on the session; a read
	// half may itself deliver it, as long as it returns no bytes before.
	EarlyAccepted(ctx context.Context) (bool, error)
	// RestartEarly returns the pipe as it stands after the handshake: new
	// halves, with their Framing, WriteOverhead and capabilities (on QUIC
	// the bootstrap stream opened again; the bootstrap halves are closed),
	// or the bootstrap halves themselves, with the same Framing (a layered
	// carrier past its handshake, which discarded what it held; the
	// session goes on with them). Halves of both kinds fail the session.
	// The session sets Carrier, Label, FateGroup and Variant from the
	// bootstrap pipe.
	RestartEarly(ctx context.Context) (PipeIO, error)
}

// EarlyServerCarrier is the optional capability of a server carrier that
// accepted early data, on the W half: with EarlyData.Replayable, streams
// that arrived in the carrier's early data report Stream.Replayable.
//
// zmux reads nothing of a carrier whose half has HandshakeComplete before
// that channel is closed (the carrier-handshake completion rule): the carrier holds its early bytes within its own early-data
// limit until then. A carrier may add HandshakeFailed() <-chan struct{},
// closed when the handshake can no longer complete, so that the wait ends
// at once rather than at the listener's HandshakeTimeout, and ReadEarly() bool,
// which reports whether what the last Read returned arrived before
// completion; without it only what the first Read returns counts as early
// data.
type EarlyServerCarrier interface {
	UsedEarlyData() bool
	HandshakeComplete() <-chan struct{}
}

// handshakeCarrier is a carrier half whose own handshake may still run.
type handshakeCarrier interface {
	HandshakeComplete() <-chan struct{}
}

// earlyReader reports whether the last Read returned early bytes
// (EarlyServerCarrier).
type earlyReader interface {
	ReadEarly() bool
}

// pendingHandshakes returns the halves of p whose handshake has not
// completed yet.
func pendingHandshakes(p PipeIO) []handshakeCarrier {
	var out []handshakeCarrier
	for i, h := range []any{p.W, p.R} {
		if h == nil || i == 1 && p.W != nil && carrierio.SameHalf(h, p.W) {
			continue
		}
		hc, ok := h.(handshakeCarrier)
		if !ok {
			continue
		}
		select {
		case <-hc.HandshakeComplete():
		default:
			out = append(out, hc)
		}
	}
	return out
}

type handshakeSignals struct {
	complete, failed <-chan struct{}
}

func pendingSignals(p PipeIO) []handshakeSignals {
	pending := pendingHandshakes(p)
	signals := make([]handshakeSignals, 0, len(pending))
	for _, hc := range pending {
		h := handshakeSignals{complete: hc.HandshakeComplete()}
		if f, ok := hc.(interface{ HandshakeFailed() <-chan struct{} }); ok {
			h.failed = f.HandshakeFailed()
		}
		signals = append(signals, h)
	}
	return signals
}

func (h handshakeSignals) failedBeforeCompletion() bool {
	select {
	case <-h.failed:
		select {
		case <-h.complete:
		default:
			return true
		}
	default:
	}
	return false
}

// awaitCarrierHandshake is the one gate on carrier input
// (the carrier-handshake completion rule): it returns once every half of
// p has completed its handshake, ErrHandshakeFailed once one can no longer
// complete, or the cause of ctx. A carrier without a handshake of its own
// is complete.
func awaitCarrierHandshake(ctx context.Context, p PipeIO) error {
	// Either half can fail while the other is still negotiating. Waiting
	// in order would hide that failure until the handshake deadline.
	pending := pendingSignals(p)
	var complete, failed [2]<-chan struct{}
	for i, h := range pending {
		complete[i], failed[i] = h.complete, h.failed
	}
	for range pending {
		i := 0
		select {
		case <-complete[0]:
		case <-failed[0]:
		case <-complete[1]:
			i = 1
		case <-failed[1]:
			i = 1
		case <-ctx.Done():
			return context.Cause(ctx)
		}
		select {
		case <-complete[i]: // completion wins over a subsequent close
			complete[i], failed[i] = nil, nil
		default:
			return ErrHandshakeFailed
		}
	}
	return nil
}

// carrierHandshakeIncomplete reports whether a carrier that failed had
// not completed its own handshake: its failure is a handshake failure.
func carrierHandshakeIncomplete(p PipeIO) bool {
	return tlsSetupFailed(p) || len(pendingHandshakes(p)) > 0
}

// earlyEnd follows the replayable period of the bootstrap reader: the
// bytes a carrier held from before its handshake completed.
type earlyEnd struct {
	pender earlyReader
	reads  int
	open   bool
}

func newEarlyEnd(c *Conn, pd *pipeDrv, lane uint64) earlyEnd {
	if !c.earlyIn || pd.id != 0 || lane != 0 {
		return earlyEnd{}
	}
	e := earlyEnd{open: true}
	for _, h := range []any{pd.hc.io.W, pd.hc.io.R} {
		if ep, ok := h.(earlyReader); ok {
			e.pender = ep
			break
		}
	}
	return e
}

// ended reports, for a read that returned bytes, whether the replayable
// period ended before them (under the session lock, before they are
// processed). The first read always counts: a listener replays early
// bytes it read to classify the carrier in it.
func (e *earlyEnd) ended() bool {
	if !e.open {
		return false
	}
	e.reads++
	if e.reads == 1 || e.pender != nil && e.pender.ReadEarly() {
		return false
	}
	e.open = false
	return true
}

// RememberedParameters returns the plain QMux peer's parameters for a
// later carrier resumption. Store them with that resumption context.
func (c *Conn) RememberedParameters() []byte {
	if !c.ok() {
		return nil
	}
	return lockedValue(c, func() []byte {
		p, ok := c.s.PeerParams()
		if !ok || !c.s.Established() || p.IsZmux() {
			return nil
		}
		b, err := wire.AppendParams(nil, p)
		if err != nil {
			return nil
		}
		return b
	})
}

func decodeRemembered(b []byte) *wire.Params {
	if len(b) == 0 {
		return nil
	}
	var p wire.Params
	if wire.DecodeParams(b, &p) != nil || p.HasZmuxEvidence() {
		return nil
	}
	return &p
}

// watchEarly follows the bootstrap carrier's early data (after Start).
func (c *Conn) watchEarly(p PipeIO, ec EarlyClientCarrier) {
	c.side.add()
	labels.Go(c.sessionLabels(), "early-verdict", func() { c.earlyVerdict(ec, p) })
}

// earlyIn is the bootstrap carrier of a server whose streams arriving in
// carrier early data are replayable. The session is marked (CarrierEarlyIn)
// before the bootstrap reader starts, so no early stream is missed.
func earlyIn(p PipeIO) (EarlyServerCarrier, bool) {
	es, ok := p.W.(EarlyServerCarrier)
	return es, ok && es.UsedEarlyData()
}

// earlyCarrier returns the verdict source for a plain QMux 0-RTT attempt.
func earlyCarrier(p PipeIO, e *EarlyData) (EarlyClientCarrier, bool) {
	ec, ok := p.W.(EarlyClientCarrier)
	return ec, ok && e.PlainQMux && e.Replayable && ec.SendsEarlyData() && decodeRemembered(e.Remembered) != nil
}

// failRestartLocked closes the session after a failed early-data restart
// and starts the stopped bootstrap writer again, so that the
// CONNECTION_CLOSE reaches the peer on the carrier it has.
func (c *Conn) failRestartLocked(old *pipeDrv, reason string) {
	c.s.EarlyDiscarded()
	c.s.FailInternal(reason)
	if old != nil && !old.dead && c.pipes.get(0) == old {
		old.wstop = false
		c.queuePipeWriterLocked(old)
	}
}

// awaitVerdict holds the bootstrap carrier's first bytes until the verdict
// has been applied. A server speaks as soon as its carrier decided, so the
// reader can have the peer's parameters while earlyVerdict has yet to take
// the lock; delivered first, they would end the session's chance to restart
// and hide that the peer never saw this side's parameters.
func (c *Conn) awaitVerdict(pd *pipeDrv, lane uint64) {
	if pd.id != 0 || lane != 0 || c.verdictDone == nil {
		return
	}
	select {
	case <-c.verdictDone:
	case <-c.done:
	}
}

// earlyVerdict applies the carrier's verdict; on rejection the restart
// hook is called first, and a failing hook fails the session. boot is
// the bootstrap pipe.
func (c *Conn) earlyVerdict(ec EarlyClientCarrier, boot PipeIO) {
	defer c.side.done()
	defer close(c.verdictDone)
	var ok bool
	var err error
	if !safeLog(c.cfg.Logger, "EarlyClientCarrier.EarlyAccepted", func() { ok, err = ec.EarlyAccepted(c.ctx) }) {
		c.locked(func() { c.s.FailInternal("the early carrier's verdict panicked") })
		return
	}
	if err != nil {
		return // the carrier failed: the pipe's own end reports it
	}
	if ok {
		c.locked(func() {
			c.s.CarrierEarlyAccepted()
		})
		return
	}
	// What the carrier is given from here on follows the restart: the
	// bootstrap writer stops before RestartEarly is called.
	var old *pipeDrv
	var wdone chan struct{}
	c.locked(func() {
		old = c.pipes.get(0)
		if old != nil && !old.dead {
			old.wstop = true
			old.writer.wake.FireLocked()
			if old.writer.running {
				old.wdone = make(chan struct{})
				wdone = old.wdone
			}
		}
	})
	if wdone != nil {
		select {
		case <-wdone:
		case <-c.done:
			return
		}
	}
	var p PipeIO
	err = hostCall(c.cfg.Logger, "EarlyClientCarrier.RestartEarly", func() (err error) {
		p, err = ec.RestartEarly(c.ctx)
		return err
	}) // a failure, a panic included, fails the session below
	if err == nil && p.R == nil && p.W == nil {
		err = errors.New("no pipe halves")
	}
	if err == nil {
		// The restart's closer owns the halves of p that are not the boot
		// carrier's (a restart that returned one new half and one old
		// included); the boot carrier stays its pipe's.
		var r, w io.Closer
		if p.R != nil && !carrierio.SameHalf(p.R, boot.R) {
			r = p.R
		}
		if p.W != nil && !carrierio.SameHalf(p.W, boot.W) {
			w = p.W
		}
		p.own = carrierio.NewCloser(r, w)
		err = p.validate()
		if err != nil {
			closePipe(p)
		}
	}
	if err != nil {
		c.locked(func() {
			c.failRestartLocked(old, "early data restart failed")
		})
		return
	}
	p.Carrier, p.Label, p.FateGroup, p.Variant = boot.Carrier, boot.Label, boot.FateGroup, boot.Variant
	sameR, sameW := carrierio.SameHalf(p.R, boot.R), carrierio.SameHalf(p.W, boot.W)
	a, err := c.preparePipe(0, p, p, 0)
	if err != nil {
		closePipe(p)
		c.locked(func() { c.failRestartLocked(old, "early carrier properties") })
		return
	}
	pd, info := a.pd, a.info
	flight, err := c.reserveReceiveFlight(p.R)
	if err != nil {
		closePipe(p)
		c.locked(func() { c.failRestartLocked(old, "early carrier memory") })
		return
	}
	defer flight.Release()
	var discard bool
	defer func() {
		if discard {
			closePipe(p)
		}
	}()
	c.locked(func() {
		if c.closing || old == nil || old.retiring || c.pipes.get(0) != old {
			discard = true
			return
		}
		if sameR || sameW {
			// The same carrier past its handshake: its reader goes on, its
			// writer starts again on the restarted session.
			if !sameR || !sameW || p.Framing != boot.Framing || !c.s.RestartEarly(info, &old.writer.poll, false, c.clk.now()) {
				discard = true
				c.failRestartLocked(old, "early data restart failed")
				return
			}
			old.wstop = false
			c.queuePipeWriterLocked(old)
			return
		}
		if acct := old.end.accounting; acct != nil && acct.checkSources(p.ReceiveSource, p.SendSource, true, true) != nil {
			discard = true
			c.failRestartLocked(old, "early carrier accounting sources")
			return
		}
		if !c.s.CanAcquireCarriers(pd.physical) {
			discard = true
			c.failRestartLocked(old, "early carrier capacity exhausted")
			return
		}
		if !c.s.RestartEarly(info, &pd.writer.poll, true, c.clk.now()) {
			// The verdict contradicts what the early carrier delivered (the
			// peer's parameters arrived on it): fail rather than mix carriers.
			discard = true
			c.failRestartLocked(old, "early data rejected after the peer's parameters")
			return
		}
		old.dead = true // its goroutines no longer report to the core
		old.accountSegment.retire()
		pd.end = old.end // a handle of pipe 0 follows the restart
		pd.end.drv.Store(pd)
		if err := c.startBootstrapLocked(a, &flight); err != nil {
			c.s.EndInternal(err.Error())
		}
		old.worker("early-close", old.closeAll) // its reader ends with its carrier
	})
}
