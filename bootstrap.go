package zmux

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sync"

	"github.com/zmuxio/zmux-go/adapter"
	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/varint"
)

// bootstrap is the setup of one inbound carrier toward a new session. The
// classifier owns the funded candidate and any offer; an installed driver
// owns the grant, the write and the close together; adoption by the
// session removes the last obligation from setup. phase says which holds,
// and finish alone ends the setup.
type bootstrap struct {
	l        *Listener
	owner    *attachment
	cfg      *Config
	ticket   *sessionTicket
	receiver *pendingChannel
	offer    *parameterOffer
	driver   *bootstrapDriver
	outcome  setupOutcome // the decision, fixed once (decide)
	cc       core.Config
	mu       sync.Mutex // outcome and finished: a first read's interrupt decides concurrently
	phase    bootPhase
	proposed bool // the carrier has already requested its offer configuration
	finished bool
}

// offerKind is how the parameters record reaches the carrier.
type offerKind uint8

const (
	offerStandalone offerKind = iota // the listener writes it (write)
	offerReply                       // a secure layer delivered it inside its Reply
)

// An offer exists only once a standalone writer owns the record, or seal
// has delivered its entire Reply. An uncommitted proposal owns neither.
type parameterOffer struct {
	channel adapter.DatagramChannel
	write   *parameterWrite // offerStandalone only
	record  []byte
	mode    RecordMode
	framing Framing
	kind    offerKind
}

type bootstrapDriver struct {
	c  *Conn
	pd *pipeDrv
}

func (l *Listener) newBootstrap(owner *attachment) *bootstrap {
	bp := &bootstrap{l: l, owner: owner, cfg: l.cfg.Config}
	owner.boot = bp
	return bp
}

type drainPolicy struct {
	drainReason string
	draining    bool
}

func (l *Listener) drainPolicy() drainPolicy {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return drainPolicy{l.drainReason, l.draining}
}

// prepare resolves the session once the carrier is ready. Only an offer,
// planned or sent, fixes the transport parameters and owns a receive grant.
func (bp *bootstrap) prepare(ctx context.Context, id CarrierIdentity) error {
	if bp.offer == nil {
		bp.dropCandidate()
	}
	if bp.owner.policy.draining {
		// Resolve only the standalone record. An offer already owns its settings.
		if bp.offer == nil {
			if err := bp.refusalSettings(); err != nil {
				return err
			}
		}
		bp.phase = bootSelected
		return errRefused
	}
	cfg, err := bp.l.sessionConfig(ctx, id, bp)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if bp.offer != nil {
		if err := bp.adoptOffer(cfg); err != nil {
			return err
		}
		bp.phase = bootSelected
		return nil
	}
	bp.cfg = cfg
	bp.cc, err = cfg.coreConfig(core.RoleResponder, core.RoleResponder)
	if err != nil {
		return err
	}
	bp.phase = bootSelected
	return bp.reserve()
}

// refusalSettings resolves the parameters of a refused session from the
// base configuration. They reserve nothing and replace what an offer that
// was never sent reserved.
func (bp *bootstrap) refusalSettings() error {
	bp.dropCandidate()
	cc, err := bp.cfg.coreSettings(core.RoleResponder, core.RoleResponder)
	if err != nil {
		return err
	}
	bp.cc = cc
	randomizeParams(&bp.cc.Local)
	bp.setLocator()
	return nil
}

// sessionCore is the session's core configuration. A provisional session
// holds its handshake deadline: the setup clock judges it until the
// session adopts the carrier (ArmHandshake).
func (bp *bootstrap) sessionCore(provisional bool) core.Config {
	cc := bp.cc
	if provisional {
		cc.HoldHandshake = true
	} else {
		cc.HandshakeDeadline = new(bp.owner.clock.handshakeDeadline())
	}
	return cc
}

func (bp *bootstrap) dropCandidate() {
	bp.locatorDone()
	bp.cc.ReleaseReserved()
	bp.offer = nil
}

func (bp *bootstrap) setLocator() {
	cc := &bp.cc
	if cc.Local.Has&wire.HasMultipath != 0 {
		loc := make([]byte, 16)
		n := copy(loc, bp.l.cfg.InstanceID)
		_, _ = rand.Read(loc[n:])
		cc.Local.Locator = loc
		cc.LocatorPrefix = loc[:n]
	}
}

// reserve fixes the locator and funds the receive grant before publication.
// Until the carrier is identified the grant is only an offer.
func (bp *bootstrap) reserve() error {
	bp.setLocator()
	cc := &bp.cc
	cc.Budget = bp.l.budget
	if a := bp.owner; a != nil && a.classification != nil && !a.classification.Bootstrap(bp.l.budget, receiveFlightSize(a.pipe.R)) {
		return ErrMemoryBudget
	}
	reserve := cc.ReserveReceive
	if bp.phase < bootIdentified {
		reserve = cc.ReserveOffer
	}
	err := reserve()
	if a := bp.owner; err != nil && a != nil && a.classification != nil {
		// An unfunded offer leaves only the smaller classification live.
		a.classification.Classify(bp.l.budget, classificationSpace)
	}
	return err
}

// establish runs once, at the first point the carrier is known to be a
// new session. Selection runs under the session handshake deadline, which
// the setup clock judges until the session adopts the carrier. A failure
// finishes the setup.
func (bp *bootstrap) establish(ctx context.Context, wait *attachment, id CarrierIdentity) error {
	p := wait.pipe
	wait.clock.identify()
	bp.identified()
	err := wait.cancellation(ctx)
	if err == nil {
		err = bp.prepare(ctx, id)
	}
	if err == nil || bp.phase == bootSelected {
		// A standalone refusal also needs the adapter's success head.
		if headErr := wait.acceptHead(ctx); headErr != nil {
			err = headErr
		}
		if wait.clock.expired(bp.l.clk.Now()) != boundNone {
			err = &HandshakeTimeoutError{}
			bp.finish(p, silentOutcome(err), nil)
			return err
		}
	}
	if err == nil {
		err = bp.present(p)
	}
	cancelled := wait.cancellation(ctx)
	if err == nil {
		err = cancelled
	}
	if err != nil {
		o := bp.failureOutcome(err, cancelled)
		bp.finish(p, o, nil)
		return o.err
	}
	return nil
}

// identified marks the carrier as a new session the listener took on.
func (bp *bootstrap) identified() {
	bp.cc.ConfirmOffer()
	if bp.phase < bootIdentified {
		bp.phase = bootIdentified
	}
}

// install moves the receive grant to c, whose driver serializes behind
// any submitted offer. Setup only borrows the remaining configuration
// until reader adoption.
func (bp *bootstrap) install(c *Conn, pd *pipeDrv) *bootstrapDriver {
	d := &bootstrapDriver{c: c, pd: pd}
	bp.driver, bp.phase = d, bootInstalled
	bp.cc.TransferReserved()
	bp.owner.attach(pd)
	return d
}

// present installs the provisional session: only its writer runs until the
// listener hands off the reader. A session that could not be made gives
// back the grant it took; the caller finishes the setup.
func (bp *bootstrap) present(p PipeIO) error {
	c, a, err := prepareConn(p, bp.cfg, bp.sessionCore(true), false)
	if err != nil {
		if c != nil {
			bp.cc.TransferReserved()
			c.Abort(0, bootAbortReason(err))
		}
		return err
	}
	if bp.ticket == nil {
		bp.ticket = bp.l.registry.presented(string(bp.cc.Local.Locator))
	}
	bp.install(c, a.pd)
	return lockedError(c, func() error {
		return c.presentBootLocked(a, bp.offer, bp)
	})
}

// adopt hands the carrier to the session, which owns its close from now.
func (bp *bootstrap) adopt() {
	bp.driver, bp.phase = nil, bootAdopted
}

// dispose gives back what no outcome took: the receiver of a planned
// offer that no session adopted and an unused candidate. It decides
// nothing.
func (bp *bootstrap) dispose() {
	bp.sharedWrite().withdraw()
	bp.dropCandidate()
	bp.receiver.stopReceiving()
	bp.receiver = nil
}

func (offer *parameterOffer) settings(cfg *Config) (core.Config, error) {
	cc, err := cfg.coreSettings(core.RoleResponder, core.RoleResponder)
	if err == nil {
		if offer.kind == offerReply {
			secureFirstConfig(&cc, offer.mode)
		}
		cc.PresentParams(offer.channel != nil)
	}
	return cc, err
}

// replyOffer plans the parameters a transform carries in its handshake.
// The transform commits the record only after the whole message holding
// it was written. An unused proposal fixes no settings. facts is what the
// transform knows of the client (OfferRequest.Layer).
func (bp *bootstrap) replyOffer(ctx context.Context, ch adapter.DatagramChannel, mode RecordMode, framing Framing, facts any, s *SetupControl) (*ParameterOffer, error) {
	offer := &parameterOffer{channel: ch, mode: mode, framing: framing, kind: offerReply}
	if ok, err := bp.planRecord(ctx, offer, facts); err != nil {
		return nil, err
	} else if !ok {
		return noOffer, nil
	}
	return newParameterOffer(offer.record, func() error { return bp.prepareReceiver(offer) },
		func() { bp.offer, bp.phase = offer, bootOffered }, s), nil
}

// replied reports parameters a secure layer delivered in its Reply.
func (bp *bootstrap) replied() bool { return bp.offer != nil && bp.offer.kind == offerReply }

// planRecord selects the offered configuration and reserves the proposed
// grant without drawing a direction budget. A failed candidate is separate
// from the final session decision; only an invalid selection is an error.
func (bp *bootstrap) planRecord(ctx context.Context, offer *parameterOffer, hello any) (bool, error) {
	if !bp.proposed {
		bp.proposed = true
		if err := bp.selectOffer(ctx, hello); err != nil {
			return false, err
		}
	}
	if !bp.cfg.EnableDatagrams || offer.mode == RecordSealed {
		offer.channel = nil
	}
	var err error
	if bp.cc, err = offer.settings(bp.cfg); err != nil {
		return false, fmt.Errorf("%w: %w", errOfferSelection, err)
	}
	return bp.planGrant(offer), nil
}

// planGrant reserves the selected grant and encodes its record. A carrier
// it does not fit offers nothing.
func (bp *bootstrap) planGrant(offer *parameterOffer) bool {
	// Classification may still identify a Join, a lane, or a new session
	// for which SessionConfig selects a different source.
	if bp.cfg.Runtime.Accounting.checkPipe(bp.owner.pipe) != nil || offer.kind == offerStandalone && !bp.unmanagedAllowed(bp.owner.pipe) {
		return false
	}
	randomizeParams(&bp.cc.Local)
	if bp.reserve() != nil {
		return false
	}
	rec, err := paramsRecordBytes(&bp.cc.Local, core.Framing(offer.framing))
	if err != nil {
		return false
	}
	bp.ticket = bp.l.registry.presented(string(bp.cc.Local.Locator))
	offer.record = rec
	return true
}

// errOfferSelection marks a carrier refused because OfferConfig failed.
var errOfferSelection = errors.New("zmux: OfferConfig")

// errRepeatedOffer refuses a layer that proposes a second offer.
var errRepeatedOffer = errors.New("zmux: parameters offered twice")

// selectOffer takes the configuration OfferConfig selects for this
// carrier as the base of its offer and of its session.
func (bp *bootstrap) selectOffer(ctx context.Context, hello any) error {
	l := bp.l
	bp.cfg = l.cfg.Config
	f := l.cfg.OfferConfig
	if f == nil {
		return nil
	}
	r := &OfferRequest{CarrierIdentity: l.identity(bp.owner), Layer: hello}
	var cfg *Config
	if !safeLog(l.cfg.Logger, "ListenerConfig.OfferConfig", func() { cfg = f(ctx, r) }) {
		return fmt.Errorf("%w: %w", errOfferSelection, errConfigPanic)
	}
	if cfg == nil {
		return nil
	}
	resolved, err := l.copySessionConfig(cfg)
	if err != nil {
		if l.cfg.Logger != nil {
			l.cfg.Logger.Warn("zmux: ListenerConfig.OfferConfig returned an invalid Config", "error", err.Error())
		}
		return fmt.Errorf("%w: %w", errOfferSelection, err)
	}
	bp.cfg = resolved
	return nil
}

// unmanagedAllowed reports whether p can carry this listener's parameters
// as a standalone record under the current settings.
func (bp *bootstrap) unmanagedAllowed(p PipeIO) bool {
	auth := &bp.cfg.Multipath.PipeAuth
	return auth.validateUnmanaged(&bp.cc, auth.Exporter && bootExporters(p, false) != nil) == nil
}

// Both standalone and embedded parameters use the same readiness gate.
// An unused Reply proposal registers no receiver.
func (bp *bootstrap) prepareReceiver(offer *parameterOffer) error {
	if offer.channel == nil {
		return nil
	}
	bp.receiver = &pendingChannel{}
	return bp.receiver.register(offer.channel, &bp.cc)
}

// paramsRecordBytes is the record with the transport parameters local
// alone, as a bootstrap pipe of framing writes it first.
func paramsRecordBytes(local *wire.Params, framing core.Framing) ([]byte, *wire.Error) {
	block, err := wire.AppendParams(nil, local)
	if err != nil {
		return nil, err
	}
	frame := wire.AppendTransportParams(nil, block)
	if framing == core.FramingRecords {
		return frame, nil
	}
	return append(varint.AppendVarint(nil, uint64(len(frame))), frame...), nil
}

// adoptOffer binds the final configuration to the offered parameters.
// An offer binds once planned, whether or not its write has started, so
// a conflicting selection is refused independently of shaping delays.
func (bp *bootstrap) adoptOffer(cfg *Config) error {
	if cfg != bp.cfg {
		cc, err := bp.offer.settings(cfg)
		if err != nil {
			return err
		}
		if !cc.AdoptParams(&bp.cc) {
			return fmt.Errorf("%w: SessionConfig changed the offered transport parameters", ErrInvalidConfig)
		}
		bp.cc, bp.cfg = cc, cfg
	}
	return bp.configureShaping()
}

// Resolve the selected plan once. If the host supplies an invalid policy,
// its factory cannot be used even for the refusal.
func (bp *bootstrap) configureShaping() error {
	err := bp.cfg.configureShaping(&bp.cc)
	if err != nil {
		bp.cfg = bp.cfg.Clone()
		bp.cfg.Shaping.Shaper = nil
	}
	return err
}

func (bp *bootstrap) checkCarried(p PipeIO) error {
	mode, secure := secureFirstMode(p)
	if p.R == nil || p.W == nil || !secure || mode != bp.offer.mode || p.Framing != bp.offer.framing {
		return fmt.Errorf("%w: layer did not carry the complete parameters record in its offered mode", ErrInvalidConfig)
	}
	return nil
}

// locatorDone gives up the ticket setup presented: the session that
// registered it resolves it, otherwise the presentation is dropped.
func (bp *bootstrap) locatorDone() {
	if bp != nil && bp.ticket != nil {
		bp.ticket.drop()
		bp.ticket = nil
	}
}

// startSession starts a server session on a carrier whose first record is
// QX_TRANSPORT_PARAMETERS. The inner peer takes precedence over entry.
// A session startCore returns with an error has cancelled its setup and
// ends by itself.
//
//goland:noinspection GoResourceLeak
func (l *Listener) startSession(ctx context.Context, p PipeIO, admitted, entry any, wait *attachment) error {
	bp := wait.boot
	cfg, cc := bp.cfg, bp.sessionCore(false)
	bp.cc = core.Config{} // startCore now owns any unconsumed reservation
	if bp.phase != bootInstalled {
		bp.adopt() // and the carrier
	}

	// The setup context bounds establishment and publication.
	c, err := startCore(ctx, p, cfg, cc, l, admitted, entry, wait)
	if err != nil {
		bp.finish(p, closeOutcome(nil, err), nil)
		return err
	}
	refuse, err := l.publishBootstrap(ctx, c, wait)
	if err != nil {
		err = c.endBootstrap(l, err)
		bp.finish(p, closeOutcome(nil, err), nil)
		return err
	}
	if refuse {
		// The session refused itself behind its parameters.
		bp.finish(p, refuseOutcome(nil, errRefused), nil)
		return errRefused
	}
	return nil
}

// The provisional driver runs the bootstrap handshake under setup
// ownership. Publication or refusal decides the attachment only after
// establishment. The listener lock serializes publishers with its cutoff.
//
// Publication runs in three steps so that no lock waits on pmu: under the
// session lock and mu it commits, registers the session and reserves its
// place in the Accept queue (a full queue refuses here); with both locks
// released it gives back the pending slots; and under mu alone it queues
// the session. Accept therefore returns a session only after its slots are
// free. A Close or Shutdown in between returns the reservation and aborts
// the session, which is already registered and so was or will be closed.
func (l *Listener) publishBootstrap(ctx context.Context, c *Conn, wait *attachment) (bool, error) {
	queued := false
	refuse, err := lockedResult(c, func() (bool, error) {
		if c.closing || c.s.State() >= core.StateClosing {
			return false, c.errLocked()
		}
		if !c.s.Established() {
			return false, errRejected
		}
		l.mu.Lock()
		defer l.mu.Unlock()
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if l.stopCtx.Err() != nil {
			return false, net.ErrClosed
		}
		state := setupAttached
		var reason string
		var refuse bool
		switch {
		case l.shuttingDown:
			refuse, reason = true, l.drainReason
		case len(l.accept)+l.queueHeld >= l.cfg.Backlog:
			refuse, reason = true, "backlog"
		}
		if refuse {
			state = setupRejecting
		}
		if wait != nil {
			if err := wait.commitLocked(ctx, setupBootstrap, state); err != nil {
				return false, err
			}
		}
		if refuse {
			c.refuseLocked(reason)
		} else {
			if !l.registry.publish(c) {
				return false, net.ErrClosed
			}
			c.setup.ticket = nil // BeforeActive is due from now
			l.queueHeld++
			queued = true
			l.pipeAttachedLocked(c, 0, c.endLocked(0))
		}
		return refuse, nil
	})
	if queued {
		if err == nil {
			c.onAbandon = wait.boot.abandonment()
			wait.boot.finish(PipeIO{}, setupOutcome{kind: setupPublish}, nil)
		}
		l.enqueue(c, wait, err == nil)
	}
	return refuse, err
}

func (c *Conn) endBootstrap(l *Listener, err error) error {
	if reason, ok := l.shutdownCancellation(err); ok {
		c.locked(func() { c.refuseLocked(reason) })
		return errRefused
	}
	c.cancelSetup()
	return err
}

func (c *Conn) refuseLocked(reason string) {
	c.s.SetNow(c.clk.now())
	c.setup.releaseHold()
	c.s.Refuse(reason)
}

// enqueue completes a publication with no lock held: the slots go back
// first, then the session takes the place it reserved. The place cannot be
// lost to another publisher, so the send never blocks.
// A publication that failed after reserving (ok false) only returns the
// reservation and the slots: the caller ends the session.
func (l *Listener) enqueue(c *Conn, wait *attachment, ok bool) {
	if wait != nil {
		wait.leave()
	}
	l.mu.Lock()
	l.queueHeld--
	stopped := l.closed || l.shuttingDown
	if ok && !stopped {
		l.accept = append(l.accept, c)
		if len(l.accept) == 1 {
			l.acceptReady <- struct{}{}
		}
	}
	l.mu.Unlock()
	if ok && stopped {
		l.abandon(c)
	}
}

func (l *Listener) shutdownCancellation(err error) (string, bool) {
	if l == nil || !errors.Is(err, net.ErrClosed) && !errors.Is(err, context.Canceled) {
		return "", false
	}
	return l.shutdownReason()
}

// shutdownReason remains available after Shutdown's final Close.
func (l *Listener) shutdownReason() (string, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.drainReason, l.shuttingDown
}

// abandon ends a published session that Accept never returned.
func (l *Listener) abandon(c *Conn) {
	if reason, ok := l.shutdownReason(); ok {
		c.locked(func() { c.refuseLocked(reason) })
	} else {
		c.Abort(0, "")
	}
	if f := c.onAbandon; f != nil {
		c.onAbandon = nil
		f(net.ErrClosed)
	}
}

// identitySource is where a carrier's CarrierIdentity comes from: the
// arrival's source and admission value, and the outer carrier once its
// handshake completed.
type identitySource struct {
	source netip.AddrPort
	entry  any
	info   *CarrierInfo
}

// identity is the setup hooks' view of the carrier as it is now. Before
// the outer handshake completes, Info shows the handshake still running.
func (l *Listener) identity(wait *attachment) CarrierIdentity {
	id := &wait.identity
	info := id.info
	if info == nil {
		info = l.carrierInfo(wait.pipe, id.source)
	}
	admitted := carrierPeer(wait.pipe)
	if admitted == nil {
		admitted = id.entry
	}
	return CarrierIdentity{Info: info, Entry: id.entry, Admitted: admitted}
}

// carrierInfo snapshots the outer carrier for the setup hooks, before a
// transform replaces its halves; nil for a listener without them.
func (l *Listener) carrierInfo(p PipeIO, src netip.AddrPort) *CarrierInfo {
	if l.cfg.SessionConfig == nil && l.cfg.OfferConfig == nil && l.cfg.OnAbandon == nil {
		return nil
	}
	info := &CarrierInfo{Source: src, Peer: peerOf(p)}
	if !info.Source.IsValid() {
		info.Source = info.Peer
	}
	if cs, ok := TerminatedTLS(p); ok {
		info.TLS = &cs
	} else if cs, ok := runningTLS(p); ok {
		info.TLS = &cs
	}
	return info
}

// runningTLS is the state of a TLS (or QUIC) handshake of p that this
// process runs and that has not completed yet.
func runningTLS(p PipeIO) (tls.ConnectionState, bool) {
	for _, hc := range pendingHandshakes(p) {
		if s, ok := hc.(adapter.ConnectionStater); ok {
			return s.ConnectionState(), true
		}
	}
	return tls.ConnectionState{}, false
}

// sessionConfig returns the base of this carrier, the configuration
// OfferConfig selected or the listener's, or the one SessionConfig
// selects for the new session.
func (l *Listener) sessionConfig(ctx context.Context, id CarrierIdentity, bp *bootstrap) (*Config, error) {
	base := bp.cfg
	f := l.cfg.SessionConfig
	if f == nil {
		return base, nil
	}
	r := &SessionRequest{CarrierIdentity: id}
	if bp.offer != nil {
		r.Offered = base.Clone()
	}
	var cfg *Config
	var err error
	if !safeLog(l.cfg.Logger, "ListenerConfig.SessionConfig", func() { cfg, err = f(ctx, r) }) {
		err = errConfigPanic
	} else if err != nil && l.cfg.Logger != nil {
		var src string
		if id.Info != nil {
			src = id.Info.Source.String()
		}
		l.cfg.Logger.Warn("zmux: ListenerConfig.SessionConfig refused a session", "source", src, "error", err.Error())
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errSessionSelection, err)
	}
	if cfg == nil {
		return base, nil
	}
	return l.copySessionConfig(cfg)
}

// copySessionConfig takes a selected configuration. The clock and the
// inbound setup bounds stay the listener's: the ClockDomain must be unset
// or the listener's, and HandshakeTimeout unset (ListenerConfig.Limits.HandshakeTimeout).
func (l *Listener) copySessionConfig(cfg *Config) (*Config, error) {
	if err := cfg.checkInbound(); err != nil {
		return nil, err
	}
	resolved := cfg.Clone()
	if resolved.Runtime.ClockDomain == nil {
		resolved.Runtime.ClockDomain = l.cfg.Config.Runtime.ClockDomain
	} else if resolved.Runtime.ClockDomain.resolved() != l.cfg.Config.Runtime.ClockDomain.resolved() {
		return nil, fmt.Errorf("%w: Config.Runtime.ClockDomain differs, use nil or the listener clock: %w", ErrInvalidConfig, ErrClockDomainMismatch)
	}
	return resolved, nil
}
