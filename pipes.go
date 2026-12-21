package zmux

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/join"
	"github.com/zmuxio/zmux-go/shaping"
)

// PipeOptions are the options of an attachment. The zero value is a
// bidirectional pipe that follows the peer's priority requests and the
// session's defaults.
//
// The fields of PipeUpdate (SendPriority, ReceivePriority, SendStandby,
// ReceiveStandby, Weight, Probation, Liveness, QualityBand) and RecordMode
// are Change values of the same types as in PipeUpdate: at AddPipe the zero
// Change and Clear both mean the default and Set gives a value, the zero
// value included, as in SendStandby: Set(true) or Weight: Set(uint64(0)).
// A set Send field wins over the peer's request (PIPE_STATUS), which can
// change at any time; the Receive fields are always sent: the Hello
// carries a request for the peer's outbound direction.
type PipeOptions struct {
	// Label names the pipe in statistics.
	Label string
	// Liveness are the pipe's own liveness settings; a zero field follows
	// the session's (Config.Scheduling.Liveness). Default: the session's.
	Liveness Change[PipeLiveness]
	// QualityBand is the pipe's own quality band for EventPipeQualityChanged
	// (its outbound direction). Default: the session's (Conn.Observation().SetQualityBand).
	// Set(QualityBand{}) turns the pipe's reports off whatever the
	// session's band is (the zero band is both halves off). A receive-only
	// pipe has none: setting it is an ErrInvalidConfig error.
	QualityBand Change[QualityBand]
	// SendPriority is the tier of the local outbound direction (lower is
	// preferred). Default: the peer's request, else tier 0.
	SendPriority Change[uint64]
	// ReceivePriority is the tier requested for the peer's outbound
	// direction. Default: tier 0.
	ReceivePriority Change[uint64]
	// Weight is the share for SchedulerSpreadRoundRobin and the factor of
	// SchedulerSpreadRateWeighted. Default 1; 0 excludes the pipe unless
	// every candidate has 0.
	Weight Change[uint64]
	// Probation is the base of the pipe's probation. Default (and Set(0)):
	// the session's (Scheduling.Probation); a negative value turns
	// the pipe's probation off.
	Probation Change[time.Duration]
	// FateGroup groups pipes that share a path; a pipe that replaces a
	// failed one on the same path reuses its fate group. 0: the carrier's
	// PipeIO.FateGroup, else none (an independent path).
	FateGroup uint64
	// KeyGroup is the key-exchange group of the Join's key share. Zero:
	// group 1 when it is usable, otherwise group 2. A group that is not
	// usable in the session fails AddPipe with ErrInvalidConfig.
	KeyGroup uint64
	// SendStandby makes the local outbound direction carry data only on
	// failover. Default: the peer's request, else active.
	SendStandby Change[bool]
	// ReceiveStandby asks the peer to make its outbound direction standby.
	// Default: active.
	ReceiveStandby Change[bool]
	// RecordMode is the record mode of this carrier. Default:
	// Config.Security.RecordPolicy, else RecordSealed.
	RecordMode Change[RecordMode]
	// Direction from the local endpoint: DirectionBidirectional (the zero
	// value), DirectionSendOnly (an uplink) or DirectionReceiveOnly (a downlink).
	Direction Direction
	// Hold joins the attachment held: it stays
	// joined and probed but carries no traffic in either direction until
	// PipeUpdate.Hold releases it.
	Hold bool
	// ReturnOnReply makes AddPipe return at the verified Reply instead of
	// once the peer has attached the pipe. The caller then keeps the
	// session's other pipes until Pipe.WaitAttached returns.
	ReturnOnReply bool
}

func (o *PipeOptions) join(dir Direction) (core.JoinOptions, error) {
	var j core.JoinOptions
	j.Dir = 2 // DirectionBidirectional, and any value out of range
	switch dir {
	case DirectionSendOnly:
		j.Dir = 0
	case DirectionReceiveOnly:
		j.Dir = 1
	case DirectionBidirectional:
	}
	live, _ := o.Liveness.get()
	var err error
	if j.Live, err = live.core(); err != nil {
		return j, err
	}
	if _, ok := o.QualityBand.get(); ok {
		if dir == DirectionReceiveOnly {
			return j, fmt.Errorf("%w: QualityBand on a receive-only pipe", ErrInvalidConfig)
		}
		if _, err = o.QualityBand.v.core(); err != nil {
			return j, err
		}
	}
	j.FateGroup, j.Group = o.FateGroup, o.KeyGroup
	if v, ok := o.SendPriority.get(); ok {
		j.SendPriority = &v
	}
	if v, ok := o.SendStandby.get(); ok {
		j.SendStandby = &v
	}
	j.RecvPriority, _ = o.ReceivePriority.get()
	j.RecvStandby, _ = o.ReceiveStandby.get()
	j.Hold = o.Hold
	j.Weight = 1
	if v, ok := o.Weight.get(); ok {
		j.Weight, j.WeightSet = v, true
	}
	if v, ok := o.Probation.get(); ok && v != 0 {
		d := core.Duration(max(v, 0)) // 0: off
		j.Probation = &d
	}
	return j, nil
}

// PipeID identifies a pipe for the life of its session; the bootstrap pipe
// is 0. It is an unsigned 62-bit value.
type PipeID uint64

// UnassignedPipeID identifies an outbound JoinReport whose setup failed
// before the protocol allocated a pipe ID. It is outside the wire ID space.
const UnassignedPipeID PipeID = 1 << 62

// Pipe is one attachment of a session. Its methods are safe for concurrent
// use; they fail with ErrPipeGone once the attachment is retired.
type Pipe struct {
	c   *Conn
	end *pipeEnd // never nil
	id  uint64
}

// ok reports a pipe the package made: neither nil nor the zero value.
func (p *Pipe) ok() bool { return p != nil && p.c != nil }

// JoinRef returns the reference of the Join that attached the pipe, the
// key of its JoinReport; zero for the bootstrap pipe.
func (p *Pipe) JoinRef() JoinRef {
	if !p.ok() {
		return 0
	}
	var ref JoinRef
	p.c.locked(func() {
		if o := p.end.join; o != nil {
			ref = o.ref
		}
	})
	return ref
}

// ID returns the pipe ID.
func (p *Pipe) ID() PipeID {
	if !p.ok() {
		return 0
	}
	return PipeID(p.id)
}

// admittedValue is the Decision.Value of the admission that accepted the
// pipe's carrier (AdmittedAs).
func (p *Pipe) admittedValue() any {
	if p.id == 0 {
		return p.c.admitted
	}
	return lockedValue(p.c, func() any {
		if pd := p.c.pipes.get(p.id); pd != nil {
			return pd.admitted
		}
		return nil
	})
}

// AddPipe joins a new carrier to the session with the Join handshake and returns
// once the peer has attached the pipe (Pipe.WaitAttached), or with
// PipeOptions.ReturnOnReply once the Reply has been verified. ctx bounds the call,
// and otherwise Config.Timeouts.JoinTimeout. The carrier belongs to zmux from the call on:
// when AddPipe fails, ErrInvalidConfig included, it has been closed. A refusal returns ErrJoinRefused and starts the
// backoff. A join that the attachment cap or the refusal backoff holds waits for room.
// A pipe that the peer has not attached when ctx or the timeout ends is aborted, and
// ctx's error returned; one that fails or goes first returns ErrPipeGone. A send-only
// pipe is attached by an acknowledgement, which the peer sends on an inbound
// direction: without another pipe that receives, the default wait lasts until the
// deadline. In Bound, a carrier whose handshake (a *tls.Conn half, or a adapter.Handshaker)
// has not completed is first driven through it with ctx; a failed handshake closes it.
// On a session that returned before establishment (EarlyData), AddPipe first waits for it.
func (c *Conn) AddPipe(ctx context.Context, p PipeIO, o PipeOptions) (*Pipe, error) {
	p = owned(p)
	if !c.ok() {
		closePipe(p)
		return nil, net.ErrClosed
	}
	deadline := c.clk.now().Add(core.Duration(c.cfg.joinTimeout()))
	out := c.newJoinOutcome(ctx, UnassignedPipeID, false, c.clk.wall(deadline), c.nextJoinRef())
	jctx, cancel := timeshim.WithDeadline(ctx, c.clk.source(), out.deadlineAt())
	defer cancel()
	return c.joinOwned(jctx, p, o, out)
}

// joinOwned drives a single attachment from validation to confirmation.
// A batch supplies the reservation and receives the same settled outcome.
func (c *Conn) joinOwned(jctx context.Context, p PipeIO, o PipeOptions, out *joinOutcome) (*Pipe, error) {
	var pp *Pipe
	err := hostCall(c.cfg.Logger, "join setup", func() error { var err error; pp, err = c.addPipeCall(jctx, p, o, out); return err })
	if err != nil {
		c.locked(func() { err = out.settleLocked(err) })
		if err != nil {
			p.own.CloseUnreleased()
			return nil, err
		}
	}
	return pp, nil
}

func (c *Conn) addPipeCall(ctx context.Context, p PipeIO, o PipeOptions, out *joinOutcome) (*Pipe, error) {
	dir := o.Direction
	if p.W == nil || p.R == nil {
		return nil, fmt.Errorf("%w: a join needs both directions of the carrier; pair two with PairedPipe", ErrInvalidConfig)
	}
	if err := p.validate(); err != nil {
		return nil, err
	}
	if o.FateGroup == 0 {
		o.FateGroup = p.FateGroup
	}
	if o.Liveness.state != 2 && p.Liveness != (PipeLiveness{}) {
		override, _ := o.Liveness.get()
		o.Liveness = Set(p.Liveness.withOverride(override))
	}
	j, err := o.join(dir)
	if err != nil {
		return nil, err
	}
	mode := RecordSealed
	rm, rmSet := o.RecordMode.get()
	switch {
	case rmSet:
		mode = rm
	case c.cfg.RecordPolicy != nil:
		pol := c.cfg.RecordPolicy
		if !safeLog(c.cfg.Logger, "Config.Security.RecordPolicy", func() { mode = pol(joinCarrierInfo(p, false)) }) {
			return nil, fmt.Errorf("%w: Config.Security.RecordPolicy panicked", ErrInvalidConfig)
		}
	}
	if mode > RecordTrusted {
		return nil, fmt.Errorf("%w: record mode %v for a join", ErrInvalidConfig, mode)
	}
	j.Mode = join.Mode(mode)
	if mode == RecordBound {
		if p.Carrier == CarrierSplit {
			return nil, fmt.Errorf("%w: Bound on a split carrier", ErrInvalidConfig)
		}
		// The handshake first: a carrier may name its connection only then.
		if handshake := pendingHandshake(p); handshake != nil {
			if err := handshake(ctx); err != nil {
				return nil, fmt.Errorf("zmux: carrier handshake: %w", err)
			}
		}
		if !IsCarrierSecure(p) {
			return nil, fmt.Errorf("%w: Bound on a carrier without a Secure declaration", ErrInvalidConfig)
		}
		if j.Binding, err = joinBinding(p); err != nil {
			return nil, err
		}
	}
	// A session that returned early (EarlyData) learns from the peer's
	// parameters whether it has multipath at all.
	if err := c.waitEstablished(ctx, nil); err != nil {
		return nil, err
	}
	pp, pd, err := c.addPipe(p, o, j, out)
	if err != nil {
		return nil, err
	}
	if b, ok := o.QualityBand.get(); ok {
		cb, _ := b.core() // checked by join
		c.locked(func() {
			_ = c.s.SetQualityBand(int64(pp.id), &cb) // join refused it on a receive-only pipe
		})
	}
	if err := hostCall(c.cfg.Logger, "join handshake", func() error { return c.joinCarrier(ctx, pd, p, dir) }); err != nil {
		return pp, err
	}
	if o.ReturnOnReply {
		c.locked(func() { err = out.repliedLocked() })
	} else {
		err = pp.WaitAttached(ctx)
	}
	return pp, err
}

// WaitAttached waits for establishment on the bootstrap pipe. It returns
// at once for a pipe the peer joined, or one this
// endpoint joined that has received a PIPE_ACK acknowledging a byte (one
// with only an inbound direction: a record). AddPipe waits for it unless
// PipeOptions.ReturnOnReply is set; until then the peer may have no state
// of the pipe, and closing the session's other pipes would leave it none. It returns
// ctx's error, ErrPipeGone once the pipe failed, closed or is gone before
// it is attached, or the session's error once the session ends.
func (p *Pipe) WaitAttached(ctx context.Context) error {
	if !p.ok() {
		return net.ErrClosed
	}
	out := p.end.join
	if out == nil { // bootstrap
		return p.c.waitEstablished(ctx, nil)
	}
	select {
	case <-out.done:
		return out.err
	case <-ctx.Done():
		var err error
		p.c.peek(func() {
			if out.settled {
				err = out.err
			} else {
				err = ctx.Err()
			}
		})
		return err
	}
}

// WaitHeld waits until this end's hold on the pipe has settled: the peer
// has applied the hold (it acknowledged the PIPE_STATUS, confirmed a held
// join, or has no outbound direction left on the attachment) and every
// record already sent on the pipe was acknowledged or reinjected. After
// that the peer sends no new traffic on it; frames it had in flight may
// still arrive. It returns ErrPipeNotHeld if this end's hold is not set,
// or is released (even if set again) while waiting; ErrPipeGone if the
// pipe fails or retires; ctx.Err() on cancellation, leaving the hold as
// it is.
func (p *Pipe) WaitHeld(ctx context.Context) error {
	if !p.ok() {
		return net.ErrClosed
	}
	c := p.c
	sig := core.NewSignal()
	defer c.locked(func() { c.s.CancelHoldWait(p.id, sig) })
	var gen uint64
	for {
		var settled bool
		var err error
		c.locked(func() {
			sig.Drain()
			gen, settled, err = c.s.HoldSettled(p.id, gen, sig)
		})
		if err != nil {
			return apiErr(err)
		}
		if settled {
			return nil
		}
		select {
		case <-sig.C:
		case <-ctx.Done():
			return ctx.Err()
		case <-c.done:
			return ErrPipeGone
		}
	}
}

func (c *Conn) addPipe(p PipeIO, o PipeOptions, j core.JoinOptions, out *joinOutcome) (*Pipe, *pipeDrv, error) {
	a, err := c.preparePipe(0, p, p, multiLowWater)
	if err != nil {
		return nil, nil, err
	}
	if j.Mode == join.Sealed {
		if err := sealedLimitErr(p, sealOverhead(p.Framing)); err != nil {
			return nil, nil, err
		}
	}
	pd, info := a.pd, a.info
	if j.Mode == join.Sealed {
		overhead := p.WriteOverhead + sealOverhead(p.Framing)
		maxRec := SealedMaxRecord
		if lim := sealedRecordLimit(p, sealOverhead(p.Framing)); lim > 0 {
			maxRec = min(maxRec, lim)
		}
		info.Framing, info.WriteOverhead, info.MaxRecord = core.FramingRecords, overhead, maxRec
		info.Channel, info.Lanes, info.TLS = false, false, false
		pd.opener, pd.channel = nil, nil
	}
	j.In, j.Out, j.OutSig, j.Kind = info, info, &pd.writer.poll, uint8(p.Carrier)
	var driver *pipeDrv
	pipe, err := lockedResult(c, func() (*Pipe, error) {
		if c.closing {
			return nil, c.errLocked()
		}
		aRun := out.attempt
		c.s.SetNow(c.clk.now())
		j.Deadline = core.Time(out.deadlineAt().Sub(c.clk.base))
		// The Join is not sent yet, so no awaited event can have happened:
		// a check before sending may refuse at the deadline. Once the Join
		// is sent, only the deadline verdict decides expiry.
		if c.s.Now() >= j.Deadline {
			return nil, ErrJoinTimeout
		}
		if err := out.admitLocked(pd, &j); err != nil {
			return nil, err
		}
		edge, err := nestPipe(c, a.outer)
		if err != nil {
			c.s.ReleaseCarriers(pd.physical)
			return nil, err
		}
		pd.nest = edge
		id, _, err := c.s.AddPipe(j)
		if err != nil {
			pd.nest.drop()
			c.s.ReleaseCarriers(pd.physical)
			return nil, apiErr(err)
		}
		if aRun != nil {
			aRun.live++
			pd.gs.afterIO = func() { c.locked(aRun.releaseLifeLocked) }
			aRun.view.Attachments[out.index].Pipe = PipeID(id)
		}
		c.bindCarrierLocked(pd)
		out.holdLocked(id, pd.end)
		pd.id = id
		c.pipes.set(id, pd)
		o.RecordMode = Set(RecordMode(j.Mode))
		*pd.end.mutableOptions() = o
		driver = pd
		return &Pipe{c: c, id: id, end: pd.end}, nil
	})
	return pipe, driver, err
}

// JoinReady reports whether the maintenance target and join admission permit
// dialing another pipe now: for a pool or an own redial loop, which dials
// only when it may. Explicit AddPipe still follows the physical cap.
func (a *ConnAdapter) JoinReady() bool {
	c := (*Conn)(a)
	if !c.ok() {
		return false
	}
	return lockedValue(c, func() bool {
		return c.s.JoinReady()
	})
}

// ---- settings ----

// Change is one field of a PipeUpdate, in one of three states: the zero
// value keeps the setting, Set(v) sets it to v and Clear returns it to its
// default.
type Change[T any] struct {
	v     T
	state uint8 // 0 keep, 1 set, 2 clear
}

// get returns the value of a Set change.
func (c Change[T]) get() (T, bool) { return c.v, c.state == 1 }

// Set returns a Change that sets a setting to v.
func Set[T any](v T) Change[T] { return Change[T]{v: v, state: 1} }

// Clear returns a Change that returns a setting to its default.
func Clear[T any]() Change[T] { return Change[T]{state: 2} }

// PipeUpdate changes a live pipe's runtime settings in one call
// (Pipe.Update). Every field is a Change; a field left at its zero value
// keeps its setting. Set and Clear mean, per field:
//
//   - SendPriority, SendStandby (the local outbound direction): set wins
//     over the peer's request; clear follows the peer's latest PIPE_STATUS
//     request, else the default (tier 0, active). Nothing is sent.
//   - ReceivePriority, ReceiveStandby (the request for the peer's outbound
//     direction): set requests the value, clear the default (tier 0,
//     active); a PIPE_STATUS is sent when the request differs from the one
//     in force, at once while the pipe is ACTIVE and when it becomes
//     ACTIVE otherwise. One call that changes both sends one PIPE_STATUS.
//   - Weight: set to v (0 excludes the pipe); clear is 1.
//   - Probation: set to v in the forms of PipeOptions.Probation (negative:
//     off; zero: the session's); clear follows the session's.
//   - Liveness: set replaces the pipe's own PipeLiveness as a whole; clear
//     follows the session's. A pipe already suspect keeps the SuspectFloor
//     and DeadTimeout it turned suspect under.
//   - QualityBand: set replaces the pipe's own band, the zero band
//     turning the pipe's reports off; clear follows the session's
//     (Conn.Observation().SetQualityBand). Nothing is sent. A pipe without an
//     outbound direction refuses either with ErrInvalidConfig.
//
// The fields fixed when the pipe is added (Direction, RecordMode, KeyGroup,
// Label, FateGroup, ReturnOnReply) are not in PipeUpdate.
type PipeUpdate struct {
	SendPriority    Change[uint64]
	ReceivePriority Change[uint64]
	Weight          Change[uint64]
	Probation       Change[time.Duration]
	Liveness        Change[PipeLiveness]
	QualityBand     Change[QualityBand]
	SendStandby     Change[bool]
	ReceiveStandby  Change[bool]
	// Hold sets (Set(true)) or releases (Set(false), Clear) this endpoint's
	// hold of the attachment: a held attachment stays joined and probed
	// with PIPE_PING but carries no stream data, datagrams or session
	// control in either direction, whatever the priority and standby
	// settings, and covers no direction. Only the holder releases its
	// hold: a hold the peer placed (PipeStats.HeldBy) stays until the
	// peer releases it, and a hold never ends by itself. Holding the last
	// pipe that is not held suspends the session when it resumes, and
	// otherwise closes it with NO_VIABLE_PATH.
	Hold Change[bool]
}

// Update applies u to the pipe, all its fields together, from the next
// scheduling decision. An invalid value is an ErrInvalidConfig error that
// changes nothing; a pipe that is gone fails with ErrPipeGone. The settings
// in force are in the pipe statistics.
func (p *Pipe) Update(u PipeUpdate) error {
	if !p.ok() {
		return net.ErrClosed
	}
	var o core.PipeSettings
	switch u.SendPriority.state {
	case 1:
		o.SendPriority = &u.SendPriority.v
	case 2:
		o.ClearSendPriority = true
	}
	switch u.SendStandby.state {
	case 1:
		o.SendStandby = &u.SendStandby.v
	case 2:
		o.ClearSendStandby = true
	}
	var zp uint64
	var zs bool
	switch u.ReceivePriority.state {
	case 1:
		o.RecvPriority = &u.ReceivePriority.v
	case 2:
		o.RecvPriority = &zp
	}
	switch u.ReceiveStandby.state {
	case 1:
		o.RecvStandby = &u.ReceiveStandby.v
	case 2:
		o.RecvStandby = &zs
	}
	one := uint64(1)
	switch u.Weight.state {
	case 1:
		o.Weight = &u.Weight.v
	case 2:
		o.Weight = &one
	}
	var prob core.Duration
	switch u.Probation.state {
	case 1:
		switch d := u.Probation.v; {
		case d < 0:
			prob = 0 // off
		case d == 0:
			prob = -1 // the session's
		default:
			prob = core.Duration(d)
		}
		o.Probation = &prob
	case 2:
		prob = -1
		o.Probation = &prob
	}
	var live core.PipeLiveness
	switch u.Liveness.state {
	case 1:
		var err error
		if live, err = u.Liveness.v.core(); err != nil {
			return err
		}
		o.Liveness = &live
	case 2:
		o.Liveness = &live
	}
	var band *core.QualityBand
	if u.QualityBand.state == 1 {
		cb, err := u.QualityBand.v.core()
		if err != nil {
			return err
		}
		band = &cb
	}
	var hold bool
	if u.Hold.state != 0 {
		hold = u.Hold.state == 1 && u.Hold.v
		o.Hold = &hold
	}
	other := u.SendPriority.state|u.SendStandby.state|u.ReceivePriority.state|u.ReceiveStandby.state|
		u.Weight.state|u.Probation.state|u.Liveness.state|u.Hold.state != 0
	c := p.c
	return lockedError(c, func() error {
		if u.QualityBand.state != 0 {
			// Checked before anything applies: a band needs an outbound direction.
			hasOut, ok := c.s.PipeHasOut(p.id)
			if !ok {
				return ErrPipeGone
			}
			if !hasOut {
				return fmt.Errorf("%w: QualityBand on a pipe without an outbound direction", ErrInvalidConfig)
			}
		}
		if other {
			if err := c.s.SetPipe(p.id, o); err != nil {
				if errors.Is(err, core.ErrInvalid) {
					return ErrPipeGone
				}
				return apiErr(err)
			}
			p.held().apply(u)
		}
		if u.QualityBand.state != 0 {
			if err := pipeErr(c.s.SetQualityBand(int64(p.id), band)); err != nil {
				return err
			}
			change(&p.held().QualityBand, u.QualityBand)
		}
		return nil
	})
}

// held is the record of the options the pipe holds, a scratch one for a
// pipe the session no longer knows (the shared goneEnd is never written).
func (p *Pipe) held() *PipeOptions {
	if p.end == goneEnd {
		return new(PipeOptions)
	}
	return p.end.mutableOptions()
}

// change applies one Change of an update to the option it names: Set takes
// its value, Clear returns the option to its default (the zero Change),
// and the zero Change keeps it.
func change[T any](dst *Change[T], u Change[T]) {
	switch u.state {
	case 1:
		*dst = u
	case 2:
		*dst = Change[T]{}
	}
}

// apply applies the fields of u, but QualityBand, to o.
func (o *PipeOptions) apply(u PipeUpdate) {
	change(&o.SendPriority, u.SendPriority)
	change(&o.ReceivePriority, u.ReceivePriority)
	change(&o.SendStandby, u.SendStandby)
	change(&o.ReceiveStandby, u.ReceiveStandby)
	change(&o.Weight, u.Weight)
	change(&o.Probation, u.Probation)
	change(&o.Liveness, u.Liveness)
	if u.Hold.state != 0 {
		o.Hold = u.Hold.state == 1 && u.Hold.v
	}
}

// Options returns the pipe's options: those given at AddPipe with every
// Update applied, each as the pipe holds it. A field that follows the
// session or the peer (a Change that was never set, or was cleared) reads
// as the zero Change, not as the value in force, which PipeStats reports.
// The fields fixed when the pipe was created read the values it has:
// Direction (from this endpoint's view), RecordMode (the mode chosen, also
// when Config.Security.RecordPolicy chose it), KeyGroup (the group of its Join, also
// when AddPipe left it zero), FateGroup and Label. ReturnOnReply is what
// AddPipe was given, so options read back and handed to the AddPipe of a
// replacing pipe behave alike. It does not fail or wait, and once the pipe is
// gone it returns the options the pipe last held. A pipe that this
// endpoint's AddPipe did not add (the bootstrap pipe, one the peer joined)
// holds the defaults, Label empty and ReturnOnReply false, but for Direction,
// RecordMode and KeyGroup, which are those of its Join, until an Update sets
// a field.
func (p *Pipe) Options() PipeOptions {
	if !p.ok() {
		return PipeOptions{}
	}
	c := p.c
	return lockedValue(c, func() PipeOptions {
		o := p.end.options()
		if pi, ok := c.s.PipeInfo(p.id); ok {
			switch {
			case pi.HasOut && !pi.HasIn:
				o.Direction = DirectionSendOnly
			case pi.HasIn && !pi.HasOut:
				o.Direction = DirectionReceiveOnly
			default:
				o.Direction = DirectionBidirectional
			}
			o.FateGroup = pi.FateGroup
			if pi.KeyGroup != 0 {
				o.KeyGroup = pi.KeyGroup
			}
			o.RecordMode = Set(c.pipeModeLocked(p.id))
		}
		return o
	})
}

// Done returns a channel that is closed once the pipe has been removed and
// its carrier's work in the library has ended, or the session has ended
// (Wait then returns the session's error). It is closed at once for a pipe
// that is gone. A select on it bounds the wait with a timer or a context.
func (p *Pipe) Done() <-chan struct{} {
	if !p.ok() {
		return closedDone
	}
	return p.end.done()
}

// Wait blocks until Done is closed and returns how the pipe ended: nil for a
// graceful removal (Close, or the peer's) and for a pipe that is gone,
// ErrPipeAborted for one this endpoint aborted, the cause for a failed one
// (ErrPipeGone without a known cause),
// and the session's error when the session ended first. Wait does not
// remove the pipe: it waits for Close, Abort or the pipe's own end.
func (p *Pipe) Wait() error {
	if !p.ok() {
		return net.ErrClosed
	}
	e, c := p.end, p.c
	<-p.Done()
	if e == goneEnd {
		return nil
	}
	var err error
	c.peek(func() {
		if e.retired {
			err = e.err
		} else {
			err = c.errLocked()
		}
	})
	return err
}

// Revalidate probes an outbound pipe with PIPE_PING and holds back new stream
// data while another outbound pipe is usable. An independent receive pipe
// revalidates on the next verified record.
func (p *Pipe) Revalidate() error {
	if !p.ok() {
		return net.ErrClosed
	}
	c := p.c
	return lockedError(c, func() error {
		return pipeErr(c.s.RevalidatePipes(p.id, false, c.clk.now()))
	})
}

// RevalidatePipes revalidates every live outbound pipe (after a network
// change).
func (view Membership) RevalidatePipes() error {
	c := view.c
	if !c.ok() {
		return net.ErrClosed
	}
	return lockedError(c, func() error {
		return apiErr(c.s.RevalidatePipes(0, true, c.clk.now()))
	})
}

// Close removes the pipe gracefully with PIPE_ABANDON(NO_ERROR) and drain.
// A join that is still waiting for peer confirmation closes its carrier
// without sending PIPE_ABANDON. The remaining attachments must cover both
// directions. NextEvent reports the pipe's end.
func (p *Pipe) Close() error {
	if !p.ok() {
		return net.ErrClosed
	}
	c := p.c
	return lockedError(c, func() error {
		c.s.SetNow(c.clk.now())
		return pipeErr(c.s.RemovePipe(p.id, true))
	})
}

// warnLastPipeLocked logs a warning when the application removes pipe id,
// the last one of a direction, while the session has open streams: the
// session suspends (resume) or ends with PipesLost.
func (c *Conn) warnLastPipeLocked(id uint64) {
	if c.hk.logger() != nil && !c.closing && c.s.HasStreams() && c.s.RemovesLast(id) {
		c.hk.warn("zmux: the application removed the last pipe of a direction while streams are open: the session suspends (resume) or ends with PipesLost")
	}
}

// unattendedLocked reports whether a suspension has nothing in the
// library that will dial: the session can rejoin (the peer gave a Session
// Locator) with no bound controller.
func (c *Conn) unattendedLocked() bool {
	if c.control != nil {
		return false
	}
	p, ok := c.s.PeerParams()
	return ok && len(p.Locator) > 0
}

// Abort removes the pipe abruptly: failure, reinjection and
// PIPE_ABANDON(ZMUX_PIPE_FAILED). It takes no code and no cause: the wire
// code is fixed and the caller knows why it aborted; Wait reports
// ErrPipeAborted.
func (p *Pipe) Abort() error {
	if !p.ok() {
		return net.ErrClosed
	}
	c := p.c
	return lockedError(c, func() error {
		c.warnLastPipeLocked(p.id)
		return pipeErr(c.s.RemovePipe(p.id, false))
	})
}

func pipeErr(err error) error {
	if errors.Is(err, core.ErrInvalid) {
		return ErrPipeGone
	}
	return apiErr(err)
}

// SetScheduler configures the send policy or the local receive
// preference. The receive preference is neither sent to the peer nor used
// for local sends. A nil policy selects SchedulerAffinity for the direction.
func (view Tuning) SetScheduler(dir Direction, s Scheduler) error {
	c := view.c
	if !c.ok() {
		return net.ErrClosed
	}
	if !validScheduler(s) {
		return ErrInvalidConfig
	}
	switch dir {
	case DirectionReceiveOnly:
		c.peek(func() { c.receiveScheduler = s })
	case DirectionSendOnly:
		c.locked(func() { c.setSendSchedulerLocked(s) })
	default:
		return ErrInvalidConfig
	}
	return nil
}

func (c *Conn) setSendSchedulerLocked(s Scheduler) {
	if s == nil {
		s = SchedulerAffinity()
	}
	if cp, ok := s.(customPolicy); ok {
		if c.hk == nil {
			c.hk = newHooks(c, cp.p)
		}
		c.hk.mu.Lock()
		c.hk.pick = cp.p
		c.hk.mu.Unlock()
	}
	c.s.SetPolicy(s.policy())
}

// Scheduler returns the configured policy for a single direction.
func (view Tuning) Scheduler(dir Direction) (s Scheduler, err error) {
	c := view.c
	if !c.ok() {
		return nil, net.ErrClosed
	}
	switch dir {
	case DirectionReceiveOnly:
		c.peek(func() { s = c.receiveScheduler })
		if s == nil {
			s = SchedulerAffinity()
		}
	case DirectionSendOnly:
		c.peek(func() { s = c.schedulerLocked(c.s.Policy()) })
	default:
		return nil, ErrInvalidConfig
	}
	return s, nil
}

// schedulerLocked is the Scheduler of policy p: a built-in one, or the
// custom policy with the session's Pick.
func (c *Conn) schedulerLocked(p core.Policy) Scheduler {
	if p != core.PolicyCustom {
		return builtin(p)
	}
	var pick Pick
	if h := c.hk; h != nil {
		h.mu.Lock()
		pick = h.pick
		h.mu.Unlock()
	}
	return customPolicy{pick}
}

// ---- statistics ----

// OutboundState is the state of a pipe's outbound direction in its life
// cycle. OutboundNone means absent or still awaiting establishment.
type OutboundState uint8

// Outbound states, mirroring the core.
const (
	OutboundNone     = OutboundState(core.OutNone)
	OutboundJoining  = OutboundState(core.OutJoining)
	OutboundActive   = OutboundState(core.OutActive)
	OutboundSuspect  = OutboundState(core.OutSuspect)
	OutboundDraining = OutboundState(core.OutDraining)
	OutboundFailed   = OutboundState(core.OutFailed)
	OutboundClosed   = OutboundState(core.OutClosed)
)

// String returns the state's name in lower case ("active").
func (s OutboundState) String() string {
	switch s {
	case OutboundNone:
		return "none"
	case OutboundJoining:
		return "joining"
	case OutboundActive:
		return "active"
	case OutboundSuspect:
		return "suspect"
	case OutboundDraining:
		return "draining"
	case OutboundFailed:
		return "failed"
	case OutboundClosed:
		return "closed"
	}
	return "OutboundState(?)"
}

// InboundState is the state of a pipe's inbound direction in its life
// cycle. InboundNone means absent or still awaiting establishment.
type InboundState uint8

// Inbound states, mirroring the core.
const (
	InboundNone    = InboundState(core.InNone)
	InboundJoining = InboundState(core.InJoining)
	InboundOpen    = InboundState(core.InOpen)
	InboundEnded   = InboundState(core.InEnded)
)

// String returns the state's name in lower case ("open").
func (s InboundState) String() string {
	switch s {
	case InboundNone:
		return "none"
	case InboundJoining:
		return "joining"
	case InboundOpen:
		return "open"
	case InboundEnded:
		return "ended"
	}
	return "InboundState(?)"
}

// PipeStats is a snapshot of one attachment. Fields marked
// estimate are the sender's estimators and change as
// samples arrive; a gauge is a current value; the other counts only
// increase. Each field holds a value it had during the call; the state
// fields (the direction states, flags, priorities and their sources,
// probation, the lanes present, Pipe) are read at one point, while
// relations between counts hold for their final values, not in every
// snapshot. An absent field is its zero value: an estimate or duration
// before the first sample, the fields that need acknowledgements when
// Info shows pipe acknowledgement not in use, and every field
// of a direction the attachment does not have, whose state is then
// OutboundNone or InboundNone.
type PipeStats struct {
	// Injections counts the outcomes of cover requests on the pipe, across
	// its shaping instances; ShapingStats sums them over all pipes.
	Injections shaping.InjectionStats
	// RecordSplits counts the MaxLen/Flush record boundaries priced on the
	// pipe.
	RecordSplits shaping.RecordSplitStats
	// Shaping are the account readings of the pipe's outbound attachment:
	// its pipe accounts in full, and of each direction account what the
	// pipe's own units paid (Conn.Shaping().Readings sums the session).
	Shaping shaping.Readings
	// ReplaceBy is the scheduled make-before-break replacement time.
	// It is zero when no replacement time is scheduled.
	ReplaceBy time.Time
	// ProbationUntil is the end of the outbound pipe's probation, zero
	// outside probation or for a base so large that it never ends.
	ProbationUntil time.Time
	Failure        error // why it failed, once it did
	// Accounting contains completed I/O for every source with this attachment.
	Accounting                                   *PipeAccounting
	DatagramRecordQuality, DatagramNativeQuality *DatagramPathQuality
	PeerRequest                                  *PeerRequest // the peer's latest request; nil before one
	// CarrierSample is a detached snapshot of the outbound carrier connection.
	CarrierSample      *CarrierSample
	CarrierLoss        *CarrierLoss
	Label              string
	Variant            string // PipeIO.Variant
	SendPrioritySource string
	StandbySource      string
	RTTSource          string // "ack", "kernel" or "ping"; "" before the first sample
	// Lanes are the positions of each lane of a pipe with lanes; nil
	// without, lane 0 then being the pipe itself.
	Lanes  []LaneStats
	Health PipeHealth
	// Epoch is the epoch the pipe joined in, when EpochKnown is true.
	Epoch        uint64
	PipeID       PipeID
	MemberID     MemberID // the member owning the pipe; zero: none
	FateGroup    uint64
	AttachedFor  time.Duration // gauge: time since attachment
	SuspectCount uint64        // times the outbound pipe became suspect
	FailureCount uint64        // 0 or 1: whether the attachment failed
	// The effective priority and standby flag (Standby, below) of the
	// outbound direction (lower priority preferred) and where they come
	// from: "local", "peer" or "default".
	SendPriority uint64
	// ReceivePriority and ReceiveStandby (below) are requested of the peer
	// for its outbound direction; RequestSeq is the sequence number of the
	// last PIPE_STATUS request sent.
	ReceivePriority uint64
	RequestSeq      uint64
	Weight          uint64        // gauge: outbound weight
	SmoothedRTT     time.Duration // estimate
	MinRTT          time.Duration // estimate
	LatestRTT       time.Duration // most recent protocol RTT sample, when HasRTT
	SinceLastRTT    time.Duration // age of that sample on the session clock
	RTTVar          time.Duration // estimate
	OneWayDelay     time.Duration // estimate; needs acknowledgements
	DeliveryRate    uint64        // R_p in bytes per second, estimate; needs acknowledgements
	// QueuedBytes is a gauge of the bytes the outbound carrier holds
	// unsent, the adapter's unsent count summed over the lanes; 0 where
	// the adapter reports none. QueueDelay is the estimate QueuedBytes /
	// DeliveryRate, 0 when either is.
	QueuedBytes   uint64
	QueueDelay    time.Duration
	BytesInFlight uint64 // gauge: sent and not acknowledged
	// BytesSent and BytesReceived are the outbound and inbound positions
	// over all lanes; BytesAcked the acknowledged outbound position.
	BytesSent       uint64
	BytesReceived   uint64
	BytesAcked      uint64
	RecordsSent     uint64
	RecordsReceived uint64
	// BytesReinjected counts stream bytes sent again elsewhere because
	// this pipe failed or became suspect.
	BytesReinjected uint64
	// BytesLost is the outbound bytes sent and not acknowledged when the
	// pipe failed, over all lanes (BytesSent - BytesAcked at that moment);
	// 0 before a failure and without acknowledgements. They are carrier
	// bytes with frame overhead, sent again elsewhere by reinjection,
	// unlike BytesReinjected, the stream payload sent again. RecordsLost is
	// its estimate in records, BytesLost x RecordsSent / BytesSent rounded
	// up.
	BytesLost              uint64
	RecordsLost            uint64
	BytesOpportunistic     uint64 // opportunistic copies sent on the outbound pipe
	BytesRedundant         uint64 // redundant copies sent on the outbound pipe
	BytesDuplicateReceived uint64 // duplicate stream bytes received on the inbound pipe
	PingsSent              uint64
	PingsAnswered          uint64        // PIPE_PINGs answered by an acknowledgement
	SinceLastAck           time.Duration // gauge
	SinceLastReceive       time.Duration // gauge
	// SinceLastTraffic is a gauge of the time since a record carrying a traffic frame
	// (STREAM, RESET_STREAM, RESET_STREAM_AT, STOP_SENDING or DATAGRAM) was
	// sent on the pipe or completely received on it, or since the pipe
	// became live. Probes, acknowledgements, other control frames and
	// padding do not count.
	SinceLastTraffic time.Duration
	// LanesOut and LanesIn are gauges of the lanes of each direction, lane
	// 0 included; LanesRefused counts own outbound lanes refused.
	LanesOut, LanesIn uint64
	LanesRefused      uint64
	HasRTT            bool       // the protocol completed an RTT measurement
	RecordMode        RecordMode // who protects its records
	Local             bool       // this endpoint joined the attachment
	// PeerAttached reports that the peer has attached the pipe
	// (WaitAttached); once true it stays true.
	PeerAttached bool
	EpochKnown   bool
	Carrier      CarrierKind // PipeIO.Carrier
	// Outbound and Inbound are the states of the two directions;
	// OutboundNone and InboundNone for one the attachment lacks.
	Outbound       OutboundState
	Inbound        InboundState
	Standby        bool
	ReceiveStandby bool
	// Held reports a held attachment (PipeUpdate.Hold), HeldBy which ends
	// hold it.
	Held   bool
	HeldBy HoldSource
	// HoldSettled reports that this endpoint's hold has settled
	// (Pipe.WaitHeld); false without a local hold.
	HoldSettled  bool
	InProbation  bool
	Revalidating bool // awaiting revalidation
	Eligible     bool // eligible under tier gating now
	Writable     bool // the outbound carrier takes bytes now
	Saturated    bool // the outbound pipe's tier is saturated
}

// LaneStats are the positions of one lane. The Known flags distinguish
// a zero position from an unavailable position.
type LaneStats struct {
	PositionSentKnown, PositionAckedKnown, PositionReceivedKnown bool
	Lane                                                         uint64
	PositionSent                                                 uint64 // bytes written on the outbound lane, its first record included
	PositionAcked                                                uint64 // the position the peer acknowledged on it
	PositionReceived                                             uint64 // the position of the inbound lane
}

// PeerRequest is the peer's latest PIPE_STATUS request for the local
// outbound direction.
type PeerRequest struct {
	Priority uint64
	Standby  bool
}

// Stats returns the pipe's snapshot; false once the attachment is retired
// (or the session that ended released it): a read reports the absence
// rather than an error.
func (p *Pipe) Stats() (PipeStats, bool) {
	if !p.ok() {
		return PipeStats{}, false
	}
	return p.stats(true)
}

func (p *Pipe) stats(sample bool) (PipeStats, bool) {
	if !p.ok() {
		return PipeStats{}, false
	}
	c := p.c
	var st PipeStats
	var provider outboundSample
	ok := lockedValue(c, func() bool {
		c.s.SetNow(c.clk.now()) // the durations since an event are current
		pi, ok := c.s.PipeInfo(p.id)
		if ok {
			st = c.pipeStats(pi)
			provider = c.outboundSampleLocked(st)
		}
		return ok
	})
	if ok {
		st.attachCarrierObservation(provider, sample)
	}
	return st, ok
}

func (s OutboundState) carrierRefresh() bool {
	switch s {
	case OutboundActive, OutboundSuspect, OutboundDraining:
		return true
	case OutboundNone, OutboundJoining, OutboundFailed, OutboundClosed:
		return false
	}
	return false
}

type outboundSample struct {
	sampler *carrierstats.Sampler
	writer  io.WriteCloser
}

func (c *Conn) outboundSampleLocked(st PipeStats) outboundSample {
	if st.Outbound != OutboundNone {
		if pd := c.pipes.get(uint64(st.PipeID)); pd != nil {
			return outboundSample{sampler: pd.sampler, writer: pd.hc.io.W}
		}
	}
	return outboundSample{}
}

func (st *PipeStats) attachCarrierObservation(source outboundSample, refresh bool) {
	refresh = refresh && st.Outbound.carrierRefresh()
	if source.sampler != nil {
		st.CarrierSample = carrierObservation(source.sampler, refresh)
	} else if refresh && source.writer != nil {
		// HTTP may discover its transport only after the first write.
		st.CarrierSample = outboundCarrierSample(source.writer, true)
	}
	if st.CarrierSample != nil {
		st.CarrierLoss = st.CarrierSample.Loss
	}
}

// endLocked is the end record of attachment id (under the lock).
func (c *Conn) endLocked(id uint64) *pipeEnd {
	if pd := c.pipes.get(id); pd != nil {
		return pd.end
	}
	return goneEnd
}

// Pipes returns the handles of the session's current attachments. A
// session without multipath has pipe 0.
func (c *Conn) Pipes() []*Pipe {
	if !c.ok() {
		return nil
	}
	return lockedValue(c, func() []*Pipe {
		c.s.SetNow(c.clk.now()) // the durations since an event are current
		ids := c.s.PipeIDs(nil)
		out := make([]*Pipe, len(ids))
		for i, id := range ids {
			out[i] = &Pipe{c: c, id: id, end: c.endLocked(id)}
		}
		return out
	})
}

// PipeStats returns a snapshot of every attachment. A session without
// multipath reports pipe 0.
func (view Observation) PipeStats() []PipeStats {
	c := view.c
	if !c.ok() {
		return nil
	}
	return c.pipeStatsAll(true)
}

func (c *Conn) pipeStatsAll(sample bool) []PipeStats {
	if c == nil {
		return nil
	}
	out, providers := lockedPair(c, func() ([]PipeStats, []outboundSample) {
		c.s.SetNow(c.clk.now()) // the durations since an event are current
		ids := c.s.PipeIDs(nil)
		out := make([]PipeStats, 0, len(ids))
		providers := make([]outboundSample, 0, len(ids))
		for _, id := range ids {
			if pi, ok := c.s.PipeInfo(id); ok {
				st := c.pipeStats(pi)
				out = append(out, st)
				providers = append(providers, c.outboundSampleLocked(st))
			}
		}
		return out, providers
	})
	for i, provider := range providers {
		out[i].attachCarrierObservation(provider, sample)
	}
	return out
}

// Pipe returns the handle of attachment id while the session knows it.
func (c *Conn) Pipe(id PipeID) (*Pipe, bool) {
	if !c.ok() {
		return nil, false
	}
	return lockedPair(c, func() (*Pipe, bool) {
		if _, ok := c.s.PipeInfo(uint64(id)); !ok {
			return nil, false
		}
		return &Pipe{c: c, id: uint64(id), end: c.endLocked(uint64(id))}, true
	})
}

func (c *Conn) datagramQuality(q core.DatagramPathQuality) *DatagramPathQuality {
	out := &DatagramPathQuality{Tracking: q.Tracking, Awaiting: q.Awaiting, Arrived: q.Arrived, Expired: q.Expired,
		RoundTrip: time.Duration(q.RoundTrip), Variation: time.Duration(q.Variation), Samples: q.Samples}
	if q.Samples > 0 {
		out.SampledAt = c.clk.wall(q.SampledAt)
	}
	return out
}

func (c *Conn) pipeStats(pi core.PipeInfo) PipeStats {
	st := PipeStats{Epoch: pi.Epoch, EpochKnown: pi.EpochKnown, PipeID: PipeID(pi.ID), RecordMode: c.pipeModeLocked(pi.ID), Local: pi.Local, PeerAttached: pi.PeerAttached, FateGroup: pi.FateGroup, Label: c.endLocked(pi.ID).options().Label,
		Carrier: CarrierKind(pi.Carrier), Variant: c.variantLocked(pi.ID), Outbound: OutboundState(pi.OutState), Inbound: InboundState(pi.InState),
		AttachedFor: time.Duration(pi.AttachedFor), SuspectCount: pi.SuspectCount, FailureCount: pi.FailureCount,
		Failure: pi.Failure, SendPriority: pi.SendPriority, SendPrioritySource: pi.PrioritySource,
		Standby: pi.Standby, StandbySource: pi.StandbySource, Held: pi.Held, HeldBy: HoldSource(pi.HeldBy), HoldSettled: pi.HoldSettled,
		MemberID: MemberID(c.s.MemberOf(pi.ID)), ReceivePriority: pi.ReceivePriority,
		ReceiveStandby: pi.ReceiveStandby, RequestSeq: pi.StatusSeq, Weight: pi.Weight,
		InProbation: pi.InProbation, Revalidating: pi.Revalidating, Eligible: pi.Eligible,
		Writable: pi.Writable, Saturated: pi.Saturated, RTTSource: pi.RTTSource, HasRTT: pi.HasRTT,
		SmoothedRTT: time.Duration(pi.SmoothedRTT), MinRTT: time.Duration(pi.MinRTT),
		LatestRTT: time.Duration(pi.LatestRTT), SinceLastRTT: time.Duration(pi.SinceLastRTT),
		RTTVar: time.Duration(pi.RTTVar), OneWayDelay: time.Duration(pi.OWD),
		DeliveryRate: rateBytes(pi.DeliveryRate), QueuedBytes: pi.QueuedBytes, BytesInFlight: pi.BytesInFlight,
		BytesSent: pi.BytesSent, BytesReceived: pi.BytesReceived, BytesAcked: pi.BytesAcked,
		RecordsSent: pi.RecordsSent, RecordsReceived: pi.RecordsReceived, BytesReinjected: pi.BytesReinjected,
		RecordsLost: pi.RecordsLost, BytesLost: pi.BytesLost,
		BytesOpportunistic: pi.BytesOpportunistic, BytesRedundant: pi.BytesRedundant,
		BytesDuplicateReceived: pi.BytesDuplicateRecv, PingsSent: pi.PingsSent, PingsAnswered: pi.PingsAnswered,
		SinceLastAck: time.Duration(pi.SinceLastAck), SinceLastReceive: time.Duration(pi.SinceLastReceive),
		SinceLastTraffic: time.Duration(pi.SinceLastTraffic), LanesOut: pi.LanesOut, LanesIn: pi.LanesIn,
		LanesRefused: pi.LanesRefused, Injections: pi.Injections, RecordSplits: pi.RecordSplits, Shaping: pi.Shaping}
	if a := c.endLocked(pi.ID).accounting; a != nil {
		acct := a.Snapshot()
		st.Accounting = &acct
	}
	if q, ok := c.s.DatagramQuality(pi.ID, false); ok {
		st.DatagramRecordQuality = c.datagramQuality(q)
	}
	if q, ok := c.s.DatagramQuality(pi.ID, true); ok {
		st.DatagramNativeQuality = c.datagramQuality(q)
	}
	if h, ok := c.s.PipeHealth(pi.ID); ok {
		st.Health = c.pipeHealth(h)
	}
	if pi.ReplaceBy != core.Never {
		st.ReplaceBy = c.clk.wall(pi.ReplaceBy)
	}
	for _, l := range pi.Lanes {
		st.Lanes = append(st.Lanes, LaneStats{Lane: l.Lane, PositionSent: l.PositionSent,
			PositionAcked: l.PositionAcked, PositionReceived: l.PositionReceived,
			PositionSentKnown: l.HasOut, PositionAckedKnown: l.HasAck, PositionReceivedKnown: l.HasIn})
	}
	if pi.PeerRequest {
		st.PeerRequest = &PeerRequest{Priority: pi.PeerPriority, Standby: pi.PeerStandby}
	}
	if pi.InProbation && pi.ProbationUntil > 0 {
		st.ProbationUntil = c.clk.wall(pi.ProbationUntil)
	}
	if pi.DeliveryRate > 0 {
		st.QueueDelay = time.Duration(float64(pi.QueuedBytes) / pi.DeliveryRate * 1e9)
	}
	// A provisional bootstrap has physical directions and may already
	// have transferred bytes. Only absent halves have no counters.
	if !pi.HasOut {
		st.clearOutbound()
	}
	if !pi.HasIn {
		st.clearInbound()
	}
	return st
}

// clearOutbound zeroes the fields of the outbound direction, which an
// attachment without one reports as absent: its state is
// OutboundNone and every other field of the direction is 0.
func (st *PipeStats) clearOutbound() {
	st.Outbound = OutboundNone
	st.SuspectCount = 0
	st.SendPriority, st.SendPrioritySource, st.Standby, st.StandbySource = 0, "", false, ""
	st.PeerRequest, st.Weight = nil, 0
	st.ProbationUntil, st.InProbation, st.Revalidating = time.Time{}, false, false
	st.Eligible, st.Writable, st.Saturated = false, false, false
	st.RTTSource, st.SmoothedRTT, st.MinRTT, st.RTTVar, st.OneWayDelay, st.DeliveryRate = "", 0, 0, 0, 0, 0
	st.LatestRTT, st.SinceLastRTT, st.HasRTT = 0, 0, false
	st.QueuedBytes, st.QueueDelay, st.BytesInFlight = 0, 0, 0
	st.BytesSent, st.BytesAcked, st.RecordsSent = 0, 0, 0
	st.BytesReinjected, st.BytesOpportunistic, st.BytesRedundant = 0, 0, 0
	st.RecordsLost, st.BytesLost = 0, 0
	st.PingsSent, st.PingsAnswered, st.SinceLastAck = 0, 0, 0
	st.LanesOut, st.LanesRefused = 0, 0
}

// clearInbound zeroes the fields of the inbound direction (clearOutbound).
func (st *PipeStats) clearInbound() {
	st.Inbound = InboundNone
	st.ReceivePriority, st.ReceiveStandby, st.RequestSeq = 0, false, 0
	st.BytesReceived, st.RecordsReceived, st.BytesDuplicateReceived = 0, 0, 0
	st.SinceLastReceive, st.LanesIn = 0, 0
}

// pipeModeLocked is the record mode of an attachment.
func (c *Conn) pipeModeLocked(id uint64) RecordMode {
	if id == 0 && !c.s.Config().SecureFirstPipe {
		return RecordUnmanaged
	}
	return RecordMode(c.s.PipeMode(id))
}

// DeclareEndToEnd states that the host has proven pipe 0 end to end, for example with a
// pinned certificate or an attestation over an exporter of its own label. It is local
// and sends nothing. Until then a session whose first pipe is not on the secure carrier
// has no join keys: local joins fail with ErrJoinPending and the peer's are held. The
// library stops a host from forgetting or joining too early, not from declaring falsely.
// A session on a secure first pipe needs no call, and one is a no-op.
func (view Security) DeclareEndToEnd() {
	c := view.c
	if !c.ok() {
		return
	}
	c.locked(func() {
		c.s.DeclareEndToEnd()
	})
}

// HoldSource is the set of ends holding an attachment.
type HoldSource uint8

const (
	// HoldLocal means this endpoint holds the attachment (PipeUpdate.Hold).
	HoldLocal = HoldSource(core.HoldLocal)
	// HoldPeer means the peer holds it; only the peer can release that hold.
	HoldPeer = HoldSource(core.HoldPeer)
)

// reserveCarriersLocked charges each distinct physical carrier against
// the current policy. A rejected layout keeps none of the references.
func (c *Conn) reserveCarriersLocked(keys []core.CarrierKeys) error {
	for i, k := range keys {
		if !c.s.CanAcquireCarriers(k) {
			for _, acquired := range keys[:i] {
				c.s.ReleaseCarriers(acquired)
			}
			return ErrCarrierCapacity
		}
		c.s.AcquireCarriers(k)
	}
	return nil
}

// admitLocked transfers one reservation to the driver. Until binding,
// setup owns rollback. Once bound the final IO release owns it.
func (o *joinOutcome) admitLocked(pd *pipeDrv, j *core.JoinOptions) error {
	if a := o.attempt; a != nil {
		if a.done || a.tx.ctx.Err() != nil {
			return context.Canceled
		}
		if err := a.tx.batch.Valid(); err != nil {
			return apiErr(err)
		}
		if !a.stillNeededLocked() {
			a.finishLocked(ReasonNoLongerNeeded, nil, 0)
			return errRecoveryNoLongerNeeded
		}
		j.Reservation, j.Member = a.reserve, a.member
		pd.physical = a.physical[o.index]
		a.physical[o.index] = core.CarrierKeys{}
	} else if err := o.c.reserveCarriersLocked([]core.CarrierKeys{pd.physical}); err != nil {
		return err
	}
	pd.physicalReserved = true
	return nil
}
