package core

import (
	"math"
	"time"

	"github.com/zmuxio/zmux-go/internal/shapeacct"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
	"github.com/zmuxio/zmux-go/varint"
)

// Record shaping: a Shaper per outbound pipe proposes record sizes and
// timing; this file executes the proposals within the protocol's limits
// and the application's guardrails. The session initializes this state when
// it installs a shaper or a bound.

// zeroPad backs PADDING frames (0x00 bytes); it is never written.
var zeroPad [wire.MaxRecordSize]byte

// shapeSess is the session's shaping state.
type shapeSess struct {
	fac    Factory
	waits  map[*HandshakeWait]struct{}
	timers DeadlineQueue[*pipeShape]
	stats  shaping.Stats
	gen    uint64 // bumped by SetShaper; a pipe's instance of an older one is replaced
	// delayed counts the pipes whose planned record waits for its delay.
	delayed int
	// feedback holds adjudications awaiting dispatch, in event order across
	// pipes; each is a later owner turn of its adjudication.
	feedback    []coverFeedback
	turn        uint64 // feedback dispatch turns
	dispatching bool
}

// pipeShape is the shaping state of one outbound pipe.
type pipeShape struct {
	sh        shaping.Shaper // nil: not shaped
	datagram  shaping.DatagramPlanner
	s         *Session
	p         *Pipe
	deadlines [shapeDeadlineCount]Deadline[*pipeShape]
	native    nativePlan
	ev        shaping.Event
	v         shaping.RecordView
	plan      shaping.RecordPlan // applies to the next record while planned
	r         shaping.Effects
	bucket    tokenBucket
	gen       uint64
	seq       uint64
	hold      Time // stream data waits until then (Gate)
	// The planned record's earliest send time (RecordPlan.Delay): until
	// then the pipe sends nothing but CONNECTION_CLOSE.
	delayUntil     Time
	delayStart     Time
	delayLane      *outLane
	gateGen        uint64 // bumped by each Gate
	rateAsked      uint64 // as answered; the bucket holds the rate in force
	waitHistory    recordWait
	heldUntil      Time
	heldSince      Time // the rate gate holds data since then; Never: not held
	heldLane       *outLane
	req            shaping.Injection // the published cover intent; ID 0: none
	injReservation shapeacct.Payment // what a len intent not yet due holds
	deferredCover  *deferredCover
	obs            coverObs
	feedbackQueued int // its entries in the session's feedback queue
	windowBuf      []uint64
	accountBuf     []shaping.AccountReading
	pauseAsked     Time // the latest PauseUntil taken
	// How the current record's wire lengths convert to frame bytes (with
	// sizeField below).
	over int
	// The plan's MaxLen and PadTo as asked, on the wire.
	wireMaxLen, wirePadTo int
	caps                  shaping.Caps
	weight                uint32
	delayActive           bool
	delayCounting         bool
	delayDatagram         bool
	delayCopy             bool
	sizeField             bool // see over
	planned               bool // plan applies to the next record
	reqDue                bool // the intent's NotBefore was reached
	reqLead               bool // the intent waited for batch room: it leads the next batch
}

// shapeBudget is the direction budget in force, Lightweight for an Unset one;
// the zero Budget while shaping is not enabled.
func (s *Session) shapeBudget() shaping.Budget {
	if s.cfg.ShapeBudget == nil {
		return shaping.Budget{}
	}
	return s.cfg.ShapeBudget.Resolved()
}

// delayLimit is the added delay a unit may have under the budget and the
// local limits.
func (s *Session) delayLimit() Duration {
	if s.cfg.ShapeLimits.NoPause {
		return 0
	}
	return Duration(s.cfg.ShapeLimits.DelayLimit(s.shapeBudget()))
}

func (s *Session) noPadding() bool { return s.cfg.ShapeLimits.NoPadding }

func (s *Session) noPause() bool { return s.cfg.ShapeLimits.NoPause }

func (s *Session) noInjection() bool {
	return s.cfg.ShapeLimits.NoInjection || s.cfg.ShapeBudget == nil || s.cfg.ShapeBudget.NoInjection
}

// SetShapeLimits replaces the session's local limits; the accounts carry
// over.
func (s *Session) SetShapeLimits(l shaping.Limits) bool {
	return s.setShapeLimits(l, s.cfg.ShapeBudget)
}

// ShapeLimits returns the session's local limits.
func (s *Session) ShapeLimits() shaping.Limits { return s.cfg.ShapeLimits.Clone() }

// ShapeLimitsInForce returns the bounds a handshake unit is planned under:
// the local switches, cover off when either side turns it off, and the
// smaller added delay of the budget and the local limits.
func (s *Session) ShapeLimitsInForce() shaping.Limits {
	l := s.cfg.ShapeLimits.Clone()
	if s.cfg.ShapeBudget != nil {
		l = l.InForce(*s.cfg.ShapeBudget)
	}
	return l
}

// checkShape reports whether the local limits l and the budget b (nil:
// shaping is disabled) can be installed together.
func (s *Session) checkShape(l shaping.Limits, b *shaping.Budget) bool {
	if l.Validate() != nil {
		return false
	}
	if b == nil {
		return true
	}
	if b.Validate() != nil || b.Boundary > shaping.BoundaryCarrierInterface {
		return false
	}
	checked := *b
	if s.feat.Preamble {
		checked = b.WithPreamble(s.preambleMax())
	} else if !s.hasPeer() && s.cfg.Local.Has&wire.HasPreamble != 0 {
		checked = b.WithPreamble(wire.MaxPreambleSize)
	}
	return checked.Fits(l)
}

// setShapeLimits validates and publishes the local limits l and the budget
// b (nil: shaping is disabled) in one turn; a refused pair changes nothing.
func (s *Session) setShapeLimits(l shaping.Limits, b *shaping.Budget) bool {
	if !s.checkShape(l, b) {
		return false
	}
	if b != nil {
		c := b.Resolved().Clone()
		b = &c
	}
	s.cfg.ShapeLimits, s.cfg.ShapeBudget = l.Clone(), b
	s.installAccounts()
	if s.shp == nil {
		return true
	}
	for _, p := range s.pipes {
		ps := p.sh
		if ps == nil || ps.sh == nil {
			continue
		}
		ps.checkCoverLimits()
		if s.noPause() {
			ps.settleHeld(s.now)
			ps.hold, ps.rateAsked, ps.bucket = 0, 0, tokenBucket{}
			ps.gateGen++
		} else if ps.rateAsked != 0 {
			ps.setRate()
		}
		ps.refreshGateDeadline()
		if ps.delayActive && s.now < ps.delayUntil {
			prior := Duration(0)
			if !ps.delayDatagram {
				prior = ps.priorWait(s.now)
			}
			ps.delayUntil = s.now.Add(s.boundedShapeDelay(ps.delayUntil.Sub(s.now), prior))
			ps.armDeadline(shapeDelayUntil, ps.delayUntil)
			ps.refreshRecordFlows()
		}
		if ps.native.pending() {
			n := &ps.native
			if n.flow != nil {
				s.refreshFlowDelay(n.flow)
			} else {
				ps.settleNativeCopyDelay()
				c := &p.datagramCopies[0]
				n.ready = s.now.Add(s.boundedShapeDelay(n.ready.Sub(s.now), c.delay.spent))
				ps.armDeadline(shapeNativeAt, n.ready)
				ps.startNativeCopyDelay(s.channelOf(p))
			}
			s.wake(p.chSig)
		}
		s.wakePipe(p)
	}
	return true
}

// HandshakeWait owns the delay of one Join unit while the driver waits outside
// the session lock.
type HandshakeWait struct {
	start    Time
	duration time.Duration
}

// Deadline returns the end of the registered wait on the session clock.
func (w *HandshakeWait) Deadline() Time { return w.start.Add(Duration(w.duration)) }

// BeginHandshakeWait registers a bounded Join delay.
func (s *Session) BeginHandshakeWait(d time.Duration) *HandshakeWait {
	sh := s.shapeSess()
	w := &HandshakeWait{start: s.now, duration: d}
	if sh.waits == nil {
		sh.waits = make(map[*HandshakeWait]struct{})
	}
	sh.waits[w] = struct{}{}
	return w
}

// FinishHandshakeWait meters the elapsed part of a completed or cancelled wait.
func (s *Session) FinishHandshakeWait(w *HandshakeWait, now Time) {
	s.SetNow(now)
	sh := s.shp
	if _, ok := sh.waits[w]; !ok {
		return
	}
	delete(sh.waits, w)
	elapsed := min(w.duration, time.Duration(s.now.Sub(w.start)))
	sh.noteDelay(elapsed)
	sh.addStall(elapsed)
}

// maxShapeDelay projects active waits for a meter read.
func (s *Session) maxShapeDelay() time.Duration {
	maxDelay := s.shp.stats.MaxAddedDelay
	for _, p := range s.pipes {
		if ps := p.sh; ps != nil && ps.sh != nil {
			maxDelay = max(maxDelay, time.Duration(ps.priorWait(s.now)))
			if ps.native.replica && len(p.datagramCopies) != 0 {
				c := &p.datagramCopies[0]
				maxDelay = max(maxDelay, time.Duration(c.delay.spent+c.delay.elapsed(min(ps.native.ready, c.deadline), s.now)))
			}
			if ps.delayCopy {
				c := &p.datagramCopies[0]
				maxDelay = max(maxDelay, time.Duration(c.delay.spent+c.delay.elapsed(min(ps.recordDelayEnd(), c.deadline), s.now)))
			}
		}
	}
	if s.dg != nil {
		for _, f := range s.dg.active {
			if f.delay.pipe != nil {
				end := f.delay.end()
				for i := range f.queue {
					o := &f.queue[i]
					maxDelay = max(maxDelay, time.Duration(o.delay.spent+o.delay.elapsed(min(end, o.deadline), s.now)))
				}
			}
		}
	}
	for w := range s.shp.waits {
		maxDelay = max(maxDelay, min(w.duration, time.Duration(s.now.Sub(w.start))))
	}
	return maxDelay
}

func heldDelay(start, until, now Time) time.Duration {
	return time.Duration(max(minT(now, until).Sub(start), 0))
}

// ShapeMeters returns the session's direction readings that are not
// accounts (ShapeReadings has those).
func (s *Session) ShapeMeters() shaping.Meters {
	m := shaping.Meters{Boundary: shaping.BoundaryCarrierInterface, Precision: s.shapePrecision(), StallLeft: math.MaxUint64,
		EarnedBytes: s.acct.Earned()}
	if s.shp != nil {
		m.StallSpent = uint64(s.shp.stats.StallSpent / time.Microsecond)
		m.MaxAddedDelay = s.maxShapeDelay()
	}
	return m
}

// meters are what the pipe's instance reads under CapBudget: the direction
// readings, its accounts and its observation.
func (ps *pipeShape) meters() shaping.Meters {
	s := ps.s
	m := shaping.Meters{Boundary: shaping.BoundaryCarrierInterface, Precision: s.shapePrecision(), StallLeft: math.MaxUint64,
		StallSpent: uint64(s.shp.stats.StallSpent / time.Microsecond), MaxAddedDelay: s.shp.stats.MaxAddedDelay,
		EarnedBytes: s.acct.Earned()}
	ps.accountBuf = s.book().Fill(ps.accountBuf, scopeOf(ps.p))
	ps.windowBuf = ps.obs.windows(ps.windowBuf)
	m.Accounts, m.WireOut, m.WindowOut = ps.accountBuf, ps.obs.wireOut(), ps.windowBuf
	return m
}

func (s *Session) shapeSess() *shapeSess {
	if s.shp == nil {
		s.shp = &shapeSess{}
	}
	return s.shp
}

// Factory returns the Shaper of an outbound pipe of carrier kind carrier
// (SetPipeKind) whose carrier adds overhead bytes to each write
// (CarrierInfo.WriteOverhead); nil: the pipe is not shaped.
type Factory func(pipe uint64, carrier uint8, overhead int) shaping.Shaper

// ConfigureShaper atomically installs the host's factory and direction
// budget; a nil budget disables shaping, and the factory with it. A Budget
// that is Unset is Lightweight.
//
// The factory's instances for the outbound pipes are made first: one that
// names a charge or an account the budget does not have refuses the whole
// installation, which then changes nothing.
func (s *Session) ConfigureShaper(f Factory, b *shaping.Budget) bool {
	if !s.checkShape(s.cfg.ShapeLimits, b) {
		return false
	}
	var made map[*Pipe]shaping.Shaper
	switch {
	case b == nil:
		f = nil
	case f != nil:
		names := shaping.NewInstalled(b.Resolved())
		made = make(map[*Pipe]shaping.Shaper)
		for _, p := range s.pipes {
			if p.out == nil {
				continue
			}
			x, accepted := s.makeShaper(f, p, names)
			if !accepted {
				return false
			}
			made[p] = x
		}
	}
	s.setShapeLimits(s.cfg.ShapeLimits, b)
	s.installFactory(f, made)
	return true
}

// makeShaper binds each instance exactly once before publication.
// An explicit refusal vetoes installation. A panic disables only this pipe.
func (s *Session) makeShaper(f Factory, p *Pipe, names *shaping.Installed) (x shaping.Shaper, accepted bool) {
	defer func() {
		if recover() != nil {
			x, accepted = nil, true
			s.shapeSess().stats.Faults++
		}
	}()
	x = f(p.id, p.carrier, writeOverhead(p))
	if bd, ok := x.(shaping.Binder); ok && !bd.Bind(names) {
		return nil, false
	}
	return x, true
}

// installFactory publishes the resolved factory to every outbound pipe,
// with the instances made for them.
func (s *Session) installFactory(f Factory, made map[*Pipe]shaping.Shaper) {
	if f == nil && s.shp == nil {
		return
	}
	sh := s.shapeSess()
	sh.fac = f
	sh.gen++
	for _, p := range s.pipes {
		if x, ok := made[p]; ok {
			s.shapeInstall(p, x)
		} else if p.out != nil {
			s.shapeOf(p)
		}
	}
	s.wakeAllWriters()
	for _, p := range s.pipes {
		s.wake(p.chSig)
	}
}

// SetPipeKind records the kind of a pipe's carrier, which the shaper
// factory gets; the driver sets it before the pipe's first record. A pipe
// whose kind changes (a reservation's placeholder attaching its carrier)
// gets a new instance of the factory's at its next record.
func (s *Session) SetPipeKind(pipe uint64, carrier uint8) bool {
	p := s.pipe(pipe)
	if p == nil {
		return false
	}
	if p.carrier != carrier && p.sh != nil && s.shp != nil && p.sh.gen == s.shp.gen {
		p.sh.cancelNative(shaping.ReasonStaleGeneration)
		p.sh.deferredCover.finish(shaping.ReasonStaleGeneration)
		p.sh.clearInjection()
		p.sh.gen-- // reinstalled from the factory on the new carrier
	}
	p.carrier = carrier
	return true
}

// PipeKind returns the kind SetPipeKind recorded for a pipe.
func (s *Session) PipeKind(pipe uint64) uint8 {
	if p := s.pipe(pipe); p != nil {
		return p.carrier
	}
	return 0
}

// ShapingStats returns the shaping counters.
func (s *Session) ShapingStats() shaping.Stats {
	if s.shp == nil {
		return shaping.Stats{}
	}
	st := s.shp.stats
	st.MaxAddedDelay = s.maxShapeDelay()
	return st
}

// shapeOf returns p's active shaping state, installing the factory's
// instance when p has none of the current generation.
func (s *Session) shapeOf(p *Pipe) *pipeShape {
	ps := p.sh
	if ps == nil && s.shp.fac == nil {
		return nil
	}
	if ps == nil || ps.gen != s.shp.gen {
		var x shaping.Shaper
		if f := s.shp.fac; f != nil {
			var accepted bool
			x, accepted = s.makeShaper(f, p, s.acct.Names())
			if !accepted {
				s.shp.stats.Faults++
			}
		}
		ps = s.shapeInstall(p, x)
	}
	if ps.sh == nil {
		return nil
	}
	return ps
}

// writeOverhead is the WriteOverhead of p's outbound carrier (lane 0).
func writeOverhead(p *Pipe) int {
	if p == nil || p.out == nil || len(p.out.lanes) == 0 {
		return 0
	}
	return p.out.lanes[0].info.WriteOverhead
}

func (s *Session) shapeInstall(p *Pipe, x shaping.Shaper) *pipeShape {
	var history recordWait
	if old := p.sh; old != nil && old.sh != nil {
		old.cancelNative(shaping.ReasonStaleGeneration)
		old.deferredCover.finish(shaping.ReasonStaleGeneration)
		old.finishRecordDelay()
		old.settleHeld(s.now)
		history = old.waitHistory
		old.event(shaping.EventReplaced)
		old.clearInjection()
		old.cancelDeadlines()
	}
	ps := &pipeShape{s: s, p: p, sh: x, gen: s.shp.gen, heldSince: Never, waitHistory: history}
	p.sh = ps
	if x == nil {
		return ps
	}
	// wire_out belongs to the outbound attachment, across instances; the
	// handshake bytes proved before the first instance count in it.
	ps.obs.dir = p.out
	ps.obs.structural(p.handshakeOut)
	p.handshakeOut = 0
	if !ps.call(func() { ps.caps = x.Capabilities() }) {
		return ps
	}
	if ps.caps&shaping.CapDatagramPlan != 0 {
		ps.datagram, _ = x.(shaping.DatagramPlanner)
	}
	ps.event(shaping.EventStart)
	return ps
}

// call runs the instance; a panic ends shaping of the pipe.
func (ps *pipeShape) call(f func()) (ok bool) {
	defer func() {
		if recover() != nil {
			ok = false
			ps.s.shp.stats.Faults++
			ps.stop(false)
		}
	}()
	f()
	return true
}

func (ps *pipeShape) stop(notify bool) {
	if ps.sh == nil {
		return
	}
	ps.cancelNative(shaping.ReasonCancelled)
	ps.deferredCover.finish(shaping.ReasonCancelled)
	ps.finishRecordDelay()
	ps.settleHeld(ps.s.now)
	if notify {
		ps.event(shaping.EventStopped)
	}
	ps.clearInjection()
	ps.cancelDeadlines()
	*ps = pipeShape{s: ps.s, p: ps.p, gen: ps.gen, heldSince: Never, feedbackQueued: ps.feedbackQueued}
}

// event delivers a notification and applies the reply.
func (ps *pipeShape) event(k shaping.EventKind) {
	ps.eventOn(shaping.Event{Kind: k, Pipe: ps.p.id, Now: time.Duration(ps.s.now)})
}

func (ps *pipeShape) eventOn(e shaping.Event) {
	ps.ev = e
	if ps.caps&shaping.CapBudget != 0 {
		ps.ev.Meters = ps.meters()
	}
	ps.r = shaping.Effects{}
	x, k := ps.sh, e.Kind
	if !ps.call(func() { x.OnEvent(&ps.ev, &ps.r) }) || k == shaping.EventReplaced || k == shaping.EventStopped ||
		k == shaping.EventPipeFailed {
		return
	}
	ps.apply(&ps.r, k)
}

// apply executes the items an answer changes.
func (ps *pipeShape) apply(r *shaping.Effects, origin shaping.EventKind) {
	ps.applyEffects(r, origin, true)
}

func (ps *pipeShape) applyEffects(r *shaping.Effects, origin shaping.EventKind, reserveCover bool) {
	if r.Set == 0 {
		return
	}
	s := ps.s
	if r.Set&(shaping.EffectInject|shaping.EffectReset) != 0 {
		ps.installCover(r, reserveCover)
		if ps.sh == nil {
			return
		}
	}
	if r.Set&shaping.EffectWake != 0 {
		at := Never
		if r.HasWake {
			at = Time(r.Wake)
			if at <= s.now && origin != shaping.EventStart {
				at = s.now.Add(limGranularity)
			}
		}
		ps.armDeadline(shapeWakeAt, at)
	}
	if r.Set&shaping.EffectGate != 0 {
		switch {
		case s.noPause():
			s.shp.clip(shaping.ReasonDisabled)
		default:
			ps.applyGate(r)
		}
	}
	if r.Set&shaping.EffectWeight != 0 && r.Weight != 0 {
		ps.weight = r.Weight
	}
	if r.Set&shaping.EffectTransfer != 0 {
		b := s.book()
		for i := range r.Transfers {
			b.Transfer(scopeOf(ps.p), &r.Transfers[i])
		}
	}
	if r.Set&shaping.EffectStop != 0 {
		ps.stop(true)
	}
	s.wakePipe(ps.p)
}

func (ps *pipeShape) applyGate(r *shaping.Effects) {
	s := ps.s
	// Only what extends the pauses asked for so far counts: an Effects answer
	// repeats its PauseUntil, and a limit may have shortened that pause.
	if d := Time(r.PauseUntil); d > max(ps.hold, s.now, ps.pauseAsked) {
		from := max(ps.hold, s.now)
		ps.hold = from.Add(s.shapePause(d.Sub(max(from, ps.pauseAsked)), 0))
		ps.pauseAsked = d
	}
	burst, clamped := shapeBurstFloor(r.Burst, int64(min64(s.peerMaxRecord, wire.MaxRecordSize)))
	if rate := min(r.Rate, shaping.MaxAccountRate); rate != ps.rateAsked || burst != ps.bucket.burst {
		if clamped && rate != 0 {
			s.shp.clip(shaping.ReasonClippedRoom)
		}
		ps.settleHeld(s.now)
		if Duration(shaping.GateWait(rate, uint64(burst), 0)) > s.delayLimit() {
			s.shp.clip(shaping.ReasonPolicyDeadline)
			rate = 0
		}
		ps.rateAsked, ps.bucket.burst = rate, burst
		ps.setRate()
		ps.bucket.reset(usOf(s.now))
	}
	ps.refreshGateDeadline()
	ps.gateGen++
}

// setRate preserves the requested rate across gate changes.
func (ps *pipeShape) setRate() {
	r := ps.rateAsked
	if r != ps.bucket.rate {
		// What has passed earns at the old rate and is held under the old rate.
		ps.bucket.fill(usOf(ps.s.now))
		ps.settleHeld(ps.s.now)
	}
	ps.bucket.rate = r
}

// recordWait keeps the accumulated union for the pending ordinary record.
// The last interval can overlap a gate which was already running when the
// interval was closed. Earlier disjoint intervals are contained in total.
type recordWait struct {
	start, end Time
	total      Duration
}

func (h *recordWait) add(start, end Time) Duration {
	if end <= start {
		return 0
	}
	d := end.Sub(start)
	if h.total != 0 && end >= h.start && start <= h.end {
		d -= max(min(end, h.end).Sub(max(start, h.start)), 0)
		h.start = min(start, h.start)
		h.end = max(end, h.end)
	} else {
		h.start, h.end = start, end
	}
	h.total += d
	return d
}

func (ps *pipeShape) accountWait(start, end Time) {
	d := ps.waitHistory.add(start, end)
	ps.s.shp.addStall(time.Duration(d))
	ps.s.shp.noteDelay(time.Duration(ps.waitHistory.total))
}

// priorWait is the union already incurred before a proposed interval begins.
func (ps *pipeShape) priorWait(at Time) Duration {
	h := ps.waitHistory
	if ps.heldSince != Never {
		h.add(ps.heldSince, min(at, ps.heldUntil))
	}
	if ps.delayCounting {
		h.add(ps.delayStart, min(at, ps.recordDelayEnd()))
	}
	return h.total - max(h.end.Sub(max(at, h.start)), 0)
}

func (ps *pipeShape) settleHeld(now Time) {
	if ps.heldSince != Never {
		ps.accountWait(ps.heldSince, min(now, ps.heldUntil))
		ps.heldSince = Never
		ps.heldLane = nil
	}
}

// framesOf is the smallest frame byte count whose record reaches the wire
// length t, with over bytes of the write: a length no record has is taken to
// the next one.
func framesOf(t int, sizeField bool, over int) int {
	x := t - over
	if x <= 0 {
		return 0
	}
	if !sizeField {
		return x
	}
	f := max(x-8, 0)
	for f+varint.SizeVarint(uint64(f)) < x {
		f++
	}
	return f
}

// wireOf is the wire length of a record of f frame bytes.
func wireOf(f int, sizeField bool, over int) int {
	if sizeField {
		f += varint.SizeVarint(uint64(f))
	}
	return f + over
}

func (s *Session) boundedShapeDelay(d, prior Duration) Duration {
	if d <= 0 || s.noPause() {
		return 0
	}
	return min(d, max(s.delayLimit()-prior, 0))
}

// shapePause bounds one proposed delay.
func (s *Session) shapePause(d, prior Duration) Duration {
	wait := s.boundedShapeDelay(d, prior)
	if wait < d {
		s.shp.clip(shaping.ReasonPolicyDeadline)
	}
	return wait
}

func (s *Session) shapeReason(r shaping.RuntimeReason) {
	if s.shp != nil && r != shaping.ReasonNone {
		s.shp.reason(r)
	}
}

func (sh *shapeSess) reason(r shaping.RuntimeReason) {
	sh.stats.RuntimeReasons[r] = satAdd(sh.stats.RuntimeReasons[r], 1)
}

func (sh *shapeSess) clip(r shaping.RuntimeReason) {
	sh.stats.Clamped = satAdd(sh.stats.Clamped, 1)
	sh.reason(r)
}

func (sh *shapeSess) noteDelay(d time.Duration) {
	sh.stats.MaxAddedDelay = max(sh.stats.MaxAddedDelay, d)
}

func (ps *pipeShape) finishRecordDelay() {
	if !ps.delayActive {
		return
	}
	ps.finishRecordFlows()
	ps.pauseRecordWait(ps.delayLane)
	ps.delayActive, ps.delayDatagram, ps.delayLane = false, false, nil
	ps.delayUntil = 0
	ps.armDeadline(shapeDelayUntil, Never)
}

func (ps *pipeShape) recordDelayEnd() Time {
	return min(ps.delayUntil, ps.s.ackRelease(ps.p))
}

func (ps *pipeShape) pauseRecordWait(lane *outLane) {
	if ps.delayCounting && ps.delayLane == lane {
		ps.accountWait(ps.delayStart, min(ps.recordDelayEnd(), ps.s.now))
		ps.delayCounting = false
	}
}

func (ps *pipeShape) resumeRecordWait(lane *outLane) {
	if ps.delayActive && !ps.delayDatagram && !ps.delayCounting && ps.delayLane == lane &&
		lane != nil && !lane.stalled() && ps.s.now < ps.recordDelayEnd() {
		ps.delayStart, ps.delayCounting = ps.s.now, true
	}
}

func (ps *pipeShape) laneBlocked(lane *outLane) {
	ps.pauseRecordWait(lane)
	if ps.heldLane == lane {
		ps.settleHeld(ps.s.now)
		ps.armDeadline(shapeGateUntil, Never)
	}
}

func (sh *shapeSess) addStall(d time.Duration) {
	if d > math.MaxInt64-sh.stats.StallSpent {
		sh.stats.StallSpent = math.MaxInt64
		return
	}
	sh.stats.StallSpent += d
}

// held reports whether the gate holds stream data now.
func (ps *pipeShape) held(now Time) bool {
	ps.bucket.fill(usOf(now))
	closed := now < ps.hold || ps.bucket.rate > 0 && ps.bucket.held()
	if !closed {
		ps.settleHeld(now)
		return false
	}
	if ps.heldSince == Never {
		ps.heldSince = now
	}
	ps.heldUntil = ps.gateRelease()
	return now < ps.heldUntil
}

// gateRoom returns the stream data the shaping gate lets through for the
// rest of the batch (-1: no limit). A gate set in the middle of the batch
// takes effect for the data written from then on.
func (w *recWriter) gateRoom() int64 {
	ps := w.gate
	if ps == nil || ps.sh == nil {
		return -1
	}
	if !w.gateOn || w.gateGen != ps.gateGen {
		w.gateOn, w.gateGen, w.gateBase = true, ps.gateGen, w.dataSpent
		w.gateShut = ps.held(ps.s.now)
		if w.gateShut && ps.heldLane == nil {
			ps.heldLane = w.b.owner
		}
	}
	if w.gateShut {
		w.gateWaiting = true
		return 0
	}
	if ps.bucket.rate == 0 || ps.heldSince != Never && !ps.held(ps.s.now) {
		return -1
	}
	r := ps.bucket.tokens - int64(w.dataSpent-w.gateBase)
	if r <= 0 {
		w.gateWaiting = true
		return 0
	}
	return r
}

// chargeGate takes the batch's stream data written under the current gate
// from its bucket.
func (w *recWriter) chargeGate() {
	ps := w.gate
	if ps == nil || ps.sh == nil || !w.gateOn && w.dataSpent == 0 {
		return
	}
	w.gateRoom() // follows a gate set by the batch's last plan
	if ps.bucket.rate > 0 {
		ps.bucket.tokens -= int64(w.dataSpent - w.gateBase)
	}
	if w.gateWaiting || ps.bucket.rate > 0 && ps.bucket.held() && ps.hasGateWork() {
		ps.armGateDeadline()
	}
	if w.dataSpent > w.gateBase {
		ps.settleHeld(ps.s.now)
	}
	w.gateBase = w.dataSpent
}

func (s *Session) shapeHeld(p *Pipe) bool {
	ps := p.sh
	if ps == nil || ps.sh == nil {
		return false
	}
	b := ps.bucket
	b.fill(usOf(s.now))
	if s.now >= ps.hold && (b.rate == 0 || !b.held()) {
		return false
	}
	return s.boundedShapeDelay(1, ps.priorWait(s.now)) != 0
}

// delayed reports whether the planned record may not go yet: its delay
// has not passed, and it carries no PIPE_ACK whose deadline has.
func (ps *pipeShape) delayed(now Time) bool {
	d := &ps.deadlines[shapeDelayUntil]
	return d.index != 0 && now < d.at && now < ps.s.ackRelease(ps.p)
}

// ackRelease is when a shaping delay of p's next record ends because the
// record carries a pending PIPE_ACK: the acknowledgement's deadline. A
// shaper never holds an acknowledgement beyond zmux_max_ack_delay, which
// the peer's PTO and so its T_suspect count on; held longer, the peer's working pipe turns suspect at every
// exchange. Never when p carries none.
func (s *Session) ackRelease(p *Pipe) Time {
	if s.ack == nil || !s.carriesAck(p) {
		return Never
	}
	return s.ack.deadline()
}

// shapeDelayed reports whether p's planned record waits for its delay.
func (s *Session) shapeDelayed(p *Pipe) bool { return p.sh != nil && p.sh.delayed(s.now) }

// shapeWants reports a due intent that needs a write turn on lane 0 of p.
func (s *Session) shapeWants(p *Pipe, lane uint64) bool {
	ps := p.sh
	if lane == 0 && ps != nil && ps.feedbackQueued > 0 && !s.shp.dispatching {
		return true // a feedback turn
	}
	if lane != 0 || ps == nil || ps.req.ID == 0 || !ps.reqDue || ps.delayed(s.now) {
		return false
	}
	// A waiting merge needs no turn of its own unless its measured target
	// is already met.
	return (ps.req.Place <= shaping.PlaceStandalone || ps.obs.targetMet(&ps.req)) && s.coverEligible(p)
}

// prep plans the record that the writer opens next.
func (ps *pipeShape) prep(w *recWriter) {
	if ps.sh == nil {
		w.sh = nil
		return
	}
	// Queued feedback is due work: it runs before new selections.
	if !ps.planned && len(ps.s.shp.feedback) > 0 && !ps.s.shp.dispatching {
		ps.s.dispatchFeedback()
		if ps.sh == nil {
			w.sh = nil
			return
		}
	}
	// A planned record retains its layout and release through subsequent
	// polls. Completion is reported independently by the carrier.
	if !ps.planned {
		s := ps.s
		ps.plan = shaping.RecordPlan{}
		if ps.caps&shaping.CapPlan != 0 {
			ps.v = shaping.RecordView{Pipe: ps.p.id, Lane: w.b.Lane, Seq: ps.seq, Limit: w.recMax,
				WriteStart: w.recs == 0 || w.framing == FramingRecords, Now: time.Duration(s.now)}
			if ps.caps&shaping.CapBudget != 0 {
				ps.v.Meters = ps.meters()
			}
			x := ps.sh
			if !ps.call(func() {
				cursor := x.BeginRecords()
				ps.plan = cursor.Sample(ps.v)
				ps.plan.Effects = ps.plan.Effects.Clone()
				cursor.Finish(1)
			}) {
				w.sh = nil
				return
			}
		}
		ps.planned = true
		pl := &ps.plan
		ps.wireMaxLen, ps.wirePadTo = pl.MaxLen, pl.PadTo
		ps.fit(w, true)
		if pl.Effects.Set != 0 {
			ps.applyEffects(&pl.Effects, 0, !w.exact)
			if ps.sh == nil {
				w.sh = nil
				return
			}
		}
		var prior Duration
		if !w.datagramPlanning {
			prior = ps.priorWait(s.now)
		}
		if d := s.shapePause(Duration(pl.Delay), prior); d > 0 {
			ps.delayActive, ps.delayDatagram, ps.delayLane = true, w.datagramPlanning, w.b.owner
			ps.delayUntil = s.now.Add(d)
			ps.resumeRecordWait(w.b.owner)
			ps.armDeadline(shapeDelayUntil, ps.delayUntil)
			ps.refreshRecordFlows()
		}
	}
	if ps.delayed(ps.s.now) {
		// The whole record, control frames included, waits.
		w.delayed = true
		return
	}
	ps.finishRecordDelay()
	// A record planned in the middle of a write may open at the start of a later
	// one, or the reverse: its lengths follow where it opens.
	if ps.over != ps.overHere(w) {
		ps.fit(w, false)
	}
}

// splitOutcome counts a priced record boundary on the pipe and the session.
func (ps *pipeShape) splitOutcome(admitted bool) {
	st, pp := &ps.s.shp.stats, &ps.p.shapeCounters().recordSplits
	if admitted {
		st.RecordSplits, pp.Splits = satAdd(st.RecordSplits, 1), satAdd(pp.Splits, 1)
		return
	}
	st.RecordSplitsRejected, pp.Rejected = satAdd(st.RecordSplitsRejected, 1), satAdd(pp.Rejected, 1)
}

// overHere is the write overhead a record opened now by w carries.
func (ps *pipeShape) overHere(w *recWriter) int {
	if w.recs == 0 || w.framing == FramingRecords || w.writeStart {
		return writeOverhead(ps.p)
	}
	return 0
}

// fit converts the plan's wire lengths for a record opened now by w; count says
// that its clamps are counted, once for a record.
func (ps *pipeShape) fit(w *recWriter, count bool) {
	s, pl := ps.s, &ps.plan
	clamped := func() {
		if count {
			s.shp.clip(shaping.ReasonClippedRoom)
		}
	}
	for _, f := range [...]*int{&pl.PadMultiple, &pl.Pad} {
		if *f > w.recMax {
			*f = w.recMax
			clamped()
		}
	}
	ps.sizeField, ps.over = w.framing != FramingRecords, ps.overHere(w)
	pl.MaxLen, pl.PadTo = ps.wireMaxLen, ps.wirePadTo
	// The largest record, in frame bytes from here on.
	if m := pl.MaxLen; m > 0 {
		f := framesOf(m, ps.sizeField, ps.over)
		if f < shaping.MinMaxLen {
			f = shaping.MinMaxLen
			clamped()
			if pl.PadTo == m {
				pl.PadTo = wireOf(f, ps.sizeField, ps.over)
			}
		}
		pl.MaxLen = f
	}
	// No padding target goes beyond a record, so that padFor cannot
	// overflow.
	if m := wireOf(w.recMax, ps.sizeField, ps.over); pl.PadTo > m {
		pl.PadTo = m
		clamped()
	}
}

// padFor returns the PADDING the plan adds to a record of n frames bytes.
func (ps *pipeShape) padFor(n int) int {
	l := wireOf(n, ps.sizeField, ps.over)
	t := shaping.PadFor(l, &ps.plan.UnitPlan)
	if t <= l {
		return 0
	}
	return max(framesOf(t, ps.sizeField, ps.over), n) - n
}

// endShaped fixes the business layout and pays its increment before
// trying to add cover.
func (w *recWriter) endShaped() {
	ps := w.sh
	without, with := w.pendLen(false), w.pendLen(true)
	base := w.recBytes + without
	w.baseFrames = base
	if !ps.s.noPadding() {
		pad, tail := ps.padFor(base), without
		if after := ps.padFor(w.recBytes + with); after > 0 {
			pad, tail = after, with
		}
		if tail == without && pad == with-without && pad > 0 {
			tail, pad = with, 0
		}
		if w.qualityLen > 0 {
			before := base - w.qualityLen - w.qualityLengthLen
			target := before + ps.padFor(before)
			withLength := before + w.qualityLengthLen
			if after := ps.padFor(withLength); after > 0 {
				target = withLength + after
			}
			pad = min(pad, max(target-base, 0))
		}
		want := pad
		room := w.shapeRoom()
		// If retaining Length would exceed what the charge admits, use the
		// no-length tail and put the optional bytes in front of it.
		if tail > without {
			current := w.recBytes + tail
			if w.recordWire(current)-w.recordWire(base) > int(min(room, wire.MaxRecordSize+8)) ||
				current > w.recMax || w.recordWire(current)-w.recBytes > w.budget {
				tail, pad = without, ps.padFor(base)
			}
		}
		cost := func(pad int) uint64 { return uint64(w.recordWire(w.recBytes+tail+pad) - w.recordWire(base)) }
		admitted := w.paddingFit(base, w.recBytes+tail, pad, room)
		var clipped uint64
		if admitted < want {
			r := shaping.ReasonClippedRoom
			// What the room alone would hold, less what the charge paid.
			if free := w.paddingFit(base, w.recBytes+tail, pad, math.MaxUint64); admitted < free {
				r = ps.s.book().Refusal(scopeOf(ps.p), w.recordCharge(), cost(free))
				clipped = cost(free) - cost(admitted)
			}
			ps.s.shp.clip(r)
		}
		pad = admitted
		w.payRecord(cost(pad), clipped)
		// Cover precedes an unflushed tail so its bytes never become
		// part of the data of a no-Length frame.
		if tail > without {
			w.lengthStart, w.lengthLen = w.recBytes+without-w.pend.n, with-without
			w.flushPend(true)
			tail = 0
		}
		w.padStart, w.padLen = w.recBytes, pad
		w.pad(pad)
		w.claimNext()
		w.mergeInjection(w.recBytes + tail)
		w.flushPend(false)
	} else {
		w.payRecord(0, 0)
		w.claimNext()
		w.mergeInjection(base)
		w.flushPend(false)
	}
	if w.dataOut || !ps.hasGateWork() {
		ps.settleHeld(ps.s.now)
		ps.waitHistory = recordWait{}
	}
	ps.planned = false
	ps.seq++
	if ps.plan.Stop {
		w.stopShape = ps
		w.sh, w.gate = nil, nil
	}
}

func (w *recWriter) recordWire(frames int) int {
	return wireOf(frames, w.framing == FramingBytes, 0)
}

// recordCharge is the charge the open record's increment pays under: its
// plan's, or the default charge of records.
func (w *recWriter) recordCharge() *shapeacct.Charge {
	return w.sh.s.payCharge(shaping.ClassRecord, w.sh.plan.Charge)
}

// shapeRoom is what the open record's charge admits for a further
// increment of it: what its accounts have less what the record already
// laid out and has not paid yet.
func (w *recWriter) shapeRoom() uint64 {
	room := w.sh.s.payRoom(w.sh.p, w.recordCharge())
	return room - min(room, w.recAdded)
}

// payRecord reserves the open record's increment, n bytes and what it
// already laid out, under its charge. clipped is the padding the charge
// could not pay, counted when the batch commits.
func (w *recWriter) payRecord(n, clipped uint64) {
	n += w.recAdded
	w.recAdded = 0
	if n == 0 && clipped == 0 {
		return
	}
	var pm shapeacct.Payment
	w.sh.s.book().Pay(&pm, scopeOf(w.sh.p), w.recordCharge(), n)
	w.recInc = w.b.addIncrement(&pm, clipped)
}

// paddingFit considers final framing and a still-unflushed tail. The
// size prefix can cross at most one of the bounded record's thresholds
// near the chosen end. room is what the record's charge admits.
func (w *recWriter) paddingFit(base, frames, n int, room uint64) int {
	available := w.budget + w.recBytes
	limit := min(available, w.recordWire(base)+int(min(room, wire.MaxRecordSize+8)))
	hi := max(0, min(w.recMax-frames, n, limit-frames))
	for hi > 0 && w.recordWire(frames+hi) > limit {
		hi--
	}
	return hi
}

// pad appends shared zeroes to the open record.
func (w *recWriter) pad(n int) {
	if n <= 0 {
		return
	}
	w.b.segs = append(w.b.segs, bseg{ext: zeroPad[:n:n]})
	w.recBytes += n
	w.budget -= n
	w.b.n += n
}

func (s *Session) cancelShaping() {
	for _, p := range s.pipes {
		s.dropFrozen(p, false)
		if ps := p.sh; ps != nil && ps.sh != nil {
			ps.stop(false)
		}
	}
}

// shapePipeDown ends shaping of a pipe whose outbound direction failed.
func (s *Session) shapePipeDown(p *Pipe) {
	s.dropFrozen(p, p.mp != nil)
	if ps := p.sh; ps != nil && ps.sh != nil {
		ps.event(shaping.EventPipeFailed)
		ps.stop(false)
	}
	s.endOut(p)
}

// shapeStream reports a stream event to the pipes that asked for it.
func (s *Session) shapeStream(k shaping.EventKind, id uint64) {
	if k == shaping.EventStreamEnd {
		s.endStreamCover(id)
	}
	for _, p := range s.pipes {
		if ps := p.sh; ps != nil && ps.sh != nil && ps.caps&shaping.CapStreams != 0 {
			ps.eventOn(shaping.Event{Kind: k, Pipe: p.id, Now: time.Duration(s.now), Stream: id, HasStream: true,
				PeerUni: k == shaping.EventStreamOpen && s.peerUni(id)})
		}
	}
}

// ShapeFaults counts the panics of the session's shapers (ShapingStats.Faults).
func (s *Session) ShapeFaults() uint64 {
	if s.shp == nil {
		return 0
	}
	return s.shp.stats.Faults
}
