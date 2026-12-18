package core

import (
	"math"
	"time"

	"github.com/zmuxio/zmux-go/internal/shapeacct"
	"github.com/zmuxio/zmux-go/shaping"
)

// Active cover: one replaceable published intent per pipe instance, laid out
// by its placement not before its NotBefore, and adjudicated once. Feedback
// is queued and dispatched in a later owner turn, never synchronously.

// coverObs is the observation lifetime of one pipe's shaping instance: its
// proved outbound wire bytes and, by owner, those of the owner's current
// observation window. Both are fed from the same proved carrier progress as
// the byte ledger.
type coverObs struct {
	dir     *outDir       // the outbound attachment, which holds wire_out
	owners  []coverWindow // owners past its end still have their first window
	volume  uint64        // proved bytes of the instance's lifetime
	pending uint64        // committed bytes of live dispatches not yet proved
	seq     uint64        // dispatches made in the lifetime
}

// coverWindow is one owner's observation window: dispatches numbered from on
// count in it.
type coverWindow struct {
	id      uint64
	from    uint64
	out     uint64 // proved bytes of its dispatches
	pending uint64 // committed bytes of its live dispatches not yet proved
}

// obsDispatch is one encoded submission observed by a lifetime.
type obsDispatch struct {
	obs          *coverObs
	seq          uint64
	size, proved uint64
}

func (o *coverObs) window(owner uint32) *coverWindow {
	for int(owner) >= len(o.owners) {
		// An owner's first window spans the lifetime.
		o.owners = append(o.owners, coverWindow{out: o.volume, pending: o.pending})
	}
	return &o.owners[owner]
}

// dispatch observes a submission of size encoded bytes.
func (o *coverObs) dispatch(size int) obsDispatch {
	o.seq++
	o.pending = satAdd(o.pending, uint64(size))
	for i := range o.owners {
		o.owners[i].pending = satAdd(o.owners[i].pending, uint64(size))
	}
	return obsDispatch{obs: o, seq: o.seq, size: uint64(size)}
}

// progress observes the proved prefix of d; terminal ends it, and what it did
// not prove is no longer possible.
func (d *obsDispatch) progress(prefix int, terminal bool) {
	o := d.obs
	if o == nil {
		return
	}
	p := min(uint64(max(prefix, 0)), d.size)
	delta := p - min(p, d.proved)
	d.proved += delta
	o.add(delta)
	done := delta
	if terminal {
		done = d.size - min(d.size, d.proved-delta)
		d.obs = nil
	}
	o.pending -= min(o.pending, done)
	for i := range o.owners {
		w := &o.owners[i]
		if d.seq > w.from {
			w.out = satAdd(w.out, delta)
			w.pending -= min(w.pending, done)
		}
	}
}

// structural counts proved bytes outside any dispatch, in every current
// window.
func (o *coverObs) structural(n uint64) {
	o.add(n)
	for i := range o.owners {
		o.owners[i].out = satAdd(o.owners[i].out, n)
	}
}

// add counts proved bytes in the instance and in its attachment's wire_out,
// which outlives the instance.
func (o *coverObs) add(n uint64) {
	o.volume = satAdd(o.volume, n)
	if o.dir != nil {
		o.dir.wireOut = satAdd(o.dir.wireOut, n)
	}
}

// wireOut is the attachment's proved outbound volume.
func (o *coverObs) wireOut() uint64 {
	if o.dir == nil {
		return 0
	}
	return o.dir.wireOut
}

// reset moves owner's window: dispatches made before it count only in the
// lifetime.
func (o *coverObs) reset(owner uint32, id uint64) {
	*o.window(owner) = coverWindow{id: id, from: o.seq}
}

// windows fills buf with the window volumes by owner; an owner past its end
// has the lifetime's volume.
func (o *coverObs) windows(buf []uint64) []uint64 {
	buf = buf[:0]
	for i := range o.owners {
		buf = append(buf, o.owners[i].out)
	}
	return buf
}

// bound returns the window of a target request, or nil when it moved.
func (o *coverObs) bound(req *shaping.Injection) *coverWindow {
	if !req.Target {
		return nil
	}
	w := o.window(req.Owner)
	if w.id != req.Window {
		return nil
	}
	return w
}

// targetMet reports that a target request's proved window volume reached it.
func (o *coverObs) targetMet(req *shaping.Injection) bool {
	w := o.bound(req)
	return w != nil && w.out >= req.To
}

// targetGap is what a target request still wants on top of the proved and
// committed bytes of its window and candidate bytes about to be committed.
func (o *coverObs) targetGap(req *shaping.Injection, candidate int) uint64 {
	w := o.bound(req)
	if w == nil {
		return 0
	}
	have := satAdd(satAdd(w.out, w.pending), uint64(max(candidate, 0)))
	return req.To - min(req.To, have)
}

// coverResult is the outcome of the cover intent a batch adjudicated.
type coverResult struct {
	shape      *pipeShape
	req        shaping.Injection
	n, cost    int
	reason     shaping.RuntimeReason
	standalone bool
}

// deferredCover holds a merged intent for a later physical write. The frozen
// records contain only the ordinary layout and its independent shaping.
type deferredCover struct {
	coverResult
	pay                 shapeacct.Payment
	charge              *shapeacct.Charge // what pay was admitted under
	record, seg         int
	recordStart, offset int // encoded start of the record, and insertion within its body
}

func (w *recWriter) deferCover(c coverResult) {
	ps, b := c.shape, w.b
	s := ps.s
	d := &deferredCover{coverResult: c, charge: s.payCharge(shaping.ClassCover, c.req.Charge),
		record: len(b.recs), seg: len(b.segs), offset: w.recBytes, recordStart: b.EncodedLen() - w.recBytes}
	s.book().Pay(&d.pay, scopeOf(ps.p), d.charge, uint64(c.cost))
	ps.deferredCover = d
	b.deferredCover = ps.deferredCover
	w.budget -= c.cost
}

// finish adjudicates the held intent. On handoff the carrier batch has
// taken its payment; otherwise the payment returns.
func (c *deferredCover) finish(reason shaping.RuntimeReason) {
	if c == nil || c.shape == nil {
		return
	}
	s := c.shape.s
	c.shape.deferredCover = nil
	result := c.coverResult
	result.reason = reason
	if reason != shaping.ReasonNone {
		s.book().Settle(&c.pay)
		result.n, result.cost = 0, 0
	}
	*c = deferredCover{}
	s.reportCover(result)
}

func (ps *pipeShape) checkCoverLimits() {
	if c := ps.deferredCover; c != nil {
		if reason := c.limitReason(true); reason != shaping.ReasonNone {
			c.finish(reason)
		}
	}
}

// limitReason rechecks the held intent against the current limits. With
// reconcile, or when the charge in force is no longer the one it paid
// under, its reservation is admitted again by the accounts in force, its
// own previous amount aside; otherwise the accounts behind its payment must
// still be defined.
func (c *deferredCover) limitReason(reconcile bool) shaping.RuntimeReason {
	s := c.shape.s
	if s.noPadding() || s.noInjection() {
		return shaping.ReasonDisabled
	}
	b := s.book()
	charge := s.payCharge(shaping.ClassCover, c.req.Charge)
	if !reconcile && charge == c.charge {
		return b.Holds(&c.pay, c.charge)
	}
	b.Settle(&c.pay)
	c.charge = charge
	sc := scopeOf(c.shape.p)
	if r := b.Refusal(sc, charge, uint64(c.cost)); r != shaping.ReasonNone {
		return r
	}
	b.Pay(&c.pay, sc, charge, uint64(c.cost))
	return shaping.ReasonNone
}

func (c *deferredCover) releaseReason(ol *outLane) shaping.RuntimeReason {
	ps := c.shape
	s := ps.s
	switch {
	case s.pipe(ps.p.id) != ps.p || ps.p.sh != ps || ps.gen != s.shp.gen || ps.sh == nil:
		return shaping.ReasonStaleGeneration
	case s.coverLane(ps.p) != ol:
		return shaping.ReasonCancelled
	case ps.obs.targetMet(&c.req):
		return shaping.ReasonTargetMet
	}
	// A target keeps its established reservation when the baseline ages out.
	return c.limitReason(!c.req.Target)
}

func (ps *pipeShape) clearInjection() {
	ps.releaseInjectionReservation()
	ps.req, ps.reqDue, ps.reqLead = shaping.Injection{}, false, false
	ps.armDeadline(shapeInjectAt, Never)
}

func (ps *pipeShape) releaseInjectionReservation() {
	ps.s.book().Settle(&ps.injReservation)
}

// withdraw adjudicates the pending intent without a write.
func (ps *pipeShape) withdraw(reason shaping.RuntimeReason) {
	if ps.req.ID == 0 {
		return
	}
	req := ps.req
	ps.clearInjection()
	ps.s.reportCover(coverResult{shape: ps, req: req, reason: reason})
}

// installCover applies an answer's resets and intent. The old request is
// adjudicated before its replacement takes the slot.
func (ps *pipeShape) installCover(r *shaping.Effects, reserve bool) {
	s := ps.s
	if r.Set&shaping.EffectReset != 0 {
		for _, x := range r.Resets {
			ps.obs.reset(x.Owner, x.Window)
		}
	}
	if c := ps.deferredCover; c != nil {
		switch {
		case c.req.Target && ps.obs.bound(&c.req) == nil:
			c.finish(shaping.ReasonCancelled)
		case r.Set&shaping.EffectInject != 0:
			if r.Injection.ID == c.req.ID {
				return
			}
			c.finish(shaping.ReasonCancelled)
		}
	}
	if r.Set&shaping.EffectInject == 0 || r.Injection.ID == ps.req.ID {
		return
	}
	if ps.req.ID != 0 {
		reason := shaping.ReasonClippedRoom
		if ps.req.Target && ps.obs.bound(&ps.req) == nil {
			reason = shaping.ReasonCancelled // its window moved
		}
		ps.withdraw(reason)
	}
	req := r.Injection
	if req.ID == 0 {
		return
	}
	ps.req = req
	if req.Place == shaping.PlaceMergeStreamFirstFrame && (!req.HasStream || s.firstFrameSent(req.Stream)) {
		ps.withdraw(shaping.ReasonClippedRoom) // no first frame of ours to bind to
		return
	}
	at := Time(req.NotBefore)
	ps.reqDue = at <= s.now
	if ps.reqDue {
		at = Never
	} else if reserve {
		ps.reserveFutureCover()
	}
	ps.armDeadline(shapeInjectAt, at)
}

// reserveFutureCover reserves, under its charge, the standalone cost of a
// len intent that is not due yet, so that the output before it cannot take
// what it needs; the intent gives it up when it is laid out.
func (ps *pipeShape) reserveFutureCover() {
	s, req := ps.s, ps.req
	if req.ID == 0 || Time(req.NotBefore) <= s.now || ps.injReservation.Left() != 0 {
		return
	}
	if ol := s.coverLane(ps.p); ol != nil && !req.Target && req.Place != shaping.PlaceMergeStreamFirstFrame &&
		!s.noPadding() && !s.noInjection() {
		cost := uint64(wireOf(min(max(req.PadBytes, 0), s.recMax(ol)), ol.info.Framing == FramingBytes, ol.info.SealPrefix+ol.info.SealSuffix))
		c := s.payCharge(shaping.ClassCover, req.Charge)
		if b := s.book(); cost <= b.Room(scopeOf(ps.p), c) {
			b.Pay(&ps.injReservation, scopeOf(ps.p), c, cost)
		}
	}
}

// firstFrameSent reports a stream that has no unsent first frame of ours.
func (s *Session) firstFrameSent(id uint64) bool {
	st := s.streams[id]
	return st == nil || st.snd.sent > 0 || st.snd.finSent || st.snd.reset
}

// reportCover counts an adjudication and queues its feedback.
func (s *Session) reportCover(c coverResult) {
	ps := c.shape
	if ps == nil {
		return
	}
	sh := s.shp
	e := shaping.Event{Pipe: ps.p.id, Now: time.Duration(s.now), RequestID: c.req.ID, RequestOwner: c.req.Owner}
	switch c.reason {
	case shaping.ReasonNone:
		if c.standalone {
			s.recordNoEffect()
		}
		sh.stats.InjectionAcceptedBytes = satAdd(sh.stats.InjectionAcceptedBytes, uint64(c.n))
		e.Kind, e.Len, e.WireCost = shaping.EventInjectionAccepted, c.n, c.cost
	case shaping.ReasonTargetMet:
		e.Kind, e.Reason = shaping.EventInjectionRejected, c.reason
	default:
		sh.reason(c.reason)
		e.Kind, e.Reason = shaping.EventInjectionRejected, c.reason
	}
	// The pipe's counts outlive its instances; the session's sum all pipes.
	if n, ok := sh.stats.Injections.With(c.reason); ok {
		sh.stats.Injections = n
		counts := ps.p.shapeCounters()
		counts.injections, _ = counts.injections.With(c.reason)
	}
	s.emitShaping(e)
	if ps.sh != nil && ps.p.sh == ps {
		sh.feedback = append(sh.feedback, coverFeedback{ps: ps, e: e, turn: sh.turn})
		ps.feedbackQueued++
		if !sh.dispatching {
			ps.armDeadline(shapeFeedbackAt, s.now)
		}
	}
}

// coverFeedback is an adjudication awaiting dispatch to its instance.
type coverFeedback struct {
	ps   *pipeShape
	e    shaping.Event
	turn uint64 // the dispatch turn during which it was queued
}

// dispatchFeedback is an owner turn of cover feedback: it delivers, in queue
// order, the feedback queued before the turn, each at its adjudication time.
// Feedback queued meanwhile waits for the next owner turn, which the pipe's
// writer runs without a clock: the zero-delay proof of the machines bounds
// the chain.
func (s *Session) dispatchFeedback() {
	sh := s.shp
	if sh.dispatching || len(sh.feedback) == 0 {
		return
	}
	sh.dispatching = true
	sh.turn++
	n := 0
	for n < len(sh.feedback) && sh.feedback[n].turn < sh.turn {
		f := sh.feedback[n]
		n++
		f.ps.feedbackQueued--
		f.ps.armDeadline(shapeFeedbackAt, Never)
		if f.ps.sh != nil && f.ps.p.sh == f.ps && f.ps.gen == sh.gen {
			f.ps.eventOn(f.e) // an inactive instance's feedback is dropped
		}
	}
	rest := copy(sh.feedback, sh.feedback[n:])
	clear(sh.feedback[rest:])
	sh.feedback = sh.feedback[:rest]
	sh.dispatching = false
	for _, f := range sh.feedback {
		s.wakePipe(f.ps.p) // shapeWants asks for the next turn
	}
}

// firstFrameOut ends the first-frame intents of other pipes bound to a stream
// whose first frame went on pipe on.
func (s *Session) firstFrameOut(id uint64, on *Pipe) {
	for _, p := range s.pipes {
		if ps := p.sh; p != on && ps != nil && ps.req.ID != 0 && ps.req.Place == shaping.PlaceMergeStreamFirstFrame && ps.req.Stream == id {
			ps.withdraw(shaping.ReasonClippedRoom)
		}
	}
}

// observeHandshake counts proved handshake bytes of a pipe in its wire_out:
// through its current instance, or held for the first one. The
// structural account, not the cover overhead, takes their padding.
func (s *Session) observeHandshake(id, n uint64) {
	s.observeHandshakeOn(s.pipe(id), n)
}

func (s *Session) observeHandshakeOn(p *Pipe, n uint64) {
	if p == nil || n == 0 {
		return
	}
	if ps := p.sh; ps != nil && ps.sh != nil && s.shp != nil && ps.gen == s.shp.gen {
		ps.obs.structural(n)
		return
	}
	p.handshakeOut = satAdd(p.handshakeOut, n)
}

func (s *Session) endStreamCover(id uint64) {
	if s.shp == nil {
		return
	}
	for _, p := range s.pipes {
		if ps := p.sh; ps != nil && ps.req.ID != 0 && ps.req.Place == shaping.PlaceMergeStreamFirstFrame && ps.req.Stream == id {
			ps.withdraw(shaping.ReasonClippedRoom)
		}
	}
}

func (s *Session) coverEligible(p *Pipe) bool {
	return s.coverLane(p) != nil
}

func (s *Session) coverLane(p *Pipe) *outLane {
	if !s.hasPeer() || s.holdSends() || s.state >= StateClosing || !maySend(p, false) {
		return nil
	}
	lane := p.out.lane(0)
	if lane == nil || !lane.confirmed || lane.shut || lane.laneFirst || p.id == 0 && !lane.tpSent {
		return nil
	}
	return lane
}

// coverReady reports a due intent that w may lay out now.
func (s *Session) coverReady(w *recWriter) bool {
	ps := w.sh
	return ps != nil && ps.req.ID != 0 && ps.reqDue && !w.b.hasCover() && w.b.Lane == 0 && !ps.delayed(s.now) && s.coverEligible(ps.p) && !w.closed
}

func (b *Batch) hasCover() bool {
	return b.cover.shape != nil || b.deferredCover != nil && b.deferredCover.shape != nil
}

// shapeInject handles a due intent after ordinary work: a measured target
// resolves without a write; merge_opportunistic merges into the open
// ordinary record or stands alone, standalone stands alone. merge_next and
// first-frame intents wait for their record.
func (s *Session) shapeInject(w *recWriter) {
	if !s.coverReady(w) {
		return
	}
	ps := w.sh
	if ps.obs.targetMet(&ps.req) {
		w.coverResult(ps, shaping.ReasonTargetMet, 0, 0)
		return
	}
	switch ps.req.Place {
	case shaping.PlaceMergeOpportunistic:
		if w.open && !w.setup && w.recBytes+w.pendLen(false) > 0 {
			w.mergeCover = true
			return
		}
	case shaping.PlaceStandalone:
	default:
		return
	}
	w.end()
	if w.sh != ps || !s.coverReady(w) || ps.req.Place > shaping.PlaceStandalone {
		return
	}
	if len(w.b.writes) > 0 {
		ps.reqLead = true // standalone cover leads a fresh batch after the frozen records
		return
	}
	over := w.b.EnvelopeSize()
	n := w.recMax
	if !ps.req.Target {
		n = min(max(ps.req.PadBytes, 0), n)
	}
	// A len request that does not fit after ordinary records leads the next
	// batch at full length; a target leads it only when nothing fits.
	lead := n
	if ps.req.Target {
		lead = min(n, 1)
	}
	if w.b.Len() != 0 && w.recordWire(lead) > w.budget {
		ps.reqLead = true
		return
	}
	n = min(n, max(w.budget, 0))
	for n > 0 && w.recordWire(n) > w.budget {
		n--
	}
	noLayoutRoom := n == 0
	ps.releaseInjectionReservation()
	n = w.fitCover(n, func(k int) int { return w.recordWire(k) + over }, w.b.EncodedLen())
	cost := 0
	if n > 0 {
		cost = w.recordWire(n) + over
	}
	if reason := w.coverRejection(n, cost, noLayoutRoom, !s.peerZmux); reason != 0 {
		w.coverResult(ps, reason, 0, 0)
		return
	}
	w.sh = nil
	w.begin()
	w.coverResult(ps, 0, n, cost)
	w.b.cover.standalone = true
	w.pad(n)
	w.end()
	w.sh = ps
}

// fitCover bounds n PADDING bytes, whose wire cost is cost(n), by a target
// request's gap above candidate encoded bytes, and then by what its charge
// admits: a target takes the greatest increment that fits, a len request is
// left whole for coverRejection.
func (w *recWriter) fitCover(n int, cost func(int) int, candidate int) int {
	ps := w.sh
	if !ps.req.Target || n <= 0 {
		return n
	}
	limit := min(ps.obs.targetGap(&ps.req, candidate), ps.coverRoom())
	for n > 0 && uint64(cost(n)) > limit {
		n--
	}
	return n
}

// coverCharge is the charge the pending intent pays under.
func (ps *pipeShape) coverCharge() *shapeacct.Charge {
	return ps.s.payCharge(shaping.ClassCover, ps.req.Charge)
}

// coverRoom is what the pending intent's charge admits.
func (ps *pipeShape) coverRoom() uint64 { return ps.s.payRoom(ps.p, ps.coverCharge()) }

// peerUni reports a unidirectional stream the peer opened.
func (s *Session) peerUni(id uint64) bool {
	return id&2 != 0 && (id&1 != 0) != (s.role == RoleResponder)
}

// streamFirstFrame notes our first frame on stream id in the open record. A
// first-frame intent bound to it is attempted once on this record when due,
// and otherwise ends: the frame is never delayed for it.
func (w *recWriter) streamFirstFrame(id uint64) {
	ps := w.sh
	if ps == nil || ps.req.ID == 0 || ps.req.Place != shaping.PlaceMergeStreamFirstFrame || ps.req.Stream != id {
		return
	}
	if ps.s.coverReady(w) && !w.setup {
		w.mergeCover = true
		return
	}
	w.coverResult(ps, shaping.ReasonClippedRoom, 0, 0)
}

// claimNext gives a due merge_next intent the record being finalized: the
// first eligible unsealed ordinary record at or after its NotBefore.
func (w *recWriter) claimNext() {
	ps := w.sh
	if !w.mergeCover && ps.s.coverReady(w) && ps.req.Place == shaping.PlaceMergeNext && !w.setup {
		w.mergeCover = true
	}
}

// endMerge rejects a bound intent its record did not take.
func (w *recWriter) endMerge() {
	if !w.mergeCover {
		return
	}
	w.mergeCover = false
	if ps := w.sh; ps != nil && ps.req.ID != 0 && ps.req.Place != shaping.PlaceMergeOpportunistic {
		w.coverResult(ps, shaping.ReasonClippedRoom, 0, 0)
	}
}

func (w *recWriter) mergeInjection(frames int) {
	ps := w.sh
	if !w.mergeCover {
		return
	}
	w.mergeCover = false
	if !ps.s.coverReady(w) {
		return
	}
	if ps.obs.targetMet(&ps.req) {
		w.coverResult(ps, shaping.ReasonTargetMet, 0, 0)
		return
	}
	want := max(ps.req.PadBytes, 0)
	if ps.req.Target {
		want = math.MaxInt32
	}
	// Merged cover only uses room in the ordinary record. Its plan may
	// already have kept an indivisible frame or added accompanying padding.
	limit := w.recMax
	if ps.plan.MaxLen > 0 {
		limit = min(limit, ps.plan.MaxLen)
	}
	n := min(want, max(limit-frames, 0), max(w.budget+w.recBytes-frames, 0))
	for n > 0 && w.recordWire(frames+n) > w.budget+w.recBytes {
		n--
	}
	noLayoutRoom := n == 0
	base := w.recordWire(frames)
	ps.releaseInjectionReservation()
	n = w.fitCover(n, func(k int) int { return w.recordWire(frames+k) - base }, w.b.EncodedLen()-w.recBytes+base+w.b.EnvelopeSize())
	cost := w.recordWire(frames+n) - base
	if n == 0 && ps.req.Place == shaping.PlaceMergeOpportunistic && !ps.req.Target && ps.req.PadBytes > 0 &&
		!ps.s.noInjection() && !ps.s.noPadding() {
		ps.reqLead = true
		return
	}
	if reason := w.coverRejection(n, cost, noLayoutRoom, false); reason != 0 {
		w.coverResult(ps, reason, 0, 0)
		return
	}
	if len(w.b.writes) > 0 {
		c := coverResult{shape: ps, req: ps.req, n: n, cost: cost}
		ps.clearInjection()
		w.deferCover(c)
		return
	}
	w.coverResult(ps, 0, n, cost)
	w.pad(n)
}

// coverRefusalOrder is the priority of cover refusals: of the reasons that
// apply, the first is reported: a measured target, then the switches and the
// no-effect rate, then the layout (no increment fits the room or the target
// gap), then the first chain of the charge that cannot pay, by the kind of
// its last account.
var coverRefusalOrder = [...]shaping.RuntimeReason{
	shaping.ReasonTargetMet,
	shaping.ReasonDisabled,
	shaping.ReasonRateLimit,
	shaping.ReasonClippedRoom,
	shaping.ReasonInsufficientCredit,
	shaping.ReasonOverheadLimit,
}

// refusals is a set of applicable refusal reasons.
type refusals uint32

func (r *refusals) add(reason shaping.RuntimeReason, applies bool) {
	if applies {
		*r |= 1 << reason
	}
}

func (r *refusals) first() shaping.RuntimeReason {
	for _, reason := range coverRefusalOrder {
		if *r&(1<<reason) != 0 {
			return reason
		}
	}
	return shaping.ReasonNone
}

// coverRejection refuses an increment of n PADDING bytes costing cost. A len
// request is refused whole when the cover credit or the overhead allowance
// cannot take it; a target that got no increment names what stopped it.
func (w *recWriter) coverRejection(n, cost int, noLayoutRoom, limited bool) shaping.RuntimeReason {
	ps := w.sh
	minCost := uint64(0)
	if n == 0 && ps.req.Target && !noLayoutRoom && ps.obs.targetGap(&ps.req, w.b.EncodedLen()) != 0 {
		minCost = 1
	}
	return ps.s.coverRefusal(ps.p, ps.coverCharge(), uint64(cost), minCost,
		ps.obs.targetMet(&ps.req), limited && !ps.s.noEffect.available(ps.s.now))
}

// coverRefusal applies the direction's policy to a candidate carrier layout.
// A zero cost means no increment fits; minCost distinguishes a target
// whose smallest allowed layout could not be paid.
func (s *Session) coverRefusal(p *Pipe, charge *shapeacct.Charge, cost, minCost uint64, targetMet, rateLimited bool) shaping.RuntimeReason {
	var r refusals
	r.add(shaping.ReasonTargetMet, targetMet)
	r.add(shaping.ReasonDisabled, s.noPadding() || s.noInjection())
	r.add(shaping.ReasonRateLimit, rateLimited)
	if cost > 0 {
		reason := s.book().Refusal(scopeOf(p), charge, cost)
		r.add(reason, reason != shaping.ReasonNone)
	} else {
		reason := shaping.ReasonClippedRoom
		if minCost > 0 {
			if refused := s.book().Refusal(scopeOf(p), charge, minCost); refused != shaping.ReasonNone {
				reason = refused
			}
		}
		r.add(reason, true)
	}
	return r.first()
}

// coverResult adjudicates the intent: a write is reported when its batch
// commits, a refusal at once.
func (w *recWriter) coverResult(ps *pipeShape, reason shaping.RuntimeReason, n, cost int) {
	c := coverResult{shape: ps, req: ps.req, reason: reason, n: n, cost: cost}
	charge := ps.coverCharge()
	ps.clearInjection()
	if reason != 0 || n == 0 {
		ps.s.reportCover(c)
		return
	}
	var pm shapeacct.Payment
	ps.s.book().Pay(&pm, scopeOf(ps.p), charge, uint64(cost))
	w.coverInc = w.b.addIncrement(&pm, 0)
	w.b.cover = c
	w.coverStart, w.coverLen = w.recBytes, n
}
