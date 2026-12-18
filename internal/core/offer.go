package core

import (
	"time"

	"github.com/zmuxio/zmux-go/internal/shapeacct"
	"github.com/zmuxio/zmux-go/shaping"
	"github.com/zmuxio/zmux-go/varint"
)

// OfferWriter owns only the record machine and accounts of an unclassified
// carrier. No transport, receive grant, session clock or timers are started.
// The parameters and any unclassified close use the same cursor sequence.
type OfferWriter struct {
	s *Session
	p *Pipe
	b *Batch
}

func NewOfferWriter(info CarrierInfo, kind uint8, factory Factory, limits shaping.Limits, origin time.Time) *OfferWriter {
	s := new(Session)
	s.cfg.ClockOrigin = origin
	s.cfg.ShapeBudget, s.cfg.ShapeLimits = shapeacct.LightweightBudget(), limits
	s.installAccounts()
	s.shapeSess().fac = factory
	p := &Pipe{carrier: kind}
	p.out = s.newOut(p, nil, info, nil)
	s.pipes = []*Pipe{p}
	return &OfferWriter{s: s, p: p}
}

// AdmitHandshake pays the outbound handshake writes that preceded this
// writer's first record on the carrier (a secure layer's Reply), so that
// its shaper starts from them. False: they exceed the budget.
func (o *OfferWriter) AdmitHandshake(writes shaping.HandshakeWrites, wallNow time.Time) bool {
	if o == nil {
		return true
	}
	o.s.SetNow(Time(wallNow.Sub(o.s.cfg.ClockOrigin)))
	return o.s.admitHandshake(o.p, scopeOf(o.p), HandshakePayment{Writes: writes, WallNow: wallNow})
}

// OfferedRecord separates the immutable layout from progress published by
// the writer. Admission can reserve a payment while the write is in flight.
type OfferedRecord struct {
	cost         shapeacct.RecordPayment
	scope        *shapeacct.Scope
	clipped      uint64
	Delay        time.Duration
	proved       uint64
	DispatchedAt *time.Time // nil only when the offer was withdrawn
	Written      int
	Unknown      bool
}

// Plan uses the ordinary record finalizer, including any widening of Size.
// The caller applies the planned delay outside the owner before dispatch.
func (o *OfferWriter) Plan(record []byte, receipt *OfferedRecord, now time.Time) []byte {
	if o == nil {
		return record
	}
	s, p := o.s, o.p
	s.SetNow(Time(now.Sub(s.cfg.ClockOrigin)))
	ol := p.out.lanes[0] // the only lane of an unselected carrier
	frame := record
	if ol.info.Framing == FramingBytes {
		_, n := varint.ConsumeVarint(record)
		frame = record[n:]
	}
	b := &Batch{owner: ol}
	var w recWriter
	limit := s.recMax(ol)
	w.init(b, ol.info.Framing, limit, limit+8)
	w.sh = s.shapeOf(p)
	if w.sh == nil {
		return record
	}
	b.shape = w.sh
	if w.blocked() {
		receipt.Delay = time.Duration(b.shape.delayUntil.Sub(s.now))
		s.SetNow(b.shape.delayUntil)
		w.delayed = false
	}
	if !w.frame(len(frame), true, func(dst []byte) []byte { return append(dst, frame...) }) {
		return record
	}
	w.end()
	if len(b.incs) != 0 {
		receipt.clipped = b.incs[0].clipped
		pm := &b.incs[0].pay
		if extra := pm.Left(); extra != 0 {
			h := b.shape.plan.Charge
			charge := s.payCharge(shaping.ClassRecord, h)
			receipt.cost.Extra = extra
			receipt.cost.Charge = s.book().Receipt(p.acct, charge, pm, h, s.cfg.ShapeBudget.Defaults[shaping.ClassRecord])
		}
	}
	o.b = b
	return b.FlatView()
}

// Submit commits the shaping payment only at carrier dispatch.
func (o *OfferWriter) Submit() {
	if o != nil && o.b != nil {
		o.s.commitShape(&recWriter{b: o.b})
	}
}

// Withdraw settles the plan without admitting an increment to any bin.
func (o *OfferWriter) Withdraw() {
	if o != nil && o.b != nil {
		o.s.settleIncrements(o.b, false, 0)
		o.b = nil
	}
}

// Finish proves the prefix against the candidate accounts. Only an
// unclassified close can draw on them again.
func (o *OfferWriter) Finish(r *OfferedRecord) {
	if o == nil || o.b == nil {
		return
	}
	b := o.b
	o.b = nil
	o.s.ShapeWriteProgress(b, r.Written, o.s.Now())
	if len(b.incs) != 0 {
		r.proved = r.cost.Extra - b.incs[0].pay.Left()
	}
	if r.Unknown {
		o.s.ShapeWriteUnknown(b, b.Len())
	} else {
		o.s.completeShape(b, r.Written, b.owner)
	}
}

// settleOffer transfers a pre-classification write at its original
// dispatch time. Padding and Size growth are never ordinary bytes.
func (s *Session) settleOffer(p *Pipe, r *OfferedRecord) {
	book := s.book()
	pm := &r.cost.Payment
	if r.DispatchedAt == nil {
		book.Settle(pm)
		return
	}
	// Listener and session share a clock domain. Dispatch can predate
	// creation of the session and therefore belong to a negative bin.
	second := dispatchSecond(r.DispatchedAt.Sub(s.cfg.ClockOrigin.Add(time.Duration(s.start))))
	book.CommitAt(pm, second)
	book.Prove(pm, r.proved)
	if r.Unknown {
		book.Unknown(pm, pm.Left())
	}
	book.Settle(pm)
	book.Clip(r.scope, r.clipped)
	book.Ordinary(r.scope, second, uint64(r.Written)-r.proved, false)
	s.observeHandshakeOn(p, uint64(r.Written))
	if r.Delay > 0 {
		sh := s.shapeSess()
		sh.noteDelay(r.Delay)
		sh.addStall(r.Delay)
	}
}
