package core

import (
	"slices"
	"time"

	"github.com/zmuxio/zmux-go/internal/shapeacct"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
)

// ShapeContract is the carrier boundary for the machine package's host-contract
// runner. Its carrier supplies already-sized units rather than stream frames.
// All attachments and payments belong to this session.
type ShapeContract struct{ *Session }

func (s *ShapeContract) Accounts() *shapeacct.Book { return s.book() }

func (s *ShapeContract) Install(b *shaping.Budget, limits shaping.Limits) bool {
	if s.Session == nil {
		if !new(Session).checkShape(limits, b) {
			return false
		}
		s.Session = New(Config{DatagramCopyLimit: 1, ShapeBudget: b, ShapeLimits: limits}, 0)
		if b != nil {
			return true
		}
	}
	return s.setShapeLimits(limits, b)
}

// Attach installs a new outbound lane after its Establish can transfer. Keep
// the previous attachment live if admission fails.
func (s *ShapeContract) Attach(id uint64, writes shaping.HandshakeWrites, at time.Time) *shapeacct.Scope {
	old := s.pipe(id)
	slot := slices.Index(s.pipes, old)
	if old == nil {
		slot = len(s.pipes)
		s.pipes = append(s.pipes, nil)
	}
	p := &Pipe{id: id}
	p.out = s.newOut(p, nil, CarrierInfo{Framing: FramingRecords}, nil)
	s.pipes[slot] = p
	if !s.AdmitHandshake(id, true, writes, at) {
		s.pipes[slot] = old
		if old == nil {
			s.pipes = s.pipes[:slot]
		}
		return nil
	}
	if old != nil {
		s.endOut(old)
	}
	return p.acct
}

// Transfers applies the account actions from one VM entry. The runner
// delivers its scheduling and observation effects at fixture barriers.
func (s *ShapeContract) Transfers(id uint64, effects *shaping.Effects) {
	if effects.Set&shaping.EffectTransfer != 0 && s.acct.Enabled() {
		ps := pipeShape{s: s.Session, p: s.pipe(id)}
		ps.apply(&shaping.Effects{Set: shaping.EffectTransfer, Transfers: effects.Transfers}, shaping.EventStart)
	}
}

func (s *ShapeContract) NativePadding(id uint64, base, room int, padding bool, plan *shaping.UnitPlan, pm *shapeacct.Payment) (int, uint64) {
	s.feat.CarrierDatagramPadding = padding
	ps := pipeShape{s: s.Session, p: s.pipe(id)}
	n, clipped, _ := s.nativePlanRoom(&ps, base, base+room, plan, pm)
	return n, clipped
}

// CoverRefusal applies the core's admission rules to the carrier's layout.
func (s *ShapeContract) CoverRefusal(id uint64, c *shapeacct.Charge, cost, minCost uint64, targetMet, rateLimited bool) shaping.RuntimeReason {
	return s.coverRefusal(s.pipe(id), c, cost, minCost, targetMet, rateLimited)
}

func (s *ShapeContract) writingPipe(id uint64) *Pipe {
	p := s.pipe(id)
	if p == nil || p.out == nil {
		panic("shape contract: missing outbound pipe")
	}
	return p
}

// Record prepares a planned record whose ordinary bytes and framing are fully
// described by a single length. The selected bytes are inert PADDING frames.
// end builds the optional layout and marks its spans just as for a real write.
func (s *ShapeContract) Record(id uint64, base, own int, plan shaping.UnitPlan) *Batch {
	s.shapeSess()
	p := s.writingPipe(id)
	b := &Batch{Pipe: id, owner: p.out.lane(0)}
	var w recWriter
	w.init(b, FramingRecords, wire.MaxRecordSize, wire.MaxRecordSize)
	w.begin()
	w.pad(base)
	w.recordOwn = uint32(own)
	w.sh = &pipeShape{s: s.Session, p: p, planned: true, heldSince: Never, plan: shaping.RecordPlan{UnitPlan: plan}}
	w.end()
	return b
}

// ShapeSpan names an optional range in a fixture's final encoded layout.
// A payment can cover several ranges; the first one transfers ownership of
// its reservation to the batch.
type ShapeSpan struct {
	Payment *shapeacct.Payment
	At, Len int
}

// Layout maps the fixture's encoded ranges onto a carrier submission.
func (s *ShapeContract) Layout(id uint64, size, own int, spans []ShapeSpan, clipped uint64) *Batch {
	p := s.writingPipe(id)
	b := &Batch{Pipe: id, owner: p.out.lane(0), n: size, recs: []recMark{{size: size, own: uint32(own)}}}
	incs := make(map[*shapeacct.Payment]int)
	for _, span := range spans {
		inc, ok := incs[span.Payment]
		if !ok {
			inc = b.addIncrement(span.Payment, clipped)
			incs[span.Payment] = inc
			clipped = 0
		}
		b.addSpan(inc, span.At, span.Len)
	}
	if clipped != 0 {
		b.addIncrement(&shapeacct.Payment{}, clipped)
	}
	return b
}

// Dispatch commits reservations at handoff, including previously held units.
func (s *ShapeContract) Dispatch(b *Batch) { s.commitShape(&recWriter{b: b}) }

// Progress returns the absolute prefix the core observed.
func (s *ShapeContract) Progress(b *Batch, n int) int {
	s.ShapeWriteProgress(b, n, s.Now())
	return b.shapePrefix
}

// Complete reports a terminal carrier result after any known prefix.
func (s *ShapeContract) Complete(b *Batch, unknown bool) {
	if unknown {
		s.ShapeWriteUnknown(b, b.EncodedLen())
		return
	}
	var lane *outLane
	if p := s.pipe(b.Pipe); p != nil && p.out != nil {
		lane = p.out.lane(b.Lane)
	}
	s.completeShape(b, b.shapePrefix, lane)
}
