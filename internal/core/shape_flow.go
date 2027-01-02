package core

import (
	"math"
	"time"

	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
	"github.com/zmuxio/zmux-go/varint"
)

// datagramDelay is the elapsed budget of a queued copy.
type datagramDelay struct {
	spent   Duration
	start   Time
	waiting bool
}

func (d *datagramDelay) elapsed(end, now Time) Duration {
	if !d.waiting {
		return 0
	}
	return Duration(heldDelay(d.start, end, now))
}

func (s *Session) settleDatagramDelay(d *datagramDelay, end Time) {
	elapsed := d.elapsed(end, s.now)
	d.waiting = false
	d.spent += elapsed
	s.shp.addStall(time.Duration(elapsed))
	s.shp.noteDelay(time.Duration(d.spent))
}

// Every queued original keeps its elapsed budget with its Flow, including
// across head rotation, carrier changes and shaper replacement. A Flow has
// at most one active blocker, even when its members have different routes.
type flowDelay struct {
	pipe   *pipeShape
	native bool
}

func (d flowDelay) end() Time {
	if d.native {
		return d.pipe.native.ready
	}
	return d.pipe.recordDelayEnd()
}

func (s *Session) settleFlowDelay(f *datagramFlow) {
	if f.delay.pipe == nil {
		return
	}
	elapsed := f.holding(s.now)
	f.delay = flowDelay{}
	f.clock += elapsed
	if f.waiting == 0 {
		return
	}
	stall := Duration(math.MaxInt64)
	if elapsed <= stall/Duration(f.waiting) {
		stall = elapsed * Duration(f.waiting)
	}
	s.shp.addStall(time.Duration(stall))
	s.shp.noteDelay(time.Duration(f.clock - f.waits().base))
}

// Refresh after an owner turn changes ordinary eligibility or installs a
// blocker. Settle the old eligibility first, then clip the live blocker by
// the earliest remaining budget in the affected Flow.
func (s *Session) refreshFlowDelay(f *datagramFlow) {
	s.settleFlowDelay(f)
	p := f.route.pipe
	if len(f.queue) == 0 || p == nil || p.sh == nil {
		return
	}
	ps := p.sh
	native := f.route.channel
	switch {
	case native:
		if ps.native.flow != f || !s.channelOf(p).takes(s.datagramDataLen(&f.queue[0])) {
			return
		}
	case !ps.delayActive || !s.lane0Open(p):
		return
	}
	d := flowDelay{pipe: ps, native: native}
	until := d.end()
	if until <= s.now {
		return
	}
	s.sampleWaits(f)
	w := f.waits()
	f.delay, f.from, f.due = d, s.now, w.due
	if f.waiting != 0 {
		until = s.now.Add(s.boundedShapeDelay(min(until, w.due).Sub(s.now), f.clock-w.base))
	}
	if until < d.end() {
		s.shapeReason(shaping.ReasonPolicyDeadline)
		if native {
			ps.native.ready = until
			ps.armDeadline(shapeNativeAt, until)
			s.wake(p.chSig)
		} else {
			ps.releaseRecordAt(until)
		}
	}
}

// waitCapacity is what the paths of a Flow could take when the eligibility
// of its members was sampled.
type waitCapacity struct {
	native, limit, record int
	pipes                 uint64 // identifies the set of usable pipes
}

func (s *Session) waitCapacity(st *Stream) waitCapacity {
	var c waitCapacity
	opening, constrained, class, usable := s.datagramClass(st)
	for _, p := range s.pipes {
		if !s.datagramUsable(p, opening, constrained, class, usable) {
			continue
		}
		c.pipes = c.pipes*31 + p.id + 1
		if use := s.channelOf(p); use.Limit != 0 {
			header := wire.ChannelDatagramLen(use.HasID, use.ID, 0)
			c.native = max(c.native, use.Room-header)
			limit := use.Limit - header
			if use.Limit < 0 {
				limit = math.MaxInt
			}
			c.limit = max(c.limit, limit)
		}
		if ol := p.out.lane(0); ol != nil && ol.confirmed && !ol.shut && s.lane0Open(p) {
			c.record = max(c.record, s.recMax(ol))
		}
	}
	return c
}

// within drops the differences that no member of up to size bytes notices.
func (c waitCapacity) within(size int) waitCapacity {
	if c.native >= size {
		return waitCapacity{native: size, pipes: c.pipes}
	}
	// The record form adds its frame header to the size.
	size += 1 + varint.SizeVarint(uint64(size))
	c.native, c.limit, c.record = min(c.native, size), min(c.limit, size), min(c.record, size)
	return c
}

// holdable reports whether only shaping keeps o, which is behind a held
// head unless it is the head, from its dispatch.
func (s *Session) holdable(o *outDgram, head bool) bool {
	ready, _ := o.ready()
	return ready && o.deadline > s.now && uint64(1+s.datagramDataLen(o)) <= s.peerMaxDgram &&
		(head || s.datagramPathFor(o, false).pipe != nil)
}

// sampleWaits determines which members the hold about to begin charges. The
// head is examined each time; those behind it when they first meet a hold
// and when their paths can take different sizes than before.
func (s *Session) sampleWaits(f *datagramFlow) {
	capacity := s.waitCapacity(f.stream)
	if capacity.within(f.size) != f.capacity {
		f.sampled, f.size = 0, 0
	}
	resum := false
	for i := f.sampled; i < len(f.queue); i++ {
		o := &f.queue[i]
		f.size = max(f.size, s.datagramDataLen(o))
		if f.setWaiting(o, s.holdable(o, i == 0)) {
			if i >= f.front && o.wait.waiting {
				f.back = f.back.join(o.waitSummary())
			} else {
				resum = true
			}
		}
	}
	f.sampled, f.capacity = len(f.queue), capacity.within(f.size)
	if o := &f.queue[0]; f.setWaiting(o, s.holdable(o, true)) {
		if f.front == 0 {
			resum = true
		} else {
			o.wait.rest = o.waitSummary()
			if f.front > 1 {
				o.wait.rest = o.wait.rest.join(f.queue[1].wait.rest)
			}
		}
	}
	if resum {
		f.sumWaits()
	}
	if f.waits().due <= s.now {
		// These await their expiry and wait for nothing else.
		for i := range f.queue {
			if o := &f.queue[i]; o.deadline <= s.now {
				f.setWaiting(o, false)
			}
		}
		f.sumWaits()
	}
}

func (ps *pipeShape) refreshRecordFlows() {
	if d := ps.s.dg; d != nil {
		for _, f := range d.active {
			if !f.route.channel && f.route.pipe == ps.p || f.delay == (flowDelay{pipe: ps}) {
				ps.s.refreshFlowDelay(f)
			}
		}
	}
	ps.refreshRecordCopyDelay()
}

func (ps *pipeShape) finishRecordFlows() {
	if d := ps.s.dg; d != nil {
		for _, f := range d.active {
			if f.delay == (flowDelay{pipe: ps}) {
				ps.s.settleFlowDelay(f)
			}
		}
	}
	ps.settleRecordCopyDelay()
}

func (ps *pipeShape) releaseRecordAt(at Time) {
	ps.delayUntil = at
	ps.armDeadline(shapeDelayUntil, at)
	ps.s.wakePipe(ps.p)
}

func (ps *pipeShape) settleRecordCopyDelay() {
	if ps.delayCopy {
		c := ps.p.datagramCopies.at(0)
		ps.s.settleDatagramDelay(&c.delay, min(ps.recordDelayEnd(), c.deadline))
		ps.delayCopy = false
	}
}

func (ps *pipeShape) refreshRecordCopyDelay() {
	ps.settleRecordCopyDelay()
	s, p := ps.s, ps.p
	if !ps.delayActive || p.datagramCopies.n == 0 || !maySend(p, false) || !s.lane0Open(p) {
		return
	}
	c := p.datagramCopies.at(0)
	end := min(ps.recordDelayEnd(), c.deadline)
	if end <= s.now || ps.native.replica {
		return
	}
	path, ready := s.datagramPlacement(p, nil, c.data.len(), c.carrier, c.deadline, false, s.owdBase())
	if !ready || path.channel || path.late || c.adaptive && c.targetChannel {
		return
	}
	c.delay.start, c.delay.waiting, ps.delayCopy = s.now, true, true
	if at := s.now.Add(s.boundedShapeDelay(end.Sub(s.now), c.delay.spent)); at < ps.recordDelayEnd() {
		s.shapeReason(shaping.ReasonPolicyDeadline)
		ps.releaseRecordAt(at)
	}
}
