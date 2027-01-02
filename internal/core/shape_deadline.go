package core

import (
	"github.com/zmuxio/zmux-go/shaping"
)

// A shaper's event can replace its other deadlines. Deliver it before
// checking an injection or releasing a record or a data gate.
type shapeDeadlineReason int

const (
	shapeWakeAt shapeDeadlineReason = iota
	shapeInjectAt
	shapeDelayUntil
	shapeGateUntil
	shapeNativeAt
	shapeFeedbackAt
	shapeLayoutRelease // timer owned by a lane with an immutable suffix
	shapeDeadlineCount
)

func (ps *pipeShape) armDeadline(reason shapeDeadlineReason, at Time) {
	d := &ps.deadlines[reason]
	if at == Never {
		if reason == shapeDelayUntil && d.index != 0 {
			ps.s.shp.delayed--
		}
		ps.s.shp.timers.Cancel(d)
		return
	}
	if reason == shapeDelayUntil && d.index == 0 {
		ps.s.shp.delayed++
	}
	d.Value, d.Order = ps, int(reason)
	ps.s.shp.timers.Set(d, at)
}

func (ps *pipeShape) cancelDeadlines() {
	for i := range ps.deadlines {
		ps.armDeadline(shapeDeadlineReason(i), Never)
	}
}

// ShapingDeadline is the earliest shaping deadline. PIPE_ACK also has its
// own deadline and can release a delayed record before this time.
func (s *Session) ShapingDeadline() Time {
	if s.shp == nil || !s.transportLive() {
		return Never
	}
	at := s.shapeDeadline()
	if s.hasShapingDelay() && s.ack != nil {
		at = min(at, s.ack.nextTimeout())
	}
	return at
}

func (s *Session) hasShapingDelay() bool { return s.shp != nil && s.shp.delayed != 0 }

func (s *Session) shapeDeadline() Time { return s.shp.timers.Next() }

// shapeEventsDue delivers the pipe's due effects before it plans a unit.
func (ps *pipeShape) shapeEventsDue(now Time) {
	for _, reason := range [...]shapeDeadlineReason{shapeWakeAt, shapeInjectAt} {
		d := &ps.deadlines[reason]
		if d.index != 0 && d.at <= now {
			ps.s.shp.timers.Cancel(d)
			ps.fireDeadline(reason)
		}
	}
}

func (s *Session) shapeTimeout(now Time) bool {
	q := &s.shp.timers
	fired := false
	for d := q.PopDue(now); d != nil; d = q.PopDue(now) {
		fired = true
		d.Value.fireDeadline(shapeDeadlineReason(d.Order))
	}
	return fired
}

func (ps *pipeShape) fireDeadline(reason shapeDeadlineReason) {
	s := ps.s
	switch reason {
	case shapeWakeAt:
		ps.event(shaping.EventTimer)
	case shapeInjectAt:
		ps.reqDue = true
		s.wakePipe(ps.p)
	case shapeFeedbackAt:
		s.dispatchFeedback()
	case shapeDelayUntil:
		s.shp.delayed--
		s.wakePipe(ps.p)
	case shapeGateUntil:
		ps.gateDue()
	case shapeNativeAt:
		s.wake(ps.p.chSig)
	case shapeLayoutRelease:
		s.wakePipe(ps.p)
	case shapeDeadlineCount:
		panic("zmux: invalid shaping deadline")
	}
}
