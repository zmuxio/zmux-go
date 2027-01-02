package core

import "unsafe"

// ACK Time is a 62-bit count of microseconds in the peer's clock. The
// difference fits in int64 in microseconds even if the peer's origin is far
// outside the range of our nanosecond clock.
type ackTimingPoint struct {
	at       Time
	x        int64
	rtt      Duration
	measured bool
}

// A bootstrap ACK can be the only timestamp on an idle lane. The
// minimum and its expiry need no storage until a second timestamp.
type ackTiming struct {
	*timingWindow
	last       ackTimingPoint
	timestamp  uint64
	generation uint64
	compared   bool
}

type timingWindow struct {
	// Last is the implicit tail of the monotone deque. Only strictly
	// smaller, earlier candidates need storage.
	first, tail  *timingNode
	timer        Deadline[*ackTiming]
	missingUntil Time
	previous     Time
}

type queueEstimate struct {
	at, until   Time
	delay       Duration
	downlink    Duration
	valid       bool
	hasDownlink bool
}

func (s *Session) queueWindow() Duration {
	if s.cfg.QueueDelayWindow > 0 {
		return s.cfg.QueueDelayWindow
	}
	return 30 * Second
}

func (s *Session) observeAckTiming(p *Pipe, il *inLane, timestamp uint64) {
	if s.state >= StateClosing {
		return
	}
	x := ackTimingPoint{at: s.now, x: s.now.Sub(s.start)/Microsecond - int64(timestamp)}
	if p.out != nil && p.rtt().has {
		x.rtt, x.measured = p.rtt().smoothed, true
	}
	q := il.timing
	if q == nil {
		q = new(ackTiming)
		il.timing = q
	}
	if q.last.at == 0 {
		q.last, q.timestamp = x, timestamp
		return
	}
	if timestamp == q.timestamp {
		return
	}
	if q.timingWindow == nil {
		q.timingWindow = new(timingWindow)
	}
	delta := s.now.Sub(q.last.at)
	drift := delta / (2000 * Microsecond)
	if delta%(2000*Microsecond) != 0 {
		drift++
	}
	base := max(Second, MulD(x.rtt, 4))
	maxAdvance := base/Microsecond + delta/Microsecond + drift + (base%Microsecond+delta%Microsecond)/Microsecond
	if timestamp < q.timestamp || int64(timestamp-q.timestamp) > maxAdvance {
		s.clearTiming(q)
		q.missingUntil = 0
		q.compared = false
		q.generation++
	} else {
		q.previous, q.compared = q.last.at, true
		s.pushMinimum(q, x)
		s.measured(p)
	}
	q.last, q.timestamp = x, timestamp
	s.publishDirection(p, DirectionReceive, QueueDelayEvidence, il.lane)
	s.NotifyCapacity()
}

// An exact minimum can require every observation in the window. Keep the
// newest inline, and pay for each surviving predecessor before linking it.
// Nodes leave from either end; no high-water capacity survives a reset.
type timingNode struct {
	ackTimingPoint
	prev, next *timingNode
}

const timingCost = uint64(unsafe.Sizeof(timingNode{}))

// Fund the entire replacement while its predecessor is still reachable.
// Only use this for optional evidence, never for protocol progress.
func observationRoom[T any](s *Session, values *[]T, capacity int) bool {
	if cap(*values) >= capacity {
		return true
	}
	var element T
	size := uint64(unsafe.Sizeof(element))
	if !s.fundObservation(size * uint64(capacity)) {
		return false
	}
	old := cap(*values)
	dst := make([]T, len(*values), capacity)
	copy(dst, *values)
	*values = dst
	s.refundObservation(size * uint64(old))
	return true
}

func releaseObservations[T any](s *Session, values *[]T) {
	var element T
	cost := uint64(unsafe.Sizeof(element)) * uint64(cap(*values))
	*values = nil
	s.refundObservation(cost)
}

func (s *Session) fundObservation(cost uint64) bool {
	if b := s.cfg.Budget; b != nil {
		b.mu.Lock()
		// Optional evidence must not consume the next receive turn or writer grant.
		if b.waiters != nil || b.over.Load() {
			b.unlock()
			return false
		}
		spare := b.turns.peak() + 1
		_, ok := b.reserveLocked(cost, 1, 0, 0, spare)
		b.unlock()
		if !ok {
			return false
		}
		s.observationBytes += cost
	}
	return true
}

func (s *Session) unlinkTiming(q *ackTiming, node *timingNode) {
	if node.prev == nil {
		q.first = node.next
	} else {
		node.prev.next = node.next
	}
	if node.next == nil {
		q.tail = node.prev
	} else {
		node.next.prev = node.prev
	}
	s.refundObservation(timingCost)
}

func (s *Session) refundObservation(cost uint64) {
	if b := s.cfg.Budget; b != nil && cost != 0 {
		s.observationBytes -= cost
		b.Release(cost)
	}
}

func (s *Session) clearTiming(q *ackTiming) {
	s.timingTimers.Cancel(&q.timer)
	for q.first != nil {
		s.unlinkTiming(q, q.first)
	}
}

// restartTiming drops the observations of a path that is no longer used.
func (s *Session) restartTiming(q *ackTiming) {
	if q.timingWindow != nil {
		s.clearTiming(q)
		q.missingUntil = 0
	}
	q.last, q.compared = ackTimingPoint{}, false
	q.generation++
}

func (s *Session) releaseTiming(p *Pipe) {
	if p.in != nil {
		for _, l := range p.in.lanes {
			if l.timing != nil && l.timing.timingWindow != nil {
				s.clearTiming(l.timing)
			}
			l.timing = nil
		}
	}
}

func (s *Session) scheduleTiming(q *ackTiming) {
	if q.first == nil {
		s.timingTimers.Cancel(&q.timer)
		return
	}
	q.timer.Value = q
	s.timingTimers.Set(&q.timer, q.first.at.Add(s.queueWindow()))
}

func (s *Session) expireMinima(q *ackTiming, cutoff Time) {
	for q.first != nil && q.first.at <= cutoff {
		s.unlinkTiming(q, q.first)
	}
}

func (s *Session) expireTiming(now Time) {
	for d := s.timingTimers.PopDue(now); d != nil; d = s.timingTimers.PopDue(now) {
		s.expireMinima(d.Value, now.Add(-s.queueWindow()))
		s.scheduleTiming(d.Value)
	}
}

func (s *Session) pushMinimum(q *ackTiming, x ackTimingPoint) {
	window := s.queueWindow()
	cutoff := x.at.Add(-window)
	s.expireMinima(q, cutoff)
	for q.tail != nil && q.tail.x >= x.x {
		s.unlinkTiming(q, q.tail)
	}
	if q.last.at > cutoff && q.last.x < x.x {
		if !s.fundObservation(timingCost) {
			// Do not publish a partial minimum. Keep accepting ACKs and
			// rebuilding the suffix until the omitted sample has expired.
			s.clearTiming(q)
			q.missingUntil = q.last.at.Add(window)
			return
		}
		n := &timingNode{ackTimingPoint: q.last, prev: q.tail}
		if q.tail == nil {
			q.first = n
		} else {
			q.tail.next = n
		}
		q.tail = n
	}
	s.scheduleTiming(q)
}

// queueOnLane only reads: minima past the window stay for expireTiming.
func (s *Session) queueOnLane(il *inLane, now Time) queueEstimate {
	q := il.timing
	if q == nil || !q.compared || now < q.missingUntil {
		return queueEstimate{}
	}
	window := s.queueWindow()
	cutoff := now.Add(-window)
	if q.previous <= cutoff {
		return queueEstimate{}
	}
	// Expiring a minimum changes the estimate even with no new ACKs.
	minimum := &q.last
	for n := q.first; n != nil; n = n.next {
		if n.at > cutoff {
			minimum = &n.ackTimingPoint
			break
		}
	}
	delay := MulD(q.last.x-minimum.x, Microsecond)
	expiry := min(q.previous, minimum.at).Add(window)
	return queueEstimate{at: q.last.at, until: expiry, valid: true, delay: delay,
		downlink: Duration(Time(delay).Add(minimum.rtt / 2)), hasDownlink: minimum.measured}
}
