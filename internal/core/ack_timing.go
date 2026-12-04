package core

import (
	"slices"
	"sort"
)

// ACK Time is a 62-bit count of microseconds in the peer's clock. The
// difference fits in int64 in microseconds even if the peer's origin is far
// outside the range of our nanosecond clock.
type ackTimingPoint struct {
	at       Time
	x        int64
	rtt      Duration
	measured bool
}

type ackTiming struct {
	minima     []ackTimingPoint // monotone deque, in increasing order of X
	last       ackTimingPoint
	previous   Time
	timestamp  uint64
	generation uint64
	head       int
	compared   bool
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
	return measurementWindow
}

func (s *Session) observeAckTiming(p *Pipe, il *inLane, timestamp uint64) {
	x := ackTimingPoint{at: s.now, x: s.now.Sub(s.start)/Microsecond - int64(timestamp)}
	if p.out != nil && p.rtt().has {
		x.rtt, x.measured = p.rtt().smoothed, true
	}
	q := il.timing
	if q == nil {
		il.timing = &ackTiming{minima: []ackTimingPoint{x}, last: x, timestamp: timestamp}
		return
	}
	if timestamp == q.timestamp {
		return
	}
	delta := s.now.Sub(q.last.at)
	drift := delta / (2000 * Microsecond)
	if delta%(2000*Microsecond) != 0 {
		drift++
	}
	base := max(Second, MulD(x.rtt, 4))
	maxAdvance := base/Microsecond + delta/Microsecond + drift + (base%Microsecond+delta%Microsecond)/Microsecond
	if timestamp < q.timestamp || int64(timestamp-q.timestamp) > maxAdvance {
		q.minima = append(q.minima[:0], x)
		q.head, q.compared = 0, false
		q.generation++
	} else {
		q.previous, q.compared = q.last.at, true
		q.pushMinimum(x, s.queueWindow())
	}
	q.last, q.timestamp = x, timestamp
	s.publishDirection(p, DirectionReceive, QueueDelayEvidence, il.lane)
	s.NotifyCapacity()
}

func (q *ackTiming) pushMinimum(x ackTimingPoint, window Duration) {
	cutoff := x.at.Add(-window)
	for q.head < len(q.minima) && q.minima[q.head].at <= cutoff {
		q.head++
	}
	// Prefer the newest minimum in a tie.
	for len(q.minima) > q.head && q.minima[len(q.minima)-1].x >= x.x {
		q.minima = q.minima[:len(q.minima)-1]
	}
	if q.head > 0 && q.head*2 >= len(q.minima) {
		q.minima = slices.Delete(q.minima, 0, q.head)
		q.head = 0
	}
	q.minima = append(q.minima, x)
}

func (s *Session) queueOnLane(il *inLane) queueEstimate {
	q := il.timing
	if q == nil || !q.compared {
		return queueEstimate{}
	}
	window := s.queueWindow()
	cutoff := s.now.Add(-window)
	if q.previous <= cutoff {
		return queueEstimate{}
	}
	// Expiring a minimum changes the estimate even with no new ACKs.
	live := q.minima[q.head:]
	i := sort.Search(len(live), func(i int) bool { return live[i].at > cutoff })
	minimum := live[i]
	delay := MulD(q.last.x-minimum.x, Microsecond)
	expiry := min(q.previous, minimum.at).Add(window)
	return queueEstimate{at: q.last.at, until: expiry, valid: true, delay: delay,
		downlink: Duration(Time(delay).Add(minimum.rtt / 2)), hasDownlink: minimum.measured}
}
