package core

// The service as the slope between two delivery points. The peer's clock has to
// time them: the local one adds what the reports met on their way back.

// slope measures an arrival against the point its write was sent from, or
// against the last one where the first flight has no point of its own.
func (x *pathState) slope(s *Session, now Time, a *arrival) {
	if !a.timed {
		return
	}
	prev, b := x.last, a.origin
	if b.size == 0 {
		b = prev
		if !prev.clear && x.previous.size > 0 && x.previous.sent <= a.sent {
			b = x.previous
		}
	}
	if a.clear {
		b = deliveryPoint{}
	}
	// Where the clocks cannot resolve a slope, keep the earlier point over the
	// reports of one flight.
	apart := func() Duration { return max(interval(a.stamp, b.stamp, true), a.sent.Sub(b.sent)) }
	unresolved := b.size > 0 && !a.limited && a.sent.Sub(prev.sent) < prev.rtt && apart() <= x.u
	if h := x.previous; unresolved && h.size > 0 && h.pos < b.pos && h.sent <= min(b.sent, a.sent) {
		b = h
	}
	fit := x.measure(s, now, a, b)
	if prev.size == 0 || a.stamp > prev.stamp {
		switch {
		case unresolved && !fit && apart() <= x.u:
			x.previous = b
		case a.clear:
			x.previous = deliveryPoint{}
		default:
			x.previous = prev
		}
	}
}

// measure takes separate clocks for sending and delivery. Their uncertainty
// tests saturation, it does not extend the span of the delivery. It reports
// whether the path was busy for the interval, which then gives the service.
func (x *pathState) measure(s *Session, now Time, a *arrival, b deliveryPoint) bool {
	if b.size == 0 || b.pos >= a.pos {
		return false
	}
	n := a.pos - b.pos
	dt := interval(a.stamp, b.stamp, true)
	send := max(0, a.sent.Sub(b.sent))
	span, u := max(dt, send), x.u
	if dt == 0 || span <= u {
		return false
	}
	if a.limited && a.origin.size == 0 {
		span = max(span, a.rtt)
	}
	r, old := perSecond(n, span), x.re.value()
	known := x.re.fresh(now)
	busy := dt > send+u && (a.lane != nil || send < timeAt(n+b.size-min(a.size, n), r))
	m := x.last
	split := b.pos < m.pos && m.pos < a.pos
	last := interval(a.stamp, m.stamp, true)
	tail := a.pos - min(a.pos, m.pos)
	consistent := a.origin.size == 0 || !split || absolute(last-timeAt(tail, r)) <= u
	if a.limited || !busy || !known && !consistent {
		if !a.limited && !busy {
			x.openAt = now
		}
		x.take(s, now, a.sent, r, n, false)
		return false
	}
	if timeAt(a.size, r) > a.rtt+u || timeAt(b.size, r) > b.rtt+u {
		return false
	}
	if known && dt > timeAt(n, old)+u {
		// Another handoff size changes the serialization on an empty link
		// too. Both halves of the interval must support a drop.
		growth := timeAt(a.size, old) - timeAt(b.size, old)
		if dt-send <= u+growth || !split || !consistent || last <= timeAt(tail, old) || dt-last <= timeAt(n-tail, old) {
			return false
		}
	}
	x.busyAt = now
	x.re.refute(perSecond(n, dt-u))
	x.take(s, now, a.sent, r, n, true)
	return true
}

// take keeps a slope with the other readings of the rate. What raises R_p also
// counts for r_q, or a probe would take the rate for one that fell.
func (x *pathState) take(s *Session, now, sent Time, r float64, n uint64, busy bool) {
	if busy || r > x.re.value() {
		x.bottleneck.update(now, r, max(rqSpan, rqBases*x.baseOr(x.rtt.smoothed)))
	}
	x.rateSample(s, r, n, sent, busy, now)
}

// refute drops the readings above high, which a busy path did not reach. The
// wider the error of the measurement, the more of them stand.
func (e *rateEst) refute(high float64) {
	k := 0
	for _, v := range e.samples {
		if v.r <= high {
			e.samples[k] = v
			k++
		}
	}
	e.samples = e.samples[:k]
}
