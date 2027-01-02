package core

import "math"

// serviceOf is the service of p the path measured.
func (s *Session) serviceOf(p *Pipe, now Time) serviceReading {
	if w := s.workProbe; w != nil && w.service != nil {
		return w.service(p, now)
	}
	return p.path().service(now)
}

// routeService is the service of p as routing sees it: the reading,
// narrowed by what is overdue now, with a rate for each pipe that proved
// more than a first window.
func (s *Session) routeService(p *Pipe) serviceReading {
	c := s.serviceOf(p, s.now)
	if !c.known {
		if u, ok := s.allowance(p); ok {
			c.bound(p.mp.busy.reading(p.path(), u), s.now)
		}
	}
	if n, busy := s.silence(p); busy > 0 {
		c.bound(serviceReading{at: s.now, expires: Never, source: "overdue", bytes: n, high: perSecond(n, busy), span: busy}, s.now)
	}
	c.rate = c.middle(startRate(p))
	return c
}

// bound takes the upper bound of b if it is lower.
func (c *serviceReading) bound(b serviceReading, now Time) {
	if b.high == 0 || b.high >= c.high || now >= b.expires {
		return
	}
	b.changed, b.known, b.low, b.lowered = c.changed, c.known, c.low, c.lowered
	switch {
	case b.low > b.high*fullGrowth:
		b.low = 0
	case b.low > b.high:
		b.low = b.high // two readings of one service
	}
	*c = b
}

// busySpan is what a pipe delivered while it had more to serve all the
// time. Nothing it lacked can have slowed it, so it serves no faster.
// The limiter takes no slope from a first flight, which shows less than
// the service after it. As an upper bound it stands.
type busySpan struct {
	from, at Time
	bytes    uint64
}

func (b *busySpan) reading(x *pathState, u Duration) serviceReading {
	d := b.at.Sub(b.from) - u
	if b.bytes == 0 || d <= 0 {
		return serviceReading{}
	}
	high := perSecond(b.bytes, d)
	return serviceReading{at: b.at, expires: b.at.Add(x.confirmationAt(b.at, b.bytes, high) + u), source: "busy", bytes: b.bytes, high: high, span: d}
}

// noteBusy takes an advance of the cumulative point from there. newest is
// the last write it reaches, nil when the times of the writes are not
// known. It was on the pipe by the start of the span.
func (s *Session) noteBusy(p *Pipe, from uint64, newest *sample, held Duration) {
	a := p.mp
	b := &a.busy
	transit, ok := a.transitOf(s.now)
	if !a.unacked || newest == nil || !ok {
		*b = busySpan{}
		return
	}
	prev := a.arrivedAt
	start := newest.sent.Add(transit)
	if b.bytes == 0 || b.at != prev || start > prev {
		*b = busySpan{from: max(prev, start)}
	}
	b.at = s.now.Add(-held)
	b.bytes += p.out.snd.cum - from
}

// middle orders pipes by the midpoint of the interval in time per byte.
// Control frames alone prove next to nothing, so the interval starts no
// lower than start, the rate of a first window. Without an upper bound
// the error is at most the time the delivery took. It is 0 for a pipe
// that proved neither more nor less than start.
func (c *serviceReading) middle(start float64) float64 {
	if !c.known && c.low <= start && c.high >= start {
		return 0
	}
	return 2 / (1/max(c.low, min(start, c.high)) + 1/c.high)
}

// silence is how long p must have served the n bytes that its next
// acknowledgement needs: from the last one, or from when the oldest
// outstanding write can have arrived, until the latest receipt that
// would still be unreported.
func (s *Session) silence(p *Pipe) (n uint64, busy Duration) {
	from, after, ok := s.silenceFrom(p)
	if !ok {
		return 0, 0
	}
	return nextAckBytes(p), s.now.Sub(from) - after
}

func (s *Session) silenceFrom(p *Pipe) (from Time, after Duration, ok bool) {
	a := p.mp
	if a == nil || !a.unacked || nextAckBytes(p) == 0 {
		return 0, 0, false
	}
	u, ok := s.allowance(p)
	if !ok {
		return 0, 0, false
	}
	base, ok := a.transitOf(a.oldestAt)
	if !ok {
		return 0, 0, false
	}
	return max(a.oldestAt.Add(base), a.arrivedAt), a.reportDelay() + a.jitter + u, true
}

// overdueAt is when p will have proved a service no higher than v
// should it acknowledge nothing until then.
func (s *Session) overdueAt(p *Pipe, v float64) Time {
	from, after, ok := s.silenceFrom(p)
	if !ok || v <= 0 {
		return Never
	}
	return from.Add(after).Add(timeAt(nextAckBytes(p), v) + 1)
}

// lastLow is the lower bound p proved last, whatever its age.
func (s *Session) lastLow(p *Pipe) float64 {
	if w := s.workProbe; w != nil && w.service != nil {
		return w.service(p, s.now).low
	}
	return p.path().provenLow(s.now)
}

// rateOf is the service of p as far as it is proven: a delivery that the
// application limited counts, an initial estimate does not.
func (s *Session) rateOf(p *Pipe) (float64, bool) {
	c := s.serviceOf(p, s.now)
	if c.known {
		return c.rate, true
	}
	return c.low, c.low > 0
}

// uncertainty is the arrival error of p, unknown before a first residual.
func (s *Session) uncertainty(p *Pipe) (Duration, bool) {
	if w := s.workProbe; w != nil && w.uncertainty > 0 {
		return w.uncertainty, true
	}
	return p.path().arrivalError()
}

// transitOf is the propagation of p or what includes it: the round trip
// of its shortest write, else of the last one with the queue it met.
func (x *pathState) transitOf(now Time) (Duration, bool) {
	if d, ok := x.base(now); ok {
		return d, true
	}
	if d, ok := x.recentMin(now); ok {
		return d, true
	}
	return x.rtt.latest, x.rtt.has
}

// allowance is the arrival error, a whole round trip before a residual
// shows it.
func (s *Session) allowance(p *Pipe) (Duration, bool) {
	if u, ok := s.uncertainty(p); ok {
		return u, true
	}
	return p.mp.rtt.min, p.mp.rtt.has
}

// retryAt balances the cost of one measurement against the mean delay of
// finding a change. What trials found has held since the first of them.
// Within a tier the copies also take the time of the pipe from urgent data.
func (s *Session) retryAt(p *Pipe) Time {
	a := p.mp
	c, _ := a.confirmation(s.now, 0)
	c = max(c, a.occupied)
	held := a.re.slope.stable()
	if a.unproven != 0 {
		held = max(held, a.tried.Sub(a.unproven))
	}
	return a.tried.Add(trialInterval(c, held))
}

// progressBy is when the next acknowledgement of p is overdue.
func (s *Session) progressBy(p *Pipe) Time {
	u, ok := s.allowance(p)
	if !ok {
		return Never
	}
	start, n := p.mp.tref(), nextAckBytes(p)
	low := s.serviceOf(p, start).low
	if low <= 0 && n > packetBytes {
		return Never
	}
	if low <= 0 {
		n = 0
	}
	return start.Add(p.path().confirmationAt(start, n, low)).Add(u)
}

type delayBase struct {
	now     Time
	rtt     Duration
	forward int64
	timed   bool
}

func (s *Session) owdBase() delayBase {
	b := delayBase{now: s.now, rtt: math.MaxInt64}
	var id uint64
	for _, p := range s.pipes {
		if p.mp == nil || p.out == nil || !p.mp.liveOut() {
			continue
		}
		d, m := p.path().baseReading(s.now)
		if m.known && (d < b.rtt || d == b.rtt && p.id < id) {
			b.rtt, b.forward, b.timed, id = d, m.forward, s.feat.AckTime && m.timed, p.id
		}
	}
	return b
}

func (s *Session) owd(p *Pipe) Duration { return owdFrom(p.mp, s.owdBase()) }

func owdFrom(a *attach, b delayBase) Duration {
	d, m := a.baseReading(b.now)
	if !m.known {
		if v, ok := a.recentMin(b.now); ok {
			return v / 2
		}
		return a.rtt.smoothed / 2
	}
	if m.timed && b.timed {
		// Subtract before scaling. Peer timestamps are in microseconds.
		delta := m.forward - b.forward
		const limit = math.MaxInt64 / Microsecond / 4
		return b.rtt/2 + min(limit, max(-limit, delta))*Microsecond
	}
	return d - min(b.rtt, d)/2
}
