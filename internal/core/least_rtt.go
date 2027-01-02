package core

// leastRTTLife is how long the least round trip stands where no limiter
// verifies it.
const leastRTTLife = 90 * Second

// leastRTT keeps the round trip of a pipe without queueing where no limiter
// verifies one. The first round trip and a smaller one always count. A larger
// one can replace it only after its lifetime, and only if the pipe was empty
// before: what waits behind other data shows the queue, not the path. Under a
// load that never lets the pipe run empty it therefore expires and has no
// successor.
type leastRTT struct {
	least, next rttPoint // next: the smallest unqueued one of late
	published   rttPoint // the base the direction observer last got
	sent        Time     // when the bytes of the latest acknowledged sample left
	alone       bool     // nothing else of this endpoint was under way then
}

type rttPoint struct {
	v   Duration
	at  Time
	has bool
}

func (l *leastRTT) observe(v Duration, now Time, unqueued bool, life Duration) {
	x := rttPoint{v, now, true}
	if !l.least.current(now, life) && l.next.current(now, life) {
		l.least, l.next = l.next, rttPoint{}
	}
	switch {
	case !l.least.has || v <= l.least.v, unqueued && !l.least.current(now, life):
		l.least, l.next = x, rttPoint{}
	case unqueued && (!l.next.has || v <= l.next.v || now.Sub(l.next.at) >= life/2):
		l.next = x
	}
}

func (x rttPoint) current(now Time, life Duration) bool { return x.has && now.Sub(x.at) < life }

func (l *leastRTT) reading(now Time, life Duration) Reading[Duration] {
	x := l.least
	if !x.current(now, life) && l.next.has {
		x = l.next
	}
	return Reading[Duration]{Value: x.v, At: x.at, Until: x.at.Add(life), Has: x.has}
}

// baseRTT is the round trip of p's path without queueing. It takes only what
// the peer answered, as the other round trips do: a time the carrier measured
// ends where the carrier does, which can be a proxy. This is the one place
// that knows how the limiter verifies it and for how long.
//
// The limiter's reference covers what it paces by, so a queue that it cannot
// attribute, such as that of the peer's own data, raises it. It confirms the
// least round trip, also under load, but never replaces it by a larger one.
func (s *Session) baseRTT(p *Pipe, now Time) Reading[Duration] {
	x := p.path()
	base := Reading[Duration]{Value: x.baseD, At: x.baseV.at, Until: x.baseV.expires, Has: x.baseHas}
	least := p.least.reading(now, leastRTTLife)
	switch {
	case !base.Has || !base.Current(now) && least.Has && least.Until >= base.Until:
		return least
	case !least.Has || base.Value <= least.Value:
		return base
	case base.Value > least.Value+x.u || least.Until >= base.Until:
		return least
	}
	base.Value = least.Value
	return base
}

// acknowledged follows an advance of what the peer has acknowledged on p.
func (s *Session) acknowledged(p *Pipe) {
	x, l := p.path(), &p.least
	sampled := x.rtt.has && x.rtt.latestAt == s.now
	if sampled {
		l.observe(x.rtt.latest, s.now, p.unqueued(l.sent, x.rtt.latest, l.alone), leastRTTLife)
	}
	if sampled || x.re.measured && x.re.slope.at == s.now {
		s.measured(p)
	}
	s.publishBase(p)
}

// unqueued reports whether a round trip rtt of bytes sent at sent met no other
// data: alone tells that of this endpoint, and the peer's, which the answer can
// wait behind, must have ended a round trip earlier.
func (p *Pipe) unqueued(sent Time, rtt Duration, alone bool) bool {
	return alone && quietBefore(p.trafficIn, sent, rtt)
}

// quietBefore reports that the last traffic passed a round trip before sent.
func quietBefore(traffic, sent Time, rtt Duration) bool {
	return traffic == 0 || traffic.Add(rtt) <= sent
}

// pingAnswered takes a round trip of a session without acknowledgements.
func (s *Session) pingAnswered(rtt Duration) {
	p := s.pipe(s.ping.pipe)
	if p == nil || !s.pingCounts(p) || p.rtt().has {
		return
	}
	p.least.observe(rtt, s.now, p.unqueued(s.ping.sentAt, rtt, quietBefore(p.trafficOut, s.ping.sentAt, rtt)), leastRTTLife)
	s.measured(p)
}

func (s *Session) publishBase(p *Pipe) {
	if !s.canPublishDirection() {
		return
	}
	b := s.baseRTT(p, s.now)
	if x := (rttPoint{b.Value, b.At, b.Has}); x != p.least.published && b.Has {
		p.least.published = x
		s.publishDirection(p, DirectionSend, MinimumRTTEvidence, 0)
	}
}
