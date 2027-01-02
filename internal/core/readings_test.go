package core

// testLapse is longer than a reading lasts that nothing confirmed.
const testLapse = 90 * Second

func slopeReading(x *pathState, now Time) (float64, pathEvidence) {
	s := x.service(now)
	return s.rate, s.pathEvidence
}

func lowerReading(x *pathState, now Time) (float64, pathEvidence) {
	e := &x.re
	m := e.bound.evidence(now, "lower")
	m.bytes = e.lowerBytes
	if !m.known {
		return 0, m
	}
	return e.lower, m
}

// steady makes the injected readings those of a path that held them for
// a while.
func steady(x *pathState, now Time) {
	for _, v := range []*validity{&x.re.slope, &x.baseV, &x.rtt.minV, &x.rtt.latestV} {
		if v.holds(now) {
			v.expires = now.Add(10 * Second)
		}
	}
	x.signals.rttEnd = x.rtt.latestV.expires
}

// record adds a service, or a delivery of n bytes.
func (x *pathState) record(now Time, rate float64, service bool, n uint64) {
	if service {
		x.setRate(now, rate, true)
		x.re.bytes = n
		return
	}
	x.delivered(now, rate, n)
}

// serve makes lo to hi the range of the deliveries in the window.
func (x *pathState) serve(now, since Time, lo, hi float64, n uint64) {
	x.setRate(now, hi, true)
	x.re.samples = append(x.re.samples, rateSmp{r: lo, turn: x.re.turn})
	x.re.bytes, x.re.slope.changed = n, since
}

// exactService is a reading without error.
func exactService(now Time, rate float64, span Duration) serviceReading {
	return serviceReading{at: now, expires: Never, known: true, rate: rate, low: rate, high: rate, span: span}
}

func setBase(p *Pipe, now Time, d Duration) {
	x := p.path()
	x.baseD, x.baseHas, x.baseFrom = d, true, d
	x.baseV.adopt(now, now, testLapse)
}

// routingReading makes the rate r over d, with the error u, all that is
// known of the service.
func routingReading(s *Session, p *Pipe, r float64, d, u Duration) {
	x := p.path()
	x.rtt = rttEst{has: true, min: d, smoothed: d, latest: d, minAt: s.now, rttvar: u / 4}
	x.rtt.minV.adopt(s.now, s.now, testLapse)
	setBase(p, s.now, d)
	x.fwdHas, x.re = false, rateEst{}
	x.u, x.deviations = u, confidenceSamples
	if r > 0 {
		n := uint64(r * float64(d) / 1e9)
		x.serve(s.now, s.now, perSecond(n, d+u), perSecond(n, d-u), n)
	}
	steady(x, s.now)
}

// showRate is a delivery that proves rate for good.
func (x *pathState) showRate(rate float64) {
	x.re.lower, x.re.bound = rate, validity{expires: Never}
	x.re.lowerBytes = 1 << 20
}

// roundTrip takes one round trip as an acknowledgement brings it.
func (x *pathState) roundTrip(now Time, d Duration, fwd int64, timed bool) {
	x.delaySample(now, &limAck{rtt: d, fwd: fwd, hasFwd: timed, hasRTT: true}, d)
}

func matchesRate(x *pathState, now Time, want float64) bool {
	s := x.service(now)
	return s.rate == want || !s.known && s.low == want
}

func hasRate(x *pathState, now Time) bool {
	s := x.service(now)
	return s.known || s.low > 0
}
