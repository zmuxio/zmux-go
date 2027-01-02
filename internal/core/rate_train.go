package core

// deliveryPoint is the write whose arrival the next one is compared with.
type deliveryPoint struct {
	pos, size uint64
	sent      Time
	stamp     int64
	rtt       Duration
	timed     bool
	clear     bool
}

// arrival is an acknowledged write on the arrival clock.
type arrival struct {
	lane                        *outLane
	uncertainty, maxHold, ahead Duration
	backlog, pos, size          uint64
	sent                        Time
	stamp                       int64
	rtt                         Duration
	timed, clear, data, limited bool
	origin                      deliveryPoint
}

func interval(a, b int64, timed bool) Duration {
	if a <= b {
		return 0
	}
	if timed {
		return MulD(a-b, Microsecond)
	}
	return a - b
}

func absolute(d Duration) Duration {
	if d < 0 {
		return -d
	}
	return d
}

func perSecond(n uint64, dt Duration) float64 {
	return float64(n) * 1e9 / float64(max(dt, 1))
}

// observe takes the arrival clock of one acknowledged write: how far its
// arrival strays from the service, which bounds every other reading of time.
func (x *pathState) observe(s *Session, now Time, a *arrival) {
	x.peerDelay = a.maxHold
	x.u = max(x.u, a.uncertainty)
	if !a.data {
		return
	}
	x.slope(s, now, a)
	prev := x.last
	if a.clear {
		prev = deliveryPoint{}
	}
	resolution := a.resolution(prev)
	if prev.size == 0 || prev.timed != a.timed || a.stamp > prev.stamp {
		if prev.size > 0 && prev.timed == a.timed && prev.pos < a.pos {
			x.dispersion(now, a, prev, resolution)
		}
		x.last = deliveryPoint{a.pos, a.size, a.sent, a.stamp, a.rtt, a.timed, a.clear}
	}
	if r := x.provenRate(); r > 0 {
		x.lateness(now, a, r, resolution)
	}
}

// Infer the common clock quantum of consecutive delivery and send
// intervals. ACK Delay has microsecond resolution, and the driver tick
// bounds the contribution from scheduling.
func (a *arrival) resolution(b deliveryPoint) Duration {
	if a.uncertainty == 0 {
		return 0
	}
	if b.size == 0 || a.timed != b.timed {
		return Microsecond
	}
	d := interval(a.stamp, b.stamp, a.timed)
	g := absolute(a.sent.Sub(b.sent))
	return max(Microsecond, commonTick(commonTick(limGranularity, d), g))
}

func commonTick(a, b Duration) Duration {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

func (x *pathState) dispersion(now Time, a *arrival, prev deliveryPoint, resolution Duration) {
	step := interval(a.stamp, prev.stamp, a.timed)
	gap := a.sent.Sub(prev.sent)
	if a.lane == nil && (gap < 0 || gap >= prev.rtt) {
		return
	}
	// Without a rate a growing queue looks like an error. Arrivals closer
	// than their handoffs still show one.
	r := x.provenRate()
	if r == 0 {
		if a.lane == nil && step <= gap {
			x.variation(now, a.sent, gap-step, resolution)
		}
		return
	}
	err := absolute(step - timeAt(a.pos-prev.pos, r))
	if a.lane == nil {
		err = min(err, absolute(step-gap), absolute(step-gap+timeAt(prev.size, r)-timeAt(a.size, r)))
	}
	x.variation(now, a.sent, err, resolution)
}

// lateness is how far the arrivals of a round spread beyond the reference
// and our own queue.
func (x *pathState) lateness(now Time, a *arrival, r float64, resolution Duration) {
	p, known := x.base(now)
	if !known {
		return
	}
	// Our own queue is what was sent ahead in a burst, or what the
	// outstanding bytes need beyond the propagation.
	own := min(a.ahead, max(0, timeAt(a.backlog, r)-p))
	lag := a.rtt - timeAt(a.size, r) - p - own
	if ol := a.lane; ol != nil {
		residual := Duration(0)
		if ol.offsetV.holds(now) {
			residual = lag - ol.offset
		}
		ol.offset = lag
		ol.offsetV.adopt(now, x.baseV.changed, x.reportTerm(a.rtt))
		lag = residual
	}
	if !x.observed {
		x.lagLo, x.lagHi, x.observed = lag, lag, true
	}
	x.lagLo, x.lagHi = min(x.lagLo, lag), max(x.lagHi, lag)
	spread := x.lagHi - x.lagLo
	if a.lane != nil {
		spread = max(absolute(x.lagHi), absolute(x.lagLo))
	}
	x.jitter = max(x.jitter, min(x.u, max(0, spread-resolution)))
}

// settleJitter forgets a part of the jitter at the end of a round, the less the
// longer the service has held.
func (x *pathState) settleJitter(now Time, n uint64) {
	x.observed = false
	r := x.provenRate()
	if r == 0 {
		return
	}
	d, _ := x.transitOf(now)
	cycle := max(d+x.peerDelay+x.jitter, timeAt(n, r), limGranularity)
	period := cycle
	if c, known := x.confirmation(now, n); known {
		period = max(period, trialInterval(c, x.re.slope.stable()))
	}
	x.jitter -= Duration(float64(x.jitter) * float64(cycle) / float64(period+cycle))
}
