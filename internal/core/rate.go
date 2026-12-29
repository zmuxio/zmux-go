package core

// Delivery-rate estimation: BBR's delivery-rate samples,
// a windowed maximum over the last 10 round trips within 10 s, and the
// application-limited rules (the bottleneck observation and the bubble).

const (
	rateRounds  = 10
	rateWindow  = 10 * Second
	initialRate = 1e6 // bytes/s before the first sample
)

// Delivery history bounds shared with request-based carriers.
const (
	RateWindow = rateWindow
	RateRounds = rateRounds
)

// rateEst is R_p of one outbound pipe.
type rateEst struct {
	samples []rateSmp
	r       float64 // pacing peak; 0 before the first sample
	lo      float64 // R_lo, the limiter's rate bound; 0: none

	// Round trips: a round ends when a byte sent after it began is
	// acknowledged.
	round    uint64
	roundEnd uint64

	// The bubble: the send-order position recorded at the last
	// application-limited moment; a range sent before the cumulative point
	// passes it is application-limited. 0 at the start, so the first
	// ranges of a new pipe are.
	bubble uint64

	// The bottleneck observation: blockEpoch advances whenever the pipe was
	// not writable while ready data was not committed to any pipe; a range
	// whose epoch moved before its acknowledgement was sent while the pipe
	// was the bottleneck.
	blockEpoch uint64
	measuredAt Time // when the first bottleneck sample since the window was empty was taken
	blockedNow bool
	measured   bool // a bottleneck sample was taken
	hasSample  bool // an accepted sample exists, including application-limited samples
}

type rateSmp struct {
	r     float64
	round uint64
	at    Time
}

// value returns R_p, the initial 1 MB/s before any sample.
func (e *rateEst) value() float64 {
	r := e.r
	if r <= 0 {
		r = initialRate
	}
	if e.lo > 0 && e.lo < r {
		return e.lo
	}
	return r
}

// freshPeak is only a reference for identifying a delivery-rate collapse.
// Unlike the pacing value, it expires even when there are no more ACKs.
func (e *rateEst) freshPeak(now Time) float64 {
	var peak float64
	for _, sample := range e.samples {
		if now.Sub(sample.at) < rateWindow {
			peak = max(peak, sample.r)
		}
	}
	if e.lo > 0 {
		peak = min(peak, e.lo)
	}
	return peak
}

// blocked records that the pipe is not writable while data waits.
func (e *rateEst) blocked() {
	e.blockEpoch++
}

// appLimited records an application-limited moment at send order so.
func (e *rateEst) appLimited(so uint64) { e.bubble = so }

// sendFlags returns what a range sent now records: whether a bubble is in
// flight (cum has not passed the recorded position) and the epoch.
func (e *rateEst) sendFlags(cum uint64) (bool, uint64) {
	return cum <= e.bubble, e.blockEpoch
}

// advance moves the round count with the cumulative point; it reports
// whether a round trip ended.
func (e *rateEst) advance(cum, so uint64) bool {
	if cum > e.roundEnd {
		e.round++
		e.roundEnd = so
		return true
	}
	return false
}

// recordRate feeds one delivery-rate sample; proven marks a queue-proven
// range, a bottleneck sample whatever the bubble and the epoch say.
// It returns the sample's value when it is a bottleneck sample, else 0.
func (e *rateEst) recordRate(s *Session, r float64, bubble, proven bool, epoch uint64, now Time, q *pathQuality) float64 {
	bottleneck := proven || !bubble && (epoch != e.blockEpoch || e.blockedNow)
	if q != nil {
		q.sampleRate(e, r, bottleneck, now)
	}
	if !bottleneck && r <= e.value() {
		return 0
	}
	// Rejected observations need no window at all. Expire first so
	// a new round never needs a temporary twelfth entry.
	e.expire(now)
	n := len(e.samples)
	if (n == 0 || e.samples[n-1].round != e.round) && n == cap(e.samples) &&
		!observationRoom(s, &e.samples, min(rateRounds+1, max(1, n*2))) {
		return 0
	}
	e.hasSample = true
	if bottleneck {
		if !e.measured || n == 0 {
			e.measuredAt = now
		}
		e.measured = true
	}
	// One entry per round trip, its largest sample: R_p is a maximum, so
	// the smaller samples of a round never matter, and the window holds at
	// most rateRounds+1 entries without any cap that could shorten it.
	if n > 0 && e.samples[n-1].round == e.round {
		if r > e.samples[n-1].r {
			e.samples[n-1].r, e.samples[n-1].at = r, now
		}
	} else {
		e.samples = append(e.samples, rateSmp{r: r, round: e.round, at: now})
	}
	e.expire(now)
	if bottleneck {
		return r
	}
	return 0
}

func (e *rateEst) expire(now Time) {
	cut := 0
	for cut < len(e.samples) {
		x := e.samples[cut]
		if x.round+rateRounds >= e.round && now.Sub(x.at) <= rateWindow {
			break
		}
		cut++
	}
	if cut > 0 {
		n := copy(e.samples, e.samples[cut:])
		clear(e.samples[n:])
		e.samples = e.samples[:n]
	}
	m := 0.0
	for _, x := range e.samples {
		if x.r > m {
			m = x.r
		}
	}
	if m > 0 {
		e.r = m
	}
}

func (r *rttEst) inflated() bool {
	return r.has && r.min > 0 && r.smoothed/r.min >= 5
}

// Expire before comparing to the previous maximum. A delayed probe
// establishes no service rate. Only an adjusted data ACK can invalidate
// a stale maximum, and never as a limiter bottleneck observation.
func (e *rateEst) delivery(s *Session, p *Pipe, x *sample, now Time, rate float64, adjusted Duration, known, onTime bool, q *pathQuality) float64 {
	e.expire(now)
	r := p.rtt()
	prior := e.value()
	proven := known && r.has && r.min > 0 && adjusted/r.min >= 5 &&
		float64(x.backlog) >= prior*(4*float64(r.min)/1e9)
	limited := x.bubble || x.epoch == e.blockEpoch && !e.blockedNow
	// The queue kept the pipe busy for the adjusted delay. Where that is
	// less than half of the interval, the sample measures a pause of the
	// sender or an ACK the peer held back: the pipe is at least as fast.
	if proven && limited && rate <= prior && 2*adjusted < maxD(x.sent.Sub(x.firstSentAt), now.Sub(x.deliveredAt)) {
		return 0
	}
	if !proven && !p.sampleOK(x.sent) {
		return 0
	}
	if p.mp != nil && !proven && limited && r.inflated() {
		if x.stream && known && onTime && float64(adjusted-r.min)-float64(x.ahead)*1e9/prior >= 4*float64(r.min) {
			e.samples = e.samples[:0]
			// A range of a few bytes shows its own size, not the pace of
			// the pipe: it counts as at least 16 KiB per delay.
			e.r = min(prior, max(rate, 16384*1e9/float64(adjusted)))
			if q != nil {
				q.rate, q.rateAt = e.r, now
			}
			e.measured = false // no bottleneck sample gave this rate
		}
		return 0
	}
	return e.recordRate(s, rate, x.bubble, proven, x.epoch, now, q)
}
