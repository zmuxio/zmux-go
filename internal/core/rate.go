package core

import "math"

// Delivery-rate estimation: BBR's delivery-rate samples,
// a maximum over the last 10 round trips of the path without its queue, and the
// application-limited rules (the bottleneck observation and the bubble).

const (
	rateRounds  = 10
	rateWindow  = 10 * Second
	initialRate = 1e6 // bytes/s before the first sample
)

// RateRounds is how many rounds a placement trial may take.
const RateRounds = rateRounds

// rateEst is R_p of one outbound pipe.
type rateEst struct {
	samples []rateSmp
	r       float64 // pacing peak; 0 before the first sample
	limit   float64 // R_lo, the limiter's rate bound; 0: none
	limitAt Time

	// Round trips: a round ends when a byte sent after it began is
	// acknowledged.
	round    uint64
	roundEnd uint64

	// The window ages by turns, each a round trip without the pipe's own
	// queue. A slower path stretches the real round trips by the queue that
	// the old rate builds, and ten of those would keep the old rate for
	// seconds. Only bottleneck samples move the turns on.
	turn   uint64
	spent  Duration // within the present turn
	lastAt Time     // the last bottleneck sample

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
	blockedNow bool
	measured   bool // a bottleneck sample was taken
	hasSample  bool // an accepted sample exists, including application-limited samples

	// What readers outside the limiter go by: how long the service has held,
	// and the fastest delivery of late, which bounds it from below.
	slope, bound validity
	bytes        uint64 // behind the last bottleneck sample
	lower        float64
	lowerBytes   uint64
	lowered      Time // when the first byte of a slower service left
}

type rateSmp struct {
	r    float64
	turn uint64
}

// value returns R_p, the initial 1 MB/s before any sample.
func (e *rateEst) value() float64 {
	r := e.r
	if r <= 0 {
		r = initialRate
	}
	if e.limit > 0 && e.limit < r {
		return e.limit
	}
	return r
}

// blocked records that the pipe is not writable while data waits.
func (e *rateEst) blocked() { e.blockEpoch++ }

// appLimited records an application-limited moment at send order so.
func (e *rateEst) appLimited(so uint64) { e.bubble = so }

// advance moves the round count with the cumulative point; it reports
// whether a round trip ended.
func (e *rateEst) advance(cum, so uint64) bool {
	if cum <= e.roundEnd {
		return false
	}
	e.round++
	e.roundEnd = so
	return true
}

// rateSample feeds one delivery-rate sample; proven marks a queue-proven
// range, a bottleneck sample whatever the bubble and the epoch say.
// It returns the sample's value when it is a bottleneck sample, else 0.
func (x *pathState) rateSample(s *Session, r float64, n uint64, sent Time, bottleneck bool, now Time) float64 {
	e := &x.re
	x.delivered(now, r, n)
	if !bottleneck && r <= e.value() {
		return 0
	}
	if bottleneck {
		e.age(sent, now, x.baseOr(x.rtt.smoothed)+x.reportDelay())
	}
	// Rejected observations need no window at all. Expire first so
	// a new turn never needs a temporary twelfth entry.
	e.expire()
	k := len(e.samples)
	if (k == 0 || e.samples[k-1].turn != e.turn) && k == cap(e.samples) &&
		!observationRoom(s, &e.samples, min(rateRounds+1, max(1, k*2))) {
		return 0
	}
	if bottleneck {
		x.confirm(now, r, n, sent)
		e.measured = true
	}
	e.hasSample = true
	// One entry per turn, its largest sample: R_p is a maximum, so
	// the smaller samples of a turn never matter, and the window holds at
	// most rateRounds+1 entries without any cap that could shorten it.
	if k > 0 && e.samples[k-1].turn == e.turn {
		if r > e.samples[k-1].r {
			e.samples[k-1].r = r
		}
	} else {
		e.samples = append(e.samples, rateSmp{r: r, turn: e.turn})
	}
	e.expire()
	if bottleneck {
		return r
	}
	return 0
}

// confirm notes for the readers whether a bottleneck sample is the service
// seen before. The growth that ends a start tells two services apart.
func (x *pathState) confirm(now Time, r float64, n uint64, sent Time) {
	e := &x.re
	since := now
	if lo, hi := e.span(); e.measured && r*fullGrowth >= lo && r <= hi*fullGrowth {
		since = e.slope.changed
	} else if e.measured && r < lo {
		e.lowered = sent
	}
	e.bytes = n
	e.slope.adopt(now, since, x.term(now, n, r))
}

// span is the range of the best samples of the rounds in the window.
func (e *rateEst) span() (lo, hi float64) {
	hi = e.value()
	lo = hi
	for _, v := range e.samples {
		lo = min(lo, v.r)
	}
	return lo, hi
}

// age counts the time that bottleneck samples were in flight, and no other:
// a pause or a flow short of data must not push good readings out. A longer
// gap within one flight is an interruption of the path, and is one turn.
func (e *rateEst) age(sent, now Time, turn Duration) {
	d := max(0, now.Sub(max(e.lastAt, sent)))
	if sent < e.lastAt {
		d = min(d, turn)
	}
	e.spent += d
	e.lastAt = now
	if turn > 0 && e.spent >= turn {
		e.turn, e.spent = e.turn+uint64(e.spent/turn), e.spent%turn
	}
}

func (e *rateEst) expire() {
	cut := 0
	for cut < len(e.samples) {
		x := e.samples[cut]
		if x.turn+rateRounds >= e.turn {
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
		m = max(m, x.r)
	}
	if m > 0 {
		e.r = m
	}
}

func (r *rttEst) inflated() bool {
	return r.has && r.min > 0 && r.smoothed/r.min >= 5
}

// delivery judges the delivery rate that the acknowledgement of smp shows over
// n bytes. Expire before comparing to the previous maximum. A delayed probe
// establishes no service rate. Only an adjusted data ACK can invalidate
// a stale maximum, and never as a limiter bottleneck observation.
func (x *pathState) delivery(s *Session, p *Pipe, smp *sample, now Time, rate float64, n uint64, adjusted Duration, known, onTime bool) float64 {
	e := &x.re
	e.expire()
	r := p.rtt()
	prior := e.value()
	// A zero minimum provides no positive lower bound for the queue proof.
	proven := known && r.has && r.min > 0 && adjusted/r.min >= 5 &&
		float64(smp.backlog) >= prior*(4*float64(r.min)/1e9)
	limited := smp.bubble || smp.epoch == e.blockEpoch && !e.blockedNow
	// The queue kept the pipe busy for the adjusted delay. Where that is
	// less than half of the interval, the sample measures a pause of the
	// sender or an ACK the peer held back: the pipe is at least as fast.
	if proven && limited && rate <= prior && 2*adjusted < max(smp.sent.Sub(smp.firstSentAt), now.Sub(smp.deliveredAt)) {
		return 0
	}
	// An interval that began before the pipe turned suspect may hold an outage.
	if !proven && !p.sampleOK(min(smp.firstSentAt, smp.deliveredAt)) {
		return 0
	}
	if p.mp != nil && !proven && limited && r.inflated() {
		if smp.stream && known && onTime && float64(adjusted-r.min)-float64(smp.unsent)*1e9/prior >= 4*float64(r.min) {
			e.samples = e.samples[:0]
			// A range of a few bytes shows its own size, not the pace of
			// the pipe: it counts as at least 16 KiB per delay.
			e.r = min(prior, max(rate, 16384*1e9/float64(adjusted)))
			e.measured = false // no bottleneck sample gave this rate
		}
		return 0
	}
	return x.rateSample(s, rate, n, smp.sent, proven || !limited, now)
}

func (e *rateEst) fresh(now Time) bool { return e.measured && e.slope.holds(now) }

// setRate records a rate given from outside, as a service or as a delivery.
func (x *pathState) setRate(now Time, rate float64, service bool) {
	if rate <= 0 {
		return
	}
	if !service {
		x.delivered(now, rate, 0)
		return
	}
	e := &x.re
	since := now
	if e.measured && rate == e.r {
		since = e.slope.changed
	}
	e.samples = e.samples[:0] // storage of their own is paid by the session
	e.r, e.limit, e.bytes, e.measured, e.hasSample = rate, 0, 0, true, true
	if e.lower > rate {
		e.lower, e.lowerBytes, e.bound = 0, 0, validity{}
	}
	e.slope.adopt(now, since, x.term(now, 0, rate))
}

// delivered records that the path carried n bytes at rate. A faster
// delivery replaces the bound at once, an equal one confirms it.
func (x *pathState) delivered(now Time, rate float64, n uint64) {
	if rate <= 0 {
		return
	}
	e := &x.re
	switch {
	case !e.bound.holds(now) || rate >= e.lower:
		since := now
		if rate <= e.lower || e.lower > 0 && timeAt(n, e.lower) <= timeAt(n, rate)+x.u {
			since = e.bound.changed
		}
		e.lower, e.lowerBytes = rate, n
		e.bound.adopt(now, since, x.term(now, n, rate))
	case timeAt(n, e.lower) > x.u && timeAt(n, rate) <= timeAt(n, e.lower)+x.u:
		e.bound.renew(now, x.term(now, n, rate))
	}
}

// serviceReading is what deliveries have shown about the path. Only a
// bottleneck sample makes it known. A delivery alone sets low, and high is
// infinite while nothing bounds the path from above.
type serviceReading struct {
	pathEvidence
	rate, low, high float64
	span            Duration // the delivery time behind a busy span
	lowered         Time     // when the first byte of the last slowdown left
}

func (x *pathState) service(now Time) serviceReading {
	e := &x.re
	s := serviceReading{high: math.Inf(1), lowered: e.lowered}
	lower := e.lower > 0 && e.bound.holds(now)
	switch {
	case e.fresh(now):
		s.pathEvidence = e.slope.evidence(now, "service")
		s.bytes = e.bytes
		s.low, s.high = e.span()
		s.rate = s.high
		if lower {
			s.low = min(max(s.low, e.lower), s.high)
		}
	case lower:
		s.pathEvidence = e.bound.evidence(now, "lower")
		s.bytes, s.known = e.lowerBytes, false
		s.low = e.lower
	}
	return s
}

// provenRate is R_p once a sample gave it, else 0.
func (x *pathState) provenRate() float64 {
	if !x.re.hasSample {
		return 0
	}
	return x.re.value()
}
