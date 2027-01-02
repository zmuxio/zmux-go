package core

import "math"

// A path belongs to the pipe, across writers and quality subscriptions.
type pathState struct {
	generation, epoch uint64 // epoch counts restarts alone

	// The reference and what the limiter judges it by.
	baseD                     Duration
	baseFrom                  Duration // baseD when the path last changed
	baseV                     validity
	fwdMin                    int64 // smallest forward delay in microseconds, kept as baseD is
	basePing, baseHas, fwdHas bool
	sampled                   bool
	lastSample                Time
	recent                    winMin // the forward view of the round trip over max(srtt/2, the gap since the last sample)
	recentRaw                 winMin // the round trip itself over the same span
	rev                       winMax // its excess beyond the forward view over the last loop
	bottleneck                winMax // bottleneck rate samples

	rtt        rttEst
	re         rateEst
	proven     float64 // what provenLow returned last
	late       lateDelivery
	signals    pathSignals
	carrier    rttSeed
	kernel     kernelMinimum
	lastFlight Time

	// The arrival clock.
	peerDelay    Duration
	last         deliveryPoint
	previous     deliveryPoint // the one before it
	busyAt       Time          // when an interval last showed a busy path
	openAt       Time          // when one last showed that it takes more
	busyUntil    Time
	lagLo, lagHi Duration // of this round
	observed     bool
	u, jitter    Duration
	deviations   uint64
	errRound     Time    // sends from here on form the next round of residuals
	errSquares   float64 // squared residuals of this round
	errCount     uint64
	errBeyond    bool // the last round exceeded u
}

func (p *Pipe) path() *pathState {
	if p.mp != nil {
		return &p.mp.pathState
	}
	if p.single == nil {
		p.single = new(pathState)
	}
	return p.single
}

// observeRTT returns the round trip without what the peer waited, as far as
// the least one shows that the wait was no part of every round trip.
func (x *pathState) observeRTT(raw, hold Duration, now Time, quiet bool) Duration {
	c := x.reportTerm(raw)
	adjusted := x.rtt.update(raw, hold, hold, now, quiet, x.u, c)
	x.signals.sampleRTT(max(0, raw-hold), now, x.rtt.latestV.expires)
	return adjusted
}

// A multi-lane probe needs only the presence of eliciting flight.
// Each lane already records the last position requiring an ACK.
func (x *pathState) inFlight(p *Pipe) uint64 {
	ps := &p.out.snd
	if len(p.out.lanes) == 1 {
		return ps.elicitEnd - min(ps.elicitEnd, ps.cum)
	}
	var n uint64
	for _, ol := range p.out.lanes {
		if !ol.refused && (ol.lane == 0 || ol.confirmed) && ol.acked < ol.elicitPos {
			n += ol.elicitPos - ol.acked
		}
	}
	return n
}

// validity is how long a reading stands for the path: as long as it has
// held so far, and at least until its own size could be confirmed again.
type validity struct{ changed, at, expires Time }

func (v *validity) holds(now Time) bool { return now < v.expires }

func (v *validity) stable() Duration { return max(0, v.at.Sub(v.changed)) }

func (v *validity) renew(now Time, term Duration) {
	v.at = now
	v.expires = max(v.expires, now.Add(max(term, v.stable())))
}

func (v *validity) adopt(now, since Time, term Duration) {
	if v.changed != since {
		v.changed, v.expires = since, 0
	}
	v.renew(now, term)
}

func (v *validity) evidence(now Time, source string) pathEvidence {
	return pathEvidence{at: v.at, expires: v.expires, changed: v.changed, source: source, known: v.holds(now)}
}

// Evidence is constructed on demand. Migration retires all readings.
type pathEvidence struct {
	at, expires Time
	changed     Time // when the current value was first seen
	source      string
	bytes       uint64
	known       bool
}

func delayReading(d Duration, m pathEvidence) (Duration, pathEvidence) {
	if !m.known {
		return 0, m
	}
	return d, m
}

type baseEvidence struct {
	pathEvidence
	forward int64
	timed   bool
}

func (x *pathState) baseReading(now Time) (Duration, baseEvidence) {
	if !x.baseHas {
		return 0, baseEvidence{}
	}
	source := "ack"
	if x.basePing {
		source = "ping"
	}
	m := x.baseV.evidence(now, source)
	if !m.known {
		return 0, baseEvidence{pathEvidence: m}
	}
	return x.baseD, baseEvidence{pathEvidence: m, forward: x.fwdMin, timed: x.fwdHas}
}

func (x *pathState) base(now Time) (Duration, bool) {
	if !x.baseHas || !x.baseV.holds(now) {
		return 0, false
	}
	return x.baseD, true
}

func (x *pathState) latestReading(now Time) (Duration, pathEvidence) {
	if x.carrier.ping && (!x.rtt.has || x.carrier.at > x.rtt.latestAt) {
		return delayReading(x.carrier.v, x.carrier.evidence(now, "ping"))
	}
	if !x.rtt.has {
		return 0, pathEvidence{}
	}
	return delayReading(x.rtt.latest, x.rtt.latestV.evidence(now, "ack"))
}

func (x *pathState) latest(now Time) (Duration, bool) {
	d, m := x.latestReading(now)
	return d, m.known
}

// minimum is the least current round trip and what supports it.
func (x *pathState) minimum(now Time) (d Duration, v *validity, source string) {
	r, c := &x.rtt, &x.carrier
	known := r.has && r.minV.holds(now)
	if c.holds(now) {
		if c.has && (!r.has || c.at >= r.latestAt) && (!known || c.v <= r.min) {
			return c.v, &c.validity, "kernel"
		}
		if c.ping && (!known || c.v < r.min) {
			return c.v, &c.validity, "ping"
		}
	}
	if known {
		return r.min, &r.minV, "ack"
	}
	return 0, nil, ""
}

func (x *pathState) minimumReading(now Time) (Duration, pathEvidence) {
	d, v, source := x.minimum(now)
	if v == nil {
		return 0, pathEvidence{}
	}
	return d, v.evidence(now, source)
}

func (x *pathState) recentMin(now Time) (Duration, bool) {
	d, v, _ := x.minimum(now)
	return d, v != nil
}

// arrivalError is shared by all users of this arrival clock. A path
// needs at least one independent residual to qualify an error estimate.
func (x *pathState) arrivalError() (Duration, bool) { return x.u, x.deviations > 0 }

// reportDelay is what the peer may wait before it reports.
func (x *pathState) reportDelay() Duration {
	if !x.baseHas && !x.rtt.has && x.lastFlight == 0 && x.peerDelay == 0 {
		return defaultAckDelay
	}
	return x.peerDelay
}

// confirmationAt is the time until n bytes sent at rate r are reported.
func (x *pathState) confirmationAt(now Time, n uint64, r float64) Duration {
	p, known := x.base(now)
	if !known {
		p = 3 * unobservedRTT
	}
	return p + timeAt(n, r) + x.reportDelay() + x.jitter
}

// confirmation includes the service ahead of the requested position.
// Pass the outstanding prefix together with the new bytes. Only a
// packet-sized probe has a bound without a delivery rate.
func (x *pathState) confirmation(now Time, n uint64) (Duration, bool) {
	low := x.service(now).low
	if low <= 0 {
		if n > packetBytes {
			return 0, false
		}
		n = 0
	}
	return x.confirmationAt(now, n, low), true
}

// term is the least life of evidence over n bytes: the next delivery of
// its size has to be able to confirm it.
func (x *pathState) term(now Time, n uint64, r float64) Duration {
	return x.confirmationAt(now, n, r) + x.u
}

// reportTerm is the same for a round trip, which includes its own service.
func (x *pathState) reportTerm(rtt Duration) Duration {
	return max(0, rtt) + x.reportDelay() + x.jitter + x.u
}

// restart retires every reading.
func (x *pathState) restart(now Time) {
	kernel := x.kernel
	kernel.old = kernel.known
	*x = pathState{generation: x.generation + 1, epoch: x.epoch + 1, lastFlight: now, kernel: kernel,
		re: rateEst{samples: x.re.samples[:0], round: x.re.round, roundEnd: x.re.roundEnd,
			bubble: x.re.bubble, blockEpoch: x.re.blockEpoch, blockedNow: x.re.blockedNow}}
}

// trialInterval minimizes c/I + I/(2a), where a is how long the service
// has held. c is also the earliest time a trial can report its outcome.
func trialInterval(c, a Duration) Duration {
	return max(c, Duration(math.Sqrt(2*float64(c)*float64(a))))
}

// Four RMS deviations bound a residual without assuming a Gaussian
// clock. After enough samples for a standard error of one quarter of
// RMS, limit the influence of each innovation to two RMS deviations.
const (
	clockSigma        = 4
	clipSigma         = 2
	confidenceSamples = clockSigma * clockSigma
)

// variation adds a residual of a write sent at the given time. A round
// trip of residuals is one observation, judged by the estimate before it.
func (x *pathState) variation(now, sent Time, delta, resolution Duration) {
	square := float64(delta) * float64(delta)
	if x.deviations == 0 {
		x.errSquares, x.errCount, x.errRound = square, 1, now
		x.errorRound(resolution)
		return
	}
	if sent >= x.errRound {
		if x.errCount > 0 {
			x.errorRound(resolution)
		}
		x.errRound = now
	}
	x.errSquares += square
	x.errCount++
}

// errorRound closes a round. One large round may be an outlier and has
// limited influence, a second in a row is the error of the path.
func (x *pathState) errorRound(resolution Duration) {
	u, e := float64(x.u), math.Sqrt(x.errSquares/float64(x.errCount))
	beyond := x.deviations >= confidenceSamples && e > u*clipSigma/clockSigma
	if beyond && !x.errBeyond {
		e = u * clipSigma / clockSigma
	}
	x.errBeyond = beyond
	weight := float64(x.errCount) / float64(x.deviations+x.errCount)
	x.deviations = min(confidenceSamples, x.deviations+x.errCount)
	variance := (1-weight)*u*u + weight*clockSigma*clockSigma*e*e
	x.u = max(resolution, Duration(min(math.Sqrt(variance), float64(Never)/4)))
	x.errSquares, x.errCount = 0, 0
}

// delaySample takes one round trip and returns it as the pipe's own queue
// sees it. The reference takes every smaller one. Only a probe of the limiter
// raises it.
func (x *pathState) delaySample(now Time, ev *limAck, srtt Duration) Duration {
	u := x.forwardU(now, ev, srtt)
	gap := Duration(0)
	if x.sampled {
		gap = now.Sub(x.lastSample)
	}
	x.recent.update(now, float64(u), max(srtt/2, gap))
	x.recentRaw.update(now, float64(ev.rtt), max(srtt/2, gap))
	x.lastSample, x.sampled = now, true
	// A ping has no forward delay, so the way back would take all that it
	// missed. The first sample with both replaces it.
	if !x.baseHas || ev.rtt < x.baseD || x.basePing && ev.hasFwd {
		x.setBase(now, ev.rtt)
		x.basePing = ev.ping
	}
	return u
}

// forwardU is the sample as the pipe's own queue sees it: RTT_base plus the
// forward delay above its minimum; the sample itself without a forward
// delay. The reverse excess, the rest, is kept for the cap.
func (x *pathState) forwardU(now Time, ev *limAck, srtt Duration) Duration {
	if !ev.hasFwd {
		return ev.rtt
	}
	if !x.fwdHas || ev.fwd < x.fwdMin {
		x.fwdMin, x.fwdHas = ev.fwd, true
	}
	base := x.baseOr(srtt)
	if !x.baseHas || x.basePing || ev.rtt < base {
		base = ev.rtt
	}
	excess := uint64(ev.fwd) - uint64(x.fwdMin)
	uq := ev.rtt
	if base < ev.rtt && excess <= uint64((ev.rtt-base)/Microsecond) {
		uq = base + int64(excess)*Microsecond
	}
	x.rev.update(now, float64(ev.rtt-uq), max(srtt, x.unit(srtt)))
	return uq
}

// revExcess is the reverse excess the cap covers: the largest over the
// last round trip.
func (x *pathState) revExcess(now Time, srtt Duration) Duration {
	v, _ := x.rev.get(now, max(srtt, x.unit(srtt)))
	return Duration(v)
}

// samePath reports whether propagation d is still that of the path as it
// was last seen to change. Any packet that slips in ahead of ours delays
// it by its own service, so less than that shows no other path.
func (x *pathState) samePath(d Duration) bool {
	slack := x.u
	if r := x.provenRate(); r > 0 {
		slack += timeAt(packetBytes, r)
	}
	return x.baseHas && absolute(d-x.baseFrom) <= slack
}

func (x *pathState) setBase(now Time, d Duration) {
	since := now
	if x.samePath(d) {
		since = x.baseV.changed
	} else {
		if x.baseHas && d > x.baseD {
			x.generation++
		}
		x.baseFrom = d
	}
	c := x.reportTerm(d)
	if r := &x.rtt; r.has && d > x.baseD && r.min+x.u < d {
		r.min, r.minAt, r.candidate = d, now, 0
		r.minV.adopt(now, since, c)
	}
	x.baseD, x.baseHas, x.basePing = d, true, false
	x.baseV.adopt(now, since, c)
}
