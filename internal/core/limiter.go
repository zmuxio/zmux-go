package core

// The carrier queue limiter: a pipe whose carrier has
// neither a low-water mark nor an unsent count is paced from what the peer
// acknowledges, in the manner of BBR, in a multipath session and on the
// single pipe with pipe acknowledgement. Every event costs constant
// amortised work: the standing queue is a windowed minimum, r_q a windowed
// maximum, the gain cycle a phase and its start, the pacing a token bucket
// refilled with the time that elapsed.

const (
	limGranularity = Millisecond // G: drivers arm no timer earlier than this
	startupGain    = 2.885
	downPhase      = 1
	downPhases     = 4
	bucketQuanta   = 2.0
	fullGrowth     = 1.25
	fullRounds     = 3
	baseSpan       = 10 * Second
	baseTolerance  = 8
	explainedSpan  = Second
	explainedBases = 8
	risingSpans    = 3
	probeMin       = 200 * Millisecond
	rqSpan         = 500 * Millisecond
	rqBases        = 4
	rateBoundLife  = 10 * Second

	// initialFlight stands for the window of a pipe that has shown none,
	// about ten packets (RFC 6928 Section 2, RFC 9002 Section 7.2).
	initialFlight = 14600

	// startWindow is open before the first report where the carrier bounds
	// or reports what it holds unsent. A start must not be slower than that
	// of the hops behind it, and 64 KiB was.
	startWindow = 1 << 20
	// startHandoffs share an unpaced window: the peer may collect two of
	// them into one report.
	startHandoffs = 4
)

var gainCycle = [8]float64{1.25, 0.75, 1, 1, 1, 1, 1, 1}

type limMode uint8

const (
	limStartup limMode = iota
	limDrain
	limCruise
	limProbe
	// limRise raises the rate round by round after the base rose.
	limRise
	// limClimb raises it while the path shows that it takes more.
	limClimb
)

// limiter is the carrier queue limiter of one outbound pipe. The path owns
// the measurements. The limiter holds the send credit, the phase it is in and
// what it tests.
type limiter struct {
	*pathState
	pr limProbeState
	// Startup: the last growth step and the round trips since without
	// 25 % more.
	full float64
	flat int
	// Cruise: the phase of the gain cycle and when it began.
	phase               int
	phaseSince          Time
	tokens              float64
	refilled            Time
	inFlight            uint64
	startupEnd          uint64 // last byte before the startup drain
	release             Time   // Never: until an acknowledgement makes room
	heldAt              Time   // when the current hold began
	nearAt, explainedAt Time
	lowAt               Time     // the last round trip that showed no rise
	clearAt             Time     // the last round trip that our own queue could not have made
	tested              Duration // a longer round trip that a probe explained
	doubt               Duration // how long a delay must last to ask for a probe
	before              Duration // the base that the running rise replaced
	own                 uint64   // our bytes that queued in the delay that became the base
	roundMax            float64
	roundRate           float64 // the rate when the last round ended
	roundAt             Time
	climbAt             Time
	climbQueue          Duration // what stood when the climb began
	revD                Duration // D_p at the last acknowledgement
	revOnly             Duration // its reverse part
	mode                limMode
	hasTokens           bool
	held                bool
	unpaced             bool // the carrier shows its own queue
	resumed             bool // the rate is from before a pause
}

type limProbeState struct {
	since      Time
	length     Duration
	startSent  uint64
	drainedAt  Time
	oldBase    Duration
	delay      Duration // the delay that asked for the probe
	afterDrain Duration
	afterFwd   int64
	rq         float64
	rate       float64 // the rate that the delay was met at
	drained    bool
	hasAfter   bool
	hasRq      bool
	half       bool // at half the base, which is enough to see one that is too long
	met        bool // a write has left at that flight, so the rest may follow
}

func (x *pathState) newLimiter(now Time) *limiter {
	return &limiter{pathState: x, nearAt: now, explainedAt: now, lowAt: now, clearAt: now, refilled: now, release: Never}
}

// limParams are the values one event of the limiter works with.
type limParams struct {
	rate      float64  // R
	srtt      Duration // stands for RTT_base until there is one
	budget    Duration // B
	busy      bool     // another pipe is probing
	threshold uint64   // the peer's zmux_ack_threshold
	ackDelay  Duration // the peer's zmux_max_ack_delay
	chunk     uint64   // spread_chunk
}

// slack is A = min(threshold, R x max_ack_delay) + spread_chunk.
func (p *limParams) slack() uint64 {
	return min(p.threshold, bytesAt(p.rate, p.ackDelay)) + p.chunk
}

func timeAt(bytes uint64, rate float64) Duration {
	return Duration(min(float64(bytes)/max(rate, 1)*1e9, float64(Never)/2))
}

func bytesAt(rate float64, d Duration) uint64 {
	return uint64(int64(min(rate*float64(d)*1e-9, float64(Never)/2)))
}

func (x *pathState) baseOr(srtt Duration) Duration {
	if x.baseHas {
		return x.baseD
	}
	return srtt
}

func (x *pathState) unit(srtt Duration) Duration { return max(x.baseOr(srtt), limGranularity) }

func (l *limiter) downDone(p *limParams) bool {
	return l.inFlight <= bytesAt(p.rate, l.baseOr(p.srtt)+l.revOnly)+p.slack()
}

// walk runs the cycle on to t: the phase reached, its start and the gain
// integral from phaseSince to t in seconds.
func (l *limiter) walk(t Time, unit Duration, downDone bool) (int, Time, float64) {
	u := max(unit, 1)
	plen := func(k int) int64 {
		switch {
		case k == downPhase && downDone:
			return 0
		case k == downPhase:
			return u * downPhases
		}
		return u
	}
	left := max(t.Sub(l.phaseSince), 0)
	k := l.phase
	var start int64
	gain := 0.0
	whole := func() bool {
		n := plen(k)
		if left < n {
			return false
		}
		gain += gainCycle[k] * float64(n)
		start += n
		left -= n
		return true
	}
	if whole() {
		k = (k + 1) % len(gainCycle)
		var period int64
		var pg float64
		for i := range gainCycle {
			period += plen(i)
			pg += gainCycle[i] * float64(plen(i))
		}
		if period > 0 {
			n := left / period
			gain += float64(n) * pg
			start += n * period
			left -= n * period
		}
		for whole() {
			k = (k + 1) % len(gainCycle)
		}
	}
	gain += gainCycle[k] * float64(left)
	return k, l.phaseSince.Add(start), gain / 1e9
}

func (l *limiter) gain(now Time, p *limParams) float64 {
	switch l.mode {
	case limStartup:
		return startupGain
	case limDrain:
		return 1 / startupGain
	case limRise, limClimb:
		return gainCycle[0]
	case limCruise:
		k, _, _ := l.walk(now, l.unit(p.srtt), l.downDone(p))
		return gainCycle[k]
	case limProbe:
		// The probe paces at the measured rate.
	}
	return 1
}

// pace returns gain x R and the quantum max(2 x chunk, gain x R x G).
func (l *limiter) pace(now Time, p *limParams) (float64, float64) {
	r := l.gain(now, p) * max(p.rate, 1)
	return r, max(float64(2*p.chunk), r*float64(limGranularity)/1e9)
}

func (l *limiter) gainTime(from, to Time, p *limParams) float64 {
	if l.mode != limCruise {
		return l.gain(to, p) * float64(max(to.Sub(from), 0)) / 1e9
	}
	unit, done := l.unit(p.srtt), l.downDone(p)
	_, _, g1 := l.walk(to, unit, done)
	_, _, g0 := l.walk(from, unit, done)
	return max(g1-g0, 0)
}

func (l *limiter) bucket(now Time, p *limParams) float64 {
	_, q := l.pace(now, p)
	if !l.hasTokens {
		return q
	}
	return min(l.tokens+max(p.rate, 1)*l.gainTime(l.refilled, now, p), bucketQuanta*q)
}

func (l *limiter) settle(now Time, bytes uint64, p *limParams) {
	l.tokens = l.bucket(now, p) - float64(bytes)
	l.hasTokens = true
	l.refilled = now
}

func (l *limiter) advance(now Time, inFlight uint64, p *limParams) {
	l.settle(now, 0, p)
	if l.mode == limCruise {
		l.phase, l.phaseSince, _ = l.walk(now, l.unit(p.srtt), l.downDone(p))
	}
	l.inFlight = inFlight
	if l.mode == limCruise && l.phase == downPhase && l.downDone(p) {
		l.phase, l.phaseSince = downPhase+1, now
	}
}

// cap is 2 x R x (RTT_base + B) + A, or A during a probe. A carrier that
// shows its own queue starts with a window of its own until a rate is known:
// a start must not be slower than that of the hops behind it.
func (l *limiter) cap(p *limParams) uint64 {
	a := p.slack()
	if l.draining() {
		return max(packetBytes, bytesAt(p.rate, l.baseOr(p.srtt))/2)
	}
	if l.startupEnd != 0 || l.mode == limProbe && !l.pr.half {
		return a
	}
	if l.resumed {
		// A flight that leaves no queue at the old rate, until the path
		// has shown the present one.
		return bytesAt(p.rate, l.baseOr(p.srtt)) + a
	}
	n := bytesAt(p.rate, 2*(l.baseOr(p.srtt)+p.budget)+l.revD) + a
	if l.unpaced && !l.re.hasSample {
		n = max(n, startWindow)
	}
	return n
}

// room is the stream data the pipe may take now, rounded up to whole
// chunks: none while the bucket is empty or the cap reached.
func (l *limiter) room(now Time, inFlight uint64, p *limParams) uint64 {
	c := l.cap(p)
	if inFlight >= c {
		return 0
	}
	if l.unpaced {
		// Separate handoffs expose the service, and few enough of them leave
		// the writer and the peer's reports alone.
		return min(c-inFlight, max(packetBytes, c/startHandoffs))
	}
	t := l.bucket(now, p)
	if t < 1 {
		return 0
	}
	r := max64(min64(uint64(t), c-inFlight), 1)
	if l.draining() {
		return r // a whole chunk may take longer than the base
	}
	ch := max64(p.chunk, 1)
	return (r + ch - 1) / ch * ch
}

// refresh decides whether the pipe is held and until when.
func (l *limiter) refresh(now Time, inFlight uint64, p *limParams) {
	l.advance(now, inFlight, p)
	was := l.held
	l.held = l.room(now, inFlight, p) == 0
	l.release = Never
	if !l.held || l.unpaced {
		return // without pacing only a report makes room
	}
	if !was {
		l.heldAt = now
	}
	if t := l.bucket(now, p); t < 1 {
		// An absolute time, no earlier than G after the hold began and
		// kept until the next refresh: a deadline taken as G from the
		// current time whenever it is read moves on with every event that
		// reads it, and a pipe whose events come faster than G is then
		// released only by acknowledgements.
		d := limGranularity
		if pr, _ := l.pace(now, p); pr > 0 {
			d = Duration(min((1-t)/pr*1e9, float64(Never)/2)) + Microsecond
		}
		l.release = maxT(now.Add(d), l.heldAt.Add(limGranularity))
	}
}

func (x *pathState) standing(srtt Duration) Duration {
	if u, ok := x.recent.get(); ok {
		return max(u-x.baseOr(srtt), 0)
	}
	return 0
}

// limAck is one acknowledgement that advanced the pipe's position.
type limAck struct {
	rtt       Duration // adjusted RTT sample
	rttSentAt Time
	fwd       int64   // one-way delay plus clock offset in microseconds
	rate      float64 // bottleneck rate sample; 0: none
	acked     uint64  // the cumulative point
	sent      uint64  // end of the last ack-eliciting byte (at least acked)
	queued    uint64  // the bytes of the sampled write and of the burst ahead of it
	hasRTT    bool
	roundEnd  bool
	hasFwd    bool
	ping      bool
}

// checkStartup drains a slow flight before its delay can grow the window.
// The first report may already have queued behind the peer's data, so
// compare with the initial RTT even when a reference is available.
func (l *limiter) checkStartup(ev *limAck) {
	if l.startupEnd != 0 {
		if ev.acked > l.startupEnd {
			// The new flight measures its own return path.
			l.startupEnd = 0
			l.rev = winMax{q: l.rev.q[:0]}
		}
		return
	}
	if l.mode != limStartup || !ev.hasRTT {
		return
	}
	// Allow time for the whole flight at the assumed rate. On a
	// visible carrier a delayed report alone can reopen the window
	// even after the first rate sample.
	full := !l.re.hasSample && l.held && l.release == Never
	if full && ev.rtt > unobservedRTT+timeAt(l.inFlight, initialRate) || l.unpaced && l.revOnly > unobservedRTT {
		l.startupEnd = ev.sent
	}
}

func (l *limiter) onAck(now Time, ev *limAck, inFlight uint64, p *limParams) {
	e := &l.re
	l.checkStartup(ev)
	l.advance(now, l.inFlight, p)
	if l.mode == limDrain || l.mode == limCruise || l.mode == limClimb {
		l.maybeProbe(now, ev, p)
	}
	aTime := timeAt(p.slack(), p.rate)
	l.revOnly = l.revExcess(now, p.srtt)
	l.revD = l.revOnly
	if m, ok := l.recentRaw.get(); ok && l.fwdHas {
		// With ACK Time only (without it the cap is the one before ACK
		// timing): delay that varies, such as loss repair below the
		// carrier, at most one base RTT. Unbounded, a growing forward
		// queue would widen the cap that lets it grow: two base RTTs let
		// a queue of 720 ms build after a rate drop, against 300 ms.
		base := l.baseOr(p.srtt)
		l.revD = max(l.revD, min(p.srtt-max(m, base)-aTime, base))
	}
	if ev.hasRTT {
		l.rttSample(now, ev, aTime, p)
	}
	base := l.baseOr(p.srtt)
	if ev.rate > 0 {
		l.roundMax = max(l.roundMax, ev.rate)
		l.resumed = false
		l.bottleneck.update(now, ev.rate, max(rqSpan, rqBases*base))
	}
	if ev.roundEnd {
		l.roundEnded(now, p, aTime)
	}
	if e.limit > 0 && (e.r <= e.limit || now.Sub(e.limitAt) >= rateBoundLife) {
		e.limit = 0
	}
	switch l.mode {
	case limStartup, limCruise, limRise:
		// Phase changes come from refresh below.
	case limClimb:
		// A busy path or a growing queue takes no more.
		if l.busyAt >= l.climbAt || l.standing(p.srtt) > l.climbQueue+l.u {
			l.endClimb(now)
		}
	case limDrain:
		if l.standing(p.srtt) <= p.budget || inFlight <= max(bytesAt(p.rate, base+l.revOnly), p.slack()) {
			l.mode, l.phase, l.phaseSince = limCruise, 0, now
		}
	case limProbe:
		pr := &l.pr
		if pr.half {
			l.checkBase(now, ev, inFlight, p)
			break
		}
		if !pr.drained && ev.acked >= pr.startSent {
			pr.drained, pr.drainedAt = true, now
		}
		measured := pr.hasAfter || ev.acked >= ev.sent
		if now >= pr.since.Add(pr.length) && measured && pr.drained {
			l.endProbe(now, p)
		}
	}
	p.rate = e.value()
	l.refresh(now, inFlight, p)
}

// pingSample is the QX_PING round trip of a single pipe's first record.
func (l *limiter) pingSample(now Time, rtt Duration, p *limParams) {
	l.rttSample(now, &limAck{rtt: rtt, rttSentAt: now.Add(-rtt), ping: true}, timeAt(p.slack(), p.rate), p)
}

// rttSample takes a round trip into the path and judges the reference by it.
func (l *limiter) rttSample(now Time, ev *limAck, aTime Duration, p *limParams) {
	u := l.delaySample(now, ev, p.srtt)
	if l.mode == limProbe && l.pr.drained && ev.rttSentAt >= l.pr.drainedAt {
		if !l.pr.hasAfter || u < l.pr.afterDrain {
			l.pr.afterDrain, l.pr.hasAfter = u, true
			l.pr.afterFwd, l.own = ev.fwd, ev.queued
		}
	}
	base := l.baseOr(p.srtt)
	if u <= 2*(base+p.budget)+aTime {
		l.explainedAt = now
	}
	// Where the window holds the rate down, A / R grows as fast as the delay
	// and explains any rise of the base. Judge the round trip without it. A
	// delay that a probe found to be a queue needs no second one, until it
	// falls or meets a packet that went alone. A rise and a probe change the
	// flight, and a fall in them says nothing.
	low := base + p.budget + max(base/baseTolerance, limGranularity)
	if !ev.ping && l.signals.own <= bytesAt(p.rate, base)/2 {
		l.clearAt = now
	}
	falls := u <= low && l.mode != limRise && l.mode != limProbe
	if falls || u > low && !ev.ping && l.signals.own <= packetBytes {
		l.tested = 0
	}
	if u <= max(low, l.tested+l.tested/baseTolerance) {
		l.lowAt = now
	}
	// Without pacing the window itself keeps up to its second half standing,
	// so that delay does not question the reference.
	if u <= base+p.budget+aTime+base/baseTolerance || l.unpaced && l.explainedAt == now {
		l.nearAt = now
		l.baseV.renew(now, l.reportTerm(ev.rtt))
	}
}

func (l *limiter) roundEnded(now Time, p *limParams, aTime Duration) {
	e := &l.re
	sampled := l.roundMax
	l.roundMax = 0
	if l.mode == limRise && l.standing(p.srtt) > p.budget+aTime {
		l.endRise(now) // the queue grows: the path carries no more
	}
	if (l.mode == limStartup || l.mode == limRise) && sampled > 0 {
		// Rounds limited by the application say nothing of the path.
		if e.value() >= l.full*fullGrowth {
			if l.mode == limRise && l.full > 0 {
				l.doubt, l.own = 0, 0
			}
			l.full, l.flat = e.value(), 0
		} else if l.flat++; l.flat >= fullRounds {
			if l.mode == limStartup {
				l.mode = limDrain
			} else {
				l.endRise(now)
			}
		}
	}
	l.climb(now, p)
	if e.limit > 0 && sampled > e.limit && l.standing(p.srtt) <= p.budget+aTime {
		e.limit = sampled
	}
}

// climb follows a path that became faster: a round whose rate grew while the
// path had room asks for more at once, and not a gain cycle later. What a round
// sends shows in the next one, so the second without growth ends it.
func (l *limiter) climb(now Time, p *limParams) {
	rate := l.re.value()
	grew := l.roundRate > 0 && rate > l.roundRate && l.openAt >= l.roundAt
	busy := l.busyAt >= l.roundAt
	l.roundRate, l.roundAt = rate, now
	switch {
	case l.mode == limCruise && grew && !busy:
		l.mode, l.flat, l.climbAt, l.climbQueue = limClimb, 0, now, l.standing(p.srtt)
	case l.mode != limClimb:
	case !grew && l.flat > 0:
		l.endClimb(now)
	case grew:
		l.flat = 0
	default:
		l.flat++
	}
}

func (l *limiter) endClimb(now Time) {
	l.mode, l.phase, l.phaseSince = limCruise, downPhase, now
}

// endRise returns to the cruise. Where the rate did not grow, it was the
// path's, and the time of our own bytes at that rate is no propagation.
func (l *limiter) endRise(now Time) {
	l.mode, l.phase, l.phaseSince = limCruise, downPhase, now
	if d := timeAt(l.own, l.re.value()); d > 0 && l.baseD > l.before {
		base := max(l.before, l.baseD-d)
		l.fwdMin -= (l.baseD - base) / Microsecond
		l.rtt.min = min(l.rtt.min, base)
		l.setBase(now, base)
	}
}

// idle leaves out of the spans of maybeProbe a time d until now with nothing
// in flight. It took no sample, so it does not show that the base rose, and a
// probe would hold the first data after it to a fraction of the rate.
func (l *limiter) idle(now Time, d Duration) {
	l.nearAt, l.lowAt = min(now, l.nearAt.Add(d)), min(now, l.lowAt.Add(d))
	l.explainedAt, l.clearAt = min(now, l.explainedAt.Add(d)), min(now, l.clearAt.Add(d))
	if l.re.measured && now.Sub(l.re.slope.at) >= rateWindow {
		l.resumed, l.re.samples = true, l.re.samples[:0] // the next sample decides
		// The reference is as old as the rate. Unless a round trip shows
		// that it still holds, the cruise starts with a probe.
		l.lowAt, l.doubt, l.tested = 0, 0, 0
		l.start()
	}
}

// start looks for the rate of the path as on a new pipe.
func (l *limiter) start() { l.mode, l.full, l.flat = limStartup, 0, 0 }

func (l *limiter) maybeProbe(now Time, ev *limAck, p *limParams) {
	base := l.baseOr(p.srtt)
	span := max(explainedSpan, explainedBases*base)
	if l.unpaced {
		// A window-driven sender must wait for the reports to return.
		span = max(span, MulD(l.revOnly, explainedBases))
	}
	far := now.Sub(l.nearAt) >= baseSpan || now.Sub(l.lowAt) >= max(l.doubt, MulD(span, risingSpans))
	unexplained := now.Sub(l.explainedAt) >= span
	if !far && !unexplained {
		if l.checkDue(now) && !p.busy && l.baseHas {
			l.mode = limProbe
			l.pr = limProbeState{since: now, length: p.srtt, oldBase: base, half: true}
		}
		return
	}
	l.mode = limProbe
	rq, ok := l.bottleneck.get(now, max(rqSpan, rqBases*base))
	l.pr = limProbeState{since: now, length: max(probeMin, p.srtt), startSent: ev.sent,
		drained: ev.acked >= ev.sent, drainedAt: now, oldBase: base, delay: base + l.standing(p.srtt), rq: rq, hasRq: ok, rate: l.re.value()}
}

// checkDue reports that every round trip of late was sent behind enough of our
// own bytes to hold up a base that is too long.
func (l *limiter) checkDue(now Time) bool { return now.Sub(l.clearAt) >= baseSpan }

// draining reports a probe at half the base that waits for its write. Later
// writes cannot delay that one.
func (l *limiter) draining() bool { return l.mode == limProbe && l.pr.half && !l.pr.met }

// checkBase ends a probe at half the base once the round trip of its write is
// back. A shorter one has become the base, and can still be too long.
func (l *limiter) checkBase(now Time, ev *limAck, inFlight uint64, p *limParams) {
	pr := &l.pr
	if pr.drained && ev.hasRTT && ev.rttSentAt >= pr.drainedAt || ev.acked >= ev.sent {
		if l.baseD+max(pr.oldBase/baseTolerance, limGranularity) >= pr.oldBase {
			l.clearAt = now
			l.mode, l.phase, l.phaseSince = limCruise, 0, now
			return
		}
		*pr = limProbeState{since: now, length: p.srtt, oldBase: l.baseD, half: true}
	}
	if !pr.drained && inFlight <= l.cap(p) {
		pr.drained, pr.drainedAt, pr.startSent = true, now, ev.sent
	}
}

// fills reports a hold by the flight limit over a standing queue: the path is
// busy throughout, and its rate shows.
func (l *limiter) fills(p *limParams) bool {
	return l.held && l.release == Never && !l.probing() && l.standing(p.srtt) > p.budget+l.u
}

// probing reports that the limiter lets its queue drain to measure the
// reference again.
func (l *limiter) probing() bool { return l.mode == limProbe }

// endProbe: the base is measured again, unless a byte sent after the old
// queue was gone came back near the old base, which shows the queue was
// the sender's and the path slower: then the old base stays and R_lo = r_q.
func (l *limiter) endProbe(now Time, p *limParams) {
	pr, e := l.pr, &l.re
	at := *p
	at.rate = pr.rq
	// A rate that did not fall leaves the delay to the path: an old base holds
	// the rate down until A / R explains any delay.
	slower := pr.hasAfter && pr.hasRq && pr.rq*fullGrowth < pr.rate &&
		pr.afterDrain <= pr.oldBase+p.budget+timeAt(at.slack(), pr.rq)
	switch {
	case slower:
		e.limit, e.limitAt = pr.rq, now
		l.setBase(now, pr.oldBase)
	case pr.hasAfter:
		if l.fwdHas && pr.afterDrain > l.baseD {
			l.fwdMin = pr.afterFwd
		}
		l.setBase(now, pr.afterDrain)
	}
	l.nearAt, l.explainedAt, l.lowAt, l.clearAt, l.tested = now, now, now, now, pr.delay
	// Each probe costs a round trip. Until one leads to a faster rate, the
	// delay is not that of the base, and the next one waits twice as long.
	l.doubt = min(baseSpan, 2*max(l.doubt, risingSpans*max(explainedSpan, explainedBases*pr.oldBase)))
	l.mode, l.phase, l.phaseSince = limCruise, 0, now
	if pr.hasAfter && !slower && pr.afterDrain > pr.oldBase {
		// The old base held the rate down. Its window grows with what the
		// path delivers, and only while that leaves no queue.
		l.mode, l.full, l.flat, l.before = limRise, 0, 0, pr.oldBase
	}
}

// ---- windowed extremes ----

type winSample struct {
	at Time
	v  float64
}

// winMin is a minimum over a sliding time span (monotonic deque). The
// samples that leave its front are cut lazily: q[h:] is the deque, and the
// slice is compacted only once the dead front is its larger part, so a
// peer that feeds a monotonic series costs amortised O(1) per sample.
type winMin struct {
	q []winSample
	h int
}

func (w *winMin) update(now Time, v float64, span Duration) {
	for len(w.q) > w.h && w.q[len(w.q)-1].v >= v {
		w.q = w.q[:len(w.q)-1]
	}
	w.q = append(w.q, winSample{now, v})
	for w.h < len(w.q)-1 && now.Sub(w.q[w.h].at) > span {
		w.h++
	}
	w.q, w.h = compactWin(w.q, w.h)
}

func (w *winMin) get() (Duration, bool) {
	if len(w.q) == w.h {
		return 0, false
	}
	return Duration(w.q[w.h].v), true
}

// compactWin drops a deque's dead front once it outweighs the live part.
func compactWin(q []winSample, h int) ([]winSample, int) {
	if h == 0 || 2*h < len(q) {
		return q, h
	}
	n := copy(q, q[h:])
	return q[:n], 0
}

// winMax is a maximum over a sliding time span (monotonic deque, cut
// lazily as winMin is).
type winMax struct {
	q []winSample
	h int
}

func (w *winMax) update(now Time, v float64, span Duration) {
	for len(w.q) > w.h && w.q[len(w.q)-1].v <= v {
		w.q = w.q[:len(w.q)-1]
	}
	w.q = append(w.q, winSample{now, v})
	w.prune(now, span)
}

func (w *winMax) prune(now Time, span Duration) {
	for w.h < len(w.q) && now.Sub(w.q[w.h].at) > span {
		w.h++
	}
	w.q, w.h = compactWin(w.q, w.h)
}

func (w *winMax) get(now Time, span Duration) (float64, bool) {
	w.prune(now, span)
	if len(w.q) == w.h {
		return 0, false
	}
	return w.q[w.h].v, true
}
