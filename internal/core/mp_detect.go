package core

import (
	"math"

	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
)

// Failure detection and the path layer's timers: suspicion, failure, the
// drain deadline and unilateral retirement. Each attachment registers its
// own absolute checks in the path clock.

// pto is PTO_p (RFC 9002 6.2.1 with the peer's max_ack_delay).
func (s *Session) pto(a *attach) Duration { return s.ptoOf(a.rtt.smoothed, a.rtt.rttvar) }

func (s *Session) ptoOf(smoothed, rttvar Duration) Duration {
	return smoothed + maxD(4*rttvar, Millisecond) + s.maxAckDelay()
}

// maxAckDelay is the peer's max_ack_delay.
func (s *Session) maxAckDelay() Duration {
	if s.ack != nil {
		return s.ack.peerDelay
	}
	return 25 * Millisecond
}

// packetBytes is what travels in one packet anywhere. So few bytes take
// no time of their own beyond the round trip the RTT estimate covers.
const packetBytes = 1200

// stallTerm is the rate that judges one stall, read when the stall starts:
// evidence expires during a stall and nothing renews it.
type stallTerm struct {
	start Time
	epoch uint64
	rate  float64 // 0: the path has shown none
	most  bool    // the path serves at most rate, and has proven no less
	taken bool
}

// shownService is the service p had shown when the stall that began at
// start was first judged by t: the least it proved last, or else the most.
func (s *Session) shownService(p *Pipe, t *stallTerm, start Time) stallTerm {
	x := p.path()
	if t.taken && t.start == start && t.epoch == x.epoch {
		return *t
	}
	c := x.service(s.now)
	c.low = x.provenLow(s.now)
	if u, ok := s.allowance(p); ok && !c.known && p.mp.busy.bytes > packetBytes {
		c.bound(p.mp.busy.reading(x, u), s.now)
	}
	*t = stallTerm{start: start, epoch: x.epoch, rate: c.low, taken: true}
	if c.low <= 0 && !math.IsInf(c.high, 1) {
		t.rate, t.most = c.high, true
	}
	return *t
}

// provenLow is the least rate the path proved last. Idle time ends a
// reading, not the service, and the round trip alone explains the delivery
// of a packet. Each acknowledgement calls it, so that no reading is missed.
func (x *pathState) provenLow(now Time) float64 {
	c, l := x.service(now), x.late.lowered
	if c.low > 0 && (c.known || c.bytes > packetBytes) && (l == 0 || c.at > l) {
		x.proven = c.low
	}
	return x.proven
}

// lateDelivery is the first delivery that ended the last stall, as long as
// no other has shown the service since.
type lateDelivery struct {
	stall   uint64 // counts the suspicions of the pipe
	rate    float64
	lowered Time // when such deliveries last lowered the proven service, 0: never
}

// deliveredLate takes n bytes delivered at rate, all but a packet of them
// sent before the suspicion stall. One such delivery may measure an outage. When the next stall ends in
// the same way, the path has become slower: the faster of the two is proven.
func (x *pathState) deliveredLate(now Time, stall, n uint64, rate float64) {
	l := &x.late
	if n <= packetBytes || l.stall == stall {
		return
	}
	if r := max(l.rate, rate); l.rate > 0 && r < x.proven {
		x.proven, l.lowered = r, now
	}
	l.stall, l.rate = stall, rate
}

// confirmCost is how long p may take to acknowledge n bytes by the service
// t. Until the path has proven a rate, the acknowledgement of more than a
// packet may wait for all that is under way: for each packet of it as long
// as the PTO allows one, and in all as long as the initial estimate.
func (s *Session) confirmCost(p *Pipe, pto Duration, n uint64, t stallTerm) Duration {
	d := pto + t.time(n)
	if n > packetBytes && (t.most || t.rate <= 0) {
		load := max(n, p.out.snd.so-p.out.snd.cum)
		d = max(d, min(s.initialPTO(), Duration(float64(pto)*float64(load)/packetBytes)))
	}
	return d
}

// time is how long n bytes take at the rate shown, 0 without one.
func (t stallTerm) time(n uint64) Duration {
	if t.rate <= 0 {
		return 0
	}
	return timeAt(n, t.rate)
}

// leftFlight is what p had shown when the host reported another network.
// It judges the bytes sent before that, and nothing else.
type leftFlight struct {
	end   uint64 // send order behind the last of them; 0: none
	pto   Duration
	round Duration
	term  stallTerm
}

// leaving is the leftFlight of a change of network now. Without a round trip
// since the change before, what was under way then still goes by its own.
func (s *Session) leaving(p *Pipe) leftFlight {
	a := p.mp
	if a == nil || p.out == nil || !a.unacked {
		return leftFlight{}
	}
	if !a.rtt.has {
		return a.left
	}
	round, _ := s.ownRound(p)
	return leftFlight{end: p.out.snd.elicitEnd, pto: s.pto(a), round: round, term: s.ackService(p)}
}

// leftBehind is the leftFlight that the next acknowledgement of p belongs to,
// until the new path has shown a round trip.
func (p *Pipe) leftBehind() *leftFlight {
	if a := p.mp; a.left.end > p.out.snd.cum && !a.rtt.has {
		return &a.left
	}
	return nil
}

// ackBasis is the PTO and the service that judge the ack stall of p.
func (s *Session) ackBasis(p *Pipe) (Duration, stallTerm) {
	if l := p.leftBehind(); l != nil {
		return l.pto, l.term
	}
	return s.pto(p.mp), s.ackService(p)
}

// nextAckBytes counts the bytes whose arrival lets the peer advance p's
// cumulative point: the rest of the oldest unacknowledged write up to the
// end of its first ack-eliciting record.
func nextAckBytes(p *Pipe) uint64 {
	ps := &p.out.snd
	if ps.samples.n == 0 || ps.elicitEnd <= ps.cum {
		return 0
	}
	x := ps.samples.at(0)
	end := x.end
	if ps.deliveryEnds.n != 0 {
		end = min(end, *ps.deliveryEnds.at(0))
	}
	return end - min(end, max(ps.cum, x.end-x.lead))
}

// initialPTO is the PTO before the first RTT sample.
func (s *Session) initialPTO() Duration {
	return s.ptoOf(unobservedRTT, unobservedRTT/2)
}

// ackService is the service that judges the ack stall of p.
func (s *Session) ackService(p *Pipe) stallTerm {
	return s.shownService(p, &p.mp.ackTerm, p.mp.tref())
}

// stallCost is the longest healthy ack stall of p.
func (s *Session) stallCost(p *Pipe) Duration {
	pto, t := s.ackBasis(p)
	return s.confirmCost(p, pto, nextAckBytes(p), t)
}

// provenTime is the transmission time p has shown for the bytes its next
// acknowledgement waits for.
func (s *Session) provenTime(p *Pipe) Duration {
	_, t := s.ackBasis(p)
	return t.time(nextAckBytes(p))
}

// provenCost is stallCost with only the transmission time p has shown: the
// measure for comparing pipes.
func (s *Session) provenCost(p *Pipe) Duration {
	pto, t := s.ackBasis(p)
	return pto + t.time(nextAckBytes(p))
}

func (s *Session) tSuspect(p *Pipe) Duration {
	f, _ := s.deadParams(p.mp)
	return maxD(f, MulD(s.stallCost(p), 2))
}

func (s *Session) tFail(p *Pipe) Duration {
	f, _ := s.deadParams(p.mp)
	return failLimit(s.stallCost(p), f)
}

// heldFloor is the SuspectFloor that p turned suspect under.
func (s *Session) heldFloor(p *Pipe) Duration {
	if p.mp.suspHeld {
		return p.mp.suspFloor
	}
	f, _ := s.deadParams(p.mp)
	return f
}

func (s *Session) suspectFail(p *Pipe) Duration {
	return failLimit(s.stallCost(p), s.heldFloor(p))
}

func failLimit(d, floor Duration) Duration {
	return max(floor, 2*Second, MulD(d, 8))
}

// deadParams are the SuspectFloor and DeadTimeout (0: derived, negative:
// off) of a: the pipe's own; else off on a carrier that reports its own
// failure (CarrierInfo.OwnFailure); else the session's.
func (s *Session) deadParams(a *attach) (f, dt Duration) {
	f, dt = s.cfg.SuspectFloor, s.cfg.DeadTimeout
	if a.live.SuspectFloor > 0 {
		f = a.live.SuspectFloor
	}
	switch {
	case a.live.DeadTimeout != 0:
		dt = a.live.DeadTimeout
	case a.ownFail:
		dt = -1
	}
	return f, dt
}

// stallDeathOff reports whether a stall never fails a: its DeadTimeout in
// force (the one it turned suspect under, while suspect) is off. The pipe
// still turns suspect, is avoided and probed, and fails on
// its carrier's error or end, at the drain deadline and on removal.
func (s *Session) stallDeathOff(a *attach) bool {
	dt := a.suspDead
	if !a.suspHeld {
		_, dt = s.deadParams(a)
	}
	return dt < 0
}

// tDead is T_dead of a suspect pipe, under the SuspectFloor and
// DeadTimeout in force when it turned suspect: a later change of the
// settings applies from its next suspicion.
func (s *Session) tDead(p *Pipe) Duration {
	a := p.mp
	f, dt := a.suspFloor, a.suspDead
	if !a.suspHeld {
		f, dt = s.deadParams(a)
	}
	return s.deadLimit(s.stallCost(p), f, dt)
}

// deadLimit is T_dead for stall cost d, suspect floor
// f and dead_timeout dt (0: not set; negative: off, no limit).
func (s *Session) deadLimit(d, f, dt Duration) Duration {
	if dt < 0 {
		return math.MaxInt64
	}
	if dt == 0 {
		idle := s.idleTimeout()
		if idle == 0 {
			idle = DefaultIdleTimeout
		}
		dt = max(failLimit(d, f), idle/2)
	}
	return maxD(maxD(f, MulD(d, 2)), dt)
}

// lastInDead bounds the silence of the last live inbound pipe: T_dead with the
// largest PTO of the live outbound pipes, or the initial values when there
// are none, under a's SuspectFloor and DeadTimeout (off: no limit).
func (s *Session) lastInDead(a *attach) Duration {
	d := s.maxPTO()
	if s.mp.clock.ptos.Next() == Never {
		d = s.initialPTO()
	}
	f, dt := s.deadParams(a)
	return s.deadLimit(d, f, dt)
}

// autoProbe is ProbeAuto now: the probes of an idle session are as far
// apart as its keep-alive may be (keepAliveAt), so that two ends which
// agreed on a long idle timeout are left alone that long.
func (s *Session) autoProbe() Duration {
	if d := s.idleTimeout(); d > 0 {
		return max(d/2, Second)
	}
	return maxOneWayProbe
}

// maxOneWayProbe is the longest probe interval of an attachment without an
// outbound direction at the peer.
const maxOneWayProbe = 15 * Second

// probeInterval is the probe interval k of p's outbound direction: the
// pipe's ProbeInterval, else the session's; on an attachment without an
// outbound direction at the peer at most 15 s, and never off.
// 0: no probes.
func (s *Session) probeInterval(p *Pipe) Duration {
	k := s.cfg.ProbeInterval
	if k < 0 {
		k = s.autoProbe()
	}
	switch {
	case p.mp.live.ProbeInterval > 0:
		k = p.mp.live.ProbeInterval
	case p.mp.live.ProbeInterval < 0:
		k = 0 // off for this pipe
	}
	if p.in == nil && (k == 0 || k > maxOneWayProbe) {
		k = maxOneWayProbe
	}
	return k
}

// probeHold is H_p, the longest time one record of p that carries no
// urgent frame may wait between being planned and being handed to the
// carrier, as the limits bound it now. 0 when p (nil: not
// yet attached) is not shaped with plans, or nothing bounds one wait.
func (s *Session) probeHold(p *Pipe) Duration {
	if p == nil {
		return 0
	}
	ps := p.sh
	if s.shp == nil || ps == nil || ps.sh == nil || ps.caps&shaping.CapPlan == 0 {
		return 0
	}
	return s.delayLimit()
}

// probeWait is the current wait of p's idle-pipe probe: k_eff = max(1 s,
// k - H_p), never above k, with H_p and the draw both taken when the wait
// started (drawProbe), so that the probe reaches the carrier at most k
// after the previous ack-eliciting byte did. 0: no probes.
func (s *Session) probeWait(p *Pipe) Duration {
	k := s.probeInterval(p)
	if k == 0 {
		return 0
	}
	if h := p.mp.probeH; h > 0 {
		k = min(k, max(Second, k-h))
	}
	if c := p.mp.probeCut; c > 0 {
		k = Duration(float64(k) * (1 - c))
	}
	return k
}

// probeJitter is the probe jitter j of a.
func (s *Session) probeJitter(a *attach) float64 {
	switch {
	case a.live.ProbeJitter > 0:
		return a.live.ProbeJitter
	case a.live.ProbeJitter < 0:
		return 0
	}
	return s.cfg.ProbeJitter
}

// drawProbe starts a probe wait of a: w = k_eff x (1 - j x u), u uniform
// in [0, 1), so w lies in (k_eff x (1 - j), k_eff]. The first wait of a
// bootstrap pipe (boot: no PIPE_PING was sent on it by either end) is
// drawn from the whole interval instead when j > 0, so that pipes and
// sessions set up together do not probe in step; a joined pipe carried
// the joiner's PIPE_PING, so both of its ends draw as usual.
// H_p is fixed for the wait here as well: p is a's pipe, nil while
// it is being made (H_p 0).
func (s *Session) drawProbe(a *attach, p *Pipe, boot bool) {
	a.probeH = s.probeHold(p)
	a.probeCut = 0
	if j := s.probeJitter(a); j > 0 {
		u := s.rand().Float64()
		if !boot {
			u *= j
		}
		a.probeCut = u
	}
}

// tref is the start of an ack stall.
func (a *attach) tref() Time {
	t := max(a.liveAt, a.lastAdvance)
	if a.unacked && a.oldestAt > t {
		t = a.oldestAt
	}
	return t
}

// writeStall returns the start of the oldest write stall on p: a lane
// whose carrier takes no bytes while records or stream data wait for it
// (waitsFor). A lane refused only because nothing could be written,
// whether for lack of data or of the peer's credit or under the limiter,
// has no stall, and neither has one while another lane moves: the lanes
// share a connection, and what holds one of them alone is the peer's flow
// control. n counts the bytes of the write in progress.
func (s *Session) writeStall(p *Pipe) (t Time, n uint64, ok bool) {
	if p.out == nil {
		return 0, 0, false
	}
	for _, ol := range p.out.lanes {
		if !ol.stalled() || ol.shut || !ol.inSendOrder() {
			continue
		}
		if !ol.writing {
			if !s.waitsFor(p, ol) {
				ol.stallAt = Never
			} else if ol.stallAt == Never {
				ol.stallAt = s.now
			}
		}
		if ol.stallAt == Never {
			continue
		}
		if !ok || ol.stallAt < t {
			t, n, ok = ol.stallAt, 0, true
			if ol.writing {
				n = ol.handed
			}
		}
	}
	t = max(t, p.out.tookAt)
	if p.mp != nil {
		t = max(t, p.mp.liveAt)
	}
	return t, n, ok
}

func (s *Session) hasLiveInbound() bool {
	_, in := s.liveCounts()
	return in > 0
}

func (s *Session) setMultipathDeadlines(d *deadlineSlots, withKeys bool) {
	m := s.mp
	s.refreshRelativeStalls(s.now)
	d.path, d.epoch = minT(m.clock.due.Next(), m.clock.relativeCheck()), s.epochDeadline()
	if withKeys {
		d.pathKey = m.clock.due.Peek()
	}
	d.advice, d.prefix = s.pathQualityTimers(s.now, false), s.prefixTimers(s.now, false)
	if m.backoffUntil != 0 {
		d.backoff = m.backoffUntil
	}
	if m.redundantPending {
		d.redundant = m.redundantAt
	}
	if len(m.clock.ping) != 0 {
		if next := s.pingNext(); next > s.now {
			d.ping = next
		}
	}
	if m.pickTimer {
		d.pick = m.pickDeadline
	}
	if m.tierAt != 0 {
		d.tier = m.tierAt
	}
}

// mpHandleTimeout runs the session's due groups and consumes the indexed
// attachment reasons, including deadlines advanced by a path transition.
func (s *Session) mpHandleTimeout(now Time) {
	s.SetNow(now)
	now = s.now
	m := s.mp
	if s.epochDeadline() <= now {
		s.epochProgress()
	}
	s.pathQualityTimers(now, true)
	s.expirePathDeadlines(now)
	s.prefixTimers(now, true)
	if m.backoffUntil != 0 && m.backoffUntil <= now {
		m.backoffUntil = 0
		s.wakeAllWriters()
		s.joinHoldChanged()
	}
	if m.redundantPending && now >= m.redundantAt {
		m.redundantPending = false
		s.wakeAllWriters()
	}
	if len(m.clock.ping) != 0 && s.pingNext() <= now {
		for _, p := range m.clock.ping {
			s.wakePipe(p)
		}
	}
	if m.pickTimer && m.pickDeadline <= now {
		m.pickTimer = false
		s.wakeAllWriters()
	}
	if m.tierAt != 0 && m.tierAt <= now {
		m.tierAt = 0
		s.refreshTierPlacement()
		if len(m.tierSince) > 1 {
			s.wakeAllWriters()
		}
	}
}

func (s *Session) maxPTO() Duration {
	if at := s.mp.clock.ptos.Next(); at != Never {
		return -Duration(at)
	}
	return s.initialPTO()
}

func (s *Session) srttMaxOut() Duration {
	if at := s.mp.clock.rtts.Next(); at != Never {
		return -Duration(at)
	}
	return unobservedRTT
}

// ---- suspension ----

func (s *Session) suspend(cause error) {
	s.mp.suspendCause = cause
	s.state = StateSuspended
	s.joinHoldChanged()
	s.suspendedAt = s.now
	s.pathStats().Suspensions++
	grace := s.graceDur()
	s.timers.grace = s.now.Add(grace)
	s.emit(Event{Kind: EvSuspended, At: s.now, Wait: grace})
}

// RecoveryGraceDeadline returns the active suspension cutoff, or Never.
func (s *Session) RecoveryGraceDeadline() Time {
	if s.state == StateSuspended {
		return s.timers.grace
	}
	return Never
}

// lastPipeErr is the error of the pipe loss that suspended the session.
func (s *Session) lastPipeErr() error {
	if s.mp == nil {
		return nil
	}
	return s.mp.suspendCause
}

func (s *Session) graceDur() Duration {
	g := s.cfg.Resume
	if s.peer.ResumeGrace > 0 {
		if pg := MulD(int64(s.peer.ResumeGrace), Millisecond); pg < g || g == 0 {
			g = pg
		}
	}
	return g
}

// checkResumed leaves SUSPENDED once an effective outbound and an OPEN
// inbound pipe exist.
func (s *Session) checkResumed() {
	if s.state != StateSuspended {
		return
	}
	act, open := false, false
	for _, p := range s.pipes {
		if p.mp == nil || p.mp.retired || p.mp.keepaliveOnly() {
			continue // a held pipe ends no suspension
		}
		if !p.mp.awaitingProof && maySend(p, false) {
			act = true
		}
		if p.in != nil && p.mp.in == InOpen {
			open = true
		}
	}
	if !act || !open {
		return
	}
	s.endSuspension()
	s.tn = tuneState{asking: s.tn.asking, obsolete: s.tn.obsolete}
	for _, st := range s.streams {
		st.snd.forgetDemand()
	}
	s.enterService()
	s.timers.grace = Never
	s.noteActivity(s.now)
	s.emit(Event{Kind: EvResumed})
	s.keepaliveResumed()
	s.epochResumed()
	s.wakeAllWriters()
}

// CloseResumeTimeout closes a suspended session with ZMUX_RESUME_TIMEOUT
// (a listener's limit on suspended sessions).
func (s *Session) CloseResumeTimeout() {
	if s.state != StateSuspended {
		return
	}
	s.closeWith(&SessionError{Kind: CloseResumeTimeout, Cause: s.lastPipeErr()},
		&closeFrame{code: wire.ResumeTimeout})
}

// LiveDirections reports whether the session has a live outbound and a
// live inbound pipe.
func (s *Session) LiveDirections() (out, in bool) {
	if !s.Established() {
		return false, false
	}
	if s.mp == nil {
		return s.state < StateClosing, s.state < StateClosing
	}
	o, i := s.liveCounts()
	return o > 0, i > 0
}

// HasStreams reports whether the session has streams not yet released,
// those opened locally whose first frame is not sent yet included.
func (s *Session) HasStreams() bool {
	return len(s.streams) > 0 || s.loc[0].reserved > 0 || s.loc[1].reserved > 0
}

// ackLags are the longest acknowledgement lag and the longest measured
// after it, which takes over when the first expires.
type ackLags [2]ackLag

type ackLag struct {
	d  Duration
	at Time // when it was measured
}

func (l *ackLags) longest() Duration { return l[0].d }

func (l *ackLags) add(v ackLag) {
	switch {
	case v.d >= l[0].d:
		*l = ackLags{v}
	case v.d >= l[1].d:
		l[1] = v
	}
}

// expire drops the lags older, when a stall starts, than the wait they
// would impose.
func (l *ackLags) expire(start Time) {
	for range l {
		if v := l[0]; start.Sub(v.at) <= 2*v.d {
			return
		}
		*l = ackLags{l[1]}
	}
}
