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

// gap is a number of bytes and the time a pipe took to move them.
type gap struct {
	bytes uint64
	time  Duration
}

// scale is the time n bytes take at the pace of g.
func (g gap) scale(n uint64) float64 { return float64(n) * float64(g.time) / float64(g.bytes) }

// quicker reports whether g took less time for each byte than h.
func (g gap) quicker(h gap) bool { return g.scale(h.bytes) < float64(h.time) }

// service is the pace at which a pipe moves its bytes, from the gaps
// between its acknowledgements.
type service struct {
	pace gap // no bytes: nothing shown yet
	run  gap // the gaps since the pace was last compared, none of them slow
	slow gap // the last gap if the pace does not explain it
}

// observe takes one gap of n bytes, which kept the pipe busy for between
// least and most. One slow gap may be an outage: only a second one in a row
// slows the pace, to the quicker of the two. The pace gets quicker when at
// least as many bytes, over one gap or more, surely took less time.
func (v *service) observe(n uint64, least, most, jitter Duration) {
	switch {
	case n <= packetBytes:
		return
	case v.pace.bytes == 0:
		v.pace = gap{n, least}
	case float64(least) > v.pace.scale(n)+float64(jitter):
		g := gap{n, least}
		if v.slow.bytes == 0 {
			v.slow, v.run = g, gap{}
			return
		}
		if v.slow.quicker(g) {
			g = v.slow
		}
		v.pace, v.run = g, gap{}
	default:
		v.run.bytes += n
		v.run.time += most
		if v.run.bytes >= v.pace.bytes {
			if v.run.quicker(v.pace) {
				v.pace = v.run
			}
			v.run = gap{}
		}
	}
	v.slow = gap{}
}

// proven is the time n bytes take at the pace, none while there is none.
func (v *service) proven(n uint64) Duration {
	if v.pace.bytes == 0 {
		return 0
	}
	return Duration(v.pace.scale(n))
}

// transmit is the time n bytes may take: more than twice the bytes of the
// pace may take as long as unproven.
func (v *service) transmit(n uint64, unproven Duration) Duration {
	if n > max(2*v.pace.bytes, packetBytes) {
		return max(v.proven(n), unproven)
	}
	return v.proven(n)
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

// observeService records the gap that an advance of the cumulative point
// from there ends, before it changes the stall clock or the RTT estimate.
// The peer held the acknowledgement back for held. newest is the last write
// the advance reaches, nil when the times of the writes are not known.
//
// The pipe moved nothing but these bytes since the previous advance or, had
// it been idle by then, since they can have reached the bottleneck: no
// earlier than the oldest and no later than the newest of them.
func (s *Session) observeService(p *Pipe, from uint64, newest *sample, held Duration, now Time) {
	a, ps := p.mp, &p.out.snd
	arrived := now.Add(-held)
	prev := a.arrivedAt
	a.arrivedAt = arrived
	if !a.unacked || newest == nil || !a.rtt.has {
		return
	}
	x := ps.samples.at(0)
	from = max(from, x.end-x.lead)
	if ps.cum <= from {
		return
	}
	least := arrived.Sub(max(prev, newest.sent.Add(a.rtt.min)))
	most := arrived.Sub(max(prev, x.sent.Add(a.rtt.min)))
	a.service.observe(ps.cum-from, max(least, 0), max(most, 0), s.maxAckDelay())
}

// initialPTO is the PTO before the first RTT sample.
func (s *Session) initialPTO() Duration {
	return s.ptoOf(unobservedRTT, unobservedRTT/2)
}

// transmitTime is how long n bytes may take on a. For many more than its
// pace comes from the initial estimate still holds, whatever small frames measured.
func (s *Session) transmitTime(a *attach, n uint64) Duration {
	return a.service.transmit(n, max(s.initialPTO()-s.pto(a), 0))
}

// stallCost is the longest healthy ack stall of p.
func (s *Session) stallCost(p *Pipe) Duration {
	return s.pto(p.mp) + s.transmitTime(p.mp, nextAckBytes(p))
}

// provenCost is stallCost with only the transmission time p has shown: the
// measure for comparing pipes.
func (s *Session) provenCost(p *Pipe) Duration {
	return s.pto(p.mp) + p.mp.service.proven(nextAckBytes(p))
}

func (s *Session) tSuspect(p *Pipe) Duration {
	f, _ := s.deadParams(p.mp)
	return maxD(f, MulD(s.stallCost(p), 2))
}

func (s *Session) tFail(p *Pipe) Duration {
	f, _ := s.deadParams(p.mp)
	return failLimit(s.stallCost(p), f)
}

func (s *Session) suspectFail(p *Pipe) Duration {
	a := p.mp
	f := a.suspFloor
	if !a.suspHeld {
		f, _ = s.deadParams(a)
	}
	return failLimit(s.stallCost(p), f)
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
		dt = failLimit(d, f)
		if !s.feat.Resume {
			idle := s.idleTimeout()
			if idle == 0 {
				idle = DefaultIdleTimeout
			}
			dt = maxD(dt, idle/2)
		}
	}
	return maxD(maxD(f, MulD(d, 2)), dt)
}

// lastInDead is the T_dead that bounds the silence of the last live
// inbound pipe: that of the last pipe, with the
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
		if !ol.stalled() || ol.shut {
			continue
		}
		if !ol.writing && !s.waitsFor(p, ol) {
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
		if next := m.pingNext(); next > s.now {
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
	if len(m.clock.ping) != 0 && m.pingAllowed(now) {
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
	return 333 * Millisecond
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

// checkResumed leaves SUSPENDED once an ACTIVE outbound and an OPEN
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
		if p.out != nil && p.mp.out == OutActive {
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
	// A replacement path cannot validate a sample from the lost one.
	s.pathChange()
	s.tn = tuneState{path: s.tn.path, asking: s.tn.asking, obsolete: s.tn.obsolete}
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
