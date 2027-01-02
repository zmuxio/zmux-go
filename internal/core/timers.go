package core

import (
	"time"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// timers are the session's deadlines; every one is computed by nextTimeout.
type timers struct {
	handshake    Time
	linger       Time
	lastActivity Time     // last event that restarted the idle timer
	idleLate     Duration // how late the keep-alive of this idle period went out
	lastKeepRef  Time
	keepCut      float64 // that wait is k x (1 - keepCut), keepCut in [0, j]
	keepHas      bool
	wait         closeWait // lane coverage or, on peer close, unread data
	grace        Time      // resume grace
	// writeLost bounds the wait for the inbound side after the only
	// pipe's write side failed: records already read (a CONNECTION_CLOSE)
	// still decide the end first.
	writeLost Time
}

// deadlineSlots gathers direct owner deadlines and indexed queue minima.
// Keeping their individual values lets a same-instant dispatch recognize a
// newly due cause even when the minimum stays the same.
type deadlineSlots struct {
	pathKey                                         *Deadline[*Pipe]
	shapeKey                                        *Deadline[*pipeShape]
	handshake, linger, writeLost, laneWait, session Time
	ack, epoch, advice, prefix, backoff, redundant  Time
	ping, pick, tier, pace, quality, shape          Time
	path, lane, held, datagram, report              Time
}

func (d *deadlineSlots) next() Time {
	return min(d.handshake, d.linger, d.writeLost, d.laneWait, d.session,
		d.ack, d.epoch, d.advice, d.prefix, d.backoff, d.redundant, d.ping,
		d.pick, d.tier, d.pace, d.quality, d.shape, d.path, d.lane, d.held, d.datagram, d.report)
}

func (s *Session) deadlines(withKeys bool) deadlineSlots {
	d := deadlineSlots{
		handshake: Never, linger: Never, writeLost: Never, laneWait: Never, session: Never,
		ack: Never, epoch: Never, advice: Never, prefix: Never, backoff: Never, redundant: Never,
		ping: Never, pick: Never, tier: Never, pace: Never, quality: Never, shape: Never,
		path: Never, lane: Never, held: Never, datagram: Never, report: Never,
	}
	if s.state == StateClosed {
		return d
	}
	d.handshake, d.linger, d.writeLost = s.timers.handshake, s.timers.linger, s.timers.writeLost
	if s.drain.carriersDone {
		d.linger = s.timers.wait.deadline
	}
	if s.closeFr.waitLanes {
		d.laneWait = s.timers.wait.deadline
	}
	if !s.transportLive() {
		return d
	}
	if s.state < StateClosing {
		d.session = s.sessionTimeout()
	}
	d.lane, d.held = s.laneTimers.Next(), s.heldDeadline()
	if s.ack != nil {
		d.ack = s.ack.nextTimeout()
		d.pace = s.paceDeadline()
	}
	d.quality = min(s.qualityTimers.Next(), s.timingTimers.Next())
	if s.multipathActive() {
		s.setMultipathDeadlines(&d, withKeys)
	}
	if sh := s.shp; sh != nil {
		d.shape = sh.timers.Next()
		if withKeys {
			d.shapeKey = sh.timers.Peek()
		}
	}
	if s.dg != nil {
		d.datagram, d.report = s.dg.expiry.Next(), s.datagramReportWake()
	}
	return d
}

// NextTimeout returns the earliest owner deadline, Never when none.
func (s *Session) NextTimeout() Time {
	d := s.deadlines(false)
	return d.next()
}

// InputTimeoutDue excludes local work such as pacing, shaping and sending
// delayed ACKs. A late wake can cover several deadlines, not just the first.
func (s *Session) InputTimeoutDue(now Time) bool {
	d := s.deadlines(false)
	return d.handshake <= now && s.exchange == awaitingPeer ||
		min(d.writeLost, d.laneWait, d.path, d.lane, d.epoch, d.held) <= now ||
		d.session <= now && s.sessionInputDeadline() <= now
}

// HandleTimeout runs every timer that is due at now.
func (s *Session) HandleTimeout(now Time) {
	s.SetNow(now)
	now = s.now
	s.pickInput()
	s.handleDue(now)
	for pending := s.deadlines(true); pending.next() <= now; {
		s.handleDue(now)
		after := s.deadlines(true)
		if after == pending {
			panic("zmux: deadline did not advance")
		}
		pending = after
	}
}

// ArmHandshake starts the held handshake deadline (Config.HoldHandshake)
// at deadline, on the session's clock origin, as of now.
func (s *Session) ArmHandshake(now Time, deadline time.Time) {
	s.SetNow(now)
	if s.state < StateClosing && !s.Established() && s.timers.handshake == Never {
		s.timers.handshake = Time(deadline.Sub(s.cfg.ClockOrigin))
		s.expireHandshake()
	}
}

// Local work must finish in time even if the timer has not run yet.
func (s *Session) expireHandshake() bool {
	if s.now < s.timers.handshake {
		return false
	}
	return s.handshakeExpired()
}

func (s *Session) handshakeExpired() bool {
	if s.timers.handshake == Never {
		return false
	}
	s.timers.handshake = Never
	if s.state != StateEstablishing {
		return false
	}
	s.closeWith(&SessionError{Kind: CloseHandshakeTimeout}, nil)
	return true
}

func (s *Session) handleDue(now Time) {
	if s.state == StateClosed || s.expireHandshake() {
		return
	}
	if s.drain.carriersDone && now >= s.timers.wait.deadline {
		s.finishClose()
		return
	}
	if w := &s.timers.wait; s.closeFr.waitLanes && now >= w.deadline && now < w.limit && s.closeRecoveryPending() {
		// Reinjection or an acknowledgement restarts the inactivity interval.
		w.deadline = w.limit
		s.timers.linger = w.deadline.Add(CloseLimit)
	}
	if now >= s.timers.linger {
		if s.state == StateClosing && !s.CloseHandedOff() {
			s.EndClose()
			return
		}
		s.timers.linger = Never
		if s.closeFr.lingering && s.drain.left > 0 && now < s.timers.wait.deadline {
			s.closeCarriers()
			return
		}
		s.finishClose()
		return
	}
	if now >= s.timers.writeLost {
		err := s.writeLostErr
		s.timers.writeLost, s.writeLostErr = Never, nil
		if s.state < StateClosing {
			if s.feat.Multipath {
				s.mpOutboundFailed(0, err, nil)
			} else {
				s.closeWith(&SessionError{Kind: ClosePipesLost, Cause: err}, nil)
			}
			return
		}
	}
	if s.closeFr.waitLanes && now >= s.timers.wait.deadline {
		s.endLaneWait()
	}
	if !s.transportLive() {
		return
	}
	// The session's own deadlines end with CLOSING; the transport's run
	// on while the close waits for PIPE_ACK coverage.
	s.expireLanes(now)
	s.expireTiming(now)
	if s.state < StateClosing && !s.sessionTimers(now) {
		return
	}
	if s.ack != nil {
		s.ack.handleTimeout(now)
	}
	if s.multipathActive() {
		s.mpHandleTimeout(now)
	}
	s.expireDatagramSends(now)
	if s.shp != nil && s.shapeTimeout(now) {
		s.wakePrefix()
	}
	s.expireHeld(now)
	s.datagramReportTimeout(now)
	if s.ack != nil {
		s.paceTimeout(now)
	}
	s.expireQuality(now)
}

// sessionTimeout is the earliest deadline of the session itself (resume
// grace, idle timeout, keep-alive, the outstanding PING) before CLOSING.
func (s *Session) sessionTimeout() Time {
	t := s.sessionInputDeadline()
	if s.ping.nextTry != 0 {
		t = minT(t, s.ping.nextTry)
	}
	return t
}

func (s *Session) sessionInputDeadline() Time {
	t := Never
	if s.state == StateSuspended {
		t = minT(t, s.timers.grace)
	}
	if s.Established() && s.state != StateSuspended {
		if d := s.idleTimeout(); d > 0 {
			t = minT(t, s.idleAt(d))
		}
		if at, ok := s.keepAliveAt(); ok && s.ping.outstanding == 0 && s.timers.lastKeepRef != s.timers.lastActivity {
			t = minT(t, at)
		}
	}
	if s.ping.outstanding != 0 {
		t = minT(t, s.ping.expires)
	}
	return t
}

// sessionTimers runs the due deadlines of sessionTimeout; it reports false
// when one closed the session.
func (s *Session) sessionTimers(now Time) bool {
	if s.state == StateSuspended && s.timers.grace != Never && now >= s.timers.grace {
		// Grace expiry: CONNECTION_CLOSE on any live
		// outbound pipe, otherwise a local close.
		s.timers.grace = Never
		s.closeWith(&SessionError{Kind: CloseResumeTimeout, Cause: s.lastPipeErr()},
			&closeFrame{code: wire.ResumeTimeout})
		return false
	}
	if s.ping.nextTry != 0 && s.ping.nextTry <= now {
		s.ping.nextTry = 0
		s.wakeAllWriters()
	}
	if s.ping.outstanding != 0 && now >= s.ping.expires {
		s.pingTimedOut()
	}
	if s.Established() && s.state != StateSuspended {
		if d := s.idleTimeout(); d > 0 {
			at := s.idleAt(d)
			if probe, ok := s.keepAliveAt(); ok && probe < at && at <= now &&
				s.ping.outstanding == 0 && s.timers.lastKeepRef != s.timers.lastActivity {
				// This timer runs late. The keep-alive goes out first, and
				// its answer has the time it would have had.
				s.timers.idleLate = now.Sub(probe)
				at = s.idleAt(d)
			}
			if at != Never && now >= at {
				if s.idleSuspends() {
					s.suspend(nil)
					return true
				}
				s.idleExpired()
				return false
			}
		}
		if at, ok := s.keepAliveAt(); ok && s.ping.outstanding == 0 && now >= at &&
			s.timers.lastKeepRef != s.timers.lastActivity {
			s.timers.lastKeepRef = s.timers.lastActivity
			s.ping.keepRequest = true
			s.ping.want = true
			s.wakeAllWriters()
		}
	}
	return true
}

// idleAt is when the session has been idle for its effective idle timeout d.
func (s *Session) idleAt(d Duration) Time {
	return s.timers.lastActivity.Add(d).Add(s.timers.idleLate)
}

// noteActivity owns the keep-alive jitter draw. Reading a deadline never
// mutates the clock or consumes the session's random sequence.
func (s *Session) noteActivity(at Time) {
	if !s.Established() {
		return
	}
	tm := &s.timers
	if tm.lastActivity == at && tm.keepHas {
		return
	}
	if tm.lastActivity != at {
		s.ping.keepRequest, s.ping.keepSent = false, false
		tm.idleLate = 0
	}
	tm.lastActivity, tm.keepCut = at, 0
	tm.keepHas = s.cfg.KeepAlive > 0
	if tm.keepHas && s.cfg.ProbeJitter > 0 {
		tm.keepCut = s.cfg.ProbeJitter * s.rand().Float64()
	}
}

// KeepAlive is the keep-alive period in force, 0 when off: at most half the
// effective idle timeout, since a longer one could not keep the session open.
func (s *Session) KeepAlive() Duration {
	k := max(s.cfg.KeepAlive, 0)
	if d := s.idleTimeout(); d > 0 {
		k = min(k, d/2)
	}
	return k
}

// keepAliveAt returns when the next keep-alive falls due: each restart of
// the timer draws its wait from [k x (1 - j), k] with the period k and the
// probe jitter j.
func (s *Session) keepAliveAt() (Time, bool) {
	if s.cfg.KeepAlive <= 0 {
		return 0, false
	}
	k := s.KeepAlive()
	tm := &s.timers
	if c := tm.keepCut; c > 0 {
		k = Duration(float64(k) * (1 - c))
	}
	return tm.lastActivity.Add(k), true
}

// idleSuspends preserves the resume window across a common stall.
// Explicit stall policies keep their existing idle-timeout semantics.
func (s *Session) idleSuspends() bool {
	if !s.feat.Resume || s.mp == nil {
		return false
	}
	for _, p := range s.pipes {
		a := p.mp
		if a == nil || p.out == nil || !a.liveOut() || a.keepaliveOnly() {
			continue
		}
		_, dt := s.deadParams(a)
		if a.out == OutSuspect && a.suspHeld {
			dt = a.suspDead
		}
		if dt != 0 || p.effectiveOut() {
			return false
		}
	}
	return true
}

// idleExpired closes on the idle timeout.
func (s *Session) idleExpired() {
	e := &SessionError{Kind: CloseIdle}
	if s.feat.Acked() {
		s.closeWith(e, &closeFrame{code: wire.IdleTimeout})
		return
	}
	s.closeSilently(e, true)
}
