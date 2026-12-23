package core

// Liveness are the session's liveness settings: the keep-alive period
// (0: off) and the failure detection and probes of the path
// layer, with the values of Config.
type Liveness struct {
	KeepAlive     Duration
	SuspectFloor  Duration
	DeadTimeout   Duration // 0: derived; <0: stall-based failure off
	StandbyProbe  Duration // 0: off
	ProbeInterval Duration // 0: off; <0: ProbeAuto
	ProbeJitter   float64
}

// ProbeAuto as Liveness.ProbeInterval is half the effective idle timeout,
// 15 s without one (autoProbe).
const ProbeAuto Duration = -1

// PipeLiveness are a pipe's own liveness settings; a zero field is the
// session's (a zero DeadTimeout: off on a carrier that reports its own
// failure), a negative DeadTimeout turns stall-based failure off, a
// negative ProbeInterval turns the pipe's idle probes off
// and a negative ProbeJitter is a jitter of 0.
type PipeLiveness struct {
	SuspectFloor  Duration
	DeadTimeout   Duration
	ProbeInterval Duration
	ProbeJitter   float64
}

// Liveness returns c's liveness settings.
func (c *sessionSettings) Liveness() Liveness {
	return Liveness{KeepAlive: c.KeepAlive, SuspectFloor: c.SuspectFloor, DeadTimeout: c.DeadTimeout,
		StandbyProbe: c.StandbyProbe, ProbeInterval: c.ProbeInterval, ProbeJitter: c.ProbeJitter}
}

// SetLiveness replaces c's liveness settings.
func (c *sessionSettings) SetLiveness(l Liveness) {
	c.KeepAlive, c.SuspectFloor, c.DeadTimeout = l.KeepAlive, l.SuspectFloor, l.DeadTimeout
	c.StandbyProbe, c.ProbeInterval, c.ProbeJitter = l.StandbyProbe, l.ProbeInterval, l.ProbeJitter
}

// Liveness returns the session's liveness settings.
func (s *Session) Liveness() Liveness { return s.cfg.Liveness() }

// SetLiveness replaces the session's liveness settings while it runs.
// Every deadline is computed from them anew (NextTimeout): the keep-alive
// period, still capped at half the idle timeout, the probe interval and
// the suspicion floor apply at once, a jitter from the next draw, and the
// DeadTimeout to pipes that turn suspect from now on; a pipe already
// suspect keeps the SuspectFloor and DeadTimeout it turned suspect under.
// Pipes joined later have the new settings, as every pipe without its own.
func (s *Session) SetLiveness(l Liveness) {
	s.cfg.SetLiveness(l)
	s.noteActivity(s.timers.lastActivity)
	s.refreshPathTopology()
	s.wakeAllWriters()
}

// RaiseIncomingStreams raises the peer stream targets together. A finite
// budget must cover both increases before either limit changes.
func (s *Session) RaiseIncomingStreams(bidi, uni uint64) bool {
	if s.ga.sent || s.state >= StateClosing {
		return true
	}
	targets := [2]uint64{bidi, uni}
	var extra [2]uint64
	for t, n := range targets {
		r := &s.rem[t]
		if n > r.target {
			extra[t] = n - r.granted()
		}
	}
	total := extra[0] + extra[1]
	granted, paid, _ := s.grantSlots(total, total)
	if granted != total {
		return false
	}
	wake := false
	for t, n := range targets {
		r := &s.rem[t]
		if n <= r.target {
			continue
		}
		r.target = n
		if paid {
			r.slots += extra[t]
		}
		if paid || !r.staged {
			r.floor = n
		}
		if !r.staged {
			r.initial, r.activating = n, false
			wake = s.queuePeerStreamCredit(t) || wake
		}
	}
	if total != 0 {
		s.receiveCapacityChanged()
	}
	if wake {
		s.wakeAllWriters()
	}
	return true
}

// maxStreamCount is the largest MAX_STREAMS value (2^60).
const maxStreamCount = 1 << 60
