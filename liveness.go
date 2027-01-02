package zmux

import (
	"fmt"
	"net"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
)

// Liveness are the settings that judge whether a session and its pipes are
// alive: Config.Scheduling.Liveness, and Conn.Tuning().SetLiveness while the session runs. The
// zero value of each field is its default and a negative value its off
// setting where it has one; other values outside a field's range are
// invalid (ErrInvalidConfig).
type Liveness struct {
	// KeepAlivePeriod sends a QX_PING when the session has had no activity
	// this long. Zero is 15 s (DefaultKeepAlivePeriod); a negative value
	// turns keep-alive off; otherwise at least 1 s. The period in effect is
	// capped at half the effective idle timeout, and each wait is drawn
	// from [k x (1 - j), k] with j the ProbeJitter. A lost keep-alive
	// can be retried once on another path. With resume and default stall
	// deadlines, idle expiry without effective outbound coverage starts
	// suspension. Otherwise idle expiry closes the session.
	KeepAlivePeriod time.Duration
	// SuspectFloor is the least time before a pipe without
	// acknowledgements turns suspect. Zero is 250 ms; otherwise at least
	// 50 ms.
	SuspectFloor time.Duration
	// DeadTimeout is how long a stalled pipe may receive nothing before it
	// fails while no other pipe has shown that it still delivers, counted
	// from the later of the start of the stall and the last input on that
	// pipe. Zero is derived from the round trip, the service and the idle
	// timeout, at least half of the latter (15 s if it is off). A positive
	// value replaces only that default: the time in force is never below
	// SuspectFloor or twice the longest wait for an acknowledgement that is
	// normal for the pipe at present. While another pipe works, a suspect
	// pipe fails sooner, after eight times that wait, at least 2 s, without
	// input; after an outage it gets extra time to recover, at most
	// DeadTimeout from the start of the stall. Input keeps it that long too,
	// and from then on until the peer knows that another pipe delivers.
	// PipeDiagnostics.FailsAt shows the result. A positive value must be at least 1 s; any larger one is safe.
	// A negative value turns stall-based failure off: a stalled pipe still
	// turns suspect, is avoided by the scheduler, has its data reinjected
	// and is probed, but only its carrier's error or end, its drain deadline
	// or its removal fail it (and the inbound silence of a receive-only pipe
	// that is not the last one). A pipe whose carrier reports its own
	// failure (adapter.FailureReporter, such as StreamPipe) has it off
	// unless its own PipeLiveness.DeadTimeout is set.
	DeadTimeout time.Duration
	// StandbyProbe is the probe interval of standby pipes and of pipes of
	// a less-preferred tier while the session carries traffic. Zero is
	// 1 s; a negative value turns these probes off (such pipes are then
	// probed at ProbeInterval); otherwise at least 1 s.
	StandbyProbe time.Duration
	// ProbeInterval is the probe interval k of idle pipe pairs, measured
	// to the carrier. Zero is half the effective idle timeout
	// (SessionInfo.IdleTimeout), 15 s with the default one and without
	// any, so that a longer idle timeout agreed by both ends also makes
	// the probes of an idle session rarer; a negative value turns these idle
	// probes off, which leaves answer and suspicion probes, the standby
	// probes and the probes of pipes without an outbound direction at the
	// peer; otherwise at least 1 s. Without them the peer keeps a pipe on
	// which only this end still gets through, for as long as this end does
	// nothing but acknowledge on the others.
	ProbeInterval time.Duration
	// ProbeJitter is the probe jitter j, below 1: each probe waits a
	// uniform draw from [k x (1 - j), k], the first one of pipe 0 from
	// [0, k]. Zero is 0.25 (DefaultProbeJitter); a negative value is a
	// jitter of 0, the fixed schedule.
	ProbeJitter float64
}

// core validates l and resolves it for the core, zero fields to the
// defaults.
func (l *Liveness) core() (core.Liveness, error) { return l.coreAt("Liveness") }
func (l *Liveness) coreAt(path string) (core.Liveness, error) {
	d := core.DefaultConfig()
	cl := d.Liveness()
	switch {
	case l.KeepAlivePeriod < 0:
		cl.KeepAlive = 0
	case l.KeepAlivePeriod > 0 && l.KeepAlivePeriod < time.Second:
		return cl, fmt.Errorf("%w: %s.KeepAlivePeriod=%v, use zero, a negative duration or at least 1 s", ErrInvalidConfig, path, l.KeepAlivePeriod)
	case l.KeepAlivePeriod > 0:
		cl.KeepAlive = core.Duration(l.KeepAlivePeriod)
	}
	pl := PipeLiveness{SuspectFloor: l.SuspectFloor, DeadTimeout: l.DeadTimeout, ProbeInterval: l.ProbeInterval, ProbeJitter: l.ProbeJitter}
	p, err := pl.coreAt(path)
	if err != nil {
		return cl, err
	}
	if p.SuspectFloor != 0 {
		cl.SuspectFloor = p.SuspectFloor
	}
	if p.DeadTimeout != 0 {
		cl.DeadTimeout = p.DeadTimeout
	}
	if err := checkProbeInterval(l.StandbyProbe, path+".StandbyProbe"); err != nil {
		return cl, err
	}
	switch {
	case l.StandbyProbe < 0:
		cl.StandbyProbe = 0
	case l.StandbyProbe > 0:
		cl.StandbyProbe = core.Duration(l.StandbyProbe)
	}
	switch {
	case p.ProbeInterval < 0:
		cl.ProbeInterval = 0
	case p.ProbeInterval > 0:
		cl.ProbeInterval = p.ProbeInterval
	}
	switch {
	case p.ProbeJitter < 0:
		cl.ProbeJitter = 0
	case p.ProbeJitter > 0:
		cl.ProbeJitter = p.ProbeJitter
	}
	return cl, nil
}

// Liveness returns the session's liveness settings in effect, resolved:
// defaults are filled in, a setting that is off is negative (a jitter of
// 0 and a DeadTimeout that is off included), and a derived DeadTimeout is
// zero, so that SetLiveness with the result changes nothing.
// Conn.Info().KeepAlivePeriod is the keep-alive period after its cap.
func (view Tuning) Liveness() Liveness {
	c := view.c
	if !c.ok() {
		return Liveness{}
	}
	var cl core.Liveness
	c.locked(func() { cl = c.s.Liveness() })
	off := func(d core.Duration) time.Duration {
		if d == 0 {
			return -1
		}
		return time.Duration(d)
	}
	j := cl.ProbeJitter
	if j == 0 {
		j = -1
	}
	probe := off(cl.ProbeInterval)
	if cl.ProbeInterval == core.ProbeAuto {
		probe = 0
	}
	return Liveness{KeepAlivePeriod: off(cl.KeepAlive), SuspectFloor: time.Duration(cl.SuspectFloor),
		DeadTimeout: time.Duration(cl.DeadTimeout), StandbyProbe: off(cl.StandbyProbe),
		ProbeInterval: probe, ProbeJitter: j}
}

// SetLiveness replaces the session's liveness settings as a whole, under
// the rules of Liveness: zero fields are the defaults, not the values the
// session was started with, and an invalid l is an ErrInvalidConfig error
// that changes nothing. The timers are rearmed at once: the keep-alive
// period (still capped at half the effective idle timeout), the probe
// intervals and the suspicion floor apply to the waits in progress, a
// jitter from the next draw, and the DeadTimeout to pipes that turn
// suspect from then on; a pipe already suspect keeps the SuspectFloor and
// DeadTimeout it turned suspect under. A pipe's own settings
// (PipeOptions.Liveness, PipeUpdate.Liveness) keep winning; every other
// pipe, and those joined later, follow the new values. Nothing is sent.
func (view Tuning) SetLiveness(l Liveness) error {
	c := view.c
	if !c.ok() {
		return net.ErrClosed
	}
	cl, err := l.core()
	if err != nil {
		return err
	}
	return lockedError(c, func() error {
		c.s.SetLiveness(cl)
		return nil
	})
}

// PipeLiveness holds the Liveness fields that can be set for one pipe
// with PipeOptions.Liveness or PipeUpdate.Liveness. A zero field follows
// the session's liveness settings.
type PipeLiveness struct {
	// SuspectFloor is at least 50 ms.
	SuspectFloor time.Duration
	// DeadTimeout is at least 1 s; a negative value turns stall-based
	// failure of the pipe off, as for Liveness.DeadTimeout. Zero follows
	// the carrier (off when it reports its own failure, adapter.FailureReporter),
	// else the session's; a nonzero value overrides both.
	DeadTimeout time.Duration
	// ProbeInterval is the probe interval of the pipe while it is idle,
	// measured to the carrier: with a shaping delay of up to H, probes wait
	// k_eff = max(1 s, k - H). A negative value turns the pipe's idle
	// probes off; otherwise at least 1 s. On a pipe without an outbound
	// direction at the peer at most 15 s takes effect, and the probes stay.
	ProbeInterval time.Duration
	// ProbeJitter is below 1; a negative value is a jitter of 0.
	ProbeJitter float64
}

func (l PipeLiveness) withOverride(override PipeLiveness) PipeLiveness {
	if override.SuspectFloor != 0 {
		l.SuspectFloor = override.SuspectFloor
	}
	if override.DeadTimeout != 0 {
		l.DeadTimeout = override.DeadTimeout
	}
	if override.ProbeInterval != 0 {
		l.ProbeInterval = override.ProbeInterval
	}
	if override.ProbeJitter != 0 {
		l.ProbeJitter = override.ProbeJitter
	}
	return l
}

// core validates l and resolves it for the core: 0 the session's, a
// negative interval or DeadTimeout off (-1), a negative jitter 0.
func (l PipeLiveness) core() (core.PipeLiveness, error) { return l.coreAt("PipeLiveness") }
func (l PipeLiveness) coreAt(path string) (core.PipeLiveness, error) {
	var cl core.PipeLiveness
	if l.SuspectFloor != 0 && l.SuspectFloor < 50*time.Millisecond {
		return cl, fmt.Errorf("%w: %s.SuspectFloor=%v, use zero or at least 50 ms", ErrInvalidConfig, path, l.SuspectFloor)
	}
	if err := checkProbeInterval(l.DeadTimeout, path+".DeadTimeout"); err != nil {
		return cl, err
	}
	if err := checkProbeInterval(l.ProbeInterval, path+".ProbeInterval"); err != nil {
		return cl, err
	}
	if err := checkProbeJitter(l.ProbeJitter, path+".ProbeJitter"); err != nil {
		return cl, err
	}
	cl.SuspectFloor, cl.DeadTimeout = core.Duration(l.SuspectFloor), core.Duration(max(l.DeadTimeout, -1))
	cl.ProbeInterval = core.Duration(max(l.ProbeInterval, -1))
	cl.ProbeJitter = max(l.ProbeJitter, -1)
	return cl, nil
}

// RaiseIncomingStreams raises the number of bidirectional and of
// unidirectional streams the peer may have open (MaxIncomingStreams,
// MaxIncomingUniStreams) to bidi and uni while the session runs, and
// sends the credit as MAX_STREAMS. The credit only grows: a
// value at or below the current one leaves that type as it is, so 0
// raises nothing. While the unidirectional credit is still staged
// (MaxIncomingUniStreams zero), uni raises the value the first
// AcceptUni or HandleUniStreams moves it to. After GOAWAY no credit is sent. A negative
// value, one above MaxStreamCredit or a raise that the listener's memory
// budget cannot cover returns ErrInvalidConfig and changes neither limit.
func (view Tuning) RaiseIncomingStreams(bidi, uni int64) error {
	c := view.c
	if !c.ok() {
		return net.ErrClosed
	}
	if bidi < 0 || uni < 0 || bidi > MaxStreamCredit || uni > MaxStreamCredit {
		return fmt.Errorf("%w: RaiseIncomingStreams %d, %d outside [0, MaxStreamCredit]", ErrInvalidConfig, bidi, uni)
	}
	return lockedError(c, func() error {
		if !c.s.RaiseIncomingStreams(uint64(bidi), uint64(uni)) {
			return fmt.Errorf("%w: cannot reserve more incoming streams", ErrInvalidConfig)
		}
		return nil
	})
}

// PipePathQualityReason is the evidence for EventPipePathQuality.
//
// Assign the same nonzero PipeOptions.FateGroup to connections sharing a
// path, including replacements. Subscribe with Conn.HandleEvents, Conn.NextEvent
// or a tracer. Quality advice alone does not declare a pipe dead.
//
// A healthy sibling or a local stall suggests replacing this connection.
// When all observed siblings deteriorate, let ETA shift traffic away or
// set SendStandby if another path is healthy. Wait for more evidence on
// Unknown. On Restored, cancel pending replacement and clear any standby
// override made for this episode.
type PipePathQualityReason uint8

const (
	// PipePathQualityUnknown lacks enough current evidence to classify the episode.
	PipePathQualityUnknown = PipePathQualityReason(core.PathQualityUnknown)
	// PipePathQualityHealthySibling found a recently healthy outbound sibling in the same fate group.
	PipePathQualityHealthySibling = PipePathQualityReason(core.PathQualityHealthySibling)
	// PipePathQualityLocalStall found a write stall or sustained queue on this connection with no observed RTT rise.
	PipePathQualityLocalStall = PipePathQualityReason(core.PathQualityLocalStall)
	// PipePathQualityShared found that all observed outbound siblings in the fate group are deteriorating.
	PipePathQualityShared = PipePathQualityReason(core.PathQualityShared)
	// PipePathQualityRestored reports that recent measurements cleared the deterioration.
	PipePathQualityRestored = PipePathQualityReason(core.PathQualityRestored)
)

// Validate checks the liveness settings of a proposed carrier.
func (l PipeLiveness) Validate() error {
	_, err := l.core()
	return err
}
