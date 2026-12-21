package zmux

import (
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
)

// PipeHealthState identifies a direction’s service phase.
type PipeHealthState core.HealthState

// Directional pipe service phases.
const (
	PipeHealthAbsent      = PipeHealthState(core.HealthAbsent)
	PipeHealthJoining     = PipeHealthState(core.HealthJoining)
	PipeHealthUnknown     = PipeHealthState(core.HealthUnknown)
	PipeHealthUsable      = PipeHealthState(core.HealthUsable)
	PipeHealthUnavailable = PipeHealthState(core.HealthUnavailable)
	PipeHealthDraining    = PipeHealthState(core.HealthDraining)
	PipeHealthEnded       = PipeHealthState(core.HealthEnded)
)

// PipeHealthReason identifies the cause of a directional health transition.
type PipeHealthReason core.HealthReason

// Reasons for directional health transitions.
const (
	PipeHealthAwaitAttachment  = PipeHealthReason(core.HealthAwaitAttachment)
	PipeHealthObserveJoin      = PipeHealthReason(core.HealthObserveJoin)
	PipeHealthIdle             = PipeHealthReason(core.HealthIdle)
	PipeHealthProbation        = PipeHealthReason(core.HealthProbation)
	PipeHealthRevalidate       = PipeHealthReason(core.HealthRevalidate)
	PipeHealthAckStall         = PipeHealthReason(core.HealthAckStall)
	PipeHealthWriteStall       = PipeHealthReason(core.HealthWriteStall)
	PipeHealthInboundSilence   = PipeHealthReason(core.HealthInboundSilence)
	PipeHealthCarrierError     = PipeHealthReason(core.HealthCarrierError)
	PipeHealthJoinTimeout      = PipeHealthReason(core.HealthJoinTimeout)
	PipeHealthProgress         = PipeHealthReason(core.HealthProgress)
	PipeHealthPlannedDrain     = PipeHealthReason(core.HealthPlannedDrain)
	PipeHealthSessionClosing   = PipeHealthReason(core.HealthSessionClosing)
	PipeHealthCanceled         = PipeHealthReason(core.HealthCanceled)
	PipeHealthTopologyExcluded = PipeHealthReason(core.HealthTopologyExcluded)
)

// PipeHealthProof identifies evidence committed for the current generation.
type PipeHealthProof core.HealthProof

// Evidence recorded by a direction's health generation.
const (
	PipeHealthProofNone   = PipeHealthProof(core.HealthProofNone)
	PipeHealthProofProbe  = PipeHealthProof(core.HealthProofProbe)
	PipeHealthProofRecord = PipeHealthProof(core.HealthProofRecord)
)

// DirectionHealth reports service ability and stability of one direction.
// StableSince is the start of continuous service in the current episode, when known.
type DirectionHealth struct {
	Since, StableSince time.Time
	Generation         uint64
	State              PipeHealthState
	Reason             PipeHealthReason
	CanCarry, Settled  bool
	Proof              PipeHealthProof
}

// PipeHealth is a value snapshot of both directions. Seq is the last
// transition number for this pipe, in the session's sequence space.
type PipeHealth struct {
	JoinedAt, AttachedAt time.Time
	Failure              error
	Send, Receive        DirectionHealth
	Seq                  uint64
	SinceJoin            time.Duration
	PeerAttached         bool
}

// PipeHealthChange reports a committed direction transition.
type PipeHealthChange struct {
	At            time.Time
	Err           error
	Before, After DirectionHealth
	Seq           uint64
	PipeID        PipeID
	SinceJoin     time.Duration
	Dir           Direction
	Reason        PipeHealthReason
}

// StabilityPolicy sets the continuous service hold from attachment or recovery.
// Settlement also requires proof in the current episode. Proof can arrive during
// or after the hold. Omitting HoldFor selects five seconds. Set(0) still requires proof.
type StabilityPolicy struct {
	HoldFor Change[time.Duration]
}

// Health returns the current health of both directions on p.
func (p *Pipe) Health() (PipeHealth, bool) {
	if !p.ok() {
		return PipeHealth{}, false
	}
	c := p.c
	var out PipeHealth
	var ok bool
	c.peek(func() {
		var h core.PipeHealth
		if h, ok = c.s.PipeHealth(p.id); ok {
			out = c.pipeHealth(h)
		}
	})
	return out, ok
}

func (c *Conn) pipeHealth(h core.PipeHealth) PipeHealth {
	out := PipeHealth{
		Seq: h.Seq, Send: c.clk.directionHealth(h.Send), Receive: c.clk.directionHealth(h.Receive),
		PeerAttached: h.PeerAttached, JoinedAt: c.clk.wall(h.JoinedAt),
		SinceJoin: time.Duration(c.clk.now().Sub(h.JoinedAt)), Failure: h.Failure,
	}
	if h.PeerAttached {
		out.AttachedAt = c.clk.wall(h.AttachedAt)
	}
	return out
}

func (c clock) directionHealth(h core.DirectionHealth) DirectionHealth {
	d := DirectionHealth{State: PipeHealthState(h.State), Reason: PipeHealthReason(h.Reason), CanCarry: h.CanCarry, Settled: h.Settled, Generation: h.Generation, Proof: PipeHealthProof(h.Proof)}
	if PipeHealthState(h.State) != PipeHealthAbsent {
		d.Since = c.wall(h.Since)
	}
	if h.Stable {
		d.StableSince = c.wall(h.StableSince)
	}
	return d
}

func (x PipeHealthState) String() string { return core.HealthState(x).String() }

func (x PipeHealthReason) String() string { return core.HealthReason(x).String() }

func (x PipeHealthProof) String() string { return core.HealthProof(x).String() }
