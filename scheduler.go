package zmux

import "github.com/zmuxio/zmux-go/internal/core"

// Scheduler is a scheduling policy of a multipath session. The built-in
// policies are returned by SchedulerAffinity, SchedulerSessionAffinity, SchedulerSpreadETA,
// SchedulerSpreadRoundRobin and SchedulerSpreadRateWeighted.
// Affinity, SpreadETA and SpreadRateWeighted adapt to measured service within
// eligible tiers. Round robin follows configured weights and custom policies
// follow the caller's choices. All policies retain gap repair and recovery.
type Scheduler interface {
	policy() core.Policy
}

// Validate the concrete policy before invoking any method. Embedding a
// nil Scheduler in an unrelated type also satisfies the interface.
func validScheduler(s Scheduler) bool {
	switch s.(type) {
	case nil, builtin, customPolicy:
		return true
	}
	return false
}

type builtin core.Policy

func (b builtin) policy() core.Policy { return core.Policy(b) }

// SchedulerAffinity binds each stream direction to one pipe (the default).
func SchedulerAffinity() Scheduler { return builtin(core.PolicyAffinity) }

// SchedulerSessionAffinity keeps one active pipe per tier until failure,
// removal by either endpoint or a switch requested by the application.
// Use pipe rate observations to decide when to request a switch.
func SchedulerSessionAffinity() Scheduler { return builtin(core.PolicySessionAffinity) }

// SchedulerSpreadETA estimates arrival per chunk. It spreads to a later
// pipe when the stream's ready backlog can hide the delay and receive
// credit can hold the reordering.
func SchedulerSpreadETA() Scheduler { return builtin(core.PolicySpreadETA) }

// SchedulerSpreadRoundRobin shares chunks by the pipes' weights.
func SchedulerSpreadRoundRobin() Scheduler { return builtin(core.PolicySpreadRoundRobin) }

// SchedulerSpreadRateWeighted shares chunks by weight times measured rate.
func SchedulerSpreadRateWeighted() Scheduler { return builtin(core.PolicySpreadRateWeighted) }

// Direction is a pipe direction from the local endpoint's view.
type Direction uint8

// Pipe directions.
const (
	DirectionBidirectional Direction = iota
	DirectionSendOnly
	DirectionReceiveOnly
)
