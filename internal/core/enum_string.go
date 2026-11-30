// String methods of the enumerations hosts log or display.

package core

import "strconv"

// String returns the name of x, or Directions(n) for a value without one.
func (x Directions) String() string {
	switch x {
	case DirectionSend:
		return "send"
	case DirectionReceive:
		return "receive"
	case DirectionBoth:
		return "both"
	}
	return "Directions(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name of x, or HealthProof(n) for a value without one.
func (x HealthProof) String() string {
	switch x {
	case HealthProofNone:
		return "none"
	case HealthProofProbe:
		return "probe"
	case HealthProofRecord:
		return "record"
	}
	return "HealthProof(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name of x, or HealthReason(n) for a value without one.
func (x HealthReason) String() string {
	switch x {
	case HealthNone:
		return "none"
	case HealthAwaitAttachment:
		return "await_attachment"
	case HealthObserveJoin:
		return "observe_join"
	case HealthIdle:
		return "idle"
	case HealthProbation:
		return "probation"
	case HealthRevalidate:
		return "revalidating"
	case HealthAckStall:
		return "ack_stalled"
	case HealthWriteStall:
		return "write_stalled"
	case HealthInboundSilence:
		return "inbound_silent"
	case HealthCarrierError:
		return "carrier_error"
	case HealthJoinTimeout:
		return "join_timeout"
	case HealthProgress:
		return "recovered"
	case HealthPlannedDrain:
		return "planned_drain"
	case HealthSessionClosing:
		return "session_closed"
	case HealthCanceled:
		return "policy_cancelled"
	case HealthTopologyExcluded:
		return "topology_excluded"
	}
	return "HealthReason(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name of x, or HealthState(n) for a value without one.
func (x HealthState) String() string {
	switch x {
	case HealthAbsent:
		return "absent"
	case HealthJoining:
		return "joining"
	case HealthUnknown:
		return "unknown"
	case HealthUsable:
		return "usable"
	case HealthUnavailable:
		return "unavailable"
	case HealthDraining:
		return "draining"
	case HealthEnded:
		return "ended"
	}
	return "HealthState(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name of x, or LoadEvidence(n) for a value without one.
func (x LoadEvidence) String() string {
	switch x {
	case LoadUnknown:
		return "unknown"
	case LoadApplicationLimited:
		return "application_limited"
	case LoadCreditLimited:
		return "credit_limited"
	case LoadLocallyLimited:
		return "locally_limited"
	case LoadBacklogged:
		return "backlogged"
	}
	return "LoadEvidence(" + strconv.FormatUint(uint64(x), 10) + ")"
}
