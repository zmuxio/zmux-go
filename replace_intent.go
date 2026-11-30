package zmux

import "slices"

// ReplacementOutcome is the state of one member of a ReplaceIntent.
type ReplacementOutcome uint8

const (
	// ReplacementPending means the member is still in the session, or its
	// replacement has not restored the required coverage yet.
	ReplacementPending ReplacementOutcome = iota
	// ReplacementDone means the binding drained the member for the intent, it
	// has retired and the required coverage is confirmed.
	ReplacementDone
	// ReplacementAbandoned means the member left the session otherwise (it
	// failed, the host or the peer ended it) before the binding replaced it.
	ReplacementAbandoned
)

// String returns "pending", "done" or "abandoned".
func (o ReplacementOutcome) String() string {
	switch o {
	case ReplacementPending:
		return "pending"
	case ReplacementDone:
		return "done"
	case ReplacementAbandoned:
		return "abandoned"
	}
	return "ReplacementOutcome(?)"
}

// ReplacementState is the outcome of one member of a ReplaceIntent
// (ControllerSnapshot.Replacements).
type ReplacementState struct {
	Intent string // ReplaceIntent.ID
	// Reason says why the state holds: "present", "draining",
	// "awaiting_coverage", "retired" or "gone".
	Reason string
	Member MemberID
	State  ReplacementOutcome
}

// intentsName reports whether a ReplaceIntent of rs names member id.
func intentsName(rs []ReplaceIntent, id MemberID) bool {
	return slices.ContainsFunc(rs, func(r ReplaceIntent) bool { return slices.Contains(r.Members, id) })
}

// replacementLocked is the state of member id of a ReplaceIntent in v.
func (sc *SessionControl) replacementLocked(intent string, id MemberID, v CapacitySnapshot) ReplacementState {
	r := ReplacementState{Intent: intent, Member: id}
	if i := slices.IndexFunc(v.Members, func(m MemberSnapshot) bool { return m.ID == id }); i >= 0 {
		r.Reason = "present"
		if v.Members[i].Draining {
			r.Reason = "draining"
		}
		return r
	}
	switch {
	case !sc.replaced[id]:
		r.State, r.Reason = ReplacementAbandoned, "gone"
	case v.Required&^v.Covered != 0:
		r.Reason = "awaiting_coverage"
	default:
		r.State, r.Reason = ReplacementDone, "retired"
	}
	return r
}

// replacementsLocked reports every member of the target's ReplaceIntents.
func (sc *SessionControl) replacementsLocked(v CapacitySnapshot) []ReplacementState {
	var out []ReplacementState
	for _, intent := range sc.target.Replace {
		for _, id := range intent.Members {
			out = append(out, sc.replacementLocked(intent.ID, id, v))
		}
	}
	return out
}

// intentSatisfiedLocked reports whether none of the intent's members is
// pending: the intent then takes no further part in staleness checks.
func (sc *SessionControl) intentSatisfiedLocked(intent ReplaceIntent, v CapacitySnapshot) bool {
	if len(intent.Members) == 0 {
		return false
	}
	for _, id := range intent.Members {
		if sc.replacementLocked(intent.ID, id, v).State == ReplacementPending {
			return false
		}
	}
	return true
}
