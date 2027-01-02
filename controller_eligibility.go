package zmux

import (
	"errors"
	"fmt"
	"net"
	"slices"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
)

// ErrEligibilityOrder indicates an older generation or a repeated or older
// sequence in the current eligibility generation.
var ErrEligibilityOrder = errors.New("zmux: stale eligibility generation or sequence")

// ErrCandidateDegraded indicates that a directional qualification blocks an
// ordinary start. Hard recovery may still try the candidate.
var ErrCandidateDegraded = errors.New("zmux: candidate direction degraded")

// errReplan ends a pass whose plan no longer holds: candidate eligibility or
// the hand a member is in changed since it was made.
var errReplan = errors.New("zmux: the plan changed during selection")

// CandidateEligibility is a host assessment of a candidate in one local direction.
type CandidateEligibility uint8

// Directional eligibility states.
const (
	EligibilityUnknown CandidateEligibility = iota
	EligibilityHealthy
	EligibilityDegraded
)

// CandidateQualification ties a directional assessment to current evidence
// from an attachment of the named registered candidate. Direction must be
// Send or Receive and must match the reference's local direction. Both local
// measurements and admitted peer reports may be used. Unknown may have an empty Reference.
type CandidateQualification struct {
	Candidate CandidateID
	Direction Directions
	State     CandidateEligibility
	Reference QualityReference
	// RetryAt is an absolute ordinary retry time and is only valid for
	// EligibilityDegraded. Zero uses the evidence lifetime for this assessment.
	// Once accepted, a retry time can outlive the attachment and its evidence.
	RetryAt time.Time
}

// EligibilityUpdate replaces all qualifications on this controller binding.
// Omitted and Unknown entries clear evidence-based degradation but preserve
// an accepted retry time. A Healthy entry clears both for its direction.
//
// Generation is a nonzero, caller-assigned network generation. It may advance
// to clear earlier facts, including retry times, and restart Sequence at any
// positive value. Within a generation, Sequence must strictly increase.
type EligibilityUpdate struct {
	Generation, Sequence uint64
	Qualifications       []CandidateQualification
}

type eligibilityStamp struct {
	generation, sequence uint64
}

type eligibilityKey struct {
	candidate CandidateID
	direction Directions
}

type candidateEligibilityState struct {
	stamp    eligibilityStamp
	degraded map[eligibilityKey]directionDegradation
}

type directionDegradation struct {
	reference QualityReference
	retry     directionalRetry
}

type eligibilityScope struct {
	policy, authorization uint64
}

type directionalRetry struct {
	at    time.Time
	scope eligibilityScope
}

func (r directionalRetry) active(scope eligibilityScope, now time.Time) bool {
	return !r.at.IsZero() && now.Before(r.at) && r.scope == scope
}

func (sc *SessionControl) eligibilityScopeLocked() eligibilityScope {
	return eligibilityScope{sc.c.s.SessionPolicy().Revision, sc.c.s.AuthGeneration()}
}

// SetCandidateEligibility validates and publishes one eligibility snapshot
// atomically. ErrInvalidConfig indicates an invalid entry or duplicate key,
// ErrEligibilityOrder indicates a late update, and a StaleReferenceError names
// an invalid evidence reference. A rejected update leaves the previous facts
// and sequence unchanged. Accepted facts belong to this binding, including
// across target updates. A new binding starts empty. An accepted retry time
// remains in force until it is reached, cleared by current Healthy evidence,
// or invalidated by a new network generation, policy revision or Join
// authorization generation. Accepting or changing it requires current
// evidence on an attached direction.
//
// A degraded direction blocks ordinary starts for quotas that need it. Hard
// recovery gives other eligible candidates preference and may still use a
// degraded candidate for coverage. Updates are checked before an opener
// starts. Work that has already started follows the existing attempt and
// replacement rules. Use SetTarget, with a ReplaceIntent when appropriate,
// to request a change to existing membership.
func (sc *SessionControl) SetCandidateEligibility(update EligibilityUpdate) error {
	if sc == nil || sc.c == nil {
		return net.ErrClosed
	}
	return lockedError(sc.c, func() error {
		if sc.c.control != sc {
			return ErrStaleBinding
		}
		if sc.ctx.Err() != nil || sc.c.s.State() >= core.StateClosing {
			return net.ErrClosed
		}
		stamp := sc.eligibility.stamp
		switch {
		case update.Generation == 0 || update.Sequence == 0:
			return configError("EligibilityUpdate generation %d, sequence %d: both start at 1", update.Generation, update.Sequence)
		case update.Generation < stamp.generation ||
			update.Generation == stamp.generation && update.Sequence <= stamp.sequence:
			return ErrEligibilityOrder
		}
		now := sc.c.clk.source().Now()
		scope := sc.eligibilityScopeLocked()
		facts := make(map[eligibilityKey]directionDegradation)
		if update.Generation == stamp.generation {
			for key, fact := range sc.eligibility.degraded {
				if fact.retry.active(scope, now) {
					facts[key] = directionDegradation{retry: fact.retry}
				}
			}
		}
		for i, q := range update.Qualifications {
			candidate := sc.ctl.candidate(q.Candidate)
			problem := ""
			switch {
			case candidate.ID == "":
				problem = "the candidate is not registered"
			case q.Direction != Send && q.Direction != Receive:
				problem = "the direction must be Send or Receive"
			case candidateDirections(candidate)&q.Direction == 0:
				problem = "the candidate's layout lacks the direction"
			case q.State > EligibilityDegraded:
				problem = "unknown state"
			case q.State != EligibilityDegraded && !q.RetryAt.IsZero():
				problem = "RetryAt needs EligibilityDegraded"
			case slices.ContainsFunc(update.Qualifications[:i], func(previous CandidateQualification) bool {
				return previous.Candidate == q.Candidate && previous.Direction == q.Direction
			}):
				problem = "the candidate and direction appear twice"
			}
			if problem != "" {
				return configError("EligibilityUpdate.Qualifications[%d], candidate %q: %s", i, q.Candidate, problem)
			}
			if (q.State != EligibilityUnknown || q.Reference != (QualityReference{})) &&
				!sc.validQualificationLocked(q.Candidate, q.Direction, q.Reference, now) {
				return &StaleReferenceError{q.Reference, fmt.Sprintf("Qualifications[%d].Reference", i)}
			}
			key := eligibilityKey{q.Candidate, q.Direction}
			switch q.State {
			case EligibilityUnknown:
				// Keep any retry carried over from this generation.
			case EligibilityHealthy:
				delete(facts, key)
			case EligibilityDegraded:
				switch {
				case q.RetryAt.IsZero():
					facts[key] = directionDegradation{reference: q.Reference, retry: facts[key].retry}
				case q.RetryAt.After(now):
					facts[key] = directionDegradation{retry: directionalRetry{at: q.RetryAt, scope: scope}}
				default:
					delete(facts, key)
				}
			}
		}
		sc.eligibility = candidateEligibilityState{
			stamp: eligibilityStamp{update.Generation, update.Sequence}, degraded: facts,
		}
		sc.c.s.NotifyCapacity()
		return nil
	})
}

func (sc *SessionControl) validQualificationLocked(id CandidateID, direction Directions, ref QualityReference, now time.Time) bool {
	if ref.binding == nil || ref.binding.direction != direction ||
		!sc.validQualityReferenceLocked(ref, now) {
		return false
	}
	member := sc.c.s.CandidateIdentity(core.MemberID(ref.binding.member))
	if member == nil || CandidateID(member.Candidate) != id {
		return false
	}
	h, ok := sc.c.s.PipeHealth(uint64(ref.binding.pipe))
	if !ok || !h.PeerAttached {
		return false
	}
	health := h.Send.State
	if direction == Receive {
		health = h.Receive.State
	}
	return health != core.HealthAbsent && health != core.HealthJoining && health != core.HealthEnded
}

func (sc *SessionControl) directionDegradationUntilLocked(key eligibilityKey, fact directionDegradation, scope eligibilityScope, now time.Time) time.Time {
	var until time.Time
	if fact.retry.active(scope, now) {
		until = fact.retry.at
	}
	if fact.reference.until.After(until) && sc.validQualificationLocked(key.candidate, key.direction, fact.reference, now) {
		until = fact.reference.until
	}
	return until
}

// degradationUntilLocked returns the first possible expiry among blocked
// directions.
func (sc *SessionControl) degradationUntilLocked(id CandidateID, directions Directions, now time.Time) time.Time {
	if directions == 0 || len(sc.eligibility.degraded) == 0 {
		return time.Time{}
	}
	scope := sc.eligibilityScopeLocked()
	var until time.Time
	for _, direction := range [...]Directions{Send, Receive} {
		if direction&directions == 0 {
			continue
		}
		key := eligibilityKey{id, direction}
		if fact, ok := sc.eligibility.degraded[key]; ok {
			until = earliest(until, sc.directionDegradationUntilLocked(key, fact, scope, now))
		}
	}
	return until
}

func (sc *SessionControl) eligibilityExpiryLocked(now time.Time) time.Time {
	scope := sc.eligibilityScopeLocked()
	var next time.Time
	for key, fact := range sc.eligibility.degraded {
		next = earliest(next, sc.directionDegradationUntilLocked(key, fact, scope, now))
	}
	return next
}

// degradedCandidatesLocked is the set of candidates with a needed
// direction degraded; recovery ranks them after the others of their stage
// and tier.
func (sc *SessionControl) degradedCandidatesLocked(candidates []Candidate, need Directions) map[CandidateID]bool {
	if len(sc.eligibility.degraded) == 0 {
		return nil
	}
	now := sc.c.clk.source().Now()
	var set map[CandidateID]bool
	for _, c := range candidates {
		if !sc.degradationUntilLocked(c.ID, candidateDirections(c)&need, now).IsZero() {
			if set == nil {
				set = make(map[CandidateID]bool)
			}
			set[c.ID] = true
		}
	}
	return set
}
