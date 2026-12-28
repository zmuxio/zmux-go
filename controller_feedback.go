package zmux

import (
	"time"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go/internal/core"
)

type memberFeedback struct {
	window       time.Time
	windowLength time.Duration
	risk         time.Time
	key          CarrierCacheKey
	expected     Directions
	stable       bool
	failedRound  bool
}

// observeAttemptLocked charges a finished attempt to key, the key it was
// admitted under, whatever the candidate's current key is.
func (sc *SessionControl) observeAttemptLocked(a AttemptSnapshot, key CarrierCacheKey, peerRetry time.Duration) {
	if !sc.ctl.candidates().registered(a.Candidate) {
		return
	}
	journal := sc.provisionalLocked()
	if a.Result.Attribution == AttributionCarrier {
		_ = sc.ctl.cache.applyFeedback(key, CacheFailed, CarrierObservation{}, cacheFeedback{retry: peerRetry, settledHandshake: a.HandshakeSucceeded, journal: journal})
	}
	// Pacing is independent of attribution: every started recovery that
	// failed schedules the next one while the session still lacks a pipe.
	if a.Cause == AttemptRecovery && !a.Started.IsZero() && recoveryFailed(a.Result.Reason) {
		if sc.c.control == sc {
			sc.updateRecoveryLocked()
		}
		sc.ctl.cache.advanceRecovery(key, journal)
	}
	if a.Result.Reason == ReasonConfirmed {
		sc.ctl.cache.confirmRecovery(key)
		// A superseded binding's confirmation on the same cache still ends the
		// current binding's outage, whose journal the takeover carried.
		if owner := sc.c.control; owner != nil && owner.ctl.cache == sc.ctl.cache {
			owner.connectivityLocked()
		}
		if sc.c.control != sc {
			return
		}
		for _, m := range sc.c.s.Members(nil) {
			if MemberID(m.ID) == a.Member {
				sc.trackMemberLocked(a.Member, a.Candidate, Directions(m.Expected), Directions(m.Covered), Directions(m.Stable))
				break
			}
		}
		sc.commitAffinityLocked()
	}
}

// recoveryFailed reports whether a terminal reason leaves the need unmet
// because the attempt itself did not deliver.
func recoveryFailed(r AttemptReason) bool {
	switch r {
	case ReasonConfirmed, ReasonNoLongerNeeded, ReasonCancelled, ReasonSessionClosed:
		return false
	case ReasonDialFailed, ReasonHookFailed, ReasonDeadline, ReasonJoinRefused, ReasonConfirmationFailed:
		return true
	}
	return true
}

// trackMemberLocked starts the feedback of a confirmed member. Its key is
// the member's attribution, recorded now from the candidate's current key
// if the member has none.
func (sc *SessionControl) trackMemberLocked(id MemberID, candidate CandidateID, expected, covered, stable Directions) {
	c := sc.ctl.candidate(candidate)
	if c.ID == "" {
		return
	}
	key := candKey(c.CacheKey, c)
	if m := sc.c.s.CandidateIdentity(core.MemberID(id)); m != nil {
		if m.AttributionLayout == "" {
			c.recordAttribution(m)
		}
		key, _ = attributionKey(m)
	}
	params := sc.ctl.cache.config()
	if sc.feedback == nil {
		sc.feedback = make(map[MemberID]*memberFeedback)
	}
	now := sc.c.clk.source().Now()
	if old := sc.feedback[id]; old != nil && old.stable {
		sc.ctl.cache.observeHealthyMember(old, now, false)
	}
	f := &memberFeedback{key: key, expected: expected,
		window: now.Add(params.dropWindow), windowLength: params.dropWindow, stable: stable == expected && covered == expected}
	sc.feedback[id] = f
	if f.stable {
		sc.ctl.cache.observeHealthyMember(f, now, true)
	}
	sc.armFeedbackLocked()
}

// adoptMemberLocked starts the feedback of a member this binding did not
// open, if it has none yet. An outage that began before is not charged: only
// a fault after the member's recovery counts.
func (sc *SessionControl) adoptMemberLocked(m core.MemberSnapshot) {
	if id := MemberID(m.ID); sc.feedback[id] == nil {
		sc.trackMemberLocked(id, CandidateID(m.Candidate), Directions(m.Expected), Directions(m.Covered), Directions(m.Stable))
		if f := sc.feedback[id]; f != nil {
			f.failedRound = !m.Complete
		}
	}
}

func (sc *SessionControl) observeMembersLocked(edges []core.MemberHealthChange) {
	for _, edge := range edges {
		f := sc.feedback[MemberID(edge.ID)]
		if f == nil {
			continue
		}
		at := sc.c.clk.wall(edge.At)
		sc.advanceFeedback(f, at)
		stable := !edge.Failed && !edge.Retired && Directions(edge.Stable) == f.expected && Directions(edge.Covered) == f.expected
		if f.stable && !stable {
			sc.ctl.cache.observeHealthyMember(f, at, false)
			sc.closeRisk(f, at)
		}
		if edge.Failed && !f.failedRound {
			f.failedRound = true
			outcome := CacheLateDrop
			if !f.window.IsZero() {
				outcome = CacheShortDrop
				f.window = time.Time{}
			}
			// A drop stays retractable until the session regains a pipe
			// without an outage in between.
			if sc.onset == nil {
				sc.onset = newOutageJournal(sc.ctl.cache)
			}
			_ = sc.ctl.cache.applyFeedback(f.key, outcome, CarrierObservation{At: at}, cacheFeedback{fault: edge.PhysicalFault, journal: sc.onset})
		}
		if !f.stable && stable {
			if f.window.IsZero() {
				f.risk = at
			}
			sc.ctl.cache.observeHealthyMember(f, at, true)
			sc.connectivityLocked()
		}
		if stable {
			f.failedRound = false
		}
		f.stable = stable
		if edge.Retired {
			delete(sc.feedback, MemberID(edge.ID))
		}
	}
	if sc.c.control == sc {
		// Coverage changes reach the owner through this hook. A pipe that
		// carries again ends the outage as a success.
		if sc.outageLocked() {
			sc.enterOutageLocked()
		} else if sc.inOutage {
			sc.connectivityLocked()
		}
	}
	if len(edges) != 0 {
		sc.armFeedbackLocked()
		sc.commitAffinityLocked()
	}
}

func (sc *SessionControl) advanceFeedback(f *memberFeedback, now time.Time) {
	if !f.window.IsZero() && !now.Before(f.window) {
		if f.stable {
			_ = sc.ctl.cache.update(f.key, CacheSurvived, CarrierObservation{At: f.window, Duration: f.windowLength})
			f.risk = f.window
		}
		f.window = time.Time{}
	}
}

func (sc *SessionControl) closeRisk(f *memberFeedback, at time.Time) {
	if !f.risk.IsZero() && at.After(f.risk) {
		_ = sc.ctl.cache.update(f.key, CacheLifetime, CarrierObservation{At: at, Duration: at.Sub(f.risk)})
	}
	f.risk = time.Time{}
}

func (sc *SessionControl) armFeedbackLocked() {
	var next time.Time
	for _, f := range sc.feedback {
		next = earliest(next, f.window)
	}
	if next.IsZero() {
		if sc.feedbackTimer != nil {
			sc.feedbackTimer.Stop()
		}
		return
	}
	if sc.feedbackTimer == nil {
		sc.feedbackTimer = timeshim.AfterFuncAt(sc.c.clk.source(), next, func() {
			sc.c.locked(func() {
				if sc.c.control != sc || sc.ctx.Err() != nil {
					return
				}
				now := sc.c.clk.source().Now()
				for _, f := range sc.feedback {
					sc.advanceFeedback(f, now)
				}
				sc.armFeedbackLocked()
				sc.c.s.NotifyCapacity()
			})
		})
	} else {
		timeshim.ResetAt(sc.c.clk.source(), sc.feedbackTimer, next)
	}
}

// endFeedbackLocked ends the feedback of member id at now without a fault.
func (sc *SessionControl) endFeedbackLocked(id MemberID, now time.Time) {
	f := sc.feedback[id]
	if f == nil {
		return
	}
	sc.advanceFeedback(f, now)
	sc.closeRisk(f, now)
	if f.stable {
		sc.ctl.cache.observeHealthyMember(f, now, false)
	}
	delete(sc.feedback, id)
}

func (sc *SessionControl) stopFeedbackLocked() {
	if sc.feedbackTimer != nil {
		sc.feedbackTimer.Stop()
	}
	now := sc.c.clk.source().Now()
	for id := range sc.feedback {
		sc.endFeedbackLocked(id, now)
	}
	// Without a success the provisional failures become final.
	sc.finalizeOutageLocked()
}

func (sc *SessionControl) transferFeedbackLocked(next *SessionControl) {
	if sc.feedbackTimer != nil {
		sc.feedbackTimer.Stop()
	}
	now := sc.c.clk.source().Now()
	next.feedback = make(map[MemberID]*memberFeedback)
	for _, m := range sc.c.s.Members(nil) {
		f := sc.feedback[MemberID(m.ID)]
		if f == nil {
			continue
		}
		sc.advanceFeedback(f, now)
		// The feedback keeps its key, the member's attribution; only a
		// different cache or an unregistered candidate ends it here.
		registered := next.ctl.candidates().registered(CandidateID(m.Candidate))
		if sc.ctl.cache != next.ctl.cache || !registered {
			sc.closeRisk(f, now)
			if f.stable {
				sc.ctl.cache.observeHealthyMember(f, now, false)
			}
			if !registered {
				continue
			}
			if f.window.IsZero() && f.stable {
				f.risk = now
			}
			if f.stable {
				next.ctl.cache.observeHealthyMember(f, now, true)
			}
		}
		next.feedback[MemberID(m.ID)] = f
	}
	clear(sc.feedback)
	if sc.ctl.cache == next.ctl.cache {
		next.onset, next.inOutage = sc.onset, sc.inOutage
		sc.onset, sc.inOutage = nil, false
	} else {
		sc.finalizeOutageLocked()
	}
	next.armFeedbackLocked()
}
