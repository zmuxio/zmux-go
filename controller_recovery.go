package zmux

import (
	"context"
	"errors"
	"time"

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go/internal/core"
)

var errRecoveryNoLongerNeeded = errors.New("zmux: recovery direction already covered")

type recoveryAttempt struct {
	*Attempt
	work     *controllerWork
	late     bool // another one may start beside it: it was not answered in time,
	outdated bool // or the network changed
}

// recover keeps one batch and starts alternative layouts. Candidates as
// preferred as the one in progress start beside it at once where nobody else
// waits for what they need; the others start at the stagger. A
// candidate whose attempt is overdue is an alternative again once no untried
// one is left to start.
// Every reservation and confirmation rechecks coverage outside that batch.
func (sc *SessionControl) recover(revision uint64, p reconcilePlan) (time.Time, error) {
	var tx *CapacityChange
	var active []recoveryAttempt
	defer func() {
		if tx != nil {
			_ = tx.Cancel()
		}
		for _, attempt := range active {
			attempt.work.releaseKey()
		}
	}()
	round := newRecoveryRound()
	var stagger time.Time
	sc.demand.starts.setStagger(stagger)
	for sc.ctx.Err() == nil {
		var capacity CapacitySnapshot
		var changed <-chan struct{}
		var current uint64
		var batchDone bool
		sc.c.locked(func() {
			if sc.c.control != sc {
				return
			}
			current = sc.target.Revision
			if current != revision {
				return
			}
			if tx != nil && !tx.done {
				p.need = Directions(tx.batch.RecoveryNeed())
				for _, a := range active {
					if !a.done && !a.canSupply(p.need) {
						a.finishLocked(ReasonNoLongerNeeded, nil, 0)
					}
				}
				if p.need == 0 {
					tx.cancelLocked()
				}
			}
			capacity, changed = sc.c.capacityLocked(), sc.c.changedLocked()
			p.eligibility = sc.eligibility.stamp
			batchDone = tx != nil && tx.done
			if tx == nil || batchDone {
				p.need = capacity.Required &^ capacity.Covered
			}
		})
		if sc.ctx.Err() != nil || current != revision {
			return time.Time{}, ErrTargetConflict
		}

		winner := false
		var failed, running Directions
		keep := active[:0]
		for _, a := range active {
			v := a.Snapshot()
			if v.Finished.IsZero() {
				if state := a.work.key.state(); !a.late && state.overdue || !a.outdated && state.outdated {
					a.outdated = state.outdated
					a.late, round.again[v.Candidate] = true, true
					failed |= Directions(a.member.Expected)
				}
				if !a.late {
					running |= Directions(a.member.Expected)
				}
				keep = append(keep, a)
				continue
			}
			a.work.releaseKey()
			round.refusalWatch = nil // this attempt changed capacity
			switch v.Result.Reason {
			case ReasonConfirmed:
				winner = true
			case ReasonNoLongerNeeded:
				round.again[v.Candidate] = true
				failed |= Directions(a.member.Expected)
			default:
				failed |= Directions(a.member.Expected)
				round.lastFailure = v.Result.Err
			}
		}
		clear(active[len(keep):])
		active = keep
		for _, a := range active {
			if !a.late {
				delete(round.again, a.view.Candidate) // another one has begun
			}
		}
		if failed&p.need&^running != 0 {
			stagger, round.beside = time.Time{}, nil
			sc.demand.starts.setStagger(stagger)
		}
		if winner && batchDone || p.need == 0 {
			sc.dropDemand(revision)
			sc.setProgress(revision, p.deficit, time.Time{}, nil)
			return time.Time{}, nil
		}

		watch := sc.ctl.watchAdmission(round)
		next := stagger
		var blocked error
		if !sc.c.clk.source().Now().Before(stagger) {
			round.beside = nil
		}
		if round.beside != nil {
			a, err := sc.startBeside(revision, p, round, capacity, &tx)
			if a != nil {
				active = append(active, *a)
			}
			if a != nil || errors.Is(err, errReplan) {
				continue
			}
		}
		if !sc.c.clk.source().Now().Before(stagger) {
			candidate, work, wake, err := sc.pick(p, round)
			if errors.Is(err, errReplan) {
				continue
			}
			if err != nil && len(round.again) != 0 && !sharedControllerBlock(err) {
				for id := range round.again {
					delete(round.tried, id)
				}
				clear(round.again)
				continue
			}
			if err == nil {
				a, err := sc.startRecovery(revision, capacity, candidate, work, &tx)
				if err != nil {
					work.releaseKey()
					work.releaseWork()
					work.releaseCleanup()
					if errors.Is(err, errReplan) {
						continue
					}
					sc.suppressCurrentStart(revision, candidate, err)
					if errors.Is(err, errRecoveryNoLongerNeeded) {
						continue
					}
					sc.recordRefusal(revision, err)
					// Refunding the reservation wakes the cache and controller.
					// Exhaust the other alternatives before watching for changes
					// so that the refund cannot immediately retry this layout.
					round.tried[candidate.ID] = false
					round.startRefusal = err
					continue
				}
				round.refusalWatch = nil // starting the attempt changed capacity
				active = append(active, recoveryAttempt{Attempt: a, work: work})
				round.tried[candidate.ID] = true
				stagger = a.Snapshot().Started.Add(controllerStagger)
				sc.demand.starts.setStagger(stagger)
				round.beside = &candidate
				continue
			}
			next, blocked = wake, err
		}
		if blocked == nil {
			sc.dropDemand(revision)
		} else if !sharedControllerBlock(blocked) && !errors.Is(blocked, ErrControllerQueueFull) {
			sc.blockDemand(revision)
		}
		if len(active) == 0 && blocked != nil {
			if round.startRefusal != nil || errors.Is(blocked, ErrNoEligibleCandidate) && round.lastFailure != nil {
				if errors.Is(blocked, ErrNoEligibleCandidate) {
					blocked = round.startRefusal
					if blocked == nil {
						blocked = round.lastFailure
					}
				}
				// Re-read all tried keys under this pass's watches. An earlier
				// failure may have been reset while another opener was running.
				now := sc.c.clk.source().Now()
				reg := sc.ctl.candidates()
				for id, started := range round.tried {
					c := reg.candidate(id)
					if candidateDirections(c)&p.need == 0 {
						continue
					}
					retry := sc.recoveryWake(c)
					if started {
						round.noteFailure(now, retry)
					} else {
						round.noteRetry(now, retry)
					}
				}
				sc.parkRecoveryRound(tx, p, round, watch, earliest(next, round.retryAt), blocked)
				tx = nil
				return time.Time{}, nil
			}
			if len(round.tried) != 0 && sharedControllerBlock(blocked) {
				// The round goes on once it has the permits: those not tried
				// yet come before those that were.
				if tx != nil {
					_ = tx.Cancel()
					tx = nil
				}
				sc.setProgress(revision, p.deficit, next, blocked)
				sc.wait(changed, watch, next)
				continue
			}
			if len(round.tried) != 0 {
				// All capable alternatives have either run or hit a gate. Re-enter
				// arbitration in a new round, preserving the shared key deadlines.
				round = newRecoveryRound()
				continue
			}
			sc.setProgress(revision, p.deficit, next, blocked)
			return next, blocked
		}
		sc.setProgress(revision, p.deficit, next, blocked)
		sc.wait(changed, watch, next)
	}
	return time.Time{}, sc.ctx.Err()
}

// startBeside starts an equal of the candidate that began last, if one is free.
func (sc *SessionControl) startBeside(revision uint64, p reconcilePlan, round *recoveryRound, capacity CapacitySnapshot, tx **CapacityChange) (*recoveryAttempt, error) {
	candidate, work, _, err := sc.pick(p, round)
	if err != nil {
		return nil, err
	}
	a, err := sc.startRecovery(revision, capacity, candidate, work, tx)
	if err != nil {
		// It lacks room in the session: it has its turn at the stagger.
		work.releaseKey()
		work.releaseWork()
		work.releaseCleanup()
		round.beside = nil
		return nil, err
	}
	round.tried[candidate.ID] = true
	return &recoveryAttempt{Attempt: a, work: work}, nil
}

// Refunding an attempt's cleanup permit may race its terminal observation.
// Other owners must see the refund, but it cannot reopen the round that issued it.
type recoveryRound struct {
	tried          map[CandidateID]bool // present if tried, true if the opener started
	again          map[CandidateID]bool // tried ones whose attempt is overdue or gave way to another
	beside         *Candidate           // the one that began last, until the stagger: its equals may start beside it
	lastFailure    error
	startRefusal   error
	refusalWatch   <-chan struct{}
	retryAt        time.Time
	cleanupSignals uint64 // guarded by the controller lock
}

func newRecoveryRound() *recoveryRound {
	return &recoveryRound{tried: make(map[CandidateID]bool), again: make(map[CandidateID]bool)}
}

// noteFailure keeps the retry a failure drew even when it has already
// passed, so the parked round wakes at once instead of waiting for a change.
// A failure with no retry (a reset cleared it, or the key had no demand when
// it committed) is due now.
func (r *recoveryRound) noteFailure(now, retry time.Time) {
	if retry.IsZero() {
		retry = now
	}
	r.retryAt = earliest(r.retryAt, retry)
}

func (r *recoveryRound) noteRetry(now, retry time.Time) {
	if retry.After(now) {
		r.retryAt = earliest(r.retryAt, retry)
	}
}

func (sc *SessionControl) parkRecoveryRound(tx *CapacityChange, p reconcilePlan, round *recoveryRound, watch admissionWatch, next time.Time, blocked error) {
	var capacity <-chan struct{}
	sc.c.locked(func() {
		// Check the watch before rolling back our own batch.
		var changed bool
		select {
		case <-round.refusalWatch:
			changed = true
		default:
		}
		if tx != nil {
			tx.cancelLocked()
		}
		if changed || sc.c.control != sc || sc.target.Revision != p.revision || sc.eligibility.stamp != p.eligibility {
			return
		}
		covered, _ := sc.c.s.Coverage(nil)
		if Directions(sc.c.s.RequiredDirections()&^covered) != p.need {
			return
		}
		capacity = sc.c.s.WatchCapacity()
		sc.view.Unfilled, sc.view.NextRetry, sc.view.Block = p.deficit, next, blocked
	})
	var tick <-chan time.Time
	if capacity != nil && !next.IsZero() {
		clk := sc.c.clk.source()
		timer := timeshim.NewTimerAt(clk, next)
		defer timer.Stop()
		tick = timer.C
	}
	for capacity != nil {
		select {
		case <-capacity:
			return
		case <-watch.cache:
			return
		case <-sc.ctx.Done():
			return
		case <-tick:
			return
		case <-watch.domain:
			current := sc.ctl.watchAdmission(round)
			watch.domain = current.domain
			if current.sequence != watch.sequence {
				return
			}
		}
	}
}

// recoveryWake is this session's next recovery opportunity for the key.
func (sc *SessionControl) recoveryWake(candidate Candidate) time.Time {
	var grace time.Time
	sc.c.peek(func() { grace = sc.recoveryGraceLocked() })
	s := sc.ctl.cache.Score(candidate.CacheKey, candidate.Kind, candidate.Variant)
	return latest(s.Recovery.gate(grace), s.PeerRetryUntil)
}

// recoveryGraceLocked is when a suspended session ends without a pipe, or
// zero.
func (sc *SessionControl) recoveryGraceLocked() time.Time {
	if grace := sc.c.s.RecoveryGraceDeadline(); grace != core.Never {
		return sc.c.clk.wall(grace)
	}
	return time.Time{}
}

func (sc *SessionControl) startRecovery(revision uint64, capacity CapacitySnapshot, candidate Candidate, work *controllerWork, current **CapacityChange) (*Attempt, error) {
	tx := *current
	if tx == nil {
		req := ChangeRequest{PolicyRevision: capacity.PolicyRevision, Observed: capacity.Observed, Timeout: sc.ctl.opts.Limits.AttemptTimeout}
		var err error
		tx, err = sc.c.beginChange(sc.ctx, req, AttemptRecovery, sc, revision)
		if err != nil {
			return nil, err
		}
		*current = tx
	}
	return tx.startAlternative(applyPreference(candidate, nil), func(ctx context.Context, req OpenRequest) ([]PipeIO, error) {
		defer work.releaseWork()
		return openCandidate(ctx, req, candidate)
	}, func(deadline time.Time, stop func()) (time.Time, error) {
		return sc.checkOpenerStart(revision, candidate, work, deadline, stop)
	}, work)
}
