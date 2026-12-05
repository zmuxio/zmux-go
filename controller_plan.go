package zmux

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
)

type targetSlot struct {
	group *GroupTarget
	quota *MemberQuota
}

type reconcilePlan struct {
	eligibility eligibilityStamp
	next        time.Time
	group       *GroupTarget
	quota       *MemberQuota
	upgrade     CandidateID
	affinity    *affinityChoice
	anchors     map[CandidateID]bool
	drain       []MemberID
	preferences []matchedPreference
	epoch       uint64
	revision    uint64
	deficit     int
	need        Directions
	replacement bool
	// avoid holds the candidates the replacement may not use, until when
	// (zero: while the intent is pending).
	avoid map[CandidateID]time.Time
}

// avoidedUntil reports whether the replacement may not use candidate id at
// now, and until when (zero: no known end).
func (p reconcilePlan) avoidedUntil(id CandidateID, now time.Time) (time.Time, bool) {
	until, ok := p.avoid[id]
	if !ok || !p.replacement || !until.IsZero() && !now.Before(until) {
		return time.Time{}, false
	}
	return until, true
}

type matchedPreference struct {
	slot   targetSlot
	member MemberSnapshot
}

func hasCandidate(q *MemberQuota, id CandidateID) bool {
	return slices.ContainsFunc(q.Candidates, func(c TargetCandidate) bool { return c.ID == id })
}

func slotsFor(target SessionTarget, limit int) []targetSlot {
	var slots []targetSlot
	for i := range target.Groups {
		g := &target.Groups[i]
		for j := range g.Quotas {
			q := &g.Quotas[j]
			// Additional interchangeable slots of one quota cannot change
			// the matching once all current members and one deficit fit.
			for range min(q.Count, limit+1) {
				slots = append(slots, targetSlot{group: g, quota: q})
			}
		}
	}
	return slots
}

func matchMembers(slots []targetSlot, members []MemberSnapshot, excluded map[MemberID]bool) []int {
	owner := make([]int, len(members))
	for i := range owner {
		owner[i] = -1
	}
	seen := make([]bool, len(members))
	var find func(int) bool
	find = func(i int) bool {
		q := slots[i].quota
		for j, member := range members {
			if seen[j] || excluded[member.ID] || !member.Complete || member.Draining ||
				member.Expected&q.Directions != q.Directions || !hasCandidate(q, member.Candidate) {
				continue
			}
			seen[j] = true
			if owner[j] < 0 || find(owner[j]) {
				owner[j] = i
				return true
			}
		}
		return false
	}
	for i := range slots {
		clear(seen)
		find(i)
	}
	return owner
}

func (sc *SessionControl) plan(target SessionTarget, v CapacitySnapshot, views map[quotaKey]affinityView) reconcilePlan {
	members := v.Members
	reg := sc.ctl.candidates()
	slices.SortStableFunc(members, func(a, b MemberSnapshot) int {
		return cmp.Or(cmp.Compare(reg.position(a.Candidate), reg.position(b.Candidate)), cmp.Compare(a.ID, b.ID))
	})
	p := reconcilePlan{need: v.Required &^ v.Covered, revision: target.Revision}
	excluded := make(map[MemberID]bool)
	for _, r := range target.Replace {
		active := false
		for _, id := range r.Members {
			if slices.ContainsFunc(members, func(m MemberSnapshot) bool { return m.ID == id && !m.Draining }) && !excluded[id] {
				excluded[id] = true
				active = true
				p.drain = append(p.drain, id)
				p.epoch = max(p.epoch, r.MinEpoch)
			}
		}
		for _, a := range r.Avoid {
			if !active {
				break
			}
			if p.avoid == nil {
				p.avoid = make(map[CandidateID]time.Time)
			}
			if old, ok := p.avoid[a.Candidate]; !ok || !old.IsZero() && (a.Until.IsZero() || a.Until.After(old)) {
				p.avoid[a.Candidate] = a.Until
			}
		}
	}
	p.replacement = len(p.drain) != 0
	slots := slotsFor(target, len(members))
	owners := matchMembers(slots, members, excluded)
	filled := make([]bool, len(slots))
	for member, i := range owners {
		if i >= 0 {
			filled[i] = true
			p.preferences = append(p.preferences, matchedPreference{member: members[member], slot: slots[i]})
		}
	}
	for i, slot := range slots {
		if !filled[i] {
			p.deficit++
			if p.group == nil || p.group.ID <= sc.lastGroup && slot.group.ID > sc.lastGroup {
				p.quota, p.group = slot.quota, slot.group
			}
		}
	}
	if p.need != 0 {
		// Recovery can use any registered member that supplies a missing
		// direction. Quotas are considered again once coverage returns.
		p.quota, p.group, p.drain, p.epoch = nil, nil, nil, 0
		p.anchors = affinityAnchors(views)
		return p
	}
	if len(p.drain) == 0 && len(target.Groups) != 0 {
		for i, m := range members {
			if m.Draining || m.Candidate == "" {
				continue
			}
			if owners[i] < 0 {
				p.drain = append(p.drain, m.ID)
				continue
			}
			slot := slots[owners[i]]
			if p.quota == nil && m.Stable == m.Expected && !slot.quota.Affinity.Enabled {
				if candidate := sc.upgradeCandidate(reg, m.Candidate, slot.quota); candidate != "" {
					p.group, p.quota = slot.group, slot.quota
					p.drain, p.upgrade = []MemberID{m.ID}, candidate
					p.replacement = true
					break
				}
			}
			if deadline := sc.rotationDeadline(slot.group.Rotation, m); !deadline.IsZero() {
				if !sc.c.clk.source().Now().Before(deadline) && p.quota == nil {
					p.group, p.quota = slot.group, slot.quota
					p.drain = []MemberID{m.ID}
					p.replacement = true
					break
				}
				p.next = earliest(p.next, deadline)
			}
		}
	}
	if p.quota == nil && len(p.drain) == 0 && len(views) != 0 {
		sc.planAffinity(&p, views, target)
	}
	if p.quota != nil && p.affinity == nil && p.upgrade == "" {
		// Growth and rotation replacements start the quota's one choice.
		if view, ok := views[quotaKey{p.group.ID, p.quota.ID}]; ok {
			p.affinity = sc.ctl.growthChoice(quotaKey{p.group.ID, p.quota.ID}, view)
		}
	}
	if len(p.drain) > 1 {
		// The planned drain is atomic. Bound its layout by the same
		// cleanup capacity that its commit will reserve.
		available := sc.ctl.opts.Limits.CleanupAttachments
		for i, id := range p.drain {
			for _, member := range members {
				if member.ID == id {
					available -= len(member.Pipes)
					break
				}
			}
			if available < 0 {
				p.drain = p.drain[:max(i, 1)]
				break
			}
		}
	}
	return p
}

func (sc *SessionControl) rotationDeadline(policy RotationPolicy, m MemberSnapshot) time.Time {
	var next time.Time
	if policy.MaxAge > 0 {
		next = m.JoinedAt.Add(policy.MaxAge)
	}
	if m.Rotate {
		next = sc.c.clk.source().Now()
	}
	return next
}

func earliest(a, b time.Time) time.Time {
	if a.IsZero() || !b.IsZero() && b.Before(a) {
		return b
	}
	return a
}

func (p reconcilePlan) layouts() []CandidateID {
	if p.upgrade != "" {
		return []CandidateID{p.upgrade}
	}
	if p.affinity != nil && p.affinity.candidate != "" {
		return []CandidateID{p.affinity.candidate}
	}
	if p.quota == nil {
		return nil
	}
	allowed := make([]CandidateID, 0, len(p.quota.Candidates))
	for _, c := range p.quota.Candidates {
		allowed = append(allowed, c.ID)
	}
	return allowed
}

func candidateDirections(c Candidate) Directions {
	var out Directions
	for _, a := range c.Attachments {
		out |= a.Directions
	}
	return out
}

// choose considers ordinary maintenance offers, or ordinary-ready, ordinary-cooling and
// standby offers for recovery. A recovery transaction supplies its tried set.
// choose returns a candidate and its reservation on success. On failure,
// the wake time may identify the next opportunity to retry arbitration.
func (sc *SessionControl) choose(p reconcilePlan, round *recoveryRound) (Candidate, *controllerWork, time.Time, error) {
	sc.demand.starts.prepare(p)
	// The decision reads one candidate table: keys checked, admitted and
	// suppressed below all come from it.
	reg := sc.ctl.candidates()
	candidates := sc.ctl.orderIn(reg, p.layouts(), false)
	var wake time.Time
	reason := ErrNoEligibleCandidate
	intent := AttemptGrowth
	stamp := p.eligibility
	if p.need != 0 {
		intent = AttemptRecovery
		candidates = sc.ctl.recoveryOrder(reg, candidates, p.anchors)
		if stamp != (eligibilityStamp{}) {
			sc.c.peek(func() {
				if stamp == sc.eligibility.stamp && len(sc.eligibility.degraded) != 0 {
					sc.orderRecoveryEligibilityLocked(candidates, p.need)
				}
			})
		}
	}
	var directions Directions
	if intent != AttemptRecovery && p.quota != nil {
		directions = p.quota.Directions
	}

	for _, c := range candidates {
		dirs := candidateDirections(c)
		if round != nil && round.tried[c.ID] {
			continue
		}
		key := candKey(c.CacheKey, c)
		if p.need != 0 && dirs&p.need == 0 || p.quota != nil && dirs&p.quota.Directions != p.quota.Directions {
			sc.ctl.suppressStart(&sc.demand, key, time.Time{}, ErrNoDirectionCoverage)
			continue
		}
		var work *controllerWork
		var next time.Time
		var err error
		sc.c.peek(func() {
			now := sc.c.clk.source().Now()
			after := sc.dialAfter[c.ID]
			degraded := sc.degradationUntilLocked(c.ID, directions, now)
			switch {
			case sc.ctx != nil && !sc.currentLocked(p.revision):
				err = ErrStaleBinding
				return
			case stamp != sc.eligibility.stamp:
				err = errEligibilityChanged
				return
			case intent == AttemptRecovery && now.Before(sc.recoveryWakeAt(c, sc.recoveryCutoffLocked())):
				err, next = ErrRecoveryWait, sc.recoveryWakeAt(c, sc.recoveryCutoffLocked())
				if after.After(next) {
					next = after
				}
			case !sc.c.s.CandidateAllowed(string(c.ID), dirs):
				err = ErrTopologyExcluded
			case avoidedNow(&p, c.ID, now, &next):
				err = ErrCandidateAvoided
			case now.Before(after):
				err, next = ErrControllerDialAfter, after
			case !degraded.IsZero():
				err, next = ErrCandidateDegraded, degraded
			case round == nil && len(p.drain) != 0 && sc.c.s.ReplacementJoinRoom(p.drain[:1]) < len(c.Attachments):
				err = ErrNoJoinCapacity
			default:
				var cutoff time.Time
				if intent == AttemptRecovery {
					cutoff = sc.recoveryCutoffLocked()
				}
				work, next, err = sc.ctl.acquire(c, intent, &sc.demand, len(c.Attachments), cutoff)
				if work != nil {
					work.round, work.affinity = round, p.affinity
					work.eligibility, work.quotaDirections = stamp, directions
				}
				sc.reservation = work
				return
			}
			if intent == AttemptRecovery && !errors.Is(err, ErrRecoveryWait) {
				sc.ctl.cache.withdrawWaiter(key, sc.c)
			}
			sc.ctl.suppressStart(&sc.demand, key, next, err)
		})
		if err == nil {
			return c, work, time.Time{}, nil
		}
		if errors.Is(err, errEligibilityChanged) {
			return Candidate{}, nil, time.Time{}, err
		}
		wake = earliest(wake, next)
		reason = err
		if sharedControllerBlock(err) || errors.Is(err, ErrControllerQueueFull) {
			break
		}
	}
	if p.affinity != nil && p.affinity.candidate == "" && !sharedControllerBlock(reason) &&
		!errors.Is(reason, ErrControllerQueueFull) && !errors.Is(reason, ErrCandidateDegraded) {
		// No candidate of the affinity quota is available: wait for the earliest retry.
		reason = ErrNoEligibleCandidate
	}
	return Candidate{}, nil, wake, reason
}

// Within one stage and tier an affinity anchor ranks before score.
func (ctl *SessionController) recoveryOrder(reg *candidateRegistry, order []Candidate, anchors map[CandidateID]bool) []Candidate {
	scores := make(map[CandidateID]CarrierScore, len(order))
	for _, c := range order {
		scores[c.ID] = ctl.cache.Score(c.CacheKey, c.Kind, c.Variant)
	}
	stage := func(c Candidate) int {
		if c.Standby {
			return 2
		}
		if !scores[c.ID].CoolingUntil.IsZero() {
			return 1
		}
		return 0
	}
	slices.SortStableFunc(order, func(a, b Candidate) int {
		if n := cmp.Or(cmp.Compare(stage(a), stage(b)), cmp.Compare(a.Tier, b.Tier)); n != 0 {
			return n
		}
		sa, sb := scores[a.ID], scores[b.ID]
		if stage(a) == 1 {
			if n := sa.CoolingUntil.Compare(sb.CoolingUntil); n != 0 {
				return n
			}
		}
		if anchors[a.ID] != anchors[b.ID] {
			if anchors[a.ID] {
				return -1
			}
			return 1
		}
		return cmp.Or(
			cmp.Compare(carrierScoreOrder(sb.Score), carrierScoreOrder(sa.Score)),
			cmp.Compare(reg.position(a.ID), reg.position(b.ID)),
		)
	})
	return order
}

func applyPreference(c Candidate, q *MemberQuota) MemberSpec {
	m := MemberSpec{Candidate: c.ID, Attachments: slices.Clone(c.Attachments)}
	var pref TargetCandidate
	if q != nil {
		for _, x := range q.Candidates {
			if x.ID == c.ID {
				pref = x
				break
			}
		}
	}
	for i := range m.Attachments {
		a := &m.Attachments[i]
		o := &a.Options
		if a.Directions&Send != 0 {
			o.SendPriority, o.SendStandby = Set(c.Tier), Set(c.Standby)
			if p := pref.Send; p != nil {
				o.SendPriority, o.SendStandby, o.Weight = Set(p.Tier), Set(p.Standby), Set(p.Weight)
			}
		}
		if a.Directions&Receive != 0 {
			o.ReceivePriority, o.ReceiveStandby = Set(c.Tier), Set(c.Standby)
			if p := pref.Receive; p != nil {
				o.ReceivePriority, o.ReceiveStandby = Set(p.Tier), Set(p.Standby)
			}
		}
	}
	return m
}

func (sc *SessionControl) run() {
	defer sc.finish()
	// rotated is the group whose fired attempt failed in the previous pass,
	// when that pass went straight on to the next group.
	var rotated *GroupID
	for sc.ctx.Err() == nil {
		domain := sc.ctl.watch()
		cache := sc.ctl.cache.watch()
		var capacity CapacitySnapshot
		var target SessionTarget
		var stamp eligibilityStamp
		var expiry time.Time
		capture := func() {
			capacity, target = sc.c.capacityLocked(), sc.target
			stamp = sc.eligibility.stamp
			expiry = sc.eligibilityExpiryLocked(sc.c.clk.source().Now())
		}
		sc.c.peek(func() {
			capture()
			if sc.c.control == sc {
				sc.updateRecoveryLocked()
			}
		})
		var views map[quotaKey]affinityView
		if targetHasAffinity(target) {
			sc.c.locked(func() {
				capture()
				views = sc.syncAffinityLocked(target, capacity)
			})
		}
		plan := sc.plan(target, capacity, views)
		plan.eligibility, plan.next = stamp, earliest(plan.next, expiry)
		sc.applyPreferences(target.Revision, plan.preferences)
		if plan.quota == nil && plan.need == 0 && len(plan.drain) == 0 {
			sc.demand.starts.prepare(plan)
			sc.dropDemand(target.Revision)
			sc.setProgress(target.Revision, plan.deficit, plan.next, nil)
			sc.wait(capacity.Changed, domain, cache, plan.next)
			continue
		}
		var next time.Time
		var err error
		if plan.need != 0 {
			next, err = sc.recover(target.Revision, plan)
		} else {
			next, err = sc.reconcile(target.Revision, capacity, plan)
		}
		if err != nil {
			if errors.Is(err, errEligibilityChanged) {
				continue
			}
			next = earliest(next, expiry)
			// After a failed attempt the next group may try at once. When the
			// plan comes back to the same group (no other one is short), the
			// pass waits for the attempt's retry time like any other.
			if p := plan.group; p != nil && p.ID == sc.lastGroup && firedAttempt(err) && len(target.Groups) > 1 &&
				(rotated == nil || *rotated != p.ID) {
				id := p.ID
				rotated = &id
				continue
			}
			rotated = nil
			if !sharedControllerBlock(err) && !errors.Is(err, ErrControllerQueueFull) {
				sc.dropDemand(target.Revision)
				domain = sc.ctl.watch()
			}
			// The pass's own suppressions changed the cache: a wait on the
			// pass's watch would end at once and repeat the pass.
			cache = sc.ctl.cache.watch()
			sc.setProgress(target.Revision, plan.deficit, next, err)
			var after CapacitySnapshot
			var current uint64
			var latest eligibilityStamp
			sc.c.peek(func() {
				after, current = sc.c.capacityLocked(), sc.target.Revision
				latest = sc.eligibility.stamp
			})
			if latest != stamp || errors.Is(err, ErrUnknownMember) && after.Observed != capacity.Observed ||
				current != target.Revision || after.PolicyRevision != capacity.PolicyRevision ||
				after.Covered != capacity.Covered || after.Stable != capacity.Stable ||
				after.OwnAttachments < capacity.OwnAttachments || after.LocalCarriers < capacity.LocalCarriers {
				continue
			}
			sc.wait(after.Changed, domain, cache, next)
		}
	}
}

type controllerAttemptError struct {
	error
	candidate CandidateID
}

func (err controllerAttemptError) Unwrap() error { return err.error }

func firedAttempt(err error) bool {
	var attempt controllerAttemptError
	return errors.As(err, &attempt)
}

func (sc *SessionControl) dropDemand(revision uint64) {
	sc.c.peek(func() {
		if sc.target.Revision == revision {
			sc.ctl.dropDemand(&sc.demand)
		}
	})
}

func (sc *SessionControl) setProgress(revision uint64, unfilled int, next time.Time, err error) {
	sc.c.peek(func() {
		if sc.currentLocked(revision) {
			sc.view.Unfilled, sc.view.NextRetry, sc.view.Block = unfilled, next, err
		}
	})
}

func (sc *SessionControl) finish() {
	sc.stopEnd()
	sc.c.locked(func() {
		if sc.c.control == sc {
			sc.detachLocked()
		}
	})
	sc.ctl.mu.Lock()
	defer sc.ctl.mu.Unlock()
	sc.ctl.dropDemandLocked(&sc.demand)
	sc.ctl.controls--
	delete(sc.ctl.bound, sc)
	sc.ctl.finishLocked()
}

func (sc *SessionControl) reconcile(revision uint64, capacity CapacitySnapshot, p reconcilePlan) (time.Time, error) {
	req := ChangeRequest{PolicyRevision: capacity.PolicyRevision, Observed: capacity.Observed, Timeout: sc.ctl.opts.Limits.AttemptTimeout, Drain: p.drain, MinEpoch: p.epoch}
	if p.epoch != 0 {
		var pending bool
		var err error
		sc.c.locked(func() {
			if !sc.currentLocked(revision) {
				err = ErrStaleBinding
				return
			}
			if p.epoch > sc.c.s.Epoch() {
				pending = true
				sc.c.s.SetNow(sc.c.clk.now())
				err = apiErr(sc.c.s.AdvanceEpoch())
			}
		})
		if err != nil {
			return time.Time{}, err
		}
		if pending {
			return time.Time{}, ErrChangePending
		}
	}
	cause := AttemptGrowth
	if len(p.drain) != 0 {
		cause = AttemptReplace
	}
	var candidate Candidate
	var work *controllerWork
	if p.quota != nil {
		var next time.Time
		var err error
		candidate, work, next, err = sc.choose(p, nil)
		if err != nil {
			return next, err
		}
		size := 1
		if cause == AttemptReplace {
			var count int
			for _, quota := range p.group.Quotas {
				count += quota.Count
			}
			missing := p.quota.Count
			for _, match := range p.preferences {
				if match.slot.quota == p.quota {
					missing--
				}
			}
			size = min(max(1, p.group.MaxReplaceBatch), max(1, count/2+count%2), max(1, missing), len(req.Drain))
			// The room depends on the drained prefix: only local
			// attachments of drained members return a steady slot.
			sc.c.peek(func() {
				for size > 0 && sc.c.s.ReplacementJoinRoom(req.Drain[:size]) < size*len(candidate.Attachments) {
					size--
				}
			})
			if size == 0 {
				work.releaseKey()
				work.releaseWork()
				work.releaseCleanup()
				sc.suppressCurrentStart(revision, candidate, time.Time{}, ErrNoJoinCapacity)
				return time.Time{}, ErrNoJoinCapacity
			}
			req.Drain = req.Drain[:size]
		}
		for range size {
			req.Add = append(req.Add, applyPreference(candidate, p.quota))
		}
		if p.group != nil {
			sc.lastGroup = p.group.ID
		}
	}
	tx, err := sc.c.beginChange(sc.ctx, req, cause, sc, revision)
	if err != nil {
		var next time.Time
		if errors.Is(err, ErrCapacityBlocked) {
			// A Join backoff ends by itself, with no capacity change.
			sc.c.peek(func() {
				now := sc.c.clk.now()
				if d := sc.c.s.JoinBackoffLeft(now); d > 0 {
					next = sc.c.clk.wall(now.Add(d))
				}
			})
		}
		if work != nil {
			work.releaseKey()
			sc.suppressCurrentStart(revision, candidate, next, err)
			work.releaseWork()
			work.releaseCleanup()
		}
		return next, err
	}
	defer func() { _ = tx.Cancel() }()
	for i := range req.Add {
		if i != 0 {
			var next time.Time
			var err error
			followup := p
			followup.upgrade = candidate.ID
			followup.drain = nil // This member's Join capacity is already reserved.
			_, work, next, err = sc.choose(followup, nil)
			if err != nil {
				return next, err
			}
		}
		a, err := tx.startMember(i, work.reservedAt, func(ctx context.Context, req OpenRequest) ([]PipeIO, error) {
			defer work.releaseWork()
			return openCandidate(ctx, req, candidate)
		}, func() error { return sc.checkOpenerStart(revision, candidate, work) }, work)
		if err != nil {
			work.releaseKey()
			sc.suppressCurrentStart(revision, candidate, time.Time{}, err)
			sc.recordRefusal(revision, err)
			work.releaseWork()
			work.releaseCleanup()
			return sc.ctl.cache.Score(candidate.CacheKey, candidate.Kind, candidate.Variant).retryAt(), err
		}
		held := sc.holdAffinityStarts(revision, p, candidate)
		res, err := a.Wait(sc.ctx)
		work.releaseKey()
		sc.endAffinityHold(revision, p, candidate, held)
		if err != nil {
			return time.Time{}, err
		}
		if res.Reason == ReasonNoLongerNeeded {
			return time.Time{}, nil
		}
		if res.Reason != ReasonConfirmed {
			return sc.ctl.cache.Score(candidate.CacheKey, candidate.Kind, candidate.Variant).retryAt(), controllerAttemptError{error: res.Err, candidate: candidate.ID}
		}
	}
	for {
		domain := sc.ctl.watch()
		result, err := tx.commit(sc.reserveRetirementLocked)
		if !errors.Is(err, ErrChangePending) && !errors.Is(err, ErrControllerCleanup) && !errors.Is(err, ErrStaleDecision) {
			return time.Time{}, err
		}
		// SetTarget can renew the batch under a newer revision; the wait
		// then belongs to that revision and must withdraw its demand.
		var current uint64
		sc.c.peek(func() { current = tx.targetRevision })
		if !sharedControllerBlock(err) {
			sc.dropDemand(current)
			domain = sc.ctl.watch()
		}
		sc.setProgress(current, p.deficit, tx.deadline, err)
		select {
		case <-tx.ctx.Done():
			// The deadline verdict may have committed the batch.
			if _, err := tx.commit(sc.reserveRetirementLocked); err == nil {
				return time.Time{}, nil
			}
			return time.Time{}, context.Cause(tx.ctx)
		case <-result.Capacity.Changed:
		case <-domain:
		}
	}
}

func (sc *SessionControl) suppressCurrentStart(revision uint64, candidate Candidate, next time.Time, err error) {
	sc.c.peek(func() {
		if sc.currentLocked(revision) {
			sc.ctl.suppressStart(&sc.demand, candKey(candidate.CacheKey, candidate), next, err)
		}
	})
}

func (sc *SessionControl) recordRefusal(revision uint64, err error) {
	sc.c.peek(func() {
		if sc.currentLocked(revision) {
			sc.view.LastRefusal = err
		}
	})
}

func (sc *SessionControl) reserveRetirementLocked(ids []uint64) error {
	if sc.c.control != sc {
		return ErrStaleBinding
	}
	if err := sc.checkQualityLocked(sc.target, false); err != nil {
		return err
	}
	retiring := make([]*pipeDrv, 0, len(ids))
	for _, id := range ids {
		if pd := sc.c.pipes[id]; pd != nil && !pd.retiring {
			retiring = append(retiring, pd)
		}
	}
	if len(retiring) == 0 {
		return nil
	}
	ctl := sc.ctl
	ctl.mu.Lock()
	err := ctl.grantPermitsLocked(&sc.demand, controllerPermits{cleanup: len(retiring)})
	ctl.mu.Unlock()
	if err != nil {
		return err
	}
	for _, pd := range retiring {
		pd.gs.addAfterIO(func() { ctl.releaseCleanup(1, nil, &sc.demand) })
	}
	return nil
}

// ErrCandidateAvoided means a ReplaceIntent keeps the replacement off the
// candidate (ReplaceIntent.Avoid).
var ErrCandidateAvoided = errors.New("candidate_avoided")

// avoidedNow reports whether p's replacement avoids candidate id at now; the
// end of the avoidance, when known, goes to next.
func avoidedNow(p *reconcilePlan, id CandidateID, now time.Time, next *time.Time) bool {
	until, ok := p.avoidedUntil(id, now)
	if ok {
		*next = until
	}
	return ok
}

// ErrNoJoinCapacity means no complete replacement fits in Join headroom.
var ErrNoJoinCapacity = errors.New("no_join_capacity")

var errControllerBatchLayout = errors.New("zmux: internal controller batch contains multiple logical member transactions")

func openCandidate(ctx context.Context, req OpenRequest, c Candidate) ([]PipeIO, error) {
	ps, err := c.Open(ctx, req)
	for i := range ps {
		p := &ps[i]
		if err == nil && (p.Carrier != 0 && c.Kind != 0 && p.Carrier != c.Kind ||
			p.Variant != "" && c.Variant != "" && p.Variant != c.Variant) {
			err = ErrInvalidConfig
		}
		if p.Carrier == 0 {
			p.Carrier = c.Kind
		}
		if p.Variant == "" {
			p.Variant = c.Variant
		}
	}
	return ps, err
}

// checkOpenerStart runs with the session owner held after Join and opener
// capacity have been reserved.
func (sc *SessionControl) checkOpenerStart(revision uint64, candidate Candidate, work *controllerWork) error {
	if !sc.currentLocked(revision) {
		return ErrTargetConflict
	}
	if !sc.c.s.CandidateAllowed(string(candidate.ID), candidateDirections(candidate)) {
		return ErrTopologyExcluded
	}
	now := sc.c.clk.source().Now()
	if now.Before(sc.dialAfter[candidate.ID]) {
		return ErrControllerDialAfter
	}
	if work.eligibility != sc.eligibility.stamp {
		return errEligibilityChanged
	}
	if !sc.degradationUntilLocked(candidate.ID, work.quotaDirections, now).IsZero() {
		return ErrCandidateDegraded
	}
	if err := work.key.start(); err != nil {
		return err
	}
	sc.demand.starts.started(work.key.cacheKey())
	sc.noteAffinityStartLocked(work.affinity, candidate.ID)
	sc.reservation = nil
	return nil
}

func (ctl *SessionController) reportAttemptFailure(key CarrierCacheKey, retry time.Duration) {
	_ = ctl.cache.applyFeedback(key, CacheFailed, CarrierObservation{}, cacheFeedback{retry: retry})
}

type installedPreference struct {
	group    GroupID
	quota    QuotaID
	revision uint64
}

func (sc *SessionControl) applyPreferences(revision uint64, preferences []matchedPreference) {
	sc.c.locked(func() {
		if !sc.currentLocked(revision) {
			return
		}
		if sc.preferences == nil {
			sc.preferences = make(map[MemberID]installedPreference, len(preferences))
		}
		active := make(map[MemberID]bool, len(preferences))
		for _, item := range preferences {
			m, slot := item.member, item.slot
			active[m.ID] = true
			applied := installedPreference{revision: revision, group: slot.group.ID, quota: slot.quota.ID}
			if existing, ok := sc.preferences[m.ID]; ok && existing == applied {
				continue
			}
			rotation := slot.group.Rotation
			sc.c.s.SetMemberRotation(m.ID, rotation.SendBytes, rotation.ReceiveBytes)
			candidate := sc.ctl.candidate(m.Candidate)
			for _, id := range m.Pipes {
				directions := sc.c.s.PipeDirections(uint64(id))
				if directions == 0 {
					continue
				}
				candidate.Attachments = []AttachmentSpec{{Directions: directions}}
				settings := applyPreference(candidate, slot.quota).Attachments[0].Options
				out, in := settings.SendPriority.v, settings.ReceivePriority.v
				standbyOut, standbyIn := settings.SendStandby.v, settings.ReceiveStandby.v
				weight := uint64(1)
				if n, set := settings.Weight.get(); set {
					weight = n
				}
				_ = sc.c.s.SetPipe(uint64(id), core.PipeSettings{SendPriority: &out, RecvPriority: &in,
					SendStandby: &standbyOut, RecvStandby: &standbyIn, Weight: &weight})
			}
			sc.preferences[m.ID] = applied
		}
		for id := range sc.preferences {
			if !active[id] {
				delete(sc.preferences, id)
			}
		}
	})
}

func (sc *SessionControl) upgradeCandidate(reg *candidateRegistry, current CandidateID, quota *MemberQuota) CandidateID {
	if sc.ctl.opts.Choice != ChoiceD160 {
		return ""
	}
	c := reg.candidate(current)
	floor := sc.ctl.cache.Score(c.CacheKey, c.Kind, c.Variant).UpgradeScore * sc.ctl.opts.UpgradeRatio.v
	ids := make([]CandidateID, 0, len(quota.Candidates))
	for _, x := range quota.Candidates {
		ids = append(ids, x.ID)
	}
	for _, candidate := range sc.ctl.orderIn(reg, ids, false) {
		if candidate.ID == current || candidate.Standby || candidate.Tier > c.Tier ||
			candidateDirections(candidate)&quota.Directions != quota.Directions {
			continue
		}
		score := sc.ctl.cache.Score(candidate.CacheKey, candidate.Kind, candidate.Variant)
		if score.Attempts >= 3 && score.retryAt().IsZero() && score.UpgradeScore >= floor {
			if sc.c == nil {
				return candidate.ID
			}
			var degraded bool
			sc.c.peek(func() {
				degraded = !sc.degradationUntilLocked(candidate.ID, quota.Directions, sc.c.clk.source().Now()).IsZero()
			})
			if !degraded {
				return candidate.ID
			}
		}
	}
	return ""
}
