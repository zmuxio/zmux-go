package zmux

import (
	"cmp"
	"context"
	"errors"
	"net"
	"slices"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
)

type targetSlot struct {
	group *GroupTarget
	quota *MemberQuota
}

// One choice fills a quota for growth or for a specific retirement.
type groupChoice struct {
	upgrade  CandidateID
	group    *GroupTarget
	quota    *MemberQuota
	affinity *affinityChoice
	retirement
}

type retirement struct {
	drain   []MemberID
	intents []*ReplaceIntent
}

func (r retirement) minEpoch() uint64 {
	var epoch uint64
	for _, intent := range r.intents {
		epoch = max(epoch, intent.MinEpoch)
	}
	return epoch
}

func (r retirement) avoidedUntil(id CandidateID, now time.Time) (time.Time, bool) {
	var until time.Time
	for _, intent := range r.intents {
		for _, a := range intent.Avoid {
			if a.Candidate != id {
				continue
			}
			if a.Until.IsZero() {
				return time.Time{}, true
			}
			until = latest(until, a.Until)
		}
	}
	if !now.Before(until) {
		return time.Time{}, false
	}
	return until, true
}

type reconcilePlan struct {
	eligibility eligibilityStamp
	next        time.Time
	groupChoice
	// Short quotas in rotation order, or maintenance in priority order.
	choices     []groupChoice
	anchors     map[CandidateID]bool
	preferences []matchedPreference
	// unsettled lists the members a move only waits for to settle.
	unsettled []MemberID
	revision  uint64
	deficit   int
	need      Directions
}

type matchedPreference struct {
	slot   targetSlot
	member MemberSnapshot
	// standby marks a member the quota's primary ratio keeps standby.
	standby bool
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

// matchMembers assigns as many members to slots as possible and, among them,
// as many kept ones as possible: augmenting paths never unmatch a member, so
// the kept ones go first. It returns each member's slot, -1 without one.
func matchMembers(slots []targetSlot, members []MemberSnapshot, excluded map[MemberID][]*ReplaceIntent) []int {
	fits := func(q *MemberQuota, m MemberSnapshot) bool {
		return len(excluded[m.ID]) == 0 && m.Complete && !m.Draining && m.Expected&q.Directions == q.Directions && hasCandidate(q, m.Candidate)
	}
	owner := make([]int, len(members))
	for i := range owner {
		owner[i] = -1
	}
	filled := make([]bool, len(slots))
	if slices.ContainsFunc(members, func(m MemberSnapshot) bool { return m.Kept }) {
		holder := make([]int, len(slots))
		for i := range holder {
			holder[i] = -1
		}
		tried := make([]bool, len(slots))
		var place func(int) bool
		place = func(j int) bool {
			for i, slot := range slots {
				if tried[i] || !fits(slot.quota, members[j]) {
					continue
				}
				tried[i] = true
				if holder[i] < 0 || place(holder[i]) {
					holder[i], owner[j], filled[i] = j, i, true
					return true
				}
			}
			return false
		}
		for j := range members {
			if members[j].Kept {
				clear(tried)
				place(j)
			}
		}
	}
	seen := make([]bool, len(members))
	var find func(int) bool
	find = func(i int) bool {
		q := slots[i].quota
		for j, member := range members {
			if seen[j] || !fits(q, member) {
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
		if !filled[i] {
			clear(seen)
			find(i)
		}
	}
	return owner
}

// plan compares the target with the members. While hostChange holds, an
// unfinished change of the host decides which members stay: only the target's
// ReplaceIntents drain any.
func (sc *SessionControl) plan(target SessionTarget, v CapacitySnapshot, views map[quotaKey]affinityView, hostChange bool) reconcilePlan {
	members := v.Members
	reg := sc.ctl.candidates()
	slices.SortStableFunc(members, func(a, b MemberSnapshot) int {
		return cmp.Or(cmp.Compare(reg.position(a.Candidate), reg.position(b.Candidate)), cmp.Compare(a.ID, b.ID))
	})
	p := reconcilePlan{need: v.Required &^ v.Covered, revision: target.Revision}
	intents := make(map[MemberID][]*ReplaceIntent)
	var retiring []MemberSnapshot
	for i := range target.Replace {
		r := &target.Replace[i]
		for _, id := range r.Members {
			if len(intents[id]) == 0 {
				j := slices.IndexFunc(members, func(m MemberSnapshot) bool { return m.ID == id && !m.Draining })
				if j < 0 {
					continue
				}
				retiring = append(retiring, members[j])
			}
			intents[id] = append(intents[id], r)
		}
	}
	slots := slotsFor(target, len(members))
	owners := matchMembers(slots, members, intents)
	filled := make([]bool, len(slots))
	manage := !hostChange && len(retiring) == 0 && len(target.Groups) != 0
	for member, i := range owners {
		if i >= 0 {
			filled[i] = true
			p.preferences = append(p.preferences, matchedPreference{member: members[member], slot: slots[i]})
		} else if m := members[member]; manage && p.need == 0 && !m.Draining && m.Candidate != "" && !m.Kept {
			p.drain = append(p.drain, m.ID)
		}
	}
	p.unsettled = sc.assignRoles(reg, p.preferences)
	var free []targetSlot
	for i, slot := range slots {
		if !filled[i] {
			free = append(free, slot)
		}
	}
	// Matching bounds interchangeable slots, but progress counts them all.
	for _, group := range target.Groups {
		for _, quota := range group.Quotas {
			p.deficit += quota.Count
		}
	}
	p.deficit -= len(p.preferences)
	if p.need != 0 {
		p.anchors = affinityAnchors(views)
		return p
	}
	p.choices = quotaChoices(free, retiring, intents)
	if len(free) == 0 && len(retiring) > 0 {
		for _, m := range retiring {
			if len(p.drain) == 0 {
				p.intents = intents[m.ID]
			}
			if slices.Equal(p.intents, intents[m.ID]) {
				p.drain = append(p.drain, m.ID)
			}
		}
	}
	// Rotation order: the groups after the last started one, then the rest.
	after := func(c groupChoice) bool { return c.group.ID > sc.lastGroup }
	slices.SortStableFunc(p.choices, func(a, b groupChoice) int {
		if after(a) != after(b) {
			if after(a) {
				return -1
			}
			return 1
		}
		return cmp.Compare(a.group.ID, b.group.ID)
	})
	if len(p.choices) != 0 {
		p.group, p.quota = p.choices[0].group, p.choices[0].quota
	}
	// Surplus drains need no Join slots and may free the room for maintenance.
	// With a deficit the same drains still accompany the growth choices.
	maintain := manage && p.quota == nil && len(p.drain) == 0
	if manage && (maintain || p.quota != nil) {
		for _, match := range p.preferences {
			m, slot := match.member, match.slot
			if m.Kept {
				continue
			}
			if maintain && m.Held == 0 && !slot.quota.Affinity.Enabled {
				candidate := sc.upgradeCandidate(reg, m.Candidate, slot.quota)
				switch {
				case candidate == "":
				case m.Stable != m.Expected:
					p.unsettled = append(p.unsettled, m.ID)
				default:
					p.choices = append(p.choices, groupChoice{group: slot.group, quota: slot.quota,
						upgrade: candidate, drain: []MemberID{m.ID}})
					continue
				}
			}
			if deadline := sc.rotationDeadline(slot.group.Rotation, m); !deadline.IsZero() {
				if !sc.c.clk.source().Now().Before(deadline) && maintain {
					p.choices = append(p.choices, groupChoice{group: slot.group, quota: slot.quota,
						drain: []MemberID{m.ID}})
					continue
				}
				p.next = earliest(p.next, deadline)
			}
		}
	}
	if maintain && len(views) != 0 {
		sc.planAffinity(&p, views, target)
	}
	if len(p.choices) != 0 {
		for i := range p.choices {
			c := &p.choices[i]
			if c.upgrade != "" {
				continue
			}
			if len(retiring) == 0 && len(c.drain) == 0 {
				c.retirement = p.retirement
			}
			sc.boundDrain(&c.retirement, members)
			k := quotaKey{c.group.ID, c.quota.ID}
			if view, ok := views[k]; ok {
				c.affinity = sc.ctl.growthChoice(k, view, c.retirement)
			}
		}
		p.groupChoice = p.choices[0]
	} else {
		sc.boundDrain(&p.retirement, members)
	}
	return p
}

// Match retiring members to their old quotas first. A migration can also
// change the allowed candidates, so pair unmatched members with remaining
// slots in target order. Only the remaining deficit is independent growth.
func quotaChoices(free []targetSlot, retiring []MemberSnapshot, intents map[MemberID][]*ReplaceIntent) []groupChoice {
	owners := matchMembers(free, retiring, nil)
	assigned := make([]bool, len(free))
	for _, i := range owners {
		if i >= 0 {
			assigned[i] = true
		}
	}
	var choices []groupChoice
	next := 0
	for j, i := range owners {
		if i < 0 {
			for next < len(free) && assigned[next] {
				next++
			}
			if next == len(free) {
				continue
			}
			i = next
			assigned[i] = true
		}
		slot, id := free[i], retiring[j].ID
		index := slices.IndexFunc(choices, func(c groupChoice) bool { return c.quota == slot.quota && slices.Equal(c.intents, intents[id]) })
		if index < 0 {
			index = len(choices)
			choices = append(choices, groupChoice{group: slot.group, quota: slot.quota, intents: intents[id]})
		}
		choices[index].drain = append(choices[index].drain, id)
	}
	var last *MemberQuota
	for i, slot := range free {
		if !assigned[i] && last != slot.quota {
			choices = append(choices, groupChoice{group: slot.group, quota: slot.quota})
			last = slot.quota
		}
	}
	return choices
}

func (sc *SessionControl) boundDrain(r *retirement, members []MemberSnapshot) {
	if len(r.drain) < 2 {
		return
	}
	available := sc.ctl.opts.Limits.CleanupAttachments
	for i, id := range r.drain {
		for _, m := range members {
			if m.ID == id {
				available -= len(m.Pipes)
				break
			}
		}
		if available < 0 {
			r.drain = r.drain[:max(i, 1)]
			return
		}
	}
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

// latest is the latest nonzero time of ts, zero when all are zero.
func latest(ts ...time.Time) time.Time {
	var out time.Time
	for _, t := range ts {
		if t.After(out) {
			out = t
		}
	}
	return out
}

// retryGate reports whether err is the key admission's retry gate: the
// recovery time gate, ordinary cooldown or peer retry.
func retryGate(err error) bool {
	return errors.Is(err, ErrRecoveryWait) || errors.Is(err, ErrCarrierCooling) || errors.Is(err, ErrPeerRetry)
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
	return quotaIDs(p.quota)
}

func candidateDirections(c Candidate) Directions {
	var out Directions
	for _, a := range c.Layout {
		out |= a.Directions
	}
	return out
}

// blockedStart is a start choose found due but blocked: its caller
// reports it (suppressStart) and, for recovery, withdraws the key's waiter.
type blockedStart struct {
	err      error
	key      CarrierCacheKey
	withdraw bool // leave the key's recovery queue
	wait     bool // join the key's recovery queue
}

// selection is a start choose found admissible, with what its
// reservation needs.
type selection struct {
	grace      time.Time
	candidate  Candidate
	stamp      eligibilityStamp
	intent     AttemptCause
	directions Directions
}

// pick is choose's single caller: it opens the start opportunity, chooses,
// reserves the chosen start and applies what was found blocked, in one
// place. choose's verdict is advisory: acquire decides again under the
// controller and cache locks, so a start another session reserved in
// between is refused there (counted as blocked) and pick chooses again
// without it; capacity is never granted twice.
func (sc *SessionControl) pick(p reconcilePlan, round *recoveryRound) (Candidate, *controllerWork, time.Time, error) {
	sc.demand.starts.prepare(p)
	var skip map[CandidateID]bool
	var wake time.Time
	for {
		sel, next, blocked, err := sc.choose(p, round, skip)
		sc.applyBlocked(blocked)
		wake = earliest(wake, next)
		if err != nil && round != nil && round.beside != nil {
			return Candidate{}, nil, wake, err // it takes only what is free
		}
		if err != nil {
			if sharedControllerBlock(err) && sel.candidate.ID != "" {
				if qerr := sc.ctl.awaitPermits(&sc.demand, sel.intent, len(sel.candidate.Layout)); qerr != nil {
					err = qerr
				}
			}
			return Candidate{}, nil, wake, err
		}
		work, next, err := sc.reserve(p, round, sel)
		if err == nil {
			return sel.candidate, work, time.Time{}, nil
		}
		wake = earliest(wake, next)
		sc.applyBlocked([]blockedStart{{key: candKey(sel.candidate.CacheKey, sel.candidate), err: err}})
		if errors.Is(err, errReplan) || errors.Is(err, ErrStaleBinding) || sharedControllerBlock(err) ||
			errors.Is(err, ErrControllerQueueFull) {
			return Candidate{}, nil, wake, err
		}
		if skip == nil {
			skip = make(map[CandidateID]bool)
		}
		skip[sel.candidate.ID] = true
	}
}

func (sc *SessionControl) applyBlocked(blocked []blockedStart) {
	var grace time.Time
	if len(blocked) != 0 && sc.c != nil && sc.demand.starts.recovery() {
		sc.c.peek(func() { grace = sc.recoveryGraceLocked() })
	}
	for _, b := range blocked {
		switch {
		case b.withdraw:
			sc.ctl.cache.withdrawWaiter(b.key, sc.c)
		case b.wait && sc.c != nil:
			sc.ctl.cache.joinWaiter(b.key, sc.c)
		}
		sc.ctl.suppressStart(&sc.demand, b.key, grace, b.err)
	}
}

// reserve takes the chosen start's reservation, after checking again that
// the binding and the eligibility it was chosen under are current.
func (sc *SessionControl) reserve(p reconcilePlan, round *recoveryRound, sel selection) (work *controllerWork, next time.Time, err error) {
	reserve := func() {
		switch {
		case sc.ctx != nil && !sc.currentLocked(p.revision):
			err = ErrStaleBinding
		case sel.stamp != sc.eligibility.stamp:
			err = errReplan
		default:
			c := sel.candidate
			work, next, err = sc.ctl.acquire(c, sel.intent, &sc.demand, len(c.Layout), sel.grace)
			if work != nil {
				work.round, work.affinity = round, p.affinity
				work.eligibility, work.quotaDirections = sel.stamp, sel.directions
			}
			sc.reservation = work
		}
	}
	if sc.c == nil {
		reserve()
	} else {
		sc.c.peek(reserve)
	}
	return work, next, err
}

// choose considers ordinary maintenance offers, or ordinary-ready, ordinary-cooling and
// standby offers for recovery. A recovery transaction supplies its tried set.
// choose returns the admissible start it selects; candidates in skip are
// passed over. On failure, the wake time may identify the next
// opportunity to retry arbitration, and a start ready but for shared
// permits comes back as the selection's candidate. It is pure: it reserves nothing and
// records no suppression or wait; the starts it found blocked are
// returned for its caller (pick) to apply, so a choice evaluated twice
// has no effect.
func (sc *SessionControl) choose(p reconcilePlan, round *recoveryRound, skip map[CandidateID]bool) (selection, time.Time, []blockedStart, error) {
	var blocked []blockedStart
	// The decision reads one candidate table: keys checked, admitted and
	// suppressed below all come from it.
	reg := sc.ctl.candidates()
	candidates := sc.ctl.orderIn(reg, p.layouts(), false)
	var wake time.Time
	if p.affinity != nil && p.affinity.candidate != "" {
		wake = p.affinity.retry
	}
	var waiting Candidate
	reason := ErrNoEligibleCandidate
	intent := AttemptGrowth
	stamp := p.eligibility
	var directions Directions
	if p.need != 0 {
		intent = AttemptRecovery
	}
	if intent != AttemptRecovery && p.quota != nil {
		directions = p.quota.Directions
	}
	var degraded map[CandidateID]bool
	if stamp != (eligibilityStamp{}) {
		sc.c.peek(func() {
			if stamp == sc.eligibility.stamp {
				degraded = sc.degradedCandidatesLocked(candidates, directions|p.need)
			}
		})
	}
	if intent == AttemptRecovery {
		candidates = sc.ctl.recoveryOrder(reg, candidates, p.anchors, degraded)
	} else if len(degraded) != 0 {
		slices.SortStableFunc(candidates, func(a, b Candidate) int {
			if a.Standby != b.Standby {
				if a.Standby {
					return 1
				}
				return -1
			}
			if a.Tier != b.Tier {
				return cmp.Compare(a.Tier, b.Tier)
			}
			if degraded[a.ID] == degraded[b.ID] {
				return 0
			}
			if degraded[a.ID] {
				return 1
			}
			return -1
		})
	}

	for _, c := range candidates {
		dirs := candidateDirections(c)
		if round != nil {
			if _, tried := round.tried[c.ID]; tried {
				continue
			}
		}
		if skip[c.ID] {
			continue
		}
		key := candKey(c.CacheKey, c)
		beside := round != nil && round.beside != nil
		if beside && (c.Standby != round.beside.Standby || c.Tier != round.beside.Tier) {
			continue
		}
		if beside && sc.ctl.cache.othersWait(key, sc.c) {
			// The session has an attempt: the others go first.
			blocked = append(blocked, blockedStart{key: key, err: ErrCarrierInFlight, withdraw: true})
			continue
		}
		if p.need != 0 && dirs&p.need == 0 || p.quota != nil && dirs&p.quota.Directions != p.quota.Directions {
			blocked = append(blocked, blockedStart{key: key, err: ErrNoDirectionCoverage})
			continue
		}
		var sel selection
		var next time.Time
		var err error
		sc.c.peek(func() {
			now := sc.c.clk.source().Now()
			switch {
			case sc.ctx != nil && !sc.currentLocked(p.revision):
				err = ErrStaleBinding
				return
			case stamp != sc.eligibility.stamp:
				err = errReplan
				return
			}
			var grace time.Time
			if intent == AttemptRecovery {
				grace = sc.recoveryGraceLocked()
			}
			// The remaining gates in their fixed order: avoidance, retry
			// (recovery wait, cooldown and degradation, peer retry, refusal
			// backoff), DialAfter,
			// then the key's admission (in flight, resources). The first
			// failing gate names the reason; the next start is the latest
			// time over every timed gate that fails.
			avoidUntil, avoided := p.avoidedUntil(c.ID, now)
			degraded := sc.degradationUntilLocked(c.ID, directions, now)
			refusal := sc.joinRefusalUntilLocked()
			var after time.Time
			if at := sc.dialAfter[c.ID]; now.Before(at) {
				after = at
			}
			admitNext, admitErr := sc.ctl.admissible(c, intent, &sc.demand, len(c.Layout), grace)
			admitRetry := retryGate(admitErr)
			var roomErr error
			if round == nil {
				switch {
				case len(p.drain) != 0:
					if sc.c.s.ReplacementJoinRoom([]core.MemberID{core.MemberID(p.drain[0])}) < len(c.Layout) {
						roomErr = ErrNoJoinCapacity
					}
				case p.upgrade == "" && sc.c.s.ReplacementJoinRoom(nil) < len(c.Layout):
					roomErr = ErrCapacityBlocked
				}
			}
			next = latest(avoidUntil, degraded, refusal, after)
			if admitRetry {
				next = latest(next, admitNext)
			}
			fromAdmission := false
			switch {
			case errors.Is(admitErr, net.ErrClosed):
				err = admitErr
			case !sc.c.s.CandidateAllowed(string(c.ID), core.Directions(dirs)):
				err = ErrTopologyExcluded
			case avoided:
				err = ErrCandidateAvoided
			case admitRetry && (errors.Is(admitErr, ErrRecoveryWait) ||
				errors.Is(admitErr, ErrCarrierCooling) && !errors.Is(admitErr, ErrCarrierRefused)):
				err, fromAdmission = admitErr, true
			case !degraded.IsZero():
				// Degradation shares the ordinary cooldown's place,
				// before peer retry and refusal backoff.
				err = ErrCandidateDegraded
			case admitRetry:
				err, fromAdmission = admitErr, true
			case !refusal.IsZero():
				err = errRefusalCooling
			case !after.IsZero():
				err = ErrControllerDialAfter
			case errors.Is(admitErr, ErrCarrierInFlight):
				err, fromAdmission = admitErr, true
			case roomErr != nil:
				err = roomErr
			case admitErr != nil:
				err, next, fromAdmission = admitErr, admitNext, true
			default:
				sel = selection{candidate: c, intent: intent, grace: grace, stamp: stamp, directions: directions}
				return
			}
			if fromAdmission {
				// Refused at admission, as acquire would refuse it: a
				// recovery start keeps (or takes) its place in the key's
				// queue.
				blocked = append(blocked, blockedStart{key: key, err: err, wait: intent == AttemptRecovery && !beside})
				return
			}
			blocked = append(blocked, blockedStart{key: key, err: err,
				withdraw: intent == AttemptRecovery && !errors.Is(err, ErrRecoveryWait)})
		})
		if err == nil {
			return sel, time.Time{}, blocked, nil
		}
		if errors.Is(err, errReplan) {
			return selection{}, time.Time{}, blocked, err
		}
		wake = earliest(wake, next)
		reason = err
		if sharedControllerBlock(err) {
			// Ready but for shared permits: the returned selection names
			// the start its caller holds the ready place for.
			waiting = c
			break
		}
		if errors.Is(err, ErrControllerQueueFull) {
			break
		}
	}
	if p.affinity != nil && p.affinity.candidate == "" && !sharedControllerBlock(reason) &&
		!errors.Is(reason, ErrControllerQueueFull) && !errors.Is(reason, ErrCandidateDegraded) && !errors.Is(reason, ErrCandidateAvoided) {
		// No candidate of the affinity quota is available: wait for the earliest retry.
		reason = ErrNoEligibleCandidate
	}
	return selection{candidate: waiting, intent: intent}, wake, blocked, reason
}

// Within one stage and tier a candidate with a degraded needed direction
// ranks after the others, then an affinity anchor ranks before score.
func (ctl *SessionController) recoveryOrder(reg *candidateRegistry, order []Candidate, anchors, degraded map[CandidateID]bool) []Candidate {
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
		if degraded[a.ID] != degraded[b.ID] {
			if degraded[b.ID] {
				return -1
			}
			return 1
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
	m := MemberSpec{Candidate: c.ID, Attachments: slices.Clone(c.Layout)}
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
		watch := sc.ctl.watchAdmission(nil)
		var capacity CapacitySnapshot
		var changed <-chan struct{}
		var target SessionTarget
		var stamp eligibilityStamp
		var expiry time.Time
		var hostChange bool
		capture := func() {
			capacity, changed, target = sc.c.capacityLocked(), sc.c.changedLocked(), sc.target
			hostChange = sc.c.hostChangingLocked()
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
		plan := sc.plan(target, capacity, views, hostChange)
		plan.eligibility, plan.next = stamp, earliest(plan.next, expiry)
		sc.applyPreferences(target.Revision, plan.preferences)
		sc.observeStability(target.Revision, plan.unsettled)
		if plan.quota == nil && plan.need == 0 && len(plan.drain) == 0 {
			sc.demand.starts.prepare(plan)
			sc.dropDemand(target.Revision)
			sc.setProgress(target.Revision, plan.deficit, plan.next, nil)
			sc.wait(changed, watch, plan.next)
			continue
		}
		var next, otherRetry time.Time
		var err error
		if plan.need != 0 {
			next, err = sc.recover(target.Revision, plan)
		} else {
			picked := groupPick{plan: plan}
			if plan.quota != nil {
				picked, next, err = sc.pickGroup(target.Revision, plan)
				//goland:noinspection GoDfaErrorMayBeNotNil // a refusal carries it too
				otherRetry = picked.otherRetry
			}
			if err == nil {
				next, err = sc.reconcile(capacity, picked)
				if err != nil {
					// A refund ends this grant. Recheck timed admission against
					// the current keys before parking on a retry.
					//goland:noinspection GoDfaErrorMayBeNotNil // next is the retry of a refusal
					if !next.IsZero() {
						continue
					}
					watch = sc.ctl.watchAdmission(nil)
					// A rolled-back change signalled its own capacity watch.
					var after CapacitySnapshot
					var next <-chan struct{}
					var current bool
					sc.c.peek(func() {
						after, next = sc.c.capacityLocked(), sc.c.changedLocked()
						current = sc.currentLocked(target.Revision) && sc.eligibility.stamp == stamp
					})
					if !current || after.PolicyRevision != capacity.PolicyRevision || after.Covered != capacity.Covered || after.Stable != capacity.Stable ||
						after.OwnAttachments < capacity.OwnAttachments || after.LocalCarriers < capacity.LocalCarriers ||
						errors.Is(err, ErrUnknownMember) && after.Observed != capacity.Observed ||
						picked.work != nil && sc.ctl.candidate(picked.candidate.ID).CacheKey != picked.candidate.CacheKey {
						continue
					}
					capacity, changed = after, next
				}
			}
		}
		if err != nil {
			if errors.Is(err, errReplan) {
				continue
			}
			// The snapshot reports the start gates' next retry; the pass
			// also wakes when a degradation ends, to rank again.
			wake := earliest(earliest(next, expiry), otherRetry)
			// After a failed attempt the next group may try at once. When the
			// plan comes back to the same group (no other one is short), the
			// pass waits for the attempt's retry time like any other.
			if firedAttempt(err) && len(target.Groups) > 1 && (rotated == nil || *rotated != sc.lastGroup) {
				id := sc.lastGroup
				rotated = &id
				continue
			}
			rotated = nil
			if !sharedControllerBlock(err) && !errors.Is(err, ErrControllerQueueFull) {
				sc.blockDemand(target.Revision)
			}
			sc.setProgress(target.Revision, plan.deficit, next, err)
			sc.wait(changed, watch, wake)
		}
	}
}

// observeStability asks for the evidence that settles these members: an idle
// pipe is otherwise probed late or never.
func (sc *SessionControl) observeStability(revision uint64, members []MemberID) {
	if len(members) == 0 {
		return
	}
	sc.c.locked(func() {
		if !sc.currentLocked(revision) {
			return
		}
		for _, id := range members {
			sc.c.s.ObserveMember(core.MemberID(id))
		}
	})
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

// blockDemand yields the binding's queue place after a block of its own:
// the entry stays queued, still counting toward PendingOwners, and moves
// to the tail.
func (sc *SessionControl) blockDemand(revision uint64) {
	sc.c.peek(func() {
		if sc.target.Revision == revision {
			sc.ctl.mu.Lock()
			sc.ctl.blockedLocked(&sc.demand)
			sc.ctl.mu.Unlock()
		}
	})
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

// groupPick is the start pickGroup picked: the plan of the chosen group
// and how many members of it the change adds.
type groupPick struct {
	otherRetry time.Time // a later maintenance choice can wake the pass without changing the reported retry
	plan       reconcilePlan
	candidate  Candidate
	work       *controllerWork
	size       int
}

// pickGroup tries the plan's choices in priority order.
// A choice whose starts are all gated (cooldown, in flight, avoidance,
// degradation, retry, join room) passes on to the next short group in the
// same pass; when every choice is gated, the pass waits for the earliest of
// their retries. Maintenance reports the first choice's retry separately.
func (sc *SessionControl) pickGroup(revision uint64, p reconcilePlan) (groupPick, time.Time, error) {
	choices := p.choices
	if len(choices) == 0 {
		choices = []groupChoice{p.groupChoice}
	}
	var wake, otherRetry time.Time
	if p.deficit == 0 {
		// A blocked replacement must not hide a later return hold or rotation.
		otherRetry = p.next
	}
	var first error
	for _, c := range choices {
		p.groupChoice = c
		candidate, work, next, err := sc.pick(p, nil)
		size := 1
		if err == nil && len(p.drain) > 0 {
			size = sc.replaceBatch(p, candidate)
			if size == 0 {
				work.releaseKey()
				work.releaseWork()
				work.releaseCleanup()
				sc.suppressCurrentStart(revision, candidate, ErrNoJoinCapacity)
				err = ErrNoJoinCapacity
			}
		}
		if err == nil {
			return groupPick{plan: p, candidate: candidate, work: work, size: size}, time.Time{}, nil
		}
		if !groupGate(err) {
			return groupPick{}, earliest(wake, next), err
		}
		switch {
		case first == nil:
			first, wake = err, next
		case p.deficit == 0:
			otherRetry = earliest(otherRetry, next)
		default:
			wake = earliest(wake, next)
		}
	}
	return groupPick{otherRetry: otherRetry}, wake, first
}

// groupGate reports whether err blocks only the group a start was picked
// for, so that another short group may still start in the same pass.
func groupGate(err error) bool {
	return !errors.Is(err, errReplan) && !errors.Is(err, ErrStaleBinding) && !sharedControllerBlock(err) &&
		!errors.Is(err, ErrControllerQueueFull) && !errors.Is(err, net.ErrClosed)
}

// replaceBatch is how many drained members one replacement with candidate
// replaces at once, zero when the join room admits none.
func (sc *SessionControl) replaceBatch(p reconcilePlan, candidate Candidate) int {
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
	size := min(max(1, p.group.MaxReplaceBatch), max(1, count/2+count%2), max(1, missing), len(p.drain))
	// The room depends on the drained prefix: only local
	// attachments of drained members return a steady slot.
	drain := memberIDs[core.MemberID](p.drain[:size])
	sc.c.peek(func() {
		for size > 0 && sc.c.s.ReplacementJoinRoom(drain[:size]) < size*len(candidate.Layout) {
			size--
		}
	})
	return size
}

func (sc *SessionControl) reconcile(capacity CapacitySnapshot, picked groupPick) (time.Time, error) {
	p, candidate, work, size := picked.plan, picked.candidate, picked.work, picked.size
	revision := p.revision
	if p.quota != nil {
		p.drain = p.drain[:min(size, len(p.drain))]
	}
	req := ChangeRequest{PolicyRevision: capacity.PolicyRevision, Observed: capacity.Observed, Timeout: sc.ctl.opts.Limits.AttemptTimeout, Drain: p.drain, MinEpoch: p.minEpoch()}
	if req.MinEpoch != 0 {
		var err error
		sc.c.locked(func() {
			if !sc.currentLocked(revision) {
				err = ErrStaleBinding
				return
			}
			if req.MinEpoch > sc.c.s.Epoch() {
				sc.c.s.SetNow(sc.c.clk.now())
				err = apiErr(sc.c.s.AdvanceEpoch())
				if err == nil {
					err = errEpochPending
				}
			}
		})
		if err != nil {
			if work != nil {
				work.releaseKey()
				work.releaseWork()
				work.releaseCleanup()
			}
			return time.Time{}, err
		}
	}
	cause := AttemptGrowth
	if len(p.drain) != 0 {
		cause = AttemptReplace
	}
	if p.quota != nil {
		for range size {
			spec := applyPreference(candidate, p.quota)
			if p.quota.PrimaryPercent != 0 {
				// A new member serves as standby until the ratio admits it.
				spec = withStandby(spec)
			}
			req.Add = append(req.Add, spec)
		}
	}
	tx, err := sc.c.beginChange(sc.ctx, req, cause, sc, revision)
	if err != nil {
		var next time.Time
		if errors.Is(err, ErrCapacityBlocked) {
			// A Join backoff ends by itself, with no capacity change.
			sc.c.peek(func() { next = sc.joinRefusalUntilLocked() })
		}
		if work != nil {
			work.releaseKey()
			if !errors.Is(err, errReplan) {
				sc.suppressCurrentStart(revision, candidate, err)
			}
			work.releaseWork()
			work.releaseCleanup()
		}
		return next, err
	}
	defer func() { _ = tx.Cancel() }()
	if p.group != nil {
		// The rotation moves past a group only once its change began.
		sc.lastGroup = p.group.ID
	}
	for i := range req.Add {
		if i != 0 {
			var next time.Time
			var err error
			followup := p
			followup.upgrade = candidate.ID
			followup.drain = nil // This member's Join capacity is already reserved.
			_, work, next, err = sc.pick(followup, nil)
			if err != nil {
				return next, err
			}
		}
		a, err := tx.startMember(i, func(ctx context.Context, req OpenRequest) ([]PipeIO, error) {
			defer work.releaseWork()
			return openCandidate(ctx, req, candidate)
		}, func(deadline time.Time, stop func()) (time.Time, error) {
			return sc.checkOpenerStart(revision, candidate, work, deadline, stop)
		}, work)
		if err != nil {
			work.releaseKey()
			sc.suppressCurrentStart(revision, candidate, err)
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
			if err != nil && errors.Is(context.Cause(tx.ctx), errReplan) {
				err = errReplan
			}
			return time.Time{}, err
		}
		// SetTarget can renew the batch under a newer revision; the wait
		// then belongs to that revision and must withdraw its demand.
		var current uint64
		sc.c.peek(func() { current = tx.targetRevision })
		if !sharedControllerBlock(err) {
			sc.dropDemand(current)
		}
		sc.setProgress(current, p.deficit, tx.deadline, err)
		select {
		case <-tx.ctx.Done():
			// The deadline verdict may have committed the batch.
			if _, err := tx.commit(sc.reserveRetirementLocked); err == nil {
				return time.Time{}, nil
			}
			return time.Time{}, context.Cause(tx.ctx)
		case <-result.changed:
		case <-domain:
		}
	}
}

func (sc *SessionControl) suppressCurrentStart(revision uint64, candidate Candidate, err error) {
	sc.c.peek(func() {
		if sc.currentLocked(revision) {
			sc.ctl.suppressStart(&sc.demand, candKey(candidate.CacheKey, candidate), sc.recoveryGraceLocked(), err)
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
		if pd := sc.c.pipes.get(id); pd != nil && !pd.retiring {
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

// ErrNoJoinCapacity means no complete replacement fits in Join headroom.
var ErrNoJoinCapacity = errors.New("no_join_capacity")

var errControllerBatchLayout = errors.New("zmux: internal controller batch contains multiple logical member transactions")

func openCandidate(ctx context.Context, req OpenRequest, c Candidate) ([]PipeIO, error) {
	ps, err := c.Opener(ctx, req)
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
// capacity have been reserved. The attempt's deadline refuses only after
// every earlier gate passes. It reports when the answer is overdue.
func (sc *SessionControl) checkOpenerStart(revision uint64, candidate Candidate, work *controllerWork, deadline time.Time, stop func()) (time.Time, error) {
	if err := sc.checkStart(revision, candidate, work); err != nil {
		return time.Time{}, err
	}
	overdue, err := work.key.start(deadline, stop)
	if err != nil {
		return time.Time{}, err
	}
	sc.ctl.startHappened(&sc.demand, work.key.cacheKey())
	sc.noteAffinityStartLocked(work.affinity, candidate.ID)
	sc.reservation = nil
	return overdue, nil
}

func (sc *SessionControl) checkStart(revision uint64, candidate Candidate, work *controllerWork) error {
	if !sc.currentLocked(revision) {
		return ErrTargetConflict
	}
	if !sc.c.s.CandidateAllowed(string(candidate.ID), core.Directions(candidateDirections(candidate))) {
		return ErrTopologyExcluded
	}
	now := sc.c.clk.source().Now()
	if work.eligibility != sc.eligibility.stamp || sc.ctl.candidate(candidate.ID).CacheKey != work.key.cacheKey().Key {
		return errReplan
	}
	// The timed gates in the reservation's order: recovery wait or
	// cooldown, then degradation, then peer retry or refusal backoff; then
	// DialAfter; then the key's start, and the deadline last.
	timed := work.key.timedGate()
	switch {
	case timed != nil && !errors.Is(timed, ErrPeerRetry) && !errors.Is(timed, ErrCarrierRefused):
		return timed
	case !sc.degradationUntilLocked(candidate.ID, work.quotaDirections, now).IsZero():
		return ErrCandidateDegraded
	case timed != nil:
		return timed
	case !sc.joinRefusalUntilLocked().IsZero():
		return errRefusalCooling
	case now.Before(sc.dialAfter[candidate.ID]):
		return ErrControllerDialAfter
	}
	return nil
}

// joinRefusalUntilLocked reports the protocol's Join backoff in owner time.
func (sc *SessionControl) joinRefusalUntilLocked() time.Time {
	now := sc.c.clk.now()
	if wait := sc.c.s.JoinBackoffLeft(now); wait > 0 {
		return sc.c.clk.wall(now.Add(wait))
	}
	return time.Time{}
}

func (ctl *SessionController) reportAttemptFailure(key keyReservation, retry time.Duration) {
	_ = ctl.cache.applyFeedback(key.cacheKey(), CacheFailed, CarrierObservation{}, cacheFeedback{retry: retry, attempt: key.attempt})
}

type installedPreference struct {
	group    GroupID
	quota    QuotaID
	revision uint64
	standby  bool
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
		// A role flip is a capacity change: hosts watching Membership.Changed
		// see it without another event.
		flipped := false
		defer func() {
			if flipped {
				sc.c.s.NotifyCapacity()
			}
		}()
		for _, item := range preferences {
			m, slot := item.member, item.slot
			if now := sc.c.s.CandidateIdentity(core.MemberID(m.ID)); now == nil || now.Candidate != string(m.Candidate) {
				continue // unclaimed or gone since the plan
			}
			active[m.ID] = true
			applied := installedPreference{revision: revision, group: slot.group.ID, quota: slot.quota.ID, standby: item.standby}
			existing, ok := sc.preferences[m.ID]
			if ok && existing == applied {
				continue
			}
			if ok && existing.standby != applied.standby || !ok && !applied.standby && slot.quota.PrimaryPercent != 0 {
				// A member of a ratio quota joins standby, so its first
				// primary role is a flip too.
				flipped = true
			}
			rotation := slot.group.Rotation
			sc.c.s.SetMemberRotation(core.MemberID(m.ID), rotation.SendBytes, rotation.ReceiveBytes)
			candidate := sc.ctl.candidate(m.Candidate)
			for _, id := range m.Pipes {
				directions := sc.c.s.PipeDirections(uint64(id))
				if directions == 0 {
					continue
				}
				candidate.Layout = []AttachmentSpec{{Directions: Directions(directions)}}
				spec := applyPreference(candidate, slot.quota)
				if item.standby {
					spec = withStandby(spec)
				}
				settings := spec.Attachments[0].Options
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
		if score.retryAt().IsZero() && passesUpgradeGate(score, floor) {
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
