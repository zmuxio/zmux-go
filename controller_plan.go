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

// groupChoice is one short group a growth or replacement may fill, with
// the quota's slot and its affinity choice.
type groupChoice struct {
	group    *GroupTarget
	quota    *MemberQuota
	affinity *affinityChoice
}

type reconcilePlan struct {
	eligibility eligibilityStamp
	next        time.Time
	group       *GroupTarget
	quota       *MemberQuota
	// choices are the short groups in rotation order, the first one after
	// the last started group first; group, quota and affinity hold the one
	// being tried. Empty when the plan's group is fixed by a member.
	choices     []groupChoice
	upgrade     CandidateID
	affinity    *affinityChoice
	anchors     map[CandidateID]bool
	drain       []MemberID
	preferences []matchedPreference
	// unsettled lists the members a move only waits for to settle.
	unsettled   []MemberID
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
func matchMembers(slots []targetSlot, members []MemberSnapshot, excluded map[MemberID]bool) []int {
	fits := func(q *MemberQuota, m MemberSnapshot) bool {
		return !excluded[m.ID] && m.Complete && !m.Draining && m.Expected&q.Directions == q.Directions && hasCandidate(q, m.Candidate)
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
	p.unsettled = sc.assignRoles(reg, p.preferences)
	for i, slot := range slots {
		if !filled[i] {
			p.deficit++
			if !slices.ContainsFunc(p.choices, func(c groupChoice) bool { return c.group == slot.group }) {
				p.choices = append(p.choices, groupChoice{group: slot.group, quota: slot.quota})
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
	if p.need != 0 {
		// Recovery can use any registered member that supplies a missing
		// direction. Quotas are considered again once coverage returns.
		p.quota, p.group, p.choices, p.drain, p.epoch = nil, nil, nil, nil, 0
		p.anchors = affinityAnchors(views)
		return p
	}
	if !hostChange && len(p.drain) == 0 && len(target.Groups) != 0 {
		for i, m := range members {
			if m.Draining || m.Candidate == "" || m.Kept {
				continue
			}
			if owners[i] < 0 {
				p.drain = append(p.drain, m.ID)
				continue
			}
			slot := slots[owners[i]]
			if p.quota == nil && m.Held == 0 && !slot.quota.Affinity.Enabled {
				candidate := sc.upgradeCandidate(reg, m.Candidate, slot.quota)
				switch {
				case candidate == "":
				case m.Stable != m.Expected:
					p.unsettled = append(p.unsettled, m.ID)
				default:
					p.group, p.quota = slot.group, slot.quota
					p.drain, p.upgrade = []MemberID{m.ID}, candidate
					p.replacement = true
				}
				if p.upgrade != "" {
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
	if !hostChange && p.quota == nil && len(p.drain) == 0 && len(views) != 0 {
		sc.planAffinity(&p, views, target)
	}
	for i := range p.choices {
		// Growth starts the quota's one choice.
		c := &p.choices[i]
		if view, ok := views[quotaKey{c.group.ID, c.quota.ID}]; ok {
			c.affinity = sc.ctl.growthChoice(quotaKey{c.group.ID, c.quota.ID}, view)
		}
	}
	if len(p.choices) != 0 {
		p.affinity = p.choices[0].affinity
	} else if p.quota != nil && p.affinity == nil && p.upgrade == "" {
		// A rotation replacement starts the quota's one choice.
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
	allowed := make([]CandidateID, 0, len(p.quota.Candidates))
	for _, c := range p.quota.Candidates {
		allowed = append(allowed, c.ID)
	}
	return allowed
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
	cutoff     time.Time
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
		if err != nil {
			if sharedControllerBlock(err) && sel.candidate.ID != "" {
				if qerr := sc.ctl.awaitPermits(&sc.demand, len(sel.candidate.Layout)); qerr != nil {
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
	var cutoff time.Time
	if len(blocked) != 0 && sc.c != nil && sc.demand.starts.recovery() {
		sc.c.peek(func() { cutoff = sc.recoveryCutoffLocked() })
	}
	for _, b := range blocked {
		switch {
		case b.withdraw:
			sc.ctl.cache.withdrawWaiter(b.key, sc.c)
		case b.wait && sc.c != nil:
			sc.ctl.cache.joinWaiter(b.key, sc.c)
		}
		sc.ctl.suppressStart(&sc.demand, b.key, cutoff, b.err)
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
			work, next, err = sc.ctl.acquire(c, sel.intent, &sc.demand, len(c.Layout), sel.cutoff)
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
		if round != nil && round.tried[c.ID] || skip[c.ID] {
			continue
		}
		key := candKey(c.CacheKey, c)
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
			var cutoff time.Time
			if intent == AttemptRecovery {
				cutoff = sc.recoveryCutoffLocked()
			}
			// The remaining gates in their fixed order: avoidance, retry
			// (recovery wait, cooldown and degradation, peer retry, refusal
			// backoff), DialAfter,
			// then the key's admission (in flight, resources). The first
			// failing gate names the reason; the next start is the latest
			// time over every timed gate that fails.
			var avoidUntil time.Time
			avoided := avoidedNow(&p, c.ID, now, &avoidUntil)
			degraded := sc.degradationUntilLocked(c.ID, directions, now)
			refusal := sc.joinRefusalUntilLocked()
			var after time.Time
			if at := sc.dialAfter[c.ID]; now.Before(at) {
				after = at
			}
			admitNext, admitErr := sc.ctl.admissible(c, intent, &sc.demand, len(c.Layout), cutoff)
			admitRetry := retryGate(admitErr)
			joinShort := round == nil && len(p.drain) != 0 && sc.c.s.ReplacementJoinRoom([]core.MemberID{core.MemberID(p.drain[0])}) < len(c.Layout)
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
			case joinShort:
				err = ErrNoJoinCapacity
			case admitErr != nil:
				err, next, fromAdmission = admitErr, admitNext, true
			default:
				sel = selection{candidate: c, intent: intent, cutoff: cutoff, stamp: stamp, directions: directions}
				return
			}
			if fromAdmission {
				// Refused at admission, as acquire would refuse it: a
				// recovery start keeps (or takes) its place in the key's
				// queue.
				blocked = append(blocked, blockedStart{key: key, err: err, wait: intent == AttemptRecovery})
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
		!errors.Is(reason, ErrControllerQueueFull) && !errors.Is(reason, ErrCandidateDegraded) {
		// No candidate of the affinity quota is available: wait for the earliest retry.
		reason = ErrNoEligibleCandidate
	}
	return selection{candidate: waiting}, wake, blocked, reason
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
		domain := sc.ctl.watch()
		cache := sc.ctl.cache.watch()
		var capacity CapacitySnapshot
		var target SessionTarget
		var stamp eligibilityStamp
		var expiry time.Time
		var hostChange bool
		capture := func() {
			capacity, target = sc.c.capacityLocked(), sc.target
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
			if errors.Is(err, errReplan) {
				continue
			}
			// The snapshot reports the start gates' next retry; the pass
			// also wakes when a degradation ends, to rank again.
			wake := earliest(next, expiry)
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
			sc.wait(after.Changed, domain, cache, wake)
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
	plan      reconcilePlan
	candidate Candidate
	work      *controllerWork
	size      int
}

// pickGroup picks the start of the plan's group choices in rotation order.
// A choice whose starts are all gated (cooldown, in flight, avoidance,
// degradation, retry, join room) passes on to the next short group in the
// same pass; when every choice is gated, the pass waits for the earliest of
// their retries.
func (sc *SessionControl) pickGroup(revision uint64, p reconcilePlan, replace bool) (groupPick, time.Time, error) {
	choices := p.choices
	if len(choices) == 0 {
		choices = []groupChoice{{group: p.group, quota: p.quota, affinity: p.affinity}}
	}
	var wake time.Time
	var first error
	for _, c := range choices {
		p.group, p.quota, p.affinity = c.group, c.quota, c.affinity
		candidate, work, next, err := sc.pick(p, nil)
		size := 1
		if err == nil && replace {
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
			return groupPick{}, next, err
		}
		wake = earliest(wake, next)
		if first == nil {
			first = err
		}
	}
	return groupPick{}, wake, first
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
			return time.Time{}, errEpochPending
		}
	}
	cause := AttemptGrowth
	if len(p.drain) != 0 {
		cause = AttemptReplace
	}
	var candidate Candidate
	var work *controllerWork
	if p.quota != nil {
		picked, next, err := sc.pickGroup(revision, p, cause == AttemptReplace)
		if err != nil {
			return next, err
		}
		p, candidate, work = picked.plan, picked.candidate, picked.work
		req.Drain = req.Drain[:min(picked.size, len(req.Drain))]
		for range picked.size {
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
		}, func(expired bool) error { return sc.checkOpenerStart(revision, candidate, work, expired) }, work)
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

func (sc *SessionControl) suppressCurrentStart(revision uint64, candidate Candidate, err error) {
	sc.c.peek(func() {
		if sc.currentLocked(revision) {
			sc.ctl.suppressStart(&sc.demand, candKey(candidate.CacheKey, candidate), sc.recoveryCutoffLocked(), err)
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
// capacity have been reserved. expired reports that the attempt's
// deadline has passed; it refuses only after every earlier gate passes.
func (sc *SessionControl) checkOpenerStart(revision uint64, candidate Candidate, work *controllerWork, expired bool) error {
	if !sc.currentLocked(revision) {
		return ErrTargetConflict
	}
	if !sc.c.s.CandidateAllowed(string(candidate.ID), core.Directions(candidateDirections(candidate))) {
		return ErrTopologyExcluded
	}
	now := sc.c.clk.source().Now()
	if work.eligibility != sc.eligibility.stamp {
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
	if err := work.key.start(expired); err != nil {
		return err
	}
	sc.ctl.startHappened(&sc.demand, work.key.cacheKey())
	sc.noteAffinityStartLocked(work.affinity, candidate.ID)
	sc.reservation = nil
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

func (ctl *SessionController) reportAttemptFailure(key CarrierCacheKey, retry time.Duration) {
	_ = ctl.cache.applyFeedback(key, CacheFailed, CarrierObservation{}, cacheFeedback{retry: retry})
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
		// A role flip is a capacity change: hosts watching Capacity.Changed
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
