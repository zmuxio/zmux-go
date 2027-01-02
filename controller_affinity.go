package zmux

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
)

// QuotaAffinity keeps a quota on one carrier candidate at a time.
// The zero value disables affinity.
type QuotaAffinity struct {
	Enabled bool
	// ReturnHold is how long a better-ranked candidate must stay free of
	// faults and cooldown before the quota returns to it. Zero selects the
	// default (10 min); negative disables automatic return.
	ReturnHold time.Duration
}

const defaultReturnHold = 10 * time.Minute

func (a QuotaAffinity) hold() time.Duration {
	if a.ReturnHold == 0 {
		return defaultReturnHold
	}
	return a.ReturnHold
}

// AffinityCause says why a quota's anchor candidate changed.
type AffinityCause uint8

// Causes of EventQuotaCarrierChanged.
const (
	// AffinityAdopted derives the anchor from the members a binding adopts.
	AffinityAdopted AffinityCause = iota + 1
	// AffinityInitial is the first confirmed member of a quota without an anchor.
	AffinityInitial
	// AffinityFailover is a member confirmed while the anchor was unavailable.
	AffinityFailover
	// AffinityReturn is a confirmed return to a better-ranked candidate.
	AffinityReturn
	// AffinityRemoved clears an anchor that left the target.
	AffinityRemoved
)

var affinityCauseNames = [...]string{"", "adopted", "initial", "failover", "return", "removed"}

// String returns the name the API specification uses ("failover", ...).
func (c AffinityCause) String() string {
	if int(c) < len(affinityCauseNames) {
		return affinityCauseNames[c]
	}
	return "AffinityCause(?)"
}

// AffinityBlocker classifies the anchor's unavailability.
type AffinityBlocker uint8

// Blocker classes of a failover, named by their blocking reasons.
const (
	// AffinityBlockerNone is an available anchor.
	AffinityBlockerNone AffinityBlocker = iota
	// AffinityBlockerCooling is an ordinary cooldown or fresh host
	// degradation evidence for a quota direction.
	AffinityBlockerCooling
	// AffinityBlockerPeerRetry is an authenticated peer retry.
	AffinityBlockerPeerRetry
	// AffinityBlockerRefusalBackoff is a protocol Join refusal backoff.
	AffinityBlockerRefusalBackoff
	// AffinityBlockerUnauthorized is a topology exclusion, a withdrawn
	// authorization or a candidate no longer in the quota.
	AffinityBlockerUnauthorized
	// AffinityBlockerCoverage is a layout that does not cover the quota's directions.
	AffinityBlockerCoverage
)

var affinityBlockerNames = [...]string{"", "cooling", "peer_retry", "refusal_backoff", "unauthorized", "coverage"}

// String returns the blocking reason's name ("cooling", ...).
func (b AffinityBlocker) String() string {
	if int(b) < len(affinityBlockerNames) {
		return affinityBlockerNames[b]
	}
	return "AffinityBlocker(?)"
}

// errRefusalCooling is the cooldown of a protocol refusal.
var errRefusalCooling = fmt.Errorf("%w: %w", ErrCarrierCooling, ErrCarrierRefused)

// affinityBlocker maps an admission blocker to its class.
func affinityBlocker(err error) AffinityBlocker {
	switch {
	case err == nil:
		return AffinityBlockerNone
	case errors.Is(err, ErrNoDirectionCoverage):
		return AffinityBlockerCoverage
	case errors.Is(err, ErrPeerRetry):
		return AffinityBlockerPeerRetry
	case errors.Is(err, ErrCarrierRefused):
		return AffinityBlockerRefusalBackoff
	case errors.Is(err, ErrCarrierCooling), errors.Is(err, ErrCandidateDegraded):
		return AffinityBlockerCooling
	}
	return AffinityBlockerUnauthorized
}

// AffinitySwitches counts a binding's anchor switches by cause. Initial and
// adopted anchors publish their event without counting.
type AffinitySwitches struct {
	Failover, Return, Removed uint64
}

func (s *AffinitySwitches) add(c AffinityCause) {
	switch c {
	case AffinityFailover:
		s.Failover++
	case AffinityReturn:
		s.Return++
	case AffinityRemoved:
		s.Removed++
	case AffinityAdopted, AffinityInitial:
	}
}

// QuotaAffinityView reports one affinity quota in a ControllerSnapshot.
type QuotaAffinityView struct {
	// Block classifies the anchor's unavailability.
	Block  AffinityBlocker
	Group  GroupID
	Quota  QuotaID
	Anchor CandidateID
	// ReturnCandidate is the better-ranked candidate the quota would
	// return to, and ReturnEligibleAt (owner time) when its hold ends;
	// zero when it has no fault in the process.
	ReturnCandidate  CandidateID
	ReturnEligibleAt time.Time
}

type quotaKey struct {
	group GroupID
	quota QuotaID
}

// quotaAnchor is the per-quota affinity state. The connection owner guards
// it; syncAffinityLocked is its only writer apart from recording a start.
type quotaAnchor struct {
	blocker error // of the pending failover
	anchor  CandidateID
	pending CandidateID // started for failover, return or the initial anchor
	known   map[MemberID]bool
	// replacing names the quota's members a host ReplaceIntent retires;
	// once they all drain the anchor is derived again (adopted).
	replacing map[MemberID]bool
	cause     AffinityCause
}

// affinityView is the plan's read-only copy of one quota's state.
type affinityView struct {
	reg       *candidateRegistry // the table the view was built from
	group     *GroupTarget
	quota     *MemberQuota
	blocks    map[CandidateID]error // nil entry: available
	retry     map[CandidateID]time.Time
	members   []MemberSnapshot
	anchor    CandidateID
	pending   CandidateID
	pendCause AffinityCause
}

// affinityChoice is the single candidate a plan starts for an affinity quota.
type affinityChoice struct {
	blocker   error
	key       quotaKey
	candidate CandidateID
	cause     AffinityCause // zero: no automatic switch
	retry     time.Time     // a skipped candidate becomes eligible again
}

func targetHasAffinity(t SessionTarget) bool {
	return slices.ContainsFunc(t.Groups, func(g GroupTarget) bool {
		return slices.ContainsFunc(g.Quotas, func(q MemberQuota) bool { return q.Affinity.Enabled })
	})
}

// unavailable classifies a candidate of q by the carrier admission blockers
// only. Waits (an attempt in flight, permits, DialAfter, holds) are not
// unavailability.
func (sc *SessionControl) unavailableLocked(reg *candidateRegistry, q *MemberQuota, id CandidateID, now time.Time) error {
	if !hasCandidate(q, id) {
		return ErrNoEligibleCandidate
	}
	c := reg.candidate(id)
	if c.Opener == nil {
		return ErrNoEligibleCandidate
	}
	dirs := candidateDirections(c)
	if dirs&q.Directions != q.Directions {
		return ErrNoDirectionCoverage
	}
	score := sc.ctl.cache.Score(c.CacheKey, c.Kind, c.Variant)
	switch {
	case now.Before(score.PeerRetryUntil) && !score.PeerRetryUntil.Before(score.CoolingUntil):
		return ErrPeerRetry
	case now.Before(score.CoolingUntil) && score.CooldownReason == CooldownRejected:
		return errRefusalCooling
	case now.Before(score.CoolingUntil):
		return ErrCarrierCooling
	case !sc.c.s.CandidateAllowed(string(id), core.Directions(dirs)):
		return ErrTopologyExcluded
	}
	return nil
}

// matchedByQuota assigns members to quotas as plan does, without the
// retirement exclusions of a replacement intent.
func matchedByQuota(target SessionTarget, members []MemberSnapshot) map[quotaKey][]MemberSnapshot {
	slots := slotsFor(target, len(members))
	owners := matchMembers(slots, members, nil)
	out := make(map[quotaKey][]MemberSnapshot)
	for i, slot := range owners {
		if slot >= 0 {
			k := quotaKey{slots[slot].group.ID, slots[slot].quota.ID}
			out[k] = append(out[k], members[i])
		}
	}
	return out
}

// deriveAnchor picks the candidate with the most matched, non-draining,
// non-held members stable in all their expected directions; ties go to the earliest confirmed member,
// then registration order.
func (ctl *SessionController) deriveAnchor(members []MemberSnapshot) CandidateID {
	type tally struct {
		first time.Time
		id    CandidateID
		n     int
	}
	var all []tally
	for _, m := range members {
		if m.Draining || m.Held != 0 || !m.Complete || m.Stable != m.Expected {
			continue
		}
		i := slices.IndexFunc(all, func(t tally) bool { return t.id == m.Candidate })
		if i < 0 {
			all = append(all, tally{id: m.Candidate, first: m.JoinedAt})
			i = len(all) - 1
		}
		all[i].n++
		if m.JoinedAt.Before(all[i].first) {
			all[i].first = m.JoinedAt
		}
	}
	if len(all) == 0 {
		return ""
	}
	reg := ctl.candidates()
	slices.SortStableFunc(all, func(a, b tally) int {
		return cmp.Or(cmp.Compare(b.n, a.n), a.first.Compare(b.first), cmp.Compare(reg.position(a.id), reg.position(b.id)))
	})
	return all[0].id
}

// syncAffinityLocked commits the anchor changes the observed members imply
// and returns the plan's copy of every affinity quota.
func (sc *SessionControl) syncAffinityLocked(target SessionTarget, v CapacitySnapshot) map[quotaKey]affinityView {
	if !sc.currentLocked(target.Revision) {
		return nil
	}
	now := sc.c.clk.source().Now()
	reg := sc.ctl.candidates()
	matched := matchedByQuota(target, v.Members)
	live := make(map[quotaKey]bool)
	views := make(map[quotaKey]affinityView)
	var quotas []QuotaAffinityView
	for gi := range target.Groups {
		g := &target.Groups[gi]
		for qi := range g.Quotas {
			q := &g.Quotas[qi]
			if !q.Affinity.Enabled {
				continue
			}
			k := quotaKey{g.ID, q.ID}
			live[k] = true
			members := matched[k]
			slices.SortStableFunc(members, func(a, b MemberSnapshot) int {
				return cmp.Or(a.JoinedAt.Compare(b.JoinedAt), cmp.Compare(a.ID, b.ID))
			})
			st := sc.anchors[k]
			if st == nil {
				if sc.anchors == nil {
					sc.anchors = make(map[quotaKey]*quotaAnchor)
				}
				st = &quotaAnchor{known: make(map[MemberID]bool)}
				sc.anchors[k] = st
				if derived := sc.ctl.deriveAnchor(members); derived != "" {
					sc.changeAnchorLocked(k, st, derived, AffinityAdopted, nil)
					for _, m := range members {
						st.known[m.ID] = true
					}
				}
			}
			for id := range st.replacing {
				if !intentsName(target.Replace, id) {
					delete(st.replacing, id)
				}
			}
			for _, r := range target.Replace {
				for _, id := range r.Members {
					if i := slices.IndexFunc(members, func(m MemberSnapshot) bool { return m.ID == id }); i >= 0 && !members[i].Draining {
						if st.replacing == nil {
							st.replacing = make(map[MemberID]bool)
						}
						st.replacing[id] = true
					}
				}
			}
			replacing := len(st.replacing) != 0
			if st.anchor != "" && !hasCandidate(q, st.anchor) && !replacing {
				sc.changeAnchorLocked(k, st, "", AffinityRemoved, nil)
			}
			present := make(map[MemberID]bool, len(members))
			for _, m := range members {
				present[m.ID] = true
				if st.known[m.ID] || m.Draining {
					continue
				}
				st.known[m.ID] = true
				switch {
				case replacing:
					// The host directs the replacement; the anchor follows its outcome.
				case st.anchor == "":
					sc.changeAnchorLocked(k, st, m.Candidate, AffinityInitial, nil)
				case m.Candidate == st.anchor:
				case m.Candidate == st.pending && st.cause == AffinityReturn:
					sc.changeAnchorLocked(k, st, m.Candidate, AffinityReturn, nil)
				case m.Candidate == st.pending && st.cause == AffinityFailover:
					sc.changeAnchorLocked(k, st, m.Candidate, AffinityFailover, st.blocker)
				default:
					// A recovery member confirms while the anchor is unavailable.
					if err := sc.unavailableLocked(reg, q, st.anchor, now); err != nil {
						sc.changeAnchorLocked(k, st, m.Candidate, AffinityFailover, err)
					}
				}
			}
			for id := range st.known {
				if !present[id] {
					delete(st.known, id)
				}
			}
			if replacing && !slices.ContainsFunc(members, func(m MemberSnapshot) bool { return st.replacing[m.ID] && !m.Draining }) {
				if derived := sc.ctl.deriveAnchor(members); derived != "" {
					st.replacing = nil
					sc.rederivations++
					sc.changeAnchorLocked(k, st, derived, AffinityAdopted, nil)
				}
			}
			view := affinityView{reg: reg, group: g, quota: q, members: members, anchor: st.anchor, pending: st.pending, pendCause: st.cause,
				blocks: make(map[CandidateID]error, len(q.Candidates)), retry: make(map[CandidateID]time.Time, len(q.Candidates))}
			for _, c := range q.Candidates {
				view.blocks[c.ID] = sc.unavailableLocked(reg, q, c.ID, now)
				if view.blocks[c.ID] == nil && !sc.degradationUntilLocked(c.ID, q.Directions, now).IsZero() {
					view.blocks[c.ID] = ErrCandidateDegraded
				}
				cand := reg.candidate(c.ID)
				view.retry[c.ID] = sc.ctl.cache.faultRetryAt(candKey(cand.CacheKey, cand))
			}
			views[k] = view
			report := QuotaAffinityView{Group: g.ID, Quota: q.ID, Anchor: st.anchor}
			if st.anchor != "" {
				report.Block = affinityBlocker(view.blocks[st.anchor])
				report.ReturnCandidate, report.ReturnEligibleAt, _ = sc.ctl.returnTarget(view, now)
			}
			quotas = append(quotas, report)
		}
	}
	for k := range sc.anchors {
		if !live[k] {
			delete(sc.anchors, k) // quota removed or affinity disabled: no event
		}
	}
	sc.view.Quotas = quotas
	return views
}

// commitAffinityLocked runs the affinity commit inside the owner commit that
// changed the members or the target.
func (sc *SessionControl) commitAffinityLocked() {
	if sc.c.control == sc && targetHasAffinity(sc.target) {
		sc.syncAffinityLocked(sc.target, sc.c.capacityLocked())
	}
}

func (sc *SessionControl) changeAnchorLocked(k quotaKey, st *quotaAnchor, to CandidateID, cause AffinityCause, blocker error) {
	from := st.anchor
	st.anchor = to
	st.pending, st.cause, st.blocker = "", 0, nil
	if from == to {
		return
	}
	sc.view.AffinitySwitches.add(cause)
	sc.c.events.push(Event{Kind: EventQuotaCarrierChanged, BindingGeneration: sc.view.BindingGeneration, Revision: sc.target.Revision,
		Group: k.group, Quota: k.quota, FromCandidate: from, ToCandidate: to, AffinityCause: cause, Blocker: affinityBlocker(blocker)})
}

// notePending records the candidate started for a failover, a return
// or the first anchor, so that its confirmation names the right cause.
func (sc *SessionControl) noteAffinityStartLocked(choice *affinityChoice, started CandidateID) {
	if choice == nil || choice.cause == 0 {
		return
	}
	if st := sc.anchors[choice.key]; st != nil && st.anchor != started {
		st.pending, st.cause, st.blocker = started, choice.cause, choice.blocker
	}
}

// growthChoice selects the one candidate every start of the quota uses in
// this reconciliation. An empty candidate means none is available.
func (ctl *SessionController) growthChoice(k quotaKey, v affinityView, r retirement) *affinityChoice {
	ch := &affinityChoice{key: k}
	now := ctl.opts.ClockDomain.clockSource().Now()
	available := func(id CandidateID) bool {
		if until, avoid := r.avoidedUntil(id, now); avoid {
			ch.retry = earliest(ch.retry, until)
			return false
		}
		block, ok := v.blocks[id]
		return ok && block == nil
	}
	if v.anchor != "" && available(v.anchor) {
		ch.candidate = v.anchor
		return ch
	}
	if v.pending != "" && v.pending != v.anchor && available(v.pending) && v.pendCause != AffinityReturn {
		ch.candidate, ch.cause = v.pending, v.pendCause
	} else {
		for _, c := range ctl.orderIn(v.reg, quotaIDs(v.quota), false) {
			if c.ID != v.anchor && available(c.ID) {
				ch.candidate, ch.cause = c.ID, AffinityInitial
				break
			}
		}
	}
	if v.anchor != "" && ch.candidate != "" {
		ch.cause = 0
		if _, avoided := r.avoidedUntil(v.anchor, now); !avoided && v.blocks[v.anchor] != nil {
			ch.cause, ch.blocker = AffinityFailover, v.blocks[v.anchor]
		}
	}
	return ch
}

func quotaIDs(q *MemberQuota) []CandidateID {
	ids := make([]CandidateID, 0, len(q.Candidates))
	for _, c := range q.Candidates {
		ids = append(ids, c.ID)
	}
	return ids
}

// returnTarget prefers the highest-ranked ready return. Otherwise it
// reports the first hold to expire, breaking ties by rank.
func (ctl *SessionController) returnTarget(v affinityView, now time.Time) (CandidateID, time.Time, bool) {
	hold := v.quota.Affinity.hold()
	if hold < 0 || v.anchor == "" {
		return "", time.Time{}, false
	}
	a := v.reg.candidate(v.anchor)
	anchorScore := ctl.cache.Score(a.CacheKey, a.Kind, a.Variant)
	var future CandidateID
	var earliestAt time.Time
	for _, h := range ctl.orderIn(v.reg, quotaIDs(v.quota), false) {
		if h.ID == v.anchor {
			break
		}
		if err := v.blocks[h.ID]; err != nil && !retryGate(err) {
			continue
		}
		score := ctl.cache.Score(h.CacheKey, h.Kind, h.Variant)
		if ctl.opts.Choice == ChoiceD160 && h.Tier == a.Tier && h.Standby == a.Standby && !passesUpgradeGate(score, anchorScore.UpgradeScore*ctl.opts.UpgradeRatio.v) {
			continue
		}
		at := score.retryAt()
		if since := v.retry[h.ID]; !since.IsZero() {
			at = latest(at, since.Add(hold))
		}
		if v.blocks[h.ID] == nil && !now.Before(at) {
			return h.ID, at, true
		}
		if now.Before(at) && (future == "" || at.Before(earliestAt)) {
			future, earliestAt = h.ID, at
		}
	}
	return future, earliestAt, false
}

// planAffinity adds one replacement choice per eligible affinity quota: a
// due return, otherwise a member off the anchor converges to it. A member
// that converged first would have to move once more after the return. Both
// wait until any member of the anchor has settled, a kept one included, and
// pause while the anchor is unavailable. When only that is missing, the
// anchor's members are listed as unsettled. Kept members are never replaced.
func (sc *SessionControl) planAffinity(p *reconcilePlan, views map[quotaKey]affinityView, target SessionTarget) {
	now := sc.c.clk.source().Now()
	for gi := range target.Groups {
		g := &target.Groups[gi]
		for qi := range g.Quotas {
			k := quotaKey{g.ID, g.Quotas[qi].ID}
			v, ok := views[k]
			if !ok || v.anchor == "" {
				continue
			}
			if err := v.blocks[v.anchor]; err != nil {
				if retryGate(err) {
					a := v.reg.candidate(v.anchor)
					p.next = earliest(p.next, sc.ctl.cache.Score(a.CacheKey, a.Kind, a.Variant).retryAt())
				}
				continue
			}
			anchored := false
			var onAnchor, foreign *MemberSnapshot
			var unsettled []MemberID
			for i := range v.members {
				m := &v.members[i]
				switch {
				case m.Draining || m.Held != 0:
				case m.Candidate != v.anchor:
					if !m.Kept {
						foreign = cmp.Or(foreign, m)
					}
				default:
					if m.Stable == m.Expected {
						anchored = true
					} else {
						unsettled = append(unsettled, m.ID)
					}
					if !m.Kept {
						onAnchor = cmp.Or(onAnchor, m)
					}
				}
			}
			var back CandidateID
			if onAnchor != nil {
				h, at, due := sc.ctl.returnTarget(v, now)
				switch {
				case h == "":
				case due:
					back = h
				default:
					p.next = earliest(p.next, at)
				}
			}
			if back == "" && foreign == nil {
				continue
			}
			if !anchored {
				p.unsettled = append(p.unsettled, unsettled...)
				continue
			}
			choice := groupChoice{group: v.group, quota: v.quota, affinity: &affinityChoice{key: k}}
			if back != "" {
				choice.drain, choice.upgrade = []MemberID{onAnchor.ID}, back
				choice.affinity.cause = AffinityReturn
			} else {
				choice.drain, choice.upgrade = []MemberID{foreign.ID}, v.anchor
			}
			choice.affinity.candidate = choice.upgrade
			p.choices = append(p.choices, choice)
		}
	}
}

// affinityAnchors lists the available anchors recovery ranks first within
// a stage and tier.
func affinityAnchors(views map[quotaKey]affinityView) map[CandidateID]bool {
	var out map[CandidateID]bool
	for _, v := range views {
		if v.anchor != "" {
			if out == nil {
				out = make(map[CandidateID]bool)
			}
			out[v.anchor] = true
		}
	}
	return out
}

// holdAffinityStarts accounts for the starts an affinity quota's own attempt
// holds back: the binding runs one attempt at a time, so while it is in
// flight every further unfilled slot waits for the same key. Each waiting
// start counts one in-flight suppression in the attempt's opportunity
// through the one suppression counter, so a repeat adds nothing; the
// snapshot reports the wait.
func (sc *SessionControl) holdAffinityStarts(revision uint64, p reconcilePlan, c Candidate) bool {
	if p.affinity == nil || p.quota == nil || len(p.drain) != 0 {
		return false
	}
	matched := 0
	for _, m := range p.preferences {
		if m.slot.quota == p.quota {
			matched++
		}
	}
	waiting := p.quota.Count - matched - 1
	if waiting <= 0 {
		return false
	}
	sc.c.peek(func() {
		if sc.currentLocked(revision) {
			sc.ctl.suppressWaitingStarts(&sc.demand, candKey(c.CacheKey, c), waiting, ErrCarrierInFlight)
		}
	})
	sc.setProgress(revision, p.deficit, time.Time{}, ErrCarrierInFlight)
	return true
}

// endAffinityHold ends the wait reported while the attempt was in flight.
func (sc *SessionControl) endAffinityHold(revision uint64, p reconcilePlan, _ Candidate, held bool) {
	if !held {
		return
	}
	sc.setProgress(revision, p.deficit, time.Time{}, nil)
}
