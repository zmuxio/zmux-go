package zmux

import (
	"cmp"
	"slices"
)

// QuotaRoles reports the primary and standby members of a quota with a
// PrimaryPercent, as last applied, each in MemberID order.
type QuotaRoles struct {
	Group            GroupID
	Quota            QuotaID
	Primary, Standby []MemberID
	PrimaryPercent   int
}

// roleMember is one member of a ratio quota in the role evaluation.
type roleMember struct {
	candidate Candidate
	score     CarrierScore
	id        MemberID
	// rank is the candidate's position in the controller order; an
	// unranked candidate has rank len(order) and ranked false.
	rank   int
	ranked bool
	// settled: every expected direction is stable.
	settled bool
	// degraded: a quota direction of the candidate is degraded.
	degraded bool
	// primary is the member's role before this evaluation.
	primary bool
}

// primaryCount is the number of primaries among n members: at least one
// while any member exists.
func primaryCount(n, percent int) int {
	if n == 0 {
		return 0
	}
	return max(1, n*percent/100)
}

// passesUpgradeGate reports whether a candidate's score may displace an
// incumbent whose upgrade score times the upgrade ratio is floor: at least
// three recent successful handshakes and an upgrade score of at least floor. A
// pending retry is the caller's check.
func passesUpgradeGate(score CarrierScore, floor float64) bool {
	return score.upgradeReady && score.UpgradeScore >= floor
}

// rolePromotes reports whether challenger x, ranked strictly before the
// incumbent primary y, takes y's place once it is settled. A better standby status or
// tier, registration order under static choice, or y's candidate being
// unranked, is a standing preference. Under score ranking at the same
// standby status and tier, x must pass the upgrade gate against y. A
// degraded challenger, or one with a pending retry, waits.
func rolePromotes(d160 bool, ratio float64, x, y roleMember) bool {
	if x.degraded || !x.score.retryAt().IsZero() {
		return false
	}
	if !y.ranked || x.candidate.Standby != y.candidate.Standby || x.candidate.Tier != y.candidate.Tier || !d160 {
		return true
	}
	return passesUpgradeGate(x.score, y.score.UpgradeScore*ratio)
}

// choosePrimaries assigns the roles of a quota's members, given in rank
// order (candidate rank, then MemberID). It keeps the previous primaries
// where it can: it demotes the worst-ranked primaries when there are too
// many, promotes the best-ranked standbys when there are too few, and then
// swaps a standby in for the worst-ranked primary only when the standby's
// candidate ranks strictly before it and promotes reports a decisive lead.
// Members of the same candidate never swap. A standby whose swap only waits
// for it to settle is returned as unsettled.
func choosePrimaries(percent int, members []roleMember, promotes func(x, y roleMember) bool) (primary []bool, unsettled []MemberID) {
	k := primaryCount(len(members), percent)
	primary = make([]bool, len(members))
	count := 0
	for i, m := range members {
		if m.primary {
			primary[i] = true
			count++
		}
	}
	for i := len(members) - 1; i >= 0 && count > k; i-- {
		if primary[i] {
			primary[i] = false
			count--
		}
	}
	for i := 0; i < len(members) && count < k; i++ {
		if !primary[i] {
			primary[i] = true
			count++
		}
	}
	// Each swap moves a primary to a strictly better rank, so this ends.
	for {
		worst := -1
		for i, p := range slices.Backward(primary) {
			if p {
				worst = i
				break
			}
		}
		swapped := false
		for i := 0; worst >= 0 && i < len(members) && members[i].rank < members[worst].rank; i++ {
			if primary[i] || !promotes(members[i], members[worst]) {
				continue
			}
			if members[i].settled {
				primary[i], primary[worst] = true, false
				swapped = true
				break
			}
			if !slices.Contains(unsettled, members[i].id) {
				unsettled = append(unsettled, members[i].id)
			}
		}
		if !swapped {
			return primary, unsettled
		}
	}
}

// roleInput is one member of a ratio quota: matched, complete and not
// draining.
type roleInput struct {
	candidate CandidateID
	id        MemberID
	settled   bool
	held      bool
	// primary is the member's role before this evaluation.
	primary bool
}

// roleRanking is what the role evaluation reads of the controller: the
// quota's candidates in controller order, their scores under score
// ranking, the upgrade ratio and the session's degraded candidates.
type roleRanking struct {
	scores   map[CandidateID]CarrierScore
	degraded func(CandidateID) bool
	order    []Candidate
	ratio    float64
	d160     bool
}

// evaluateRoles returns the primary members of one quota and the standbys
// that only have to settle to become one. Zero percent keeps every member primary. A held member keeps its role and is not
// counted in n.
func evaluateRoles(percent int, rk roleRanking, in []roleInput) (map[MemberID]bool, []MemberID) {
	out := make(map[MemberID]bool, len(in))
	rank := make(map[CandidateID]int, len(rk.order))
	byID := make(map[CandidateID]Candidate, len(rk.order))
	for i, c := range rk.order {
		rank[c.ID], byID[c.ID] = i, c
	}
	var members []roleMember
	for _, m := range in {
		if percent == 0 {
			out[m.id] = true
			continue
		}
		if m.held {
			out[m.id] = m.primary
			continue
		}
		r, ok := rank[m.candidate]
		if !ok {
			r = len(rk.order)
		}
		members = append(members, roleMember{candidate: byID[m.candidate], score: rk.scores[m.candidate],
			id: m.id, rank: r, ranked: ok, settled: m.settled, primary: m.primary})
	}
	slices.SortFunc(members, func(a, b roleMember) int {
		return cmp.Or(cmp.Compare(a.rank, b.rank), cmp.Compare(a.id, b.id))
	})
	primary, unsettled := choosePrimaries(percent, members, func(x, y roleMember) bool {
		x.degraded = rk.degraded != nil && rk.degraded(x.candidate.ID)
		return rolePromotes(rk.d160, rk.ratio, x, y)
	})
	for i, m := range members {
		out[m.id] = primary[i]
	}
	return out, unsettled
}

// assignRoles marks the standby members of every quota with a
// PrimaryPercent and returns those whose promotion only waits for them to
// settle.
func (sc *SessionControl) assignRoles(reg *candidateRegistry, preferences []matchedPreference) (unsettled []MemberID) {
	byQuota := make(map[*MemberQuota][]int)
	var quotas []*MemberQuota
	for i, item := range preferences {
		if q := item.slot.quota; q.PrimaryPercent != 0 {
			if _, ok := byQuota[q]; !ok {
				quotas = append(quotas, q)
			}
			byQuota[q] = append(byQuota[q], i)
		}
	}
	for _, q := range quotas {
		group := preferences[byQuota[q][0]].slot.group.ID
		ids := make([]CandidateID, 0, len(q.Candidates))
		for _, c := range q.Candidates {
			ids = append(ids, c.ID)
		}
		rk := roleRanking{order: sc.ctl.rankIn(reg, ids, func(c Candidate) bool { return len(c.Layout) != 0 }), ratio: sc.ctl.opts.UpgradeRatio.v,
			d160: sc.ctl.opts.Choice == ChoiceD160}
		rk.degraded = func(id CandidateID) bool { return sc.candidateDegraded(id, q.Directions) }
		// Scores rank only under score ranking; a pending retry holds back a
		// swap under every choice.
		rk.scores = make(map[CandidateID]CarrierScore, len(rk.order))
		for _, c := range rk.order {
			rk.scores[c.ID] = sc.ctl.cache.Score(c.CacheKey, c.Kind, c.Variant)
		}
		in := make([]roleInput, 0, len(byQuota[q]))
		for _, i := range byQuota[q] {
			m := preferences[i].member
			installed, ok := sc.preferences[m.ID]
			in = append(in, roleInput{candidate: m.Candidate, id: m.ID, settled: m.Stable == m.Expected, held: m.Held != 0,
				primary: ok && installed.group == group && installed.quota == q.ID && !installed.standby})
		}
		primary, waiting := evaluateRoles(q.PrimaryPercent, rk, in)
		unsettled = append(unsettled, waiting...)
		for _, i := range byQuota[q] {
			preferences[i].standby = !primary[preferences[i].member.ID]
		}
	}
	return unsettled
}

// candidateDegraded reports whether the session currently degrades one of
// the directions of the candidate.
func (sc *SessionControl) candidateDegraded(id CandidateID, directions Directions) bool {
	if sc.c == nil {
		return false
	}
	var degraded bool
	sc.c.peek(func() {
		degraded = !sc.degradationUntilLocked(id, directions, sc.c.clk.source().Now()).IsZero()
	})
	return degraded
}

// withStandby marks every direction of the member standby.
func withStandby(m MemberSpec) MemberSpec {
	m.Attachments = slices.Clone(m.Attachments)
	for i := range m.Attachments {
		a := &m.Attachments[i]
		if a.Directions&Send != 0 {
			a.Options.SendStandby = Set(true)
		}
		if a.Directions&Receive != 0 {
			a.Options.ReceiveStandby = Set(true)
		}
	}
	return m
}

// rolesLocked reports the applied roles of the target's ratio quotas.
func (sc *SessionControl) rolesLocked() []QuotaRoles {
	var out []QuotaRoles
	for _, g := range sc.target.Groups {
		for _, q := range g.Quotas {
			if q.PrimaryPercent == 0 {
				continue
			}
			r := QuotaRoles{Group: g.ID, Quota: q.ID, PrimaryPercent: q.PrimaryPercent}
			for id, p := range sc.preferences {
				if p.group != g.ID || p.quota != q.ID {
					continue
				}
				if p.standby {
					r.Standby = append(r.Standby, id)
				} else {
					r.Primary = append(r.Primary, id)
				}
			}
			slices.Sort(r.Primary)
			slices.Sort(r.Standby)
			out = append(out, r)
		}
	}
	return out
}
