package zmux

import (
	"sync"
	"time"
	"weak"
)

// dueStarts names the start opportunities of one demand owner; it does
// not deduplicate. The once-per-opportunity rule lives in exactly one
// place, the key owner's suppression counter (CarrierCache.suppressStart),
// keyed by (key, demand owner, opportunity): every blocked start is
// reported to it. All opportunities end when the target revision (or the
// group, quota or upgrade it plans) changes, the demand is satisfied or the
// recovery demand is withdrawn. The one on a key also ends when the key's
// start happened: the key owner then forgets it (startHappened), so the
// demand keeps no state per key. A change of
// the missing directions alone keeps it: an unstarted start whose need
// widens from Send to Both is still the same outstanding start. Resource
// notifications and rescans recheck it without opening a new one.
type dueStarts struct {
	mu    sync.Mutex
	owner *startOwner // the demand owner; a takeover hands it on
	plan  retryPlan
	epoch uint64
	// stagger is the recovery race stagger: no recovery start is due
	// before it. recover sets it where it schedules the stagger.
	stagger time.Time
}

// startOwner identifies a demand owner to the key owner's counter.
type startOwner struct{ _ byte }

// startOpportunity is one start opportunity of one demand owner.
type startOpportunity struct {
	startSlot
	epoch uint64
}

// startSlot is a blocked start's place in the key owner's counter. slot
// tells apart the starts of one opportunity that wait at once (the further
// slots of an affinity quota behind its attempt); 0 otherwise.
type startSlot struct {
	owner weak.Pointer[startOwner]
	slot  uint64
}

type retryPlan struct {
	revision uint64
	need     Directions
	group    GroupID
	quota    QuotaID
	upgrade  CandidateID
}

func (m *dueStarts) prepare(plan reconcilePlan) {
	key := retryPlan{revision: plan.revision, need: plan.need, upgrade: plan.upgrade}
	group, quota := plan.group, plan.quota
	if len(plan.choices) != 0 {
		// Passing a gated group on to the next keeps the opportunity of
		// the plan's first choice.
		group, quota = plan.choices[0].group, plan.choices[0].quota
		key.upgrade = plan.choices[0].upgrade
	}
	if group != nil {
		key.group = group.ID
	}
	if quota != nil {
		key.quota = quota.ID
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	ended := m.plan.need != 0 && key.need == 0 // satisfied or withdrawn
	prev := m.plan
	prev.need = key.need
	m.plan = key
	if prev != key || ended {
		m.epoch++
	}
}

// transfer hands the demand's opportunities, ordinary and recovery alike,
// to its successor at a binding commit: identity and epoch move over and
// no new opportunity opens at the cut. m goes on under a new identity.
func (m *dueStarts) transfer(next *dueStarts, revision uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	next.plan = m.plan
	next.plan.revision = revision
	next.owner, next.epoch = m.ownerLocked(), m.epoch
	m.owner = nil
}

func (m *dueStarts) recovery() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.plan.need != 0
}

// setStagger records the recovery race stagger recover scheduled.
func (m *dueStarts) setStagger(at time.Time) {
	m.mu.Lock()
	m.stagger = at
	m.mu.Unlock()
}

func (m *dueStarts) raceStagger() time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.stagger
}

func (m *dueStarts) opportunity() startOpportunity {
	m.mu.Lock()
	defer m.mu.Unlock()
	return startOpportunity{owner: weak.Make(m.ownerLocked()), epoch: m.epoch}
}

func (m *dueStarts) ownerLocked() *startOwner {
	if m.owner == nil {
		m.owner = new(startOwner)
	}
	return m.owner
}

// suppressStart reports a blocked start of demand on key. A recovery start
// counts only once its scheduled retry and its race stagger arrived;
// waiting for them is no suppression.
func (ctl *SessionController) suppressStart(demand *controllerDemand, key CarrierCacheKey, grace time.Time, err error) {
	var recovery *Conn
	var stagger time.Time
	if demand.session != nil && demand.starts.recovery() {
		recovery, stagger = demand.session, demand.starts.raceStagger()
	}
	ctl.cache.suppressStart(key, demand.starts.opportunity(), suppressionReason(err), recovery, grace, stagger)
}

// suppressWaitingStarts reports the n further starts of demand's current
// opportunity on key that wait behind its own attempt: one each, once.
func (ctl *SessionController) suppressWaitingStarts(demand *controllerDemand, key CarrierCacheKey, n int, err error) {
	opp := demand.starts.opportunity()
	for i := range n {
		opp.slot = uint64(i) + 1
		ctl.cache.suppressStart(key, opp, suppressionReason(err), nil, time.Time{}, time.Time{})
	}
}

// startHappened ends demand's opportunity on key, whose start happened or
// whose candidate is gone: its next blocked start there is a new one.
func (ctl *SessionController) startHappened(demand *controllerDemand, key CarrierCacheKey) {
	ctl.cache.forgetSuppressed(key, demand.starts.opportunity().owner)
}
