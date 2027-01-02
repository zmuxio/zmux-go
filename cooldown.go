package zmux

import (
	"cmp"
	"errors"
	"maps"
	"math"
	"slices"
	"time"

	"github.com/djylb/timeshim"
)

// CarrierCacheKey identifies a candidate's retry state, shared across sessions.
type CarrierCacheKey struct {
	Key     string
	Kind    CarrierKind
	Variant string
}

// CooldownReason identifies the fault that began a local cooldown.
type CooldownReason string

// Reasons a fault opens a cooldown interval.
const (
	CooldownAttempt   CooldownReason = "attempt"
	CooldownRejected  CooldownReason = "rejected"
	CooldownShortDrop CooldownReason = "short_drop"
	CooldownLateDrop  CooldownReason = "late_drop"
)

// CooldownEvent is a committed change to the local cooldown schedule.
type CooldownEvent interface {
	CandidateKey() CarrierCacheKey
	cooldownEvent()
}

// CooldownStarted is committed once for each qualifying fault episode,
// before the cache grants another retry. Times use the cache clock domain.
type CooldownStarted struct {
	Key                      CarrierCacheKey
	Episode                  uint64
	Level                    int64
	Reason                   CooldownReason
	StartedAt, RetryAt       time.Time
	NominalWait, SampledWait time.Duration
}

// CandidateKey returns the key whose retry state changed.
func (e CooldownStarted) CandidateKey() CarrierCacheKey { return e.Key }
func (CooldownStarted) cooldownEvent()                  {}

// CooldownReset reports a host reset, a healthy or quiet interval, or
// survival of a member that joined at or after the last fault.
// A zero episode identifies imported state.
type CooldownReset struct {
	Key     CarrierCacheKey
	Episode uint64
	ResetAt time.Time
}

// CandidateKey returns the key whose retry state changed.
func (e CooldownReset) CandidateKey() CarrierCacheKey { return e.Key }
func (CooldownReset) cooldownEvent()                  {}

// CooldownRetracted reports that a provisional cooldown round was withdrawn:
// when its session's outage began (an onset drop) or when the session
// reconnected. Level is the restored level; RetryAt is the restored retry
// time, zero when no wait remains.
type CooldownRetracted struct {
	Key         CarrierCacheKey
	Episode     uint64
	Level       int64
	RetractedAt time.Time
	RetryAt     time.Time
}

// CandidateKey returns the key whose retry state changed.
func (e CooldownRetracted) CandidateKey() CarrierCacheKey { return e.Key }
func (CooldownRetracted) cooldownEvent()                  {}

// CarrierEvicted reports that the resident bound removed an entry that was
// cooling. Level and RetryAt describe its cooling before eviction; RetryAt is
// zero when no wait remained. Entries that were not cooling are evicted
// silently and counted in CarrierCache.Stats.
type CarrierEvicted struct {
	Key       CarrierCacheKey
	EvictedAt time.Time
	Level     int64
	RetryAt   time.Time
}

// CandidateKey returns the key whose retry state changed.
func (e CarrierEvicted) CandidateKey() CarrierCacheKey { return e.Key }
func (CarrierEvicted) cooldownEvent()                  {}

// CooldownSubscription observes future local cooldown commits in commit order.
type CooldownSubscription struct {
	cache   *CarrierCache
	events  chan CooldownEvent
	dropped uint64 // guarded by cache.mu
}

// CooldownEvents subscribes to future local cooldown commits. Up to backlog
// of them (zero: 64, negative: none) wait for the receiver; Dropped counts
// the rest. Close the subscription when finished.
func (cc *CarrierCache) CooldownEvents(backlog int) *CooldownSubscription {
	sub := &CooldownSubscription{cache: cc, events: make(chan CooldownEvent, max(cmp.Or(backlog, 64), 0))}
	cc.mu.Lock()
	defer cc.mu.Unlock()
	if cc.cooldownSubscribers == nil {
		cc.cooldownSubscribers = make(map[*CooldownSubscription]struct{})
	}
	cc.cooldownSubscribers[sub] = struct{}{}
	return sub
}

// Events delivers the subscription's cooldown events until Close.
func (s *CooldownSubscription) Events() <-chan CooldownEvent { return s.events }

// Dropped reports how many commits could not fit in this subscription's queue.
func (s *CooldownSubscription) Dropped() uint64 {
	s.cache.mu.Lock()
	defer s.cache.mu.Unlock()
	return s.dropped
}

// Close removes the subscription and closes its event channel.
func (s *CooldownSubscription) Close() {
	s.cache.mu.Lock()
	defer s.cache.mu.Unlock()
	if _, ok := s.cache.cooldownSubscribers[s]; ok {
		delete(s.cache.cooldownSubscribers, s)
		close(s.events)
	}
}

func (cc *CarrierCache) publishCooldownLocked(event CooldownEvent) {
	for sub := range cc.cooldownSubscribers {
		select {
		case sub.events <- event:
		default:
			incrementRetryCount(&sub.dropped)
		}
	}
}

// RetryMetrics contains process-local counters for one cache key. Faults
// counts distinct committed episodes. Elapsed is nil before a cooldown or
// after a reset. Elapsed and Remaining describe the local wait,
// independently of peer retry and other admission gates. Suppressions
// counts blocked starts by the gate's blocking reason.
type RetryMetrics struct {
	AttemptedStarts, Faults uint64
	Suppressions            map[BlockReason]uint64
	Elapsed                 *time.Duration
	Remaining               time.Duration
}

type retryCounters struct {
	starts, faults uint64
	suppressions   map[BlockReason]uint64
}

func incrementRetryCount(count *uint64) {
	if *count != math.MaxUint64 {
		*count++
	}
}

// RetryMetrics reads the counters and current elapsed and remaining wait for
// the selected candidate.
func (cc *CarrierCache) RetryMetrics(key string, kind CarrierKind, variant string) RetryMetrics {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	e := cc.m[CarrierCacheKey{Key: key, Kind: kind, Variant: variant}]
	if e == nil {
		return RetryMetrics{}
	}
	now := cc.nowLocked()
	cc.resetCooldownIfDueLocked(e.key, e, now)
	c := &e.counters
	out := RetryMetrics{AttemptedStarts: c.starts, Faults: c.faults}
	out.Suppressions = maps.Clone(c.suppressions)
	if e.cooling.committed() {
		elapsed := max(now.Sub(e.cooling.measuredAt()), 0)
		out.Elapsed = &elapsed
		out.Remaining = max(e.cooling.until.Sub(now), 0)
	}
	return out
}

func (c *retryCounters) suppress(reason BlockReason) {
	if c.suppressions == nil {
		c.suppressions = make(map[BlockReason]uint64)
	}
	n := c.suppressions[reason]
	incrementRetryCount(&n)
	c.suppressions[reason] = n
}

// suppressionReason is the blocking reason a blocked start is counted
// under: the controller's own classification (one reason per error, never
// merged), so a counter and the snapshot name a block alike. BlockNone is
// not counted.
//
// One error reads differently per start: ErrNoDirectionCoverage on a start
// means that candidate cannot supply the needed directions, which is
// no_eligible_candidate; the coverage reason names a retirement that would
// remove required coverage, which no start reports. Rust's
// ControllerBlock::from_admission and Java's Blocking.of count it alike.
func suppressionReason(err error) BlockReason {
	if errors.Is(err, ErrNoDirectionCoverage) {
		return BlockNoEligibleCandidate
	}
	return controllerReason(err)
}

// cooldownHealth tracks only currently healthy members. Its single timer is
// armed only while the key also has a committed cooldown.
type cooldownHealth struct {
	members map[*memberFeedback]time.Time
	timer   *cooldownResetTimer
}

type cooldownResetTimer struct {
	timer timeshim.Timer
	due   time.Time
}

func (cc *CarrierCache) observeHealthyMember(member *memberFeedback, at time.Time, healthy bool) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	now := cc.nowLocked()
	var e *cacheEntry
	if healthy {
		e = cc.entry(member.key)
	} else {
		if e = cc.m[member.key]; e == nil || e.health == nil {
			return
		}
		cc.relinkLocked(e, true)
	}
	defer cc.evictLocked(e)
	if e.health == nil {
		cc.setHealthLocked(e, &cooldownHealth{members: make(map[*memberFeedback]time.Time)})
	}
	h := e.health
	if healthy {
		h.members[member] = at
	} else {
		// Count time through the observed edge. A delayed timer must not
		// miss a health interval that completed before the member left.
		if h.timer != nil && !at.Before(h.timer.due) {
			cc.resetCooldownLocked(member.key, e, now)
		}
		delete(h.members, member)
	}
	cc.armCooldownResetLocked(member.key, e, now)
	if len(h.members) == 0 {
		cc.setHealthLocked(e, nil)
	}
}

// setHealthLocked is the only writer of an entry's health tracker.
func (cc *CarrierCache) setHealthLocked(e *cacheEntry, h *cooldownHealth) {
	e.health = h
	cc.relinkLocked(e, false)
}

func (cc *CarrierCache) armCooldownResetLocked(key CarrierCacheKey, e *cacheEntry, now time.Time) {
	h := e.health
	if h == nil {
		return
	}
	var due time.Time
	if e.cooling.committed() {
		for _, since := range h.members {
			due = earliest(due, since)
		}
		if !due.IsZero() {
			due = cooldownHealthDeadline(e, due, cc.config().healthReset)
		}
	}
	if h.timer != nil && due.Equal(h.timer.due) {
		return
	}
	h.stop()
	if due.IsZero() {
		return
	}
	if !now.Before(due) {
		cc.resetCooldownLocked(key, e, now)
		return
	}
	arm := &cooldownResetTimer{due: due}
	h.timer = arm
	arm.timer = timeshim.AfterFuncAt(cc.clockDomain.clockSource(), due, func() {
		cc.mu.Lock()
		defer cc.mu.Unlock()
		if h.timer != arm {
			return
		}
		h.timer = nil
		cc.armCooldownResetLocked(key, e, cc.nowLocked())
	})
}

func cooldownHealthDeadline(e *cacheEntry, healthySince time.Time, interval time.Duration) time.Time {
	return latest(healthySince, e.lastFault()).Add(interval)
}

func (h *cooldownHealth) stop() {
	if h != nil && h.timer != nil {
		h.timer.timer.Stop()
		h.timer = nil
	}
}

func (e *cacheEntry) healthResetDue(now time.Time) bool {
	return e.health != nil && e.health.timer != nil && !now.Before(e.health.timer.due)
}

func (cc *CarrierCache) resetCooldownIfDueLocked(key CarrierCacheKey, e *cacheEntry, now time.Time) {
	if e.healthResetDue(now) {
		cc.resetCooldownLocked(key, e, now)
	} else if e.cooling.committed() && now.Sub(e.cooling.until) >= cc.config().healthReset {
		// Idle expiry supplies no new evidence for retention or merge ordering.
		point := e.cooling.cachePoint
		cc.resetCooldownLocked(key, e, now)
		e.cooling.cachePoint = point
	}
}

func (cc *CarrierCache) resetCooldownLocked(key CarrierCacheKey, e *cacheEntry, now time.Time) {
	if !e.cooling.committed() {
		return
	}
	// A completed wait already started the hold. A cancelled wait never will.
	var completed time.Time
	if !now.Before(e.cooling.until) {
		completed = e.cooling.until
	}
	episode := e.episode
	e.cooling = cacheCooling{Short: e.cooling.Short, until: completed}
	e.cooling.At = now
	e.episode = 0
	e.health.stop()
	cc.publishCooldownLocked(CooldownReset{Key: key, Episode: episode, ResetAt: now})
	cc.signalLocked()
}

func (c cacheCooling) committed() bool { return c.Level != 0 || c.nominal != 0 }

// ResetCooldown clears the key's ordinary cooldown (level, backoff, retry time
// and short-drop marks) and its recovery cadence. Scoring history, peer retry
// deadlines and in-flight attempts are kept. It reports whether there was
// anything to clear. After a network change, NetworkChanged is enough.
func (cc *CarrierCache) ResetCooldown(key string, kind CarrierKind, variant string) bool {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	k := CarrierCacheKey{Key: key, Kind: kind, Variant: variant}
	e := cc.m[k]
	if e == nil {
		return false
	}
	cleared := cc.clearCooldownLocked(k, e, cc.nowLocked())
	if cleared {
		cc.signalLocked()
	}
	return cleared
}

// ResetCooldowns applies ResetCooldown to every key and returns how many
// keys had state to clear.
func (cc *CarrierCache) ResetCooldowns() int {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	now := cc.nowLocked()
	n := 0
	for k, e := range cc.m {
		if cc.clearCooldownLocked(k, e, now) {
			n++
		}
	}
	if n != 0 {
		cc.signalLocked()
	}
	return n
}

// NetworkChanged lets every candidate be tried once at once. Call it when the
// network changed or the system woke from sleep, as often as the host is told
// so. Attempts in progress began on the old network: they are stopped and
// begin again. An attempt that an earlier call let start goes on, and another
// one starts beside it, at least the shortest wait of RecoveryBackoff after
// it; calls until then let one start together. So attempts succeed however
// often it is called. A candidate whose attempt fails then waits as long as it
// would have without the call: the attempt does not lengthen the wait it came
// before. A time the peer asked to wait until still holds.
func (cc *CarrierCache) NetworkChanged() {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	now := cc.nowLocked()
	cc.changedAt = now
	for _, e := range cc.m {
		endEarly(&e.cooling.until, &e.cooling.cut, now)
		e.openPause = openPause{}
		endEarly(&e.recovery.RetryAt, &e.recovery.cut, now)
		if e.drops.until.After(now) {
			e.drops.until = now
		}
		e.change.due = true
		for _, a := range slices.Clone(e.attempts) {
			if a.began.IsZero() {
				continue
			}
			a.outdated = true
			if !a.granted {
				cc.stopLocked(e, a)
			}
		}
	}
	cc.signalLocked()
}

func (cc *CarrierCache) clearCooldownLocked(k CarrierCacheKey, e *cacheEntry, now time.Time) bool {
	cleared := e.cooling.committed()
	e.openPause = openPause{}
	cc.resetCooldownLocked(k, e, now)
	if len(e.cooling.Short) != 0 {
		e.cooling.Short = nil
		e.cooling.cachePoint = cachePoint{At: now}
		cleared = true
	}
	if e.recovery != (RecoveryCadence{}) || e.drops != (dropRun{}) {
		e.recovery, e.drops = RecoveryCadence{}, dropRun{}
		cleared = true
	}
	return cleared
}
