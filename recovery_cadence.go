package zmux

import (
	"errors"
	"maps"
	"slices"
	"time"
	"weak"
)

// ErrRecoveryWait indicates a pending retry for missing directional coverage.
var ErrRecoveryWait = errors.New("zmux: recovery_wait")

// RecoveryCadence is the current process-local retry interval for a candidate.
type RecoveryCadence struct {
	RetryAt          time.Time
	Nominal, Sampled time.Duration
	Advances         uint64
}

// gate is the recovery time gate for a session whose latest useful start
// is cutoff. The cap applies only to a wait drawn before the cutoff, so the
// session gets one start at the cutoff and later failures keep the cadence.
func (r RecoveryCadence) gate(cutoff time.Time) time.Time {
	if !cutoff.IsZero() && cutoff.Before(r.RetryAt) && cutoff.After(r.RetryAt.Add(-r.Sampled)) {
		return cutoff
	}
	return r.RetryAt
}

var recoveryBackoff = ResolvedBackoff{Min: time.Second, Max: time.Minute, Jitter: 1}

func (cc *CarrierCache) signalLocked() {
	if cc.changed != nil {
		close(cc.changed)
		cc.changed = nil
	}
}

func (cc *CarrierCache) watch() <-chan struct{} {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	if cc.changed == nil {
		cc.changed = make(chan struct{})
	}
	return cc.changed
}

// setRecoveryDemand records coverage demand independently of permit queueing.
// A session keeps its identity across an atomic binding replacement.
func (cc *CarrierCache) setRecoveryDemand(c *Conn, key CarrierCacheKey, live bool) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	if live {
		e := cc.entry(key)
		cc.addDemandLocked(e, c)
		cc.evictLocked(e)
	} else if e := cc.m[key]; e != nil {
		if cc.removeWaiterLocked(e, c) {
			cc.signalLocked()
		}
		cc.dropDemandLocked(e, c)
		if len(e.demands) == 0 {
			e.recovery = RecoveryCadence{}
		}
		cc.relinkLocked(e, true)
		cc.evictLocked(e)
	}
}

// addDemandLocked, dropDemandLocked, addWaiterLocked and removeWaiterLocked
// are the only writers of an entry's demands and waiters.
func (cc *CarrierCache) addDemandLocked(e *cacheEntry, c *Conn) {
	if e.demands == nil {
		e.demands = make(map[*Conn]struct{})
	}
	e.demands[c] = struct{}{}
	cc.relinkLocked(e, false)
}

func (cc *CarrierCache) dropDemandLocked(e *cacheEntry, c *Conn) {
	delete(e.demands, c)
	cc.relinkLocked(e, false)
}

func (cc *CarrierCache) addWaiterLocked(e *cacheEntry, c *Conn) {
	e.waiters = append(e.waiters, c)
	cc.relinkLocked(e, false)
}

func (cc *CarrierCache) removeWaiterLocked(e *cacheEntry, c *Conn) bool {
	i := slices.Index(e.waiters, c)
	if i < 0 {
		return false
	}
	e.waiters = slices.Delete(e.waiters, i, i+1)
	cc.relinkLocked(e, false)
	return true
}

func (cc *CarrierCache) advanceRecovery(key CarrierCacheKey, journal *outageJournal) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	e := cc.m[key]
	if e == nil || len(e.demands) == 0 {
		return
	}
	cc.relinkLocked(e, true)
	var undo *outageUndo
	if journal != nil {
		undo = journal.undo(key, e)
		if !undo.recovered {
			undo.recovered, undo.priorRecovery = true, e.recovery
		}
	}
	nominal := recoveryBackoff.NextNominal(e.recovery.Nominal)
	sampled := sampleWait(cc.config().recoverySamples, recoveryBackoff, nominal)
	sampled = sampled.Truncate(cc.clockDomain.resolution())
	e.recovery = RecoveryCadence{Advances: e.recovery.Advances, Nominal: nominal, Sampled: sampled, RetryAt: cc.nowLocked().Add(sampled)}
	incrementRetryCount(&e.recovery.Advances)
	if undo != nil {
		undo.recovery = e.recovery
	}
	cc.signalLocked()
}

func (cc *CarrierCache) confirmRecovery(key CarrierCacheKey) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	e := cc.m[key]
	if e == nil {
		return
	}
	cc.relinkLocked(e, true)
	if !e.recovery.RetryAt.IsZero() {
		e.recovery = RecoveryCadence{}
		cc.signalLocked()
	}
}

// updateRecoveryLocked keeps the session's recovery demand on the keys
// that the current candidate table assigns to its missing directions. It
// withdraws the demand (and waiter) of every key that no longer applies
// before it registers the new ones.
func (sc *SessionControl) updateRecoveryLocked() {
	covered, _ := sc.c.s.Coverage(nil)
	need := sc.c.s.RequiredDirections() &^ covered
	reg := sc.ctl.candidates()
	if Directions(need) == sc.recoveryNeed && reg == sc.recoveryTable {
		return
	}
	previous := sc.recoveryKeysLocked()
	sc.recoveryNeed, sc.recoveryTable = Directions(need), reg
	current := sc.recoveryKeysLocked()
	for key := range previous {
		if !current[key] {
			sc.ctl.cache.setRecoveryDemand(sc.c, key, false)
		}
	}
	for key := range current {
		if !previous[key] {
			sc.ctl.cache.setRecoveryDemand(sc.c, key, true)
		}
	}
}

// recoveryKeysLocked is the set of keys holding the session's demand.
func (sc *SessionControl) recoveryKeysLocked() map[CarrierCacheKey]bool {
	keys := make(map[CarrierCacheKey]bool)
	if sc.recoveryTable == nil || sc.recoveryNeed == 0 {
		return keys
	}
	for key, dirs := range sc.recoveryTable.recovery {
		if dirs&sc.recoveryNeed != 0 {
			keys[key] = true
		}
	}
	return keys
}

// rekeyedLocked moves the binding to the candidate table next, which
// replaced old: the recovery demand follows the new keys, start
// suppressions of keys no candidate uses any longer are dropped, and the
// session plans again.
func (sc *SessionControl) rekeyedLocked(old, next *candidateRegistry) {
	sc.updateRecoveryLocked()
	for _, c := range old.list {
		key := candKey(c.CacheKey, c)
		if _, used := next.recovery[key]; !used {
			sc.ctl.startHappened(&sc.demand, key) // drops the key's suppression
		}
	}
	sc.c.s.NotifyCapacity()
}

// withdrawRecoveryLocked ends the binding's recovery demand, except on the
// keys where its successor next, sharing the cache, keeps the demand.
func (sc *SessionControl) withdrawRecoveryLocked(next *SessionControl) {
	var kept map[CarrierCacheKey]bool
	if next != nil && sc.ctl.cache == next.ctl.cache {
		kept = next.recoveryKeysLocked()
	}
	for key := range sc.recoveryKeysLocked() {
		if !kept[key] {
			sc.ctl.cache.setRecoveryDemand(sc.c, key, false)
		}
	}
}

func sampleWait(source <-chan float64, b ResolvedBackoff, nominal time.Duration) time.Duration {
	select {
	case u, ok := <-source:
		if ok && u >= 0 && u <= 1 {
			return b.waitSample(nominal, u)
		}
	default:
	}
	return b.Wait(nominal)
}

// joinWaiter queues c for the key's next recovery start when c has demand
// on it and the key is busy: what acquire's refusal would have queued.
func (cc *CarrierCache) joinWaiter(key CarrierCacheKey, c *Conn) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	e := cc.m[key]
	if e == nil || !e.inFlight && len(e.waiters) == 0 {
		return
	}
	if _, live := e.demands[c]; live && !slices.Contains(e.waiters, c) {
		cc.addWaiterLocked(e, c)
	}
}

func (cc *CarrierCache) withdrawWaiter(key CarrierCacheKey, c *Conn) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	e := cc.m[key]
	if e == nil {
		return
	}
	if cc.removeWaiterLocked(e, c) {
		cc.signalLocked()
	}
	cc.relinkLocked(e, true)
	cc.evictLocked(e)
}

// suppressStart counts a blocked start once per (key, demand owner,
// opportunity): the one place of the once-per-opportunity rule. A
// recovery start (recovery non-nil) counts only while recovery's demand is
// live and its due time arrived: the later of its effective recovery time
// gate and its race stagger.
func (cc *CarrierCache) suppressStart(key CarrierCacheKey, opp startOpportunity, reason BlockReason, recovery *Conn, cutoff, stagger time.Time) {
	if reason == BlockNone {
		return
	}
	cc.mu.Lock()
	defer cc.mu.Unlock()
	e := cc.entry(key)
	defer cc.evictLocked(e)
	if recovery != nil {
		now := cc.nowLocked()
		if _, live := e.demands[recovery]; !live || now.Before(latest(e.recovery.gate(cutoff), stagger)) {
			return
		}
	}
	if epoch, ok := e.suppressed[opp.startSlot]; ok && epoch == opp.epoch {
		return
	}
	if e.suppressed == nil {
		e.suppressed = make(map[startSlot]uint64)
	}
	for k := range e.suppressed {
		if k.owner.Value() == nil {
			delete(e.suppressed, k) // an ended demand owner
		}
	}
	e.suppressed[opp.startSlot] = opp.epoch
	e.counters.suppress(reason)
}

// forgetSuppressed drops what owner's blocked starts on key counted: the
// next one counts again.
func (cc *CarrierCache) forgetSuppressed(key CarrierCacheKey, owner weak.Pointer[startOwner]) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	if e := cc.m[key]; e != nil {
		maps.DeleteFunc(e.suppressed, func(at startSlot, _ uint64) bool { return at.owner == owner })
	}
}
