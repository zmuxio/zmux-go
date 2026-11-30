package zmux

import (
	"errors"
	"slices"
	"time"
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
		e.demands = make(map[*Conn]bool)
	}
	if _, ok := e.demands[c]; !ok {
		e.demands[c] = false
	}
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

func (sc *SessionControl) updateRecoveryLocked() {
	covered, _ := sc.c.s.Coverage(nil)
	need := sc.c.s.RequiredDirections() &^ covered
	if need == sc.recoveryNeed {
		return
	}
	previous := sc.recoveryNeed
	sc.recoveryNeed = need
	for key, dirs := range sc.ctl.recoveryDirections {
		live := dirs&need != 0
		if live != (dirs&previous != 0) {
			sc.ctl.cache.setRecoveryDemand(sc.c, key, live)
		}
	}
}

func (sc *SessionControl) withdrawRecoveryLocked(next *SessionControl) {
	for key, dirs := range sc.ctl.recoveryDirections {
		if dirs&sc.recoveryNeed == 0 {
			continue
		}
		if next != nil && sc.ctl.cache == next.ctl.cache && next.ctl.recoveryDirections[key]&next.recoveryNeed != 0 {
			continue
		}
		sc.ctl.cache.setRecoveryDemand(sc.c, key, false)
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

func (cc *CarrierCache) suppressRecovery(key CarrierCacheKey, c *Conn, reason RetrySuppression) {
	if reason == "" {
		return
	}
	cc.mu.Lock()
	defer cc.mu.Unlock()
	e := cc.entry(key)
	defer cc.evictLocked(e)
	counted, live := e.demands[c]
	if live && !counted && !cc.nowLocked().Before(e.recovery.RetryAt) {
		e.demands[c] = true
		e.counters.suppress(reason)
	}
}
