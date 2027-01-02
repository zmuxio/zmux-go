package zmux

import (
	"errors"
	"maps"
	"math/bits"
	"slices"
	"time"
	"weak"
)

// ErrRecoveryWait indicates a pending retry for missing directional coverage.
var ErrRecoveryWait = errors.New("zmux: recovery_wait")

// RecoveryCadence is the current process-local retry interval for a candidate.
type RecoveryCadence struct {
	RetryAt time.Time
	// Nominal is the bound the wait was drawn under, Sampled the wait.
	Nominal, Sampled time.Duration
	Advances         uint64

	round uint64        // which draw of the cache it is
	since time.Time     // when the first failed attempt of the sequence began
	least time.Duration // the configured minimum
	usual time.Duration // how long an attempt may take to succeed, or zero
	cut   time.Time     // the end of the wait that NetworkChanged ended early

	notBefore time.Time // when the start that NetworkChanged granted is due
}

// dropRun is a run of rounds in which pipes that the peer accepted were lost
// within the observation window. A round begins with the loss of a pipe that
// joined after the round before had begun: pipes lost together, or by one
// interruption at different times, are one round.
type dropRun struct {
	began time.Time     // the first loss of the latest round
	paced time.Duration // the waits the run has had
	until time.Time     // when the last of them ended
}

// gate is the recovery time gate for a session that ends at grace without a
// pipe. Its wait is bounded by half of what was left when the wait was
// drawn: whatever time an attempt takes, one starts with at least that and
// not much more than twice that left. One more starts when once to twice the
// usual time of an attempt is left; the draw of the wait spreads it, since
// hosts that lost the same peer together also end together.
func (r RecoveryCadence) gate(grace time.Time) time.Time {
	return latest(r.pace(grace), r.notBefore)
}

func (r RecoveryCadence) pace(grace time.Time) time.Time {
	drawn := r.RetryAt.Add(-r.Sampled)
	if grace.IsZero() || !drawn.Before(grace) {
		return r.RetryAt
	}
	gate, left := r.RetryAt, grace.Sub(drawn)
	if bound := max(left/2, r.least); bound < r.Nominal {
		gate = drawn.Add(r.share(bound))
	}
	if r.usual != 0 && r.usual < left {
		if last := grace.Add(r.share(r.usual) - 2*r.usual); last.After(drawn) {
			gate = earliest(gate, last)
		}
	}
	return gate
}

// share is the part of d that the draw took of the nominal wait.
func (r RecoveryCadence) share(d time.Duration) time.Duration {
	hi, lo := bits.Mul64(uint64(r.Sampled), uint64(d))
	part, _ := bits.Div64(hi, lo, uint64(r.Nominal))
	return time.Duration(part)
}

// sameRound reports whether r and o are the wait one failure drew, whatever
// NetworkChanged made of it since.
func (r RecoveryCadence) sameRound(o RecoveryCadence) bool {
	return r.round == o.round
}

func (cc *CarrierCache) nextRoundLocked() uint64 {
	cc.rounds++
	return cc.rounds
}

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

// advanceRecovery paces the key after a recovery attempt that began at
// started failed or was not answered in time. Attempts keep apart by half of
// the time since the first failed one began, so that the session returns
// within half of the outage again. The attempt's own duration is part of that distance. An attempt
// that NetworkChanged let precede the end of a wait does not lengthen that wait.
func (cc *CarrierCache) advanceRecovery(key CarrierCacheKey, started time.Time, journal *outageJournal) {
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
	p, now := cc.config(), cc.nowLocked()
	b := p.recoveryBackoff
	since := e.recovery.since
	if since.IsZero() {
		since = started
	}
	nominal := min(max(now.Sub(since)/2-now.Sub(started), b.Min), b.Max)
	sampled := sampleWait(p.recoverySamples, b, nominal)
	sampled = sampled.Truncate(cc.clockDomain.resolution())
	if left := e.recovery.cut.Sub(now); left > 0 {
		sampled = min(sampled, left)
	}
	e.recovery = RecoveryCadence{RetryAt: now.Add(sampled), Nominal: nominal, Sampled: sampled,
		Advances: e.recovery.Advances, round: cc.nextRoundLocked(), since: since, least: b.Min, usual: e.usual()}
	incrementRetryCount(&e.recovery.Advances)
	if undo != nil {
		undo.recovery = e.recovery
	}
	cc.signalLocked()
}

// paced reports whether the failure of a draws no wait: one was drawn when it
// became overdue, or NetworkChanged came after it.
func (cc *CarrierCache) paced(a *keyAttempt) bool {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	return a != nil && (a.overdue || a.outdated)
}

// paceDropLocked paces the key after a pipe the peer had accepted was lost
// after lived, within the observation window. The first round of a run costs
// no wait. From the second on attempts keep apart by half of the waits the
// run has had, the time a pipe lived included: pipes lost at once are
// replaced less and less often, and one that lived longer than the wait is
// replaced at once. The waits grow up to the window even where Max is less,
// which is chosen for a peer that cannot be reached. The run ends when a pipe survives the window or none was
// lost for as long.
func (cc *CarrierCache) paceDropLocked(e *cacheEntry, p *cacheParams, now time.Time, lived time.Duration) {
	run, joined := &e.drops, now.Add(-lived)
	if run.until.IsZero() || joined.Sub(run.until) >= p.dropWindow {
		*run = dropRun{began: now, until: now}
		return
	}
	if joined.Before(run.began) {
		return // lost by the interruption that began the round
	}
	run.began = now
	b := p.recoveryBackoff
	nominal := min(max(run.paced/2, b.Min), max(b.Max, p.dropWindow))
	if lived >= nominal {
		run.until = now
		return
	}
	wait := max(sampleWait(p.recoverySamples, b, nominal).Truncate(cc.clockDomain.resolution())-lived, 0)
	run.paced += wait
	run.until = now.Add(wait)
	if wait == 0 || e.recovery.RetryAt.After(run.until) {
		return
	}
	e.recovery = RecoveryCadence{RetryAt: run.until, Nominal: nominal, Sampled: wait,
		Advances: e.recovery.Advances, round: cc.nextRoundLocked(), since: e.recovery.since, least: b.Min, usual: e.usual()}
	incrementRetryCount(&e.recovery.Advances)
	cc.signalLocked()
}

// confirmRecovery ends the key's wait after an attempt that took this long
// succeeded: the peer accepts again, so every session that waits may try. The
// wait after an accepted pipe was lost stays, for it does not depend on
// whether the peer accepts.
func (cc *CarrierCache) confirmRecovery(key CarrierCacheKey, took time.Duration) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	e := cc.m[key]
	if e == nil {
		return
	}
	cc.relinkLocked(e, true)
	e.took = [...]time.Duration{took, e.took[0]}
	paced := e.drops.until.After(cc.nowLocked()) && e.recovery.RetryAt.Equal(e.drops.until)
	if !e.recovery.RetryAt.IsZero() && !paced {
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
// replaced old: the recovery demand follows the new keys, attempts under an
// old key are stopped, start suppressions of keys no candidate uses any longer
// are dropped, and the session plans again.
func (sc *SessionControl) rekeyedLocked(old, next *candidateRegistry) {
	sc.updateRecoveryLocked()
	for _, c := range old.list {
		key := candKey(c.CacheKey, c)
		if _, used := next.recovery[key]; !used {
			sc.ctl.startHappened(&sc.demand, key) // drops the key's suppression
		}
	}
	for _, tx := range slices.Clone(sc.c.activeChanges()) {
		for _, a := range slices.Clone(tx.attempts) {
			if a != nil && !a.done && a.work != nil && a.work.ctl == sc.ctl && !a.view.Started.IsZero() &&
				next.candidate(a.view.Candidate).CacheKey != a.work.key.cacheKey().Key {
				if a.view.Cause == AttemptRecovery {
					a.work.key.leave()
				}
				a.finishLocked(ReasonNoLongerNeeded, nil, 0)
			}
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
	if e == nil || e.flying() == nil && len(e.waiters) == 0 {
		return
	}
	if _, live := e.demands[c]; live && !slices.Contains(e.waiters, c) {
		cc.addWaiterLocked(e, c)
	}
}

// othersWait reports whether a session other than c waits for the key.
func (cc *CarrierCache) othersWait(key CarrierCacheKey, c *Conn) bool {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	e := cc.m[key]
	return e != nil && slices.ContainsFunc(e.waiters, func(w *Conn) bool { return w != c })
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
func (cc *CarrierCache) suppressStart(key CarrierCacheKey, opp startOpportunity, reason BlockReason, recovery *Conn, grace, stagger time.Time) {
	if reason == BlockNone {
		return
	}
	cc.mu.Lock()
	defer cc.mu.Unlock()
	e := cc.entry(key)
	defer cc.evictLocked(e)
	if recovery != nil {
		now := cc.nowLocked()
		if _, live := e.demands[recovery]; !live || now.Before(latest(e.cadence().gate(grace), stagger)) {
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
