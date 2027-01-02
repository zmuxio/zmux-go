package zmux

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"
	"weak"

	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/core"
)

const (
	upgradeHandshakes = 3
)

var (
	// ErrCarrierCacheFormat rejects malformed cache encodings.
	ErrCarrierCacheFormat = errors.New("zmux: malformed carrier cache")
	// ErrCarrierCacheValue rejects invalid cache fields or observations.
	ErrCarrierCacheValue = errors.New("zmux: invalid carrier cache value")
	// ErrStaleCarrierReport indicates a sequence outside its source replay window.
	ErrStaleCarrierReport = errors.New("zmux: carrier report fell outside the replay window")
	// ErrCarrierCooling means that a candidate cannot be tried yet.
	ErrCarrierCooling = errors.New("zmux: carrier candidate cooling")
	// ErrCarrierInFlight means this key already reserved an attempt.
	ErrCarrierInFlight = errors.New("zmux: carrier candidate already in flight")
	// ErrPeerRetry means an authenticated peer deadline blocks the candidate.
	ErrPeerRetry = errors.New("zmux: peer_retry")
	// ErrCarrierCacheLimit rejects an Import document exceeding a resource bound.
	ErrCarrierCacheLimit = errors.New("zmux: carrier cache import exceeds limit")
)

// Carrier cache resource defaults.
const (
	// DefaultCarrierCacheEntries is the resident entry bound selected by a zero MaxEntries.
	DefaultCarrierCacheEntries = 4096
	// DefaultCarrierCacheImportBytes is the Import document size bound selected by a zero MaxImportBytes.
	DefaultCarrierCacheImportBytes = 16 << 20
	// DefaultCarrierCacheImportEntries is the Import row bound selected by a zero MaxImportEntries.
	DefaultCarrierCacheImportEntries = 65536
)

// CarrierCacheOptions configures one cache. NewCarrierCache snapshots the
// options, including the kind weights.
type CarrierCacheOptions struct {
	// OrdinarySamples and RecoverySamples optionally supply independent uniform
	// fractions for jitter. Each advancement consumes one available fraction.
	// An empty source uses the standard random generator.
	OrdinarySamples, RecoverySamples <-chan float64
	KindPriors                       map[CarrierKind]float64
	ClockDomain                      *ClockDomain
	// Backoff paces the cooldowns. Its omitted fields follow CooldownProfile.
	Backoff Backoff
	// CooldownProfile defaults to CooldownDefault, with no short-drop floor.
	CooldownProfile CooldownProfile
	// ShortDropWindow, ShortDropCount and ShortDropCooldown tune
	// CooldownShortDropResilient, without which they must be zero: that many
	// short drops within the window cool the candidate for at least
	// ShortDropCooldown, before jitter. The defaults are 10 min, 3 and
	// 10 min.
	ShortDropWindow   time.Duration
	ShortDropCount    int
	ShortDropCooldown time.Duration
	// RecoveryBackoff paces the attempts of a session that misses a needed
	// direction. The first starts at once. Later ones keep apart by half of
	// the time since then, at least Min and at most Max, less up to the
	// Jitter share: they are close together early in an outage and sparse in
	// a long one. A session thus returns within half of the outage again,
	// or within Max. Pipes that a peer accepts and drops within DropWindow
	// are replaced less and less often too, up to DropWindow apart even where
	// Max is less. The sessions that share a cache key share its attempts.
	// One that is not answered in three times what a recent one took, or in
	// half of its time, counts as failed for this pace and goes on: a second
	// one may start beside it, and the first to succeed wins. In a long outage n hosts dial a peer up to 4n/(3*Max)
	// times a second at the default Jitter, fewer by the time an attempt
	// takes. The defaults are 1 s, 1 min and a Jitter of 0.5.
	//
	// When the host opens a session (SessionController.Open) a candidate that
	// failed is tried after a short pause instead of its cooldown: Min, less
	// up to the Jitter share, from the failure. After a recent failure or
	// while the candidate cools, an Open also waits for up to the Jitter
	// share of Min from its call, so that hosts that lost the same peer and
	// open again at the same moments spread their attempts. A candidate that
	// cools is held back behind the others for at most Max.
	RecoveryBackoff Backoff
	// HalfLife controls scoring decay and handshake validity for upgrades (default 6 h).
	HalfLife time.Duration
	// DropWindow is the initial observation period. The default is 60 s.
	DropWindow time.Duration
	// PerformanceWindow is the default lifetime of performance samples (60 s).
	PerformanceWindow time.Duration
	// HealthReset clears cooldown after continuous health or a fault-free
	// interval following the sampled wait (default 10 min).
	HealthReset time.Duration
	// MaxEntries bounds resident entries. The least recently used entries
	// without an in-flight attempt, recovery demand or healthy member are
	// evicted. 0 selects DefaultCarrierCacheEntries; negative is unlimited.
	MaxEntries int
	// MaxImportBytes and MaxImportEntries bound Import documents. 0 selects
	// the default (DefaultCarrierCacheImportBytes, DefaultCarrierCacheImportEntries);
	// negative is unlimited.
	MaxImportBytes, MaxImportEntries int
	// MaxAge removes an entry whose newest evidence is at least this old
	// when a report or Import applies retention. MinWeight removes an entry
	// whose decayed outcome weight is below it and that holds no fresh
	// performance evidence. Entries with an in-flight attempt, recovery
	// demand, a healthy member, active cooling or a pending peer retry are
	// always kept. 0 disables either rule; negative is invalid.
	MaxAge    time.Duration
	MinWeight float64
	// QuantizeRTT, if set, maps a carrier's RTT before it enters the score,
	// e.g. into buckets so jitter does not flip the preferred carrier.
	// Stored and exported evidence stays as measured. It must be pure and
	// return a positive duration for a positive input.
	QuantizeRTT func(time.Duration) time.Duration
}

// CarrierCache owns scoring and cooling for each (key, kind, variant).
// Construct a controller cache with NewCarrierCache to bind its clock domain.
type CarrierCache struct {
	clockFloor          time.Time
	clockDomain         *ClockDomain
	m                   map[CarrierCacheKey]*cacheEntry
	faults              map[physicalFaultKey]map[uint64]struct{}
	mu                  sync.Mutex
	params              *cacheParams
	changed             chan struct{}
	waitSample          func(ResolvedBackoff, time.Duration) time.Duration
	nextEpisode         uint64
	changedAt           time.Time // the last NetworkChanged
	rounds              uint64    // the recovery waits drawn
	cooldownSubscribers map[*CooldownSubscription]struct{}
	// lruHead is the least recently used unpinned entry, lruTail the most
	// recently used. Only unpinned entries are linked.
	lruHead, lruTail           *cacheEntry
	lruLen                     int
	evictions, importTruncated uint64
}

// CarrierCacheStats is a snapshot of the cache's resident bound accounting.
// Pinned entries cannot be evicted; Evictions counts entries removed by the
// bound or by MaxAge and MinWeight, and ImportTruncated counts imported rows
// skipped by the bound.
type CarrierCacheStats struct {
	Entries, Pinned            int
	Evictions, ImportTruncated uint64
}

// Stats returns the current resident and eviction counts.
func (cc *CarrierCache) Stats() CarrierCacheStats {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	return CarrierCacheStats{Entries: len(cc.m), Pinned: len(cc.m) - cc.lruLen,
		Evictions: cc.evictions, ImportTruncated: cc.importTruncated}
}

// NewCarrierCache validates and freezes the supplied configuration.
func NewCarrierCache(options CarrierCacheOptions) (*CarrierCache, error) {
	params, err := options.compile()
	if err != nil {
		return nil, err
	}
	return &CarrierCache{clockDomain: options.ClockDomain, params: &params}, nil
}

// CooldownProfile selects the candidate cooldown defaults.
type CooldownProfile uint8

const (
	// CooldownDefault doubles the wait from 1 s to 6 h, with up to 20%
	// downward jitter.
	CooldownDefault CooldownProfile = iota
	// CooldownShortDropResilient doubles the wait from 30 s to 30 min, with
	// ±20% jitter, and waits longer after repeated short drops
	// (CarrierCacheOptions.ShortDropCount).
	CooldownShortDropResilient
)

func candKey(key string, c Candidate) CarrierCacheKey {
	return CarrierCacheKey{Key: key, Kind: c.Kind, Variant: c.Variant}
}

type cacheEntry struct {
	key        CarrierCacheKey
	prev, next *cacheEntry
	cooling    cacheCooling
	episode    uint64
	recovery   RecoveryCadence
	drops      dropRun
	demands    map[*Conn]struct{}
	suppressed map[startSlot]uint64 // the epoch of the opportunity each demand owner counted
	waiters    []*Conn
	attempts   []*keyAttempt    // in progress; a second one only once the first is overdue
	took       [2]time.Duration // how long the last attempts that succeeded took, newest first
	peerRetry  time.Time
	rtt, rate  cachePerformance
	history    cacheHistory
	successes  [upgradeHandshakes]time.Time // newest first
	counters   retryCounters
	faultAt    time.Time // local, independent of the sampled retry deadline
	health     *cooldownHealth
	linked     bool
	openPause  openPause
	awaited    int // lost members whose carriers still tell why
	change     networkChange
}

// networkChange is what NetworkChanged granted a key.
type networkChange struct {
	due  bool      // an attempt may start without waiting for the earlier ones
	from time.Time // but not before this: the least distance from the last one granted
}

// notBefore is the earliest time of the start that NetworkChanged granted.
func (e *cacheEntry) notBefore() time.Time {
	if e.change.due {
		return e.change.from
	}
	return time.Time{}
}

// cadence is the recovery pace that holds now.
func (e *cacheEntry) cadence() RecoveryCadence {
	r := e.recovery
	r.notBefore = e.notBefore()
	return r
}

// keyAttempt is one attempt on a key, from its reservation to its end or
// until the cache stops it.
type keyAttempt struct {
	stop     func()    // ends the attempt for its owner
	began    time.Time // the opener's entry, or zero
	early    bool      // it began before the cooldown's end
	overdue  bool      // its answer is, so it holds the key no longer
	stopped  bool
	paused   bool // it has drawn the key's openPause
	granted  bool // NetworkChanged let it start
	outdated bool // NetworkChanged came after it: it holds the key no longer, and its failure says nothing about the candidate now
}

// flying is the attempt that holds the key, or nil.
func (e *cacheEntry) flying() *keyAttempt {
	if n := len(e.attempts); n != 0 && !e.attempts[n-1].overdue && !e.attempts[n-1].outdated {
		return e.attempts[n-1]
	}
	return nil
}

// usual is how long an attempt on the key may take to succeed: three times
// what one took, which is the first timeout of RFC 6298. Of the last two the
// shorter one counts, since one that the network's return ended took longer
// than it needs. Zero means that none has succeeded.
func (e *cacheEntry) usual() time.Duration {
	took := e.took[0]
	if e.took[1] != 0 {
		took = min(took, e.took[1])
	}
	return 3 * min(took, math.MaxInt64/3)
}

// overdueAt is when the answer of an attempt is overdue that has until
// deadline: after the usual time, and early enough for another one to get as
// long.
func (e *cacheEntry) overdueAt(now, began, deadline time.Time) time.Time {
	at := now.Add(deadline.Sub(now) / 2)
	if usual := e.usual(); usual != 0 {
		at = earliest(at, began.Add(usual))
	}
	return at
}

// cachePoint keeps an original timestamp for merge ordering and the local
// timestamp used for elapsed-time calculations. Its exported age survives a
// restart whose wall clock is behind the snapshot's.
type cachePoint struct {
	At    time.Time `json:"at"`
	local time.Time
	AgeNS time.Duration `json:"age_ns"`
}

func (p cachePoint) measuredAt() time.Time {
	if !p.local.IsZero() {
		return p.local
	}
	return p.At
}

func (p cachePoint) withAge(now time.Time) cachePoint {
	if !p.At.IsZero() {
		p.AgeNS = max(now.Sub(p.measuredAt()), 0)
	}
	return p
}

func (p cachePoint) reanchor(now time.Time, elapsed time.Duration) cachePoint {
	if !p.At.IsZero() {
		p.local = now.Add(-(min(p.AgeNS, time.Duration(math.MaxInt64)-elapsed) + elapsed))
	}
	return p
}

type cacheHistory struct {
	cachePoint
	Attempts    uint64  `json:"attempts"`
	Success     float64 `json:"success"`
	Failure     float64 `json:"failure"`
	Survived    float64 `json:"survived"`
	ShortDrop   float64 `json:"short_drop"`
	LateDrop    float64 `json:"late_drop"`
	LateSeconds float64 `json:"late_seconds"`
}

// Keep the newest original handshake times even when reports arrive late.
func (e *cacheEntry) recordSuccess(at time.Time) {
	for i, older := range e.successes {
		if at.After(older) {
			copy(e.successes[i+1:], e.successes[i:])
			e.successes[i] = at
			return
		}
	}
}

type cacheCooling struct {
	reason CooldownReason
	cachePoint
	Level   int64
	nominal time.Duration
	Short   []cachePoint
	until   time.Time
	cut     time.Time // the end of the wait that NetworkChanged ended early
}

// end is when the wait ends, whether NetworkChanged lets an attempt precede it.
func (c cacheCooling) end() time.Time { return latest(c.until, c.cut) }

// endEarly moves the end of a wait to at for one attempt, unless it ends
// before, and keeps its own end in cut.
func endEarly(until, cut *time.Time, at time.Time) {
	if until.After(at) {
		*until, *cut = at, *until
	}
}

type cacheCoolingSnapshot struct {
	cachePoint
	Level       int64         `json:"level,omitempty"`
	NominalMS   int64         `json:"nominal_ms"`
	RemainingMS int64         `json:"remaining_ms"`
	IdleNS      time.Duration `json:"idle_ns,omitempty"`
	Short       []cachePoint  `json:"short,omitempty"`
}

type cachePerformance struct {
	cachePoint
	Value    float64       `json:"value"`
	ValidFor time.Duration `json:"valid_for_ns,omitempty"`
	source   string
}

func (p cachePerformance) evidence(now time.Time, window time.Duration) PerformanceEvidence {
	if !p.fresh(now, window) {
		return PerformanceEvidence{}
	}
	if p.ValidFor > 0 {
		window = p.ValidFor
	}
	source := p.source
	if source == "" {
		source = "snapshot"
	}
	return PerformanceEvidence{At: p.At, Age: now.Sub(p.measuredAt()), ValidUntil: p.measuredAt().Add(window), Value: p.Value, Source: source}
}

func (p cachePerformance) fresh(now time.Time, window time.Duration) bool {
	if p.ValidFor > 0 {
		window = p.ValidFor
	}
	return !p.At.IsZero() && now.Sub(p.measuredAt()) < window
}

type cacheParams struct {
	ordinarySamples, recoverySamples                     <-chan float64
	halfLife, dropWindow, performanceWindow, healthReset time.Duration
	backoff, recoveryBackoff                             ResolvedBackoff
	// shortDropCount is 0 when repeated short drops raise no cooldown.
	shortDropCount                     int
	shortDropWindow, shortDropCooldown time.Duration
	kindPriors                         [len(carrierKindNames)]float64
	// maxEntries, maxImportBytes and maxImportEntries are 0 when unlimited.
	maxEntries, maxImportBytes, maxImportEntries int
	// maxAge and minWeight are 0 when the retention rule is disabled.
	maxAge      time.Duration
	minWeight   float64
	quantizeRTT func(time.Duration) time.Duration
}

var defaultCacheParams = func() cacheParams {
	params, _ := (CarrierCacheOptions{}).compile()
	return params
}()

func (cc *CarrierCache) config() *cacheParams {
	if cc.params == nil {
		return &defaultCacheParams
	}
	return cc.params
}

func (o CarrierCacheOptions) compile() (cacheParams, error) {
	for _, d := range [...]struct {
		name  string
		value time.Duration
	}{
		{"HalfLife", o.HalfLife}, {"DropWindow", o.DropWindow}, {"PerformanceWindow", o.PerformanceWindow},
		{"HealthReset", o.HealthReset}, {"MaxAge", o.MaxAge},
		{"ShortDropWindow", o.ShortDropWindow}, {"ShortDropCooldown", o.ShortDropCooldown},
	} {
		if d.value < 0 {
			return cacheParams{}, configNonnegative("CarrierCacheOptions."+d.name, d.value)
		}
	}
	if !(o.MinWeight >= 0) || math.IsInf(o.MinWeight, 0) {
		return cacheParams{}, configError("CarrierCacheOptions.MinWeight=%v: use a finite value of at least 0", o.MinWeight)
	}
	var priors [len(carrierKindNames)]float64
	for kind, prior := range o.KindPriors {
		if kind == 0 || int(kind) >= len(carrierKindNames) || !(prior > 0) || math.IsInf(prior, 0) {
			return cacheParams{}, configError("CarrierCacheOptions.KindPriors[%v]=%v: use a known kind and a finite value above 0", kind, prior)
		}
		priors[kind] = prior
	}
	if o.ShortDropCount < 0 {
		return cacheParams{}, configNonnegative("CarrierCacheOptions.ShortDropCount", o.ShortDropCount)
	}
	shortDrops := 0
	defaults := Backoff{Min: DefaultMinBackoff, Max: 6 * time.Hour, Jitter: Set(DefaultBackoffJitter)}
	switch o.CooldownProfile {
	case CooldownDefault:
		if o.ShortDropWindow != 0 || o.ShortDropCount != 0 || o.ShortDropCooldown != 0 {
			return cacheParams{}, configError("CarrierCacheOptions.ShortDropWindow, ShortDropCount and ShortDropCooldown: use them with CooldownShortDropResilient")
		}
	case CooldownShortDropResilient:
		shortDrops = cmp.Or(o.ShortDropCount, 3)
		defaults = Backoff{Min: 30 * time.Second, Max: 30 * time.Minute, Jitter: Set(0.2), JitterUp: Set(0.2)}
	default:
		return cacheParams{}, configError("CarrierCacheOptions.CooldownProfile=%v: unknown profile", o.CooldownProfile)
	}
	bo, err := o.Backoff.WithDefaults(defaults)
	if err != nil {
		return cacheParams{}, err
	}
	recovery, err := o.RecoveryBackoff.WithDefaults(Backoff{Min: time.Second, Max: time.Minute, Jitter: Set(0.5)})
	if err != nil {
		return cacheParams{}, err
	}
	duration := cmp.Or[time.Duration]
	return cacheParams{quantizeRTT: o.QuantizeRTT, ordinarySamples: o.OrdinarySamples, recoverySamples: o.RecoverySamples,
		halfLife: duration(o.HalfLife, 6*time.Hour), dropWindow: duration(o.DropWindow, time.Minute),
		performanceWindow: duration(o.PerformanceWindow, time.Minute), healthReset: duration(o.HealthReset, 10*time.Minute),
		backoff: bo, recoveryBackoff: recovery, kindPriors: priors, shortDropCount: shortDrops,
		shortDropWindow: duration(o.ShortDropWindow, 10*time.Minute), shortDropCooldown: duration(o.ShortDropCooldown, 10*time.Minute),
		maxEntries: cacheBound(o.MaxEntries, DefaultCarrierCacheEntries), maxImportBytes: cacheBound(o.MaxImportBytes, DefaultCarrierCacheImportBytes),
		maxImportEntries: cacheBound(o.MaxImportEntries, DefaultCarrierCacheImportEntries),
		maxAge:           o.MaxAge, minWeight: o.MinWeight,
	}, nil
}

// longestCooldown is the longest wait before jitter.
func (p *cacheParams) longestCooldown() time.Duration {
	if p.shortDropCount > 0 {
		return max(p.backoff.Max, p.shortDropCooldown)
	}
	return p.backoff.Max
}

// cacheBound maps a configured bound to its compiled form: 0 selects the
// default, negative is unlimited (0).
func cacheBound(v, fallback int) int {
	switch {
	case v == 0:
		return fallback
	case v < 0:
		return 0
	}
	return v
}

// CacheOutcome classifies a single attempt or a later observation of its member.
type CacheOutcome uint8

// Carrier attempt and subsequent observation outcomes.
const (
	CacheUsable CacheOutcome = iota
	CacheFailed
	CacheRejected
	CacheSurvived
	CacheShortDrop
	CacheLateDrop
	CacheLifetime
	CachePerformance
	CacheRecovered
)

// CarrierObservation adds original time, interval and protocol performance to
// a report. Rate is in bytes per second. HasRTT indicates a measured RTT, including zero. Zero Rate means absent.
// ValidFor optionally caps the age of this performance evidence further.
type CarrierObservation struct {
	At       time.Time
	Duration time.Duration
	RTT      time.Duration
	HasRTT   bool
	Rate     float64
	ValidFor time.Duration
}

type cacheFeedback struct {
	attempt          *keyAttempt // the attempt that failed or succeeded
	source           *carrierReportState
	applied          *bool
	fault            *core.PhysicalFault
	journal          *outageJournal
	retry            time.Duration
	sequence         uint64
	settledHandshake bool
	member           bool // the pipe was confirmed to this process
}

func (f cacheFeedback) performanceSource() string {
	if f.source != nil {
		return "host_report"
	}
	return "protocol_ack"
}

type physicalFaultKey struct {
	candidate CarrierCacheKey
	carrier   carrierstats.WeakCarrierID
}

type faultCleanup struct {
	cache weak.Pointer[CarrierCache]
	key   physicalFaultKey
}

func forgetPhysicalFaults(f faultCleanup) {
	if cc := f.cache.Value(); cc != nil {
		cc.mu.Lock()
		delete(cc.faults, f.key)
		cc.mu.Unlock()
	}
}

// newPhysicalFaultLocked records distinct generations even if different
// sessions deliver the observations out of order.
func (cc *CarrierCache) newPhysicalFaultLocked(k CarrierCacheKey, f *core.PhysicalFault) bool {
	if f == nil || CarrierID(f.CarrierID) == (CarrierID{}) || f.Generation == 0 {
		return true
	}
	key := physicalFaultKey{k, carrierstats.Weaken(f.CarrierID)}
	seen := cc.faults[key]
	if seen == nil {
		if cc.faults == nil {
			cc.faults = make(map[physicalFaultKey]map[uint64]struct{})
		}
		seen = make(map[uint64]struct{})
		cc.faults[key] = seen
		carrierstats.OnCarrierRelease(f.CarrierID, forgetPhysicalFaults, faultCleanup{weak.Make(cc), key})
	}
	_, duplicate := seen[f.Generation]
	seen[f.Generation] = struct{}{}
	return !duplicate
}

// carrierScoreOrder groups neighbouring D160 estimates for deterministic
// ordering across implementations. The original values still drive the
// upgrade threshold and appear in snapshots. At 2^23 and above the 1e-9
// grid no longer separates adjacent float64 scores, so those compare
// unrounded.
func carrierScoreOrder(score float64) float64 {
	if score >= 1<<23 {
		return score
	}
	return math.RoundToEven(score*1e9)/1e9 + 0
}

// PerformanceEvidence reports the original time, local age and expiry of
// one measured component. Value uses seconds for RTT and bytes/s for rate.
type PerformanceEvidence struct {
	At, ValidUntil time.Time
	Age            time.Duration
	Value          float64
	Source         string
}

// CarrierScore is the current candidate score and its effective evidence.
type CarrierScore struct {
	HandshakeProbability, Stability, SurvivalWeight, ShortDropWeight, LateDropWeight, ExposureSeconds, KindPrior float64
	RTT, Rate                                                                                                    PerformanceEvidence
	CooldownReason                                                                                               CooldownReason
	CoolingUntil                                                                                                 time.Time
	PeerRetryUntil                                                                                               time.Time
	Score, UpgradeScore, Weight, SuccessWeight                                                                   float64
	Recovery                                                                                                     RecoveryCadence
	Attempts                                                                                                     uint64
	Age                                                                                                          time.Duration
	// CooldownLevel is the number of committed cooldown rounds since the
	// last reset. It stays set after the sampled wait expires.
	CooldownLevel int64
	upgradeReady  bool
}

func (s CarrierScore) retryAt() time.Time {
	if s.PeerRetryUntil.After(s.CoolingUntil) {
		return s.PeerRetryUntil
	}
	return s.CoolingUntil
}

func (cc *CarrierCache) nowLocked() time.Time {
	now := cc.clockDomain.clockSource().Now()
	if now.Before(cc.clockFloor) {
		return cc.clockFloor
	}
	cc.clockFloor = now
	return now
}

func decayAge(age, halfLife time.Duration) float64 {
	return math.Exp2(-float64(max(age, 0)) / float64(halfLife))
}

func (h cacheHistory) decay(now time.Time, halfLife time.Duration) cacheHistory {
	if h.At.IsZero() {
		return h
	}
	f := decayAge(now.Sub(h.measuredAt()), halfLife)
	h.Success *= f
	h.Failure *= f
	h.Survived *= f
	h.ShortDrop *= f
	h.LateDrop *= f
	h.LateSeconds *= f
	return h
}

// Score returns the same inputs used by carrier selection. Reads do not
// refresh an observation's original time.
func (cc *CarrierCache) Score(key string, kind CarrierKind, variant string) CarrierScore {
	p := cc.config()
	cc.mu.Lock()
	s := cc.scoreLocked(CarrierCacheKey{Key: key, Kind: kind, Variant: variant}, p, cc.nowLocked())
	cc.mu.Unlock()
	rtt, rate := 1.0, 1.0
	if !s.RTT.At.IsZero() {
		rtt = max(.5, min(2, .1/max(time.Nanosecond.Seconds(), p.scoreRTT(s.RTT.Value))))
	}
	if !s.Rate.At.IsZero() {
		rate = max(.5, min(2, s.Rate.Value/1250000))
	}
	s.Score = s.UpgradeScore * math.Sqrt(rtt*rate) * s.KindPrior
	return s
}

// scoreLocked snapshots the evidence before applying the host RTT mapping.
// Scoring an existing entry is a use and never creates one.
func (cc *CarrierCache) scoreLocked(key CarrierCacheKey, p *cacheParams, now time.Time) CarrierScore {
	e := cc.m[key]
	if e != nil {
		cc.relinkLocked(e, true)
		cc.resetCooldownIfDueLocked(key, e, now)
		if !e.keep(p, now) {
			e = nil
		}
	}
	score := cacheScore(e, p, now)
	if int(key.Kind) < len(p.kindPriors) {
		if prior := p.kindPriors[key.Kind]; prior != 0 {
			score.KindPrior = prior
		}
	}
	return score
}

// faultRetryAt starts the return hold at the local fault or its retry deadline.
func (cc *CarrierCache) faultRetryAt(key CarrierCacheKey) time.Time {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	if e := cc.m[key]; e != nil && !e.faultAt.IsZero() {
		now := cc.nowLocked()
		cc.resetCooldownIfDueLocked(key, e, now)
		if e.keep(cc.config(), now) {
			return latest(e.faultAt, e.cooling.until)
		}
	}
	return time.Time{}
}

// keyReservation represents a grant until the attempt's end.
type keyReservation struct {
	cache   *CarrierCache
	entry   *cacheEntry
	attempt *keyAttempt
	intent  AttemptCause
	grace   time.Time
}

// cacheKey is the key the reservation was admitted under.
func (p keyReservation) cacheKey() CarrierCacheKey { return p.entry.key }

// timedGate is the first of the key's timed gates that holds the
// reservation's start now, or nil; it changes nothing.
func (p keyReservation) timedGate() error {
	p.cache.mu.Lock()
	defer p.cache.mu.Unlock()
	if _, err := p.entry.admission(p.cache.nowLocked(), p.intent, p.attempt, p.grace); retryGate(err) {
		return err
	}
	return nil
}

// start takes the key's start at opener entry and reports when the answer is
// overdue. The cache calls stop, on a goroutine of its own, when the attempt
// must end for another one. The attempt's deadline is the gate after the
// key's own: it refuses only a start the key would admit.
func (p keyReservation) start(deadline time.Time, stop func()) (overdue time.Time, err error) {
	p.cache.mu.Lock()
	defer p.cache.mu.Unlock()
	e, a := p.entry, p.attempt
	if !a.began.IsZero() || !slices.Contains(e.attempts, a) {
		return time.Time{}, errControllerStaleStart
	}
	now := p.cache.nowLocked()
	if _, err := e.admission(now, p.intent, a, p.grace); err != nil {
		return time.Time{}, err
	}
	if !now.Before(deadline) {
		return time.Time{}, context.DeadlineExceeded
	}
	a.began, a.stop, a.early, a.granted = now, stop, now.Before(e.cooling.end()), e.change.due
	if a.granted {
		b := p.cache.config().recoveryBackoff
		e.change = networkChange{from: now.Add(b.Wait(b.Min))}
	}
	incrementRetryCount(&e.counters.starts)
	p.cache.relinkLocked(e, true)
	return e.overdueAt(now, now, deadline), nil
}

// tighten is when the answer is overdue once the attempt has only until
// deadline.
func (p keyReservation) tighten(deadline time.Time) time.Time {
	p.cache.mu.Lock()
	defer p.cache.mu.Unlock()
	return p.entry.overdueAt(p.cache.nowLocked(), p.attempt.began, deadline)
}

// markOverdue ends the attempt's hold of the key. The attempt goes on: a
// recovery or an Open may start another one beside it, and the first to
// succeed wins.
func (p keyReservation) markOverdue() {
	p.cache.mu.Lock()
	defer p.cache.mu.Unlock()
	if p.intent == AttemptBootstrap {
		p.entry.pauseAfter(p.attempt, p.cache.config(), p.cache.nowLocked())
	}
	p.attempt.overdue = true
	p.cache.signalLocked()
}

// state is a copy of the attempt's state.
func (p keyReservation) state() keyAttempt {
	p.cache.mu.Lock()
	defer p.cache.mu.Unlock()
	return *p.attempt
}

// leave notes that the candidate moves to another key and its attempt ends. If
// it comes back soon, as between two networks that take turns, its next
// attempt keeps the least distance from this one.
func (p keyReservation) leave() {
	p.cache.mu.Lock()
	defer p.cache.mu.Unlock()
	b := p.cache.config().recoveryBackoff
	p.entry.change = networkChange{due: true, from: p.attempt.began.Add(b.Wait(b.Min))}
}

// stop ends the attempt for another one.
func (p keyReservation) stop() {
	p.cache.mu.Lock()
	defer p.cache.mu.Unlock()
	p.cache.stopLocked(p.entry, p.attempt)
}

// stopLocked frees the key of a started attempt at once, whether or not its
// opener heeds the cancellation.
func (cc *CarrierCache) stopLocked(e *cacheEntry, a *keyAttempt) {
	if a.stopped {
		return
	}
	a.stopped = true
	cc.endAttemptLocked(e, a)
	go a.stop() // its owner's lock may be held
	cc.signalLocked()
}

func (p keyReservation) release() {
	p.cache.mu.Lock()
	defer p.cache.mu.Unlock()
	if slices.Contains(p.entry.attempts, p.attempt) {
		p.cache.endAttemptLocked(p.entry, p.attempt)
		p.cache.relinkLocked(p.entry, true)
		p.cache.evictLocked(p.entry)
		p.cache.signalLocked()
	}
}

// scoreRTT is the RTT in seconds that the score uses: the measured value,
// mapped by QuantizeRTT when set. A non-positive mapping keeps the measure.
func (p *cacheParams) scoreRTT(seconds float64) float64 {
	if p.quantizeRTT == nil {
		return seconds
	}
	if q := p.quantizeRTT(time.Duration(seconds * float64(time.Second))); q > 0 {
		return q.Seconds()
	}
	return seconds
}

func cacheScore(e *cacheEntry, p *cacheParams, now time.Time) CarrierScore {
	if e == nil {
		return CarrierScore{Score: .125, UpgradeScore: .125, HandshakeProbability: .5, Stability: .5, KindPrior: 1}
	}
	h := e.history.decay(now, p.halfLife)
	pSucc := (1 + h.Success) / (2 + h.Success + h.Failure)
	pLive := (1 + h.Survived) / (2 + h.Survived + h.ShortDrop)
	frequency := h.LateDrop / (p.dropWindow.Seconds() + h.LateSeconds)
	stab := pLive / (1 + frequency*p.dropWindow.Seconds())
	oldest := e.successes[upgradeHandshakes-1]
	product := pSucc * stab * stab
	s := CarrierScore{
		HandshakeProbability: pSucc, Stability: stab, KindPrior: 1,
		SurvivalWeight: h.Survived, ShortDropWeight: h.ShortDrop, LateDropWeight: h.LateDrop, ExposureSeconds: h.LateSeconds,
		RTT: e.rtt.evidence(now, p.performanceWindow), Rate: e.rate.evidence(now, p.performanceWindow),
		CooldownReason: e.cooling.reason, CooldownLevel: e.cooling.Level, Recovery: e.cadence(),
		UpgradeScore: product, upgradeReady: !oldest.IsZero() && now.Sub(oldest) < p.halfLife,
		Attempts: h.Attempts, Weight: h.Success + h.Failure, SuccessWeight: h.Success,
	}
	if !h.At.IsZero() {
		s.Age = max(now.Sub(h.measuredAt()), 0)
	}
	if now.Before(e.cooling.until) {
		s.CoolingUntil = e.cooling.until
	}
	if now.Before(e.peerRetry) {
		s.PeerRetryUntil = e.peerRetry
	}
	return s
}

// CarrierReportSource submits host observations for one cache candidate.
// Copying a handle shares its sequence space.
type CarrierReportSource struct {
	state *carrierReportState
}

type carrierReportState struct {
	cache      *CarrierCache
	key        CarrierCacheKey
	high, seen uint64 // guarded by cache.mu
}

// RegisterReportSource binds a host evidence source to an exact candidate.
func (cc *CarrierCache) RegisterReportSource(key string, kind CarrierKind, variant string) (CarrierReportSource, error) {
	if cc == nil || kind == 0 || int(kind) >= len(carrierKindNames) {
		return CarrierReportSource{}, ErrCarrierCacheValue
	}
	return CarrierReportSource{&carrierReportState{cache: cc, key: CarrierCacheKey{Key: key, Kind: kind, Variant: variant}}}, nil
}

// Report applies evidence unavailable to the cache itself. Assign increasing
// positive sequence numbers. Concurrent arrivals can reorder within the
// source's 64-sequence replay window. At is the original observation time,
// or the cache's time if omitted. For CacheSurvived, At ends the observation
// window. The member joined one DropWindow earlier.
func (s CarrierReportSource) Report(sequence uint64, o CacheOutcome, ob CarrierObservation) (applied bool, err error) {
	if s.state == nil || sequence == 0 {
		return false, ErrCarrierCacheValue
	}
	f := cacheFeedback{source: s.state, sequence: sequence, applied: &applied}
	err = s.state.cache.applyFeedback(s.state.key, o, ob, f)
	return applied, err
}

func (cc *CarrierCache) update(k CarrierCacheKey, o CacheOutcome, ob CarrierObservation) error {
	return cc.applyFeedback(k, o, ob, cacheFeedback{})
}

func (cc *CarrierCache) applyFeedback(k CarrierCacheKey, o CacheOutcome, ob CarrierObservation, feedback cacheFeedback) error {
	wait := cc.waitSample
	if wait == nil {
		wait = func(b ResolvedBackoff, d time.Duration) time.Duration {
			return sampleWait(cc.config().ordinarySamples, b, d)
		}
	}
	return cc.updateWithWait(k, o, ob, feedback, wait)
}

func (cc *CarrierCache) updateWithWait(k CarrierCacheKey, o CacheOutcome, ob CarrierObservation, feedback cacheFeedback, wait func(ResolvedBackoff, time.Duration) time.Duration) error {
	p := cc.config()
	if o > CacheRecovered || ob.Duration < 0 || ob.RTT < 0 || ob.ValidFor < 0 || ob.Rate < 0 || math.IsNaN(ob.Rate) || math.IsInf(ob.Rate, 0) || k.Kind == 0 || int(k.Kind) >= len(carrierKindNames) {
		return ErrCarrierCacheValue
	}
	cc.mu.Lock()
	defer cc.mu.Unlock()
	now := cc.nowLocked()
	if ob.At.After(now) {
		return ErrCarrierCacheValue
	}
	if src := feedback.source; src != nil {
		sequence := feedback.sequence
		if sequence > src.high {
			src.seen <<= sequence - src.high
			src.high = sequence
		}
		delta := src.high - sequence
		if delta >= 64 {
			return ErrStaleCarrierReport
		}
		bit := uint64(1) << delta
		if src.seen&bit != 0 {
			return nil
		}
		src.seen |= bit
		*feedback.applied = true
	}
	if ob.At.IsZero() {
		ob.At = now
	}
	cc.pruneLocked(p, now)
	e := cc.entry(k)
	defer cc.evictLocked(e)
	if feedback.retry > 0 {
		if deadline := ob.At.Add(feedback.retry); deadline.After(e.peerRetry) {
			e.peerRetry = deadline
			cc.signalLocked()
		}
	}
	if o <= CacheLifetime {
		cc.signalLocked()
		e.history = e.history.decay(now, p.halfLife)
		e.history.cachePoint = cachePoint{At: now}
	}
	w := decayAge(now.Sub(ob.At), p.halfLife)
	var undo *outageUndo
	if j := feedback.journal; j != nil && o >= CacheFailed && o <= CacheLateDrop && o != CacheSurvived {
		undo = j.undo(k, e)
		undo.addHistory(now, p.halfLife, o, w, !feedback.settledHandshake)
	}
	switch o {
	case CacheUsable:
		e.history.Attempts++
		e.history.Success += w
		e.recordSuccess(ob.At)
		e.openPause = openPause{}
		if a := feedback.attempt; a != nil {
			a.outdated, a.early = false, false
		}
	case CacheFailed, CacheRejected:
		if !feedback.settledHandshake {
			e.history.Attempts++
			e.history.Failure += w
		}
		e.pauseAfter(feedback.attempt, p, now)
		if o == CacheRejected || !e.failedWithinCooldown(feedback.attempt, now) {
			cc.coolOrDeferLocked(k, e, p, now, o, wait, undo, feedback.journal)
		}
	case CacheSurvived:
		e.drops = dropRun{}
		e.history.Survived += w
		// A takeover preserves the original window even across caches.
		window := ob.Duration
		if feedback.source != nil || window == 0 {
			window = p.dropWindow
		}
		if !ob.At.Add(-window).Before(e.lastFault()) {
			cc.resetCooldownLocked(k, e, now)
		}
	case CacheShortDrop, CacheLateDrop:
		if o == CacheShortDrop {
			e.history.ShortDrop += w
		} else {
			e.history.LateDrop += w
		}
		if cc.newPhysicalFaultLocked(k, feedback.fault) {
			e.pauseOpens(p, now)
			cc.coolOrDeferLocked(k, e, p, now, o, wait, undo, feedback.journal)
			if o == CacheShortDrop && feedback.member {
				cc.paceDropLocked(e, p, now, ob.Duration)
			}
		}
	case CacheLifetime:
		lambda := math.Ln2 / p.halfLife.Seconds()
		e.history.LateSeconds += w * -math.Expm1(-lambda*ob.Duration.Seconds()) / lambda
	case CachePerformance:
		if ob.HasRTT && ob.At.After(e.rtt.At) {
			cc.signalLocked()
			e.rtt = cachePerformance{cachePoint{At: ob.At}, ob.RTT.Seconds(), ob.ValidFor, feedback.performanceSource()}
		}
		// The same measurement again has a new term.
		if ob.Rate > 0 && !ob.At.Before(e.rate.At) {
			cc.signalLocked()
			e.rate = cachePerformance{cachePoint{At: ob.At}, ob.Rate, ob.ValidFor, feedback.performanceSource()}
		}
	case CacheRecovered:
		if ob.Duration >= p.healthReset && !ob.At.Before(cooldownHealthDeadline(e, ob.At.Add(-ob.Duration), p.healthReset)) {
			cc.resetCooldownLocked(k, e, now)
		}
	}
	return nil
}

// coolOrDeferLocked defers the round of a fault committed during an outage.
func (cc *CarrierCache) coolOrDeferLocked(key CarrierCacheKey, e *cacheEntry, p *cacheParams, now time.Time, o CacheOutcome, wait func(ResolvedBackoff, time.Duration) time.Duration, undo *outageUndo, journal *outageJournal) {
	if undo != nil && journal.active {
		undo.deferOnce(o)
		return
	}
	cc.coolLocked(key, e, p, now, o, wait, undo)
}

func (cc *CarrierCache) coolLocked(key CarrierCacheKey, e *cacheEntry, p *cacheParams, now time.Time, o CacheOutcome, wait func(ResolvedBackoff, time.Duration) time.Duration, undo *outageUndo) {
	cc.resetCooldownIfDueLocked(key, e, now)
	if undo != nil {
		undo.captureCooling(e)
		undo.rounds = append(undo.rounds, o)
	}
	c := &e.cooling
	if c.Level < math.MaxInt64 {
		c.Level++
	}
	e.episode = 0
	if cc.nextEpisode < math.MaxUint64 {
		cc.nextEpisode++
		e.episode = cc.nextEpisode
	}
	nominal := p.backoff.NextNominal(c.nominal)
	if p.shortDropCount > 0 && o == CacheShortDrop {
		c.Short = slices.DeleteFunc(c.Short, func(t cachePoint) bool { return now.Sub(t.measuredAt()) >= p.shortDropWindow })
		c.Short = append(c.Short, cachePoint{At: now})
		if over := len(c.Short) - p.shortDropCount; over >= 0 {
			c.Short = c.Short[over:]
			nominal = max(nominal, p.shortDropCooldown)
		}
	}
	if o == CacheRejected {
		nominal = p.backoff.Max
	}
	c.nominal, c.cachePoint = nominal, cachePoint{At: now}
	sampled := wait(p.backoff, nominal)
	c.until, c.cut = now.Add(sampled), time.Time{}
	e.faultAt = now
	incrementRetryCount(&e.counters.faults)
	var reason CooldownReason
	switch o {
	case CacheRejected:
		reason = CooldownRejected
	case CacheShortDrop:
		reason = CooldownShortDrop
	case CacheLateDrop:
		reason = CooldownLateDrop
	default:
		reason = CooldownAttempt
	}
	c.reason = reason
	if undo != nil {
		undo.episode = e.episode
	}
	cc.publishCooldownLocked(CooldownStarted{Key: key, Episode: e.episode, Level: c.Level, Reason: reason,
		StartedAt: now, RetryAt: c.until, NominalWait: nominal, SampledWait: sampled})
	cc.armCooldownResetLocked(key, e, now)
}

type cacheSnapshot struct {
	ExportedAt time.Time            `json:"exported_at"`
	Entries    []cacheSnapshotEntry `json:"entries"`
}

type cacheSnapshotEntry struct {
	Key         string               `json:"key"`
	Kind        string               `json:"kind"`
	Variant     string               `json:"variant"`
	History     cacheHistory         `json:"history"`
	SuccessAges []time.Duration      `json:"success_ages_ns,omitempty"`
	Cooling     cacheCoolingSnapshot `json:"cooling"`
	RTT         cachePerformance     `json:"rtt_seconds"`
	Rate        cachePerformance     `json:"rate_bytes_per_second"`
	skip        bool
}

// Export encodes the snapshot with stable key order and no process-local redirects.
func (cc *CarrierCache) Export() ([]byte, error) {
	cc.mu.Lock()
	now := cc.nowLocked()
	doc := cacheSnapshot{ExportedAt: now.UTC(), Entries: []cacheSnapshotEntry{}}
	for k, e := range cc.m {
		cc.resetCooldownIfDueLocked(k, e, now)
		h, rtt, rate := e.history, e.rtt, e.rate
		if h.At.IsZero() && e.cooling.At.IsZero() && rtt.At.IsZero() && rate.At.IsZero() || !e.keep(cc.config(), now) {
			continue
		}
		h.cachePoint = h.withAge(now)
		rtt.cachePoint, rate.cachePoint = rtt.withAge(now), rate.withAge(now)
		local := e.cooling
		c := cacheCoolingSnapshot{cachePoint: local.withAge(now), Level: local.Level,
			NominalMS: local.nominal.Milliseconds(), RemainingMS: max(local.until.Sub(now), 0).Milliseconds(), Short: local.Short}
		if local.committed() && now.After(local.until) {
			c.IdleNS = now.Sub(local.until)
		}
		if len(c.Short) > 0 {
			c.Short = slices.Clone(c.Short)
			for i, mark := range c.Short {
				c.Short[i] = mark.withAge(now)
			}
		}
		row := cacheSnapshotEntry{Key: k.Key, Kind: k.Kind.String(), Variant: k.Variant, History: h, Cooling: c, RTT: rtt, Rate: rate}
		for _, at := range e.successes {
			if at.IsZero() || now.Sub(at) >= cc.config().halfLife {
				break
			}
			row.SuccessAges = append(row.SuccessAges, now.Sub(at))
		}
		doc.Entries = append(doc.Entries, row)
	}
	cc.mu.Unlock()
	slices.SortFunc(doc.Entries, func(a, b cacheSnapshotEntry) int {
		return cmp.Or(strings.Compare(a.Key, b.Key), strings.Compare(a.Kind, b.Kind), strings.Compare(a.Variant, b.Variant))
	})
	return json.Marshal(doc)
}

// Import validates the complete snapshot before merging any entries. Equal
// anchors preserve the local value so a replay cannot lengthen cooling.
//
// Rows for new keys enter as the least recently used entries, newest
// evidence last; rows the resident bound would evict at once are skipped and
// counted in Stats().ImportTruncated. Merged rows keep their entry's position.
// A document over MaxImportBytes or MaxImportEntries returns
// ErrCarrierCacheLimit without changes.
func (cc *CarrierCache) Import(data []byte) error {
	p := cc.config()
	if p.maxImportBytes > 0 && len(data) > p.maxImportBytes {
		return ErrCarrierCacheLimit
	}
	var doc cacheSnapshot
	if err := json.Unmarshal(data, &doc); err != nil {
		return fmt.Errorf("%w: %w", ErrCarrierCacheFormat, err)
	}
	if doc.ExportedAt.IsZero() || doc.Entries == nil {
		return ErrCarrierCacheFormat
	}
	if p.maxImportEntries > 0 && len(doc.Entries) > p.maxImportEntries {
		return ErrCarrierCacheLimit
	}
	keys := make(map[CarrierCacheKey]bool, len(doc.Entries))
	for i := range doc.Entries {
		s := &doc.Entries[i]
		k := CarrierCacheKey{Key: s.Key, Kind: CarrierKind(slices.Index(carrierKindNames[:], s.Kind)), Variant: s.Variant}
		if k.Kind == 0 || int(k.Kind) >= len(carrierKindNames) || keys[k] || !s.valid() {
			return ErrCarrierCacheValue
		}
		keys[k] = true
	}
	cc.mu.Lock()
	defer cc.mu.Unlock()
	now := cc.nowLocked()
	elapsed := max(now.Sub(doc.ExportedAt), 0)
	if cc.m == nil {
		cc.m = make(map[CarrierCacheKey]*cacheEntry, len(doc.Entries))
	}
	// New keys enter at the cold end in ascending order of their newest
	// evidence; those the bound would evict at once are skipped.
	var fresh []int
	for i, s := range doc.Entries {
		if cc.m[s.cacheKey()] == nil {
			fresh = append(fresh, i)
		}
	}
	slices.SortStableFunc(fresh, func(a, b int) int {
		x, y := &doc.Entries[a], &doc.Entries[b]
		return cmp.Or(x.newestEvidence().Compare(y.newestEvidence()),
			strings.Compare(x.Key, y.Key), strings.Compare(x.Kind, y.Kind), strings.Compare(x.Variant, y.Variant))
	})
	if p.maxEntries > 0 {
		room := max(p.maxEntries-len(cc.m), 0)
		if skip := len(fresh) - room; skip > 0 {
			for _, i := range fresh[:skip] {
				doc.Entries[i].skip = true
			}
			cc.importTruncated = saturatingAdd(cc.importTruncated, uint64(skip))
			fresh = fresh[skip:]
		}
	}
	for _, i := range slices.Backward(fresh) {
		k := doc.Entries[i].cacheKey()
		e := &cacheEntry{key: k}
		cc.m[k] = e
		cc.pushLRULocked(e)
	}
	for _, s := range doc.Entries {
		if s.skip {
			continue
		}
		k := s.cacheKey()
		e := cc.m[k]
		if s.History.At.After(e.history.At) {
			cc.signalLocked()
			e.history = s.History
			e.history.cachePoint = e.history.reanchor(now, elapsed)
			e.successes = [upgradeHandshakes]time.Time{}
			for i, age := range s.SuccessAges {
				if age < p.halfLife-elapsed {
					e.successes[i] = now.Add(-age - elapsed)
				}
			}
		}
		if s.Cooling.At.After(e.cooling.At) {
			cc.signalLocked()
			e.cooling = cacheCooling{cachePoint: s.Cooling.reanchor(now, elapsed), Level: s.Cooling.Level,
				nominal: time.Duration(min(s.Cooling.NominalMS, p.longestCooldown().Milliseconds())) * time.Millisecond, Short: s.Cooling.Short}
			e.episode = 0
			for i, mark := range e.cooling.Short {
				e.cooling.Short[i] = mark.reanchor(now, elapsed)
			}
			if e.cooling.committed() || s.Cooling.RemainingMS > 0 {
				longest := p.backoff.waitUpper(p.longestCooldown())
				remaining := time.Duration(min(s.Cooling.RemainingMS, longest.Milliseconds())) * time.Millisecond
				e.cooling.until = now.Add(remaining - s.Cooling.IdleNS).Add(-elapsed)
				if remaining == 0 {
					// A zero remainder cannot put the wait past its maximum possible end.
					upper := e.cooling.measuredAt().Add(p.backoff.waitUpper(e.cooling.nominal))
					e.cooling.until = earliest(e.cooling.until, upper)
				}
			}
			cc.armCooldownResetLocked(k, e, now)
			cc.resetCooldownIfDueLocked(k, e, now)
		}
		if s.RTT.At.After(e.rtt.At) {
			cc.signalLocked()
			e.rtt = s.RTT
			e.rtt.cachePoint = e.rtt.reanchor(now, elapsed)
		}
		if s.Rate.At.After(e.rate.At) {
			cc.signalLocked()
			e.rate = s.Rate
			e.rate.cachePoint = e.rate.reanchor(now, elapsed)
		}
	}
	cc.pruneLocked(p, now)
	return nil
}

func (s *cacheSnapshotEntry) cacheKey() CarrierCacheKey {
	return CarrierCacheKey{Key: s.Key, Kind: CarrierKind(slices.Index(carrierKindNames[:], s.Kind)), Variant: s.Variant}
}

// newestEvidence is the latest original timestamp in the row.
func (s *cacheSnapshotEntry) newestEvidence() time.Time {
	t := s.History.At
	for _, at := range []time.Time{s.Cooling.At, s.RTT.At, s.Rate.At} {
		if at.After(t) {
			t = at
		}
	}
	return t
}

func saturatingAdd(a, b uint64) uint64 {
	if a > math.MaxUint64-b {
		return math.MaxUint64
	}
	return a + b
}

func (s *cacheSnapshotEntry) valid() bool {
	c, h := s.Cooling, s.History
	if len(s.SuccessAges) > upgradeHandshakes || uint64(len(s.SuccessAges)) > h.Attempts || !slices.IsSorted(s.SuccessAges) ||
		len(s.SuccessAges) > 0 && (h.At.IsZero() || s.SuccessAges[0] < h.AgeNS) ||
		c.IdleNS < 0 || c.IdleNS > c.AgeNS || c.IdleNS > 0 && c.RemainingMS != 0 {
		return false
	}
	if c.Level < 0 || c.Level > 0 && c.At.IsZero() ||
		c.NominalMS < 0 || c.RemainingMS < 0 || s.RTT.ValidFor < 0 || s.Rate.ValidFor < 0 {
		return false
	}
	for _, t := range append([]cachePoint{h.cachePoint, c.cachePoint, s.RTT.cachePoint, s.Rate.cachePoint}, c.Short...) {
		if t.AgeNS < 0 || t.At.IsZero() && t.AgeNS != 0 {
			return false
		}
	}
	for _, v := range []float64{h.Success, h.Failure, h.Survived, h.ShortDrop, h.LateDrop, h.LateSeconds, s.RTT.Value, s.Rate.Value} {
		if v < 0 || math.IsNaN(v) || math.IsInf(v, 0) {
			return false
		}
	}
	return true
}

// admitChecked reserves a key and its domain permits at a single cut.
func (cc *CarrierCache) admitChecked(key CarrierCacheKey, intent AttemptCause, session *Conn, grace time.Time, grant func() error) (keyReservation, time.Time, error) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	now := cc.nowLocked()
	e := cc.entry(key)
	defer cc.evictLocked(e)
	cc.resetCooldownIfDueLocked(key, e, now)
	wake, err := cc.admitVerdictLocked(e, now, intent, session, grace)
	if intent == AttemptRecovery && session != nil && (e.flying() != nil || len(e.waiters) > 0) {
		// Only a session with demand on the key queues: withdrawing the
		// demand, as a rekey does, also ends its place in the queue.
		if _, live := e.demands[session]; live && !slices.Contains(e.waiters, session) {
			cc.addWaiterLocked(e, session)
		}
	}
	if err == nil && grant != nil {
		err = grant()
	}
	if err != nil {
		return keyReservation{}, wake, err
	}
	if session != nil && intent == AttemptRecovery {
		cc.removeWaiterLocked(e, session)
	}
	// A key has at most two attempts: the one that waits the longest, which a
	// slow peer may still answer, and a fresh one. A third takes the place of
	// the second, or of the first if only that one is overdue, so that one of
	// them always has the time it needs.
	if len(e.attempts) == 2 {
		old := e.attempts[1]
		if !old.overdue && e.attempts[0].overdue {
			old = e.attempts[0]
		}
		cc.stopLocked(e, old)
	}
	a := new(keyAttempt)
	e.attempts = append(e.attempts, a)
	cc.relinkLocked(e, false)
	return keyReservation{cache: cc, entry: e, attempt: a, intent: intent, grace: grace}, time.Time{}, nil
}

// admissible is admitChecked's verdict without its effects: no entry is
// made, no cooldown reset applied (one that is due counts as applied), no
// waiter queued and nothing reserved. A start it admits can still be
// refused by admitChecked when another reservation came first.
func (cc *CarrierCache) admissible(key CarrierCacheKey, intent AttemptCause, session *Conn, grace time.Time) (time.Time, error) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	e := cc.m[key]
	if e == nil {
		return time.Time{}, nil
	}
	return cc.admitVerdictLocked(e, cc.nowLocked(), intent, session, grace)
}

// admitVerdictLocked is the admission of a start on e, read only. A
// recovery start of session waits behind the key's queue, where session
// would join at its end when it has demand on the key.
func (cc *CarrierCache) admitVerdictLocked(e *cacheEntry, now time.Time, intent AttemptCause, session *Conn, grace time.Time) (time.Time, error) {
	wake, err := e.admission(now, intent, nil, grace)
	if intent == AttemptRecovery && session != nil && (e.flying() != nil || len(e.waiters) > 0) {
		first := len(e.waiters) > 0 && e.waiters[0] == session
		if len(e.waiters) == 0 {
			_, first = e.demands[session]
		}
		if err == nil && !first {
			err = ErrCarrierInFlight
		}
	}
	return wake, err
}

// admission is the verdict of the key's gates on a start, or on that of the
// reserved attempt own.
func (e *cacheEntry) admission(now time.Time, intent AttemptCause, own *keyAttempt, grace time.Time) (time.Time, error) {
	// The timed gates in their fixed order: recovery wait or ordinary
	// cooldown, peer retry, refusal backoff. The first failing one names
	// the reason; the gate is the latest of those failing.
	var gate time.Time
	var reason error
	check := func(until time.Time, err error) {
		if now.Before(until) {
			if reason == nil {
				reason = err
			}
			gate = latest(gate, until)
		}
	}
	var refusal time.Time
	switch {
	case intent == AttemptBootstrap:
		// The host asked for a session: openBootstrap orders the candidates
		// by their cooldown and paces them by openPause.
		check(e.notBefore(), ErrCarrierCooling)
	case intent == AttemptRecovery:
		check(e.cadence().gate(grace), ErrRecoveryWait)
	case e.healthResetDue(now):
	case e.cooling.reason == CooldownRejected:
		refusal = e.cooling.until
	default:
		check(latest(e.cooling.until, e.notBefore()), ErrCarrierCooling)
	}
	check(e.peerRetry, ErrPeerRetry)
	check(refusal, errRefusalCooling)
	if reason != nil {
		return gate, reason
	}
	// An overdue attempt holds up nobody who has no session or no pipe.
	busy := e.flying() != nil
	if intent != AttemptRecovery && intent != AttemptBootstrap {
		busy = len(e.attempts) != 0
	}
	if e.awaited != 0 || busy && (own == nil || e.attempts[len(e.attempts)-1] != own) {
		return time.Time{}, ErrCarrierInFlight
	}
	return time.Time{}, nil
}

// lastFault is when the key's last failure or drop was committed.
func (e *cacheEntry) lastFault() time.Time { return latest(e.cooling.measuredAt(), e.faultAt) }

// failedWithinCooldown reports whether the failure of a leaves the cooldown
// as it is. An attempt that preceded the end of the wait raises nothing: the
// candidate waits until that end as it would have without the attempt. An
// outdated one does not even end what NetworkChanged granted.
func (e *cacheEntry) failedWithinCooldown(a *keyAttempt, now time.Time) bool {
	if a == nil {
		return false
	}
	if a.outdated {
		return true
	}
	end := e.cooling.end()
	if !a.early || !now.Before(end) {
		return false
	}
	e.cooling.until, e.cooling.cut = end, time.Time{}
	e.faultAt, a.early = now, false
	return true
}

// openPause spaces the attempts of a host's Opens after a failure.
type openPause struct {
	from    time.Time
	wait    time.Duration // from the failure
	stagger time.Duration // the random part of wait, from the call of Open
}

// pauseOpens draws the pause after a failure or a lost pipe. It does not
// depend on how long the attempt took: one that timed out heard nothing from
// the peer, and has kept the attempts apart already.
func (e *cacheEntry) pauseOpens(p *cacheParams, now time.Time) {
	b := p.recoveryBackoff
	wait := b.Wait(b.Min)
	e.openPause = openPause{from: now, wait: wait, stagger: wait - b.waitSample(b.Min, 0)}
}

// pauseAfter draws the pause for a, or for a failure without an attempt, once
// per attempt. NetworkChanged ends the pauses of those before it.
func (e *cacheEntry) pauseAfter(a *keyAttempt, p *cacheParams, now time.Time) {
	if a != nil {
		if a.paused || a.outdated {
			return
		}
		a.paused = true
	}
	e.pauseOpens(p, now)
}

// timedOut draws the pause after an Open's attempt reached its own
// deadline, which is no fault of the candidate and cools nothing. The
// deadline has freed the key, so its entry may be another one by now.
func (p keyReservation) timedOut() {
	p.cache.mu.Lock()
	defer p.cache.mu.Unlock()
	e := p.cache.entry(p.cacheKey())
	defer p.cache.evictLocked(e)
	e.pauseAfter(p.attempt, p.cache.config(), p.cache.nowLocked())
}

// openTimes is how a host's Open regards a key.
type openTimes struct {
	ready time.Time // the end of the pause after the last failure
	until time.Time // the end of its cooldown
	held  time.Time // when the cooldown stops to hold it back behind others
	cause error     // names the cooldown
}

// openTimes reports them for an Open that began at asked. The pause counts
// from the failure, so an Open later than that dials at once, but for the
// stagger: hosts that open at the same moments, each on a timer that began
// when they lost the peer, would dial at the same moments for ever. Once the
// cooldown has ended and the failure is older than the longest recovery wait
// there is none. Either part is at most most, which leaves the Open time to
// dial.
func (cc *CarrierCache) openTimes(key CarrierCacheKey, asked time.Time, most time.Duration) (t openTimes) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	e, now := cc.m[key], cc.nowLocked()
	if e == nil {
		return t
	}
	t.cause, t.ready = ErrCarrierCooling, e.notBefore()
	recent := cc.config().recoveryBackoff.Max
	if o := e.openPause; o.wait > 0 {
		t.ready = latest(t.ready, o.from.Add(min(o.wait, most)))
		if asked.Before(latest(e.cooling.until, o.from.Add(recent))) {
			t.ready = latest(t.ready, asked.Add(min(o.stagger, most)))
		}
	}
	if now.Before(e.cooling.until) && !e.healthResetDue(now) {
		t.until = e.cooling.until
		t.held = earliest(t.until, e.lastFault().Add(recent))
		if e.cooling.reason == CooldownRejected {
			t.cause = errRefusalCooling
		}
	}
	return t
}

// entry returns the key's entry, creating it, and records the operation as
// a use. The caller runs evictLocked(e) when its operation ends.
func (cc *CarrierCache) entry(key CarrierCacheKey) *cacheEntry {
	e := cc.m[key]
	if e == nil {
		if cc.m == nil {
			cc.m = make(map[CarrierCacheKey]*cacheEntry)
		}
		e = &cacheEntry{key: key}
		cc.m[key] = e
	}
	cc.relinkLocked(e, true)
	return e
}

// pinned reports whether e must not be evicted: it has an attempt in
// progress, recovery demand or waiters, or a healthy member.
func (e *cacheEntry) pinned() bool {
	return len(e.attempts) > 0 || e.awaited != 0 || len(e.demands) > 0 || len(e.waiters) > 0 || e.health != nil
}

// awaitFault adds n to the faults of the key that are yet to be charged. No
// attempt starts before: the charge sets the cooldown and the pace of
// recovery.
func (cc *CarrierCache) awaitFault(key CarrierCacheKey, n int) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	e := cc.entry(key)
	e.awaited += n
	cc.relinkLocked(e, true)
	cc.evictLocked(e)
	cc.signalLocked()
}

func (cc *CarrierCache) endAttemptLocked(e *cacheEntry, a *keyAttempt) {
	e.attempts = slices.DeleteFunc(e.attempts, func(x *keyAttempt) bool { return x == a })
	cc.relinkLocked(e, false)
}

// relinkLocked is the only place that places an entry in the LRU order: a
// pinned entry leaves it, an unpinned one joins at the most recently used
// end, and a use moves a linked entry there.
func (cc *CarrierCache) relinkLocked(e *cacheEntry, use bool) {
	if cc.m[e.key] != e {
		return
	}
	if e.pinned() {
		cc.unlinkLocked(e)
		return
	}
	if e.linked && (!use || cc.lruTail == e) {
		return
	}
	cc.unlinkLocked(e)
	e.prev, e.linked = cc.lruTail, true
	if cc.lruTail != nil {
		cc.lruTail.next = e
	} else {
		cc.lruHead = e
	}
	cc.lruTail = e
	cc.lruLen++
}

// pushLRULocked links an unlinked entry at the least recently used end.
func (cc *CarrierCache) pushLRULocked(e *cacheEntry) {
	e.next, e.linked = cc.lruHead, true
	if cc.lruHead != nil {
		cc.lruHead.prev = e
	} else {
		cc.lruTail = e
	}
	cc.lruHead = e
	cc.lruLen++
}

func (cc *CarrierCache) unlinkLocked(e *cacheEntry) {
	if !e.linked {
		return
	}
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		cc.lruHead = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		cc.lruTail = e.prev
	}
	e.prev, e.next, e.linked = nil, nil, false
	cc.lruLen--
}

// keep reports whether the optional MaxAge and MinWeight retention rules
// keep e. Pinned entries, active cooling and pending peer retry are kept.
func (e *cacheEntry) keep(p *cacheParams, now time.Time) bool {
	if e.pinned() || now.Before(e.cooling.until) || now.Before(e.peerRetry) {
		return true
	}
	if p.maxAge > 0 {
		young := false
		for _, point := range []cachePoint{e.history.cachePoint, e.cooling.cachePoint, e.rtt.cachePoint, e.rate.cachePoint} {
			if !point.At.IsZero() && now.Sub(point.measuredAt()) < p.maxAge {
				young = true
				break
			}
		}
		if !young {
			return false
		}
	}
	h := e.history
	weight := h.Success + h.Failure + h.Survived + h.ShortDrop + h.LateDrop
	if !h.At.IsZero() {
		weight *= decayAge(now.Sub(h.measuredAt()), p.halfLife)
	}
	return weight >= p.minWeight || e.rtt.fresh(now, p.performanceWindow) || e.rate.fresh(now, p.performanceWindow)
}

// pruneLocked removes entries the retention rules no longer keep through
// the single removal path.
func (cc *CarrierCache) pruneLocked(p *cacheParams, now time.Time) {
	if p.maxAge == 0 && p.minWeight == 0 {
		return
	}
	for _, e := range cc.m {
		if !e.keep(p, now) {
			cc.removeLocked(e)
		}
	}
}

// evictLocked removes least recently used unpinned entries until the
// resident bound holds, never the entry named by the current operation.
func (cc *CarrierCache) evictLocked(named *cacheEntry) {
	limit := cc.config().maxEntries
	if limit <= 0 {
		return
	}
	for len(cc.m) > limit && cc.lruHead != nil && cc.lruHead != named {
		cc.removeLocked(cc.lruHead)
	}
}

// removeLocked is the single removal path. An entry that was cooling is
// announced with CarrierEvicted.
func (cc *CarrierCache) removeLocked(e *cacheEntry) {
	cc.unlinkLocked(e)
	delete(cc.m, e.key)
	cc.signalLocked()
	e.health.stop()
	incrementRetryCount(&cc.evictions)
	now := cc.nowLocked()
	var retry time.Time
	if now.Before(e.cooling.until) {
		retry = e.cooling.until
	}
	if e.cooling.Level > 0 || !retry.IsZero() {
		cc.publishCooldownLocked(CarrierEvicted{Key: e.key, EvictedAt: now, Level: e.cooling.Level, RetryAt: retry})
	}
}
