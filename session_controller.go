package zmux

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"net"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go/internal/carrierio"
	"github.com/zmuxio/zmux-go/internal/core"
)

// GroupID identifies a group of quotas in a session target.
type GroupID string

// QuotaID identifies a quota in its group.
type QuotaID string

// PathPreference supplies the local direction's scheduling preference.
type PathPreference struct {
	Tier    uint64
	Standby bool
	Weight  uint64
}

// TargetCandidate names a registered candidate and per-direction preferences.
type TargetCandidate struct {
	Send, Receive *PathPreference
	ID            CandidateID
}

// MemberQuota describes interchangeable slots for complete members.
// Affinity optionally keeps the quota on one candidate at a time. While its
// attempt is open, each further unfilled slot counts one in-flight
// suppression; a Count raised while an attempt is open is counted from the
// next attempt.
type MemberQuota struct {
	ID         QuotaID
	Candidates []TargetCandidate
	Count      int
	Directions Directions
	Affinity   QuotaAffinity
	// PrimaryPercent keeps max(1, floor(n*PrimaryPercent/100)) of the n
	// complete members matched to the quota as primaries and marks the
	// others standby in every direction. It decides how many members carry
	// traffic, not how traffic is split among them (that is Weight). Zero
	// disables the split: every member keeps its candidate's preferences.
	// Values above 100 are a configuration error. It can be changed by
	// SetTarget and takes effect on the existing members.
	PrimaryPercent int
}

// RotationPolicy bounds a member's service age or first carrier handoff bytes.
type RotationPolicy struct {
	MaxAge                  time.Duration
	SendBytes, ReceiveBytes uint64
}

// GroupTarget describes one ordered set of quotas and its rotation policy.
type GroupTarget struct {
	// MaxReplaceBatch bounds concurrent logical replacements. Zero selects one.
	MaxReplaceBatch int
	ID              GroupID
	Quotas          []MemberQuota
	Rotation        RotationPolicy
}

// ReplaceIntent names members that must retire after replacements settle.
// Avoid lists candidates the replacement must not use: for example the
// carrier the replaced member ran on, while the host suspects it.
//
// Observations are optional evidence (Reading.Reference). While the intent is
// under way each must stay valid, or the decision is stale and a StaleReferenceError
// names the one that is not. For trouble in the
// receiving direction use PipeReceive.ExtraDelay, or with peer quality reports
// PipeReceive.Loss, or PipeReceive.PeerThroughput together with a
// PipeReceive.PeerLimit of SendLimitNone or SendLimitLocal. A low PipeReceive.Throughput alone
// proves nothing: the peer may have had little to send.
type ReplaceIntent struct {
	Observations []QualityReference
	Avoid        []CandidateAvoidance
	ID           string
	Members      []MemberID
	MinEpoch     uint64
}

// CandidateAvoidance keeps a ReplaceIntent's replacement off a candidate
// until Until, on the controller's clock (Config.Runtime.ClockDomain); a zero
// Until avoids it while the intent is pending. An expired entry has no
// effect: the host need not remove it.
type CandidateAvoidance struct {
	Until     time.Time
	Candidate CandidateID
}

// SessionTarget is a versioned desired set of members.
type SessionTarget struct {
	// Credential supplies the default for bootstrap, joins and recovery.
	Credential CarrierCredential
	Groups     []GroupTarget
	Replace    []ReplaceIntent
	Revision   uint64
}

// ChoicePolicy selects the candidate ranking algorithm.
type ChoicePolicy uint8

const (
	// ChoiceStatic uses standby, tier and registration order for ordinary starts.
	ChoiceStatic ChoicePolicy = iota
	// ChoiceD160 ranks comparable candidates by the domain's cache.
	ChoiceD160
)

// ControllerLimits bounds actual host work and logical attempts.
type ControllerLimits struct {
	ConcurrentOpeners  int
	PendingOwners      int
	CleanupAttachments int
	AttemptTimeout     time.Duration
}

// ControllerOptions registers one isolated set of candidate resources.
type ControllerOptions struct {
	ClockDomain *ClockDomain
	Cache       *CarrierCache
	Domain      string
	// DialAfter sets the earliest host start for a candidate on Open and
	// supplies the initial schedule for managed sessions.
	DialAfter    map[CandidateID]time.Time
	Candidates   []Candidate
	Limits       ControllerLimits
	Choice       ChoicePolicy
	UpgradeRatio Change[float64]
}

const (
	controllerStagger               = carrierio.RaceStagger
	defaultOpeners                  = 4
	defaultPendingOwners            = 64
	defaultCleanupAttachments       = 8
	defaultControllerAttemptTimeout = 10 * time.Second
)

var (
	// ErrStaleBinding identifies a handle whose session has a different owner.
	ErrStaleBinding = errors.New("zmux: stale_binding")
	// ErrControllerBound indicates that a session or domain already has an owner.
	ErrControllerBound = errors.New("zmux: controller already bound")
	// ErrTargetConflict indicates an obsolete or conflicting target revision.
	ErrTargetConflict = errors.New("zmux: stale_target")
	// ErrNoEligibleCandidate indicates that the target has no usable candidate.
	ErrNoEligibleCandidate = errors.New("zmux: no_eligible_candidate")
	// ErrControllerExecution indicates exhaustion of the actual host work budget.
	ErrControllerExecution = errors.New("zmux: blocked_execution")
	// ErrControllerCleanup indicates that late carrier ownership is exhausted.
	ErrControllerCleanup = errors.New("zmux: blocked_cleanup")
	// ErrControllerQueueFull rejects a new owner when the pending queue is full.
	ErrControllerQueueFull = errors.New("zmux: queue_full")
	// ErrControllerDialAfter indicates a candidate blocked by the host's schedule.
	ErrControllerDialAfter  = errors.New("zmux: dial_after")
	errControllerStaleStart = errors.New("zmux: stale opener start reservation")
)

var controllerDomains = struct {
	active map[string]*SessionController
	sync.Mutex
}{active: make(map[string]*SessionController)}

// SessionController reconciles one or more sessions in the same domain.
type SessionController struct {
	ctx context.Context
	// registry is the current candidate table. RekeyCandidates replaces it
	// whole; a decision loads it once.
	registry       atomic.Pointer[candidateRegistry]
	cache          *CarrierCache
	cancel         context.CancelFunc
	done           chan struct{}
	changed        chan struct{}
	changeSequence uint64
	// opts keeps the validated options; its Candidates live in registry.
	opts      ControllerOptions
	preparing int
	controls  int
	work      int
	cleanup   int
	pending   []*controllerDemand
	silent    []*controllerWork            // overdue ones that had half of their time, the longest first
	yielding  *controllerWork              // the last one stopped for its permits
	bound     map[*SessionControl]struct{} // bindings counted by controls
	mu        sync.Mutex
	closed    bool
}

// candidateRegistry is an immutable candidate table: the registration
// order and each candidate's current cache key.
type candidateRegistry struct {
	list  []Candidate
	index map[CandidateID]int
	// recovery merges the directions of the candidates sharing a key; a
	// session's recovery demand is registered on these keys.
	recovery map[CarrierCacheKey]Directions
}

func newCandidateRegistry(list []Candidate, index map[CandidateID]int) *candidateRegistry {
	r := &candidateRegistry{list: list, index: index, recovery: make(map[CarrierCacheKey]Directions, len(list))}
	for _, c := range list {
		r.recovery[candKey(c.CacheKey, c)] |= candidateDirections(c)
	}
	return r
}

func (r *candidateRegistry) candidate(id CandidateID) Candidate {
	if i, ok := r.index[id]; ok {
		return r.list[i]
	}
	return Candidate{}
}

func (r *candidateRegistry) registered(id CandidateID) bool {
	_, ok := r.index[id]
	return ok
}

// position is the registration index: an order unaffected by rekeying.
func (r *candidateRegistry) position(id CandidateID) int { return r.index[id] }

// candidates is the current candidate table.
func (ctl *SessionController) candidates() *candidateRegistry { return ctl.registry.Load() }

// NewSessionController registers candidates and binds the single domain owner.
func NewSessionController(opts ControllerOptions) (*SessionController, error) {
	switch l := opts.Limits; {
	case opts.Domain == "":
		return nil, configError("ControllerOptions.Domain is empty")
	case opts.Choice > ChoiceD160:
		return nil, configError("ControllerOptions.Choice=%v: unknown choice", opts.Choice)
	case l.ConcurrentOpeners < 0:
		return nil, configNonnegative("ControllerOptions.Limits.ConcurrentOpeners", l.ConcurrentOpeners)
	case l.PendingOwners < 0:
		return nil, configNonnegative("ControllerOptions.Limits.PendingOwners", l.PendingOwners)
	case l.CleanupAttachments < 0:
		return nil, configNonnegative("ControllerOptions.Limits.CleanupAttachments", l.CleanupAttachments)
	case l.AttemptTimeout < 0:
		return nil, configNonnegative("ControllerOptions.Limits.AttemptTimeout", l.AttemptTimeout)
	}
	if ratio, ok := opts.UpgradeRatio.get(); ok {
		if !(ratio > 1) || math.IsInf(ratio, 0) {
			return nil, configError("ControllerOptions.UpgradeRatio=%v: use a finite value above 1", ratio)
		}
	} else {
		opts.UpgradeRatio = Set(1.25)
	}
	if opts.Limits.ConcurrentOpeners == 0 {
		opts.Limits.ConcurrentOpeners = defaultOpeners
	}
	if opts.Limits.PendingOwners == 0 {
		opts.Limits.PendingOwners = defaultPendingOwners
	}
	if opts.Limits.CleanupAttachments == 0 {
		opts.Limits.CleanupAttachments = defaultCleanupAttachments
	}
	if opts.Limits.AttemptTimeout == 0 {
		opts.Limits.AttemptTimeout = defaultControllerAttemptTimeout
	}
	list := slices.Clone(opts.Candidates)
	index := make(map[CandidateID]int, len(list))
	for i, c := range list {
		_, duplicate := index[c.ID]
		problem := ""
		switch {
		case c.ID == "":
			problem = "the ID is empty"
		case duplicate:
			problem = "the ID appears twice"
		case c.CacheKey == "":
			problem = "the CacheKey is empty"
		case c.Opener == nil && c.CanStart:
			problem = "CanStart needs an Opener"
		case c.Kind == 0 || int(c.Kind) >= len(carrierKindNames):
			problem = "the Kind is not set or unknown"
		case len(c.Layout) > opts.Limits.CleanupAttachments:
			problem = fmt.Sprintf("the Layout has %d attachments, more than Limits.CleanupAttachments=%d", len(c.Layout), opts.Limits.CleanupAttachments)
		}
		if problem != "" {
			return nil, configError("ControllerOptions.Candidates[%d] %q: %s", i, c.ID, problem)
		}
		if len(c.Layout) != 0 {
			if _, err := (MemberSpec{Candidate: c.ID, Attachments: c.Layout}).corePlan(); err != nil {
				return nil, err
			}
		}
		c.Layout = slices.Clone(c.Layout)
		if c.Opener == nil && len(c.Layout) == 0 {
			c.Layout = []AttachmentSpec{{Directions: Both}}
		}
		list[i], index[c.ID] = c, i
	}
	opts.Candidates = nil
	opts.DialAfter = maps.Clone(opts.DialAfter)
	for id := range opts.DialAfter {
		if _, ok := index[id]; !ok {
			return nil, ErrNoEligibleCandidate
		}
	}
	switch {
	case opts.Cache == nil:
		var err error
		opts.Cache, err = NewCarrierCache(CarrierCacheOptions{ClockDomain: opts.ClockDomain})
		if err != nil {
			return nil, err
		}
	case opts.Cache.params == nil:
		return nil, fmt.Errorf("%w: initialize the controller cache with NewCarrierCache and set CarrierCacheOptions.ClockDomain", ErrInvalidConfig)
	case opts.Cache.clockDomain.resolved() != opts.ClockDomain.resolved():
		return nil, fmt.Errorf("%w: set CarrierCacheOptions.ClockDomain in NewCarrierCache to the controller's clock domain", ErrClockDomainMismatch)
	}
	controllerDomains.Lock()
	defer controllerDomains.Unlock()
	if controllerDomains.active[opts.Domain] != nil {
		return nil, ErrControllerBound
	}
	ctx, cancel := context.WithCancel(context.Background())
	ctl := &SessionController{opts: opts, cache: opts.Cache, ctx: ctx, cancel: cancel, done: make(chan struct{}), changed: make(chan struct{})}
	ctl.registry.Store(newCandidateRegistry(list, index))
	controllerDomains.active[opts.Domain] = ctl
	return ctl, nil
}

func (ctl *SessionController) signalLocked() {
	ctl.changeSequence++
	close(ctl.changed)
	ctl.changed = make(chan struct{})
}

func (ctl *SessionController) watch() <-chan struct{} {
	ctl.mu.Lock()
	defer ctl.mu.Unlock()
	return ctl.changed
}

// Capture both notifications before reading the gates. A closed channel
// stays ready even when the change precedes the wait.
type admissionWatch struct {
	domain, cache <-chan struct{}
	sequence      uint64
}

func (ctl *SessionController) watchAdmission(round *recoveryRound) admissionWatch {
	ctl.mu.Lock()
	w := admissionWatch{domain: ctl.changed, sequence: ctl.changeSequence}
	if round != nil {
		w.sequence -= round.cleanupSignals
	}
	ctl.mu.Unlock()
	w.cache = ctl.cache.watch()
	return w
}

// A demand is present at most once, including while its target is replaced.
type controllerDemand struct {
	billedOpeners, billedCleanup int // guarded by ctl.mu
	session                      *Conn
	queued                       bool
	permits                      controllerPermits
	starts                       dueStarts // owned by the scheduling goroutine
}

type controllerPermits struct {
	opener  bool
	cleanup int
}

type permitClasses uint8

const (
	executionPermit permitClasses = 1 << iota
	cleanupPermit
)

func (p controllerPermits) classes() (classes permitClasses) {
	if p.opener {
		classes |= executionPermit
	}
	if p.cleanup != 0 {
		classes |= cleanupPermit
	}
	return classes
}

func (ctl *SessionController) setDemandPermitsLocked(d *controllerDemand, p controllerPermits) {
	if d.permits != p {
		d.permits = p
		ctl.signalLocked()
	}
}

// grantPermitsLocked preserves queue order for each independently ready
// permit set. A request blocked behind a protected class cannot itself
// monopolize unrelated classes ahead of otherwise-ready work.
func (ctl *SessionController) grantPermitsLocked(d *controllerDemand, permits controllerPermits) error {
	if ctl.closed {
		return net.ErrClosed
	}
	if permits.cleanup > ctl.opts.Limits.CleanupAttachments {
		return ErrControllerCleanup
	}
	if err := ctl.queueLocked(d); err != nil {
		return err
	}
	ctl.setDemandPermitsLocked(d, permits)
	if err := ctl.permitContestLocked(d, permits); err != nil {
		return err
	}
	if permits.opener {
		ctl.work++
		d.billedOpeners++
	}
	ctl.cleanup += permits.cleanup
	d.billedCleanup += permits.cleanup
	ctl.dropDemandLocked(d)
	return nil
}

// permitContestLocked reports whether demands queued before d, or the
// limits, hold permits back from d; an unqueued d queues last.
func (ctl *SessionController) permitContestLocked(d *controllerDemand, permits controllerPermits) error {
	var reserved permitClasses
	for _, earlier := range ctl.pending {
		if earlier == d {
			break
		}
		classes := earlier.permits.classes()
		if classes&reserved == 0 {
			reserved |= classes
		}
	}
	contested := permits.classes() & reserved
	if permits.opener && (contested&executionPermit != 0 || ctl.work >= ctl.opts.Limits.ConcurrentOpeners) {
		return ErrControllerExecution
	}
	if contested&cleanupPermit != 0 || permits.cleanup > ctl.opts.Limits.CleanupAttachments-ctl.cleanup {
		return ErrControllerCleanup
	}
	return nil
}

// admissible is acquire's verdict without its effects: no queue place, no
// permit and no key reservation. acquire decides again atomically.
func (ctl *SessionController) admissible(c Candidate, intent AttemptCause, demand *controllerDemand, attachments int, grace time.Time) (time.Time, error) {
	ctl.mu.Lock()
	defer ctl.mu.Unlock()
	if ctl.closed {
		return time.Time{}, net.ErrClosed
	}
	next, err := ctl.cache.admissible(candKey(c.CacheKey, c), intent, demand.session, grace)
	if err != nil {
		return next, err
	}
	permits := controllerPermits{opener: true, cleanup: attachments}
	switch {
	case permits.cleanup > ctl.opts.Limits.CleanupAttachments:
		return time.Time{}, ErrControllerCleanup
	case !demand.queued && len(ctl.pending)+ctl.preparing >= ctl.opts.Limits.PendingOwners:
		return time.Time{}, ErrControllerQueueFull
	}
	return time.Time{}, ctl.permitContestLocked(demand, permits)
}

// awaitPermits applies a choice that found the demand ready but for shared
// permits: the demand takes its ready place and holds the permit classes
// it needs, as a grant would, so the domain accumulates them for it.
func (ctl *SessionController) awaitPermits(demand *controllerDemand, intent AttemptCause, attachments int) error {
	ctl.mu.Lock()
	defer ctl.mu.Unlock()
	if ctl.closed {
		return net.ErrClosed
	}
	if err := ctl.queueLocked(demand); err != nil {
		return err
	}
	ctl.setDemandPermitsLocked(demand, controllerPermits{opener: true, cleanup: attachments})
	ctl.stopSilentLocked(intent)
	return nil
}

// stopSilentLocked stops the overdue attempt that has waited the longest, so
// that its permits go to a recovery or an Open that lacks them. Each has had
// half of its time: dials that only became slower than usual still succeed.
// One is stopped at a time: the next only once the permits of the one before
// are back, or its deadline has passed without.
func (ctl *SessionController) stopSilentLocked(intent AttemptCause) {
	if len(ctl.silent) == 0 || intent != AttemptRecovery && intent != AttemptBootstrap {
		return
	}
	if w := ctl.yielding; w != nil && (!w.returned || !w.cleaned) && ctl.opts.ClockDomain.clockSource().Now().Before(w.deadline) {
		return
	}
	w := ctl.silent[0]
	ctl.silent = slices.Delete(ctl.silent, 0, 1)
	ctl.yielding = w
	w.key.stop()
}

func (ctl *SessionController) queueLocked(d *controllerDemand) error {
	if d.queued {
		return nil
	}
	if len(ctl.pending)+ctl.preparing >= ctl.opts.Limits.PendingOwners {
		return ErrControllerQueueFull
	}
	d.queued = true
	ctl.pending = append(ctl.pending, d)
	ctl.signalLocked()
	return nil
}

// blockedLocked moves a queued demand blocked for its own reasons to the
// tail with no permits requested; it keeps its entry in the count (the
// limit counts ready and blocked owners). Only the permit classes a demand
// holds affect other demands, so only releasing them signals: a demand
// already holding none changes nothing another session reads, and waking
// the domain for it would let blocked sessions wake each other forever.
func (ctl *SessionController) blockedLocked(d *controllerDemand) {
	if !d.queued {
		return
	}
	i := slices.Index(ctl.pending, d)
	ctl.pending = append(slices.Delete(ctl.pending, i, i+1), d)
	ctl.setDemandPermitsLocked(d, controllerPermits{})
}

func (ctl *SessionController) dropDemandLocked(d *controllerDemand) {
	if !d.queued {
		return
	}
	i := slices.Index(ctl.pending, d)
	ctl.pending = slices.Delete(ctl.pending, i, i+1)
	d.queued = false
	d.permits = controllerPermits{}
	ctl.signalLocked()
	ctl.finishLocked()
}

func (ctl *SessionController) dropDemand(d *controllerDemand) {
	ctl.mu.Lock()
	defer ctl.mu.Unlock()
	ctl.dropDemandLocked(d)
}

func sharedControllerBlock(err error) bool {
	return errors.Is(err, ErrControllerExecution) || errors.Is(err, ErrControllerCleanup)
}

func (ctl *SessionController) finishLocked() {
	if !ctl.closed || ctl.preparing != 0 || ctl.controls != 0 || ctl.work != 0 || ctl.cleanup != 0 || len(ctl.pending) != 0 {
		return
	}
	select {
	case <-ctl.done:
		return
	default:
	}
	controllerDomains.Lock()
	delete(controllerDomains.active, ctl.opts.Domain)
	controllerDomains.Unlock()
	close(ctl.done)
}

// Close cancels the controller's uncommitted work and releases its bindings.
func (ctl *SessionController) Close() error {
	if ctl == nil {
		return net.ErrClosed
	}
	ctl.mu.Lock()
	defer ctl.mu.Unlock()
	if !ctl.closed {
		ctl.closed = true
		ctl.cancel()
		ctl.signalLocked()
	}
	ctl.finishLocked()
	return nil
}

// RekeyCandidates moves registered candidates to new cache keys. A key
// names the experience namespace (score, cooldown, retry cadence,
// history) used for future decisions of every session this controller
// serves; it is not the candidate's identity. Members keep the key they were
// bound with, and their feedback is charged to it. All attempts in progress
// under a replaced key are stopped and begin again under the new key at once,
// those that CarrierCache.NetworkChanged let start as well, which a later
// NetworkChanged lets go on. So keep a candidate's key while the address it is
// dialed from stays the same. The update is atomic: an unknown ID returns
// ErrNoEligibleCandidate, an empty key ErrInvalidConfig, and nothing
// changes.
func (ctl *SessionController) RekeyCandidates(keys map[CandidateID]string) error {
	if ctl == nil {
		return net.ErrClosed
	}
	ctl.mu.Lock()
	if ctl.closed {
		ctl.mu.Unlock()
		return net.ErrClosed
	}
	old := ctl.candidates()
	for id := range keys {
		if !old.registered(id) {
			ctl.mu.Unlock()
			return fmt.Errorf("%w: candidate %q is not registered", ErrNoEligibleCandidate, id)
		}
	}
	list := slices.Clone(old.list)
	changed := false
	for id, key := range keys {
		if key == "" {
			ctl.mu.Unlock()
			return fmt.Errorf("%w: empty cache key for candidate %q", ErrInvalidConfig, id)
		}
		if c := &list[old.position(id)]; c.CacheKey != key {
			c.CacheKey, changed = key, true
		}
	}
	if !changed {
		ctl.mu.Unlock()
		return nil
	}
	next := newCandidateRegistry(list, old.index)
	ctl.registry.Store(next)
	bound := slices.Collect(maps.Keys(ctl.bound))
	ctl.signalLocked()
	ctl.mu.Unlock()
	// Each binding moves its recovery demand under its own session lock,
	// as its planning pass would, then plans again.
	for _, sc := range bound {
		sc.c.locked(func() {
			if sc.c.control == sc {
				sc.rekeyedLocked(old, next)
			}
		})
	}
	return nil
}

// Done closes after all controller work has returned.
func (ctl *SessionController) Done() <-chan struct{} {
	if ctl == nil {
		return closedChan
	}
	return ctl.done
}

// candidate looks one candidate up in the current table. A decision that
// reads several candidates loads the table once instead.
func (ctl *SessionController) candidate(id CandidateID) Candidate {
	return ctl.candidates().candidate(id)
}

func (ctl *SessionController) order(allowed []CandidateID, boot bool) []Candidate {
	return ctl.orderIn(ctl.candidates(), allowed, boot)
}

// orderIn ranks the candidates that can be started: to establish a session,
// or to join one.
func (ctl *SessionController) orderIn(reg *candidateRegistry, allowed []CandidateID, boot bool) []Candidate {
	return ctl.rankIn(reg, allowed, func(c Candidate) bool {
		return c.Opener != nil && (!boot && len(c.Layout) != 0 || boot && c.CanStart && c.matchesLayout([]Directions{Both}))
	})
}

// rankIn ranks the allowed candidates that fit; no allowed ones means all.
func (ctl *SessionController) rankIn(reg *candidateRegistry, allowed []CandidateID, fits func(Candidate) bool) []Candidate {
	list := make([]Candidate, 0, len(reg.list))
	for _, c := range reg.list {
		if (len(allowed) == 0 || slices.Contains(allowed, c.ID)) && fits(c) {
			list = append(list, c)
		}
	}
	scores := make(map[CandidateID]CarrierScore, len(list))
	if ctl.opts.Choice == ChoiceD160 {
		for _, c := range list {
			scores[c.ID] = ctl.cache.Score(c.CacheKey, c.Kind, c.Variant)
		}
	}
	rankCandidates(list, scores)
	return list
}

// rankCandidates sorts candidates given in registration order: standby
// last, then by tier, then by descending score (absent scores tie), keeping
// registration order among equals.
func rankCandidates(list []Candidate, scores map[CandidateID]CarrierScore) {
	slices.SortStableFunc(list, func(a, b Candidate) int {
		if a.Standby != b.Standby {
			if a.Standby {
				return 1
			}
			return -1
		}
		if n := cmp.Compare(a.Tier, b.Tier); n != 0 {
			return n
		}
		return cmp.Compare(carrierScoreOrder(scores[b.ID].Score), carrierScoreOrder(scores[a.ID].Score))
	})
}

// acquire reserves a key. A nonzero grace is when the suspended session
// ends without a pipe.
func (ctl *SessionController) acquire(c Candidate, intent AttemptCause, demand *controllerDemand, attachments int, grace time.Time) (*controllerWork, time.Time, error) {
	ctl.mu.Lock()
	defer ctl.mu.Unlock()
	key := candKey(c.CacheKey, c)
	if ctl.closed {
		return nil, time.Time{}, net.ErrClosed
	}
	var reservedAt time.Time
	token, next, err := ctl.cache.admitChecked(key, intent, demand.session, grace, func() error {
		if err := ctl.grantPermitsLocked(demand, controllerPermits{opener: true, cleanup: attachments}); err != nil {
			return err
		}
		reservedAt = ctl.opts.ClockDomain.clockSource().Now()
		return nil
	})
	if err != nil {
		if sharedControllerBlock(err) {
			ctl.stopSilentLocked(intent)
		} else {
			ctl.blockedLocked(demand)
		}
		return nil, next, err
	}
	return &controllerWork{ctl: ctl, key: token, demand: demand, attachments: attachments, reservedAt: reservedAt}, time.Time{}, nil
}

type controllerWork struct {
	affinity        *affinityChoice
	eligibility     eligibilityStamp
	reservedAt      time.Time
	ctl             *SessionController
	round           *recoveryRound
	key             keyReservation
	demand          *controllerDemand
	quotaDirections Directions
	// guarded by ctl.mu
	terminal, returned, cleaned bool
	yield                       timeshim.Timer
	deadline                    time.Time // set once the answer is overdue

	cleanupOnce sync.Once
	attachments int
}

// releaseKey ends the attempt's place on its key. The opener may still run.
func (w *controllerWork) releaseKey() {
	w.ctl.mu.Lock()
	defer w.ctl.mu.Unlock()
	if !w.terminal {
		w.terminal = true
		if w.yield != nil {
			w.yield.Stop()
		}
		w.ctl.silent = slices.DeleteFunc(w.ctl.silent, func(x *controllerWork) bool { return x == w })
		w.key.release()
		w.ctl.signalLocked()
	}
}

// overdue lets others have the key, and from half of the time until deadline
// the permits if they lack them.
func (w *controllerWork) overdue(deadline time.Time) {
	w.ctl.mu.Lock()
	defer w.ctl.mu.Unlock()
	if w.terminal {
		return
	}
	w.key.markOverdue()
	w.deadline = deadline
	w.yield = timeshim.AfterFuncAt(w.ctl.opts.ClockDomain.clockSource(), w.reservedAt.Add(deadline.Sub(w.reservedAt)/2), func() {
		w.ctl.mu.Lock()
		defer w.ctl.mu.Unlock()
		if !w.terminal {
			w.ctl.silent = append(w.ctl.silent, w)
			w.ctl.signalLocked()
		}
	})
}

func (w *controllerWork) releaseWork() {
	w.ctl.mu.Lock()
	defer w.ctl.mu.Unlock()
	if w.returned {
		return
	}
	w.returned = true
	w.ctl.work--
	w.demand.billedOpeners--
	w.ctl.signalLocked()
	w.ctl.finishLocked()
}

func (w *controllerWork) releaseCleanup() {
	w.cleanupOnce.Do(func() {
		w.ctl.mu.Lock()
		w.cleaned = true
		w.ctl.mu.Unlock()
		w.ctl.releaseCleanup(w.attachments, w.round, w.demand)
	})
}

func (ctl *SessionController) releaseCleanup(attachments int, round *recoveryRound, billed *controllerDemand) {
	ctl.mu.Lock()
	defer ctl.mu.Unlock()
	if round != nil {
		round.cleanupSignals++
	}
	ctl.cleanup -= attachments
	billed.billedCleanup -= attachments
	ctl.signalLocked()
	ctl.finishLocked()
}

func (ctl *SessionController) validateTarget(t SessionTarget) (SessionTarget, error) {
	reg := ctl.candidates()
	t.Groups = slices.Clone(t.Groups)
	t.Replace = slices.Clone(t.Replace)
	for i, g := range t.Groups {
		path := fmt.Sprintf("SessionTarget group %q", g.ID)
		switch {
		case g.ID == "":
			return t, configError("SessionTarget.Groups[%d].ID is empty", i)
		case g.Rotation.MaxAge < 0:
			return t, configNonnegative(path+" Rotation.MaxAge", g.Rotation.MaxAge)
		case g.MaxReplaceBatch < 0:
			return t, configNonnegative(path+" MaxReplaceBatch", g.MaxReplaceBatch)
		}
		g.Quotas = slices.Clone(g.Quotas)
		for j, q := range g.Quotas {
			switch {
			case q.ID == "":
				return t, configError("%s Quotas[%d].ID is empty", path, j)
			case q.Count < 0:
				return t, configNonnegative(fmt.Sprintf("%s quota %q Count", path, q.ID), q.Count)
			case q.PrimaryPercent < 0 || q.PrimaryPercent > 100:
				return t, configRange(fmt.Sprintf("%s quota %q PrimaryPercent", path, q.ID), q.PrimaryPercent, 100)
			case q.Directions == 0 || q.Directions&^Both != 0:
				return t, configError("%s quota %q Directions=%v: use Send, Receive or Both", path, q.ID, q.Directions)
			case q.Count != 0 && len(q.Candidates) == 0:
				return t, configError("%s quota %q has a Count and no Candidates", path, q.ID)
			}
			q.Candidates = slices.Clone(q.Candidates)
			for k, candidate := range q.Candidates {
				if !reg.registered(candidate.ID) {
					return t, ErrNoEligibleCandidate
				}
				if candidate.Send != nil {
					candidate.Send = new(*candidate.Send)
				}
				if candidate.Receive != nil {
					candidate.Receive = new(*candidate.Receive)
				}
				q.Candidates[k] = candidate
			}
			g.Quotas[j] = q
		}
		slices.SortFunc(g.Quotas, func(a, b MemberQuota) int { return cmp.Compare(a.ID, b.ID) })
		for j := 1; j < len(g.Quotas); j++ {
			if g.Quotas[j-1].ID == g.Quotas[j].ID {
				return t, configError("%s has quota %q twice", path, g.Quotas[j].ID)
			}
		}
		t.Groups[i] = g
	}
	slices.SortFunc(t.Groups, func(a, b GroupTarget) int { return cmp.Compare(a.ID, b.ID) })
	for i := 1; i < len(t.Groups); i++ {
		if t.Groups[i-1].ID == t.Groups[i].ID {
			return t, configError("SessionTarget has group %q twice", t.Groups[i].ID)
		}
	}
	for i, r := range t.Replace {
		if r.ID == "" || len(r.Members) == 0 {
			return t, configError("SessionTarget.Replace[%d] needs an ID and Members", i)
		}
		r.Observations = slices.Clone(r.Observations)
		r.Members = slices.Clone(r.Members)
		r.Avoid = slices.Clone(r.Avoid)
		for _, a := range r.Avoid {
			if !reg.registered(a.Candidate) {
				return t, ErrNoEligibleCandidate
			}
		}
		t.Replace[i] = r
	}
	return t, nil
}

func hasSessionTarget(t SessionTarget) bool {
	return len(t.Replace) != 0 || slices.ContainsFunc(t.Groups, func(g GroupTarget) bool {
		return slices.ContainsFunc(g.Quotas, func(q MemberQuota) bool { return q.Count > 0 })
	})
}

// SessionControl binds a session's versioned target to its controller.
type SessionControl struct {
	eligibility   candidateEligibilityState // guarded by the connection owner
	identity      *byte
	reservation   *controllerWork
	ctx           context.Context
	feedbackTimer timeshim.Timer
	ctl           *SessionController
	c             *Conn
	cancel        context.CancelFunc
	stopEnd       func() bool
	done          chan struct{}
	preferences   map[MemberID]installedPreference
	feedback      map[MemberID]*memberFeedback
	anchors       map[quotaKey]*quotaAnchor // affinity state, guarded by the connection owner
	rederivations uint64                    // anchors derived again after a ReplaceIntent
	// replaced holds the members of the target's ReplaceIntents whose drain
	// this binding committed (under the session lock).
	replaced map[MemberID]bool
	// onset journals drops since the last pipe gain and, while inOutage,
	// every failure committed with no usable pipe.
	onset *outageJournal
	batch *CapacityChange
	// The connection owner guards the target and current batch.
	target    SessionTarget
	view      ControllerSnapshot
	dialAfter map[CandidateID]time.Time
	demand    controllerDemand
	lastGroup GroupID // the group of the last change that began; written by run
	// recoveryTable is the candidate table whose keys hold the recovery
	// demand for recoveryNeed.
	recoveryTable *candidateRegistry
	inOutage      bool
	recoveryNeed  Directions
}

// BindingCause identifies the commit which installed the target.
type BindingCause string

// Target publication causes.
const (
	BindingManage    BindingCause = "manage"
	BindingTakeOver  BindingCause = "takeover"
	BindingSetTarget BindingCause = "set_target"
)

// ControllerSnapshot combines one session observation and its current plan.
type ControllerSnapshot struct {
	BindingGeneration, PreviousGeneration uint64
	BindingCause                          BindingCause
	// NextRetry is when a start that only waits for its time may be made, the
	// earliest of the candidates; zero while none waits for one.
	NextRetry time.Time
	// Reason is why the controller cannot start a pipe that it wants, and
	// BlockNone if nothing stops it. After failed dials it is, for example,
	// BlockCooling or BlockRecoveryWait, and NextRetry tells until when.
	// Block is the detailed error.
	Reason      BlockReason
	Block       error
	LastRefusal error // latest refusal at the opener fence
	Attempts    []AttemptID
	Capacity    CapacitySnapshot
	// Quotas reports each affinity quota; AffinitySwitches counts the
	// binding's anchor changes by cause.
	Quotas           []QuotaAffinityView
	AffinitySwitches AffinitySwitches
	// Roles reports each quota with a PrimaryPercent: its primary and
	// standby members as last applied.
	Roles []QuotaRoles
	// Replacements reports each member of the target's ReplaceIntents: a
	// satisfied intent (none of its members pending) no longer constrains
	// the binding, and the target need not be submitted again to clear it.
	Replacements                         []ReplacementState
	TargetRevision                       uint64
	Unfilled                             int
	ExecutingOpeners, CleanupAttachments int
}

// ControllerDomainSnapshot observes shared limits and pending host work.
type ControllerDomainSnapshot struct {
	ProvisionalEntries int
	Changed            <-chan struct{}
	Limits             ControllerLimits
	RaceStagger        time.Duration
	PendingOwners      int
	ExecutingOpeners   int
	CleanupAttachments int
}

// Snapshot observes domain resources at one commit and subscribes for changes.
func (ctl *SessionController) Snapshot() ControllerDomainSnapshot {
	if ctl == nil {
		return ControllerDomainSnapshot{Changed: closedChan}
	}
	ctl.mu.Lock()
	defer ctl.mu.Unlock()
	return ControllerDomainSnapshot{
		ProvisionalEntries: ctl.preparing, Changed: ctl.changed, Limits: ctl.opts.Limits, RaceStagger: controllerStagger,
		PendingOwners: len(ctl.pending), ExecutingOpeners: ctl.work, CleanupAttachments: ctl.cleanup,
	}
}

// ManageOptions controls how an established session is registered.
type ManageOptions struct {
	// Claims attributes pipes the controller did not open, in the same step
	// as the binding: the first plan already counts them. If one claim is
	// refused, none applies and the session is not bound. SessionControl.Claim
	// lists the rules and errors.
	Claims []MemberClaim
}

// Manage binds an established multipath session to a target.
// At most one options value may be supplied.
func (ctl *SessionController) Manage(c *Conn, initial SessionTarget, options ManageOptions) (*SessionControl, error) {
	return ctl.bind(c, nil, initial, options)
}

// TakeOver transfers management of the session identified by its current handle.
func (ctl *SessionController) TakeOver(previous *SessionControl, initial SessionTarget, options ManageOptions) (*SessionControl, error) {
	if previous == nil {
		return nil, ErrStaleBinding
	}
	return ctl.bind(previous.c, previous, initial, options)
}

func (ctl *SessionController) bind(c *Conn, previous *SessionControl, initial SessionTarget, options ManageOptions) (*SessionControl, error) {
	if ctl == nil || c == nil {
		return nil, net.ErrClosed
	}
	if c.clk.domain != ctl.opts.ClockDomain.resolved() {
		return nil, ErrClockDomainMismatch
	}
	target, err := ctl.validateTarget(initial)
	if err != nil {
		return nil, err
	}
	// Reserve new-domain admission before the final session comparison.
	// The reservation has no right to start an opener.
	provisional := previous != nil
	if provisional {
		ctl.mu.Lock()
		if ctl.closed {
			ctl.mu.Unlock()
			return nil, net.ErrClosed
		}
		if ctl.preparing+len(ctl.pending) >= ctl.opts.Limits.PendingOwners {
			ctl.mu.Unlock()
			return nil, ErrControllerQueueFull
		}
		ctl.preparing++
		ctl.signalLocked()
		ctl.mu.Unlock()
		defer func() {
			if provisional {
				ctl.mu.Lock()
				ctl.preparing--
				ctl.signalLocked()
				ctl.finishLocked()
				ctl.mu.Unlock()
			}
		}()
	}
	return lockedResult(c, func() (*SessionControl, error) {
		switch {
		case c.closing || c.s.State() >= core.StateClosing:
			return nil, c.errLocked()
		case !c.s.Features().Multipath:
			return nil, ErrNotNegotiated
		case previous == nil && c.control != nil:
			return nil, ErrControllerBound
		case c.control != previous:
			return nil, ErrStaleBinding
		case previous != nil && previous.ctl == ctl:
			return nil, configError("the session is already bound to this controller")
		case c.bindingGeneration == math.MaxUint64:
			return nil, configError("the session's binding generations are used up")
		}
		for n, intent := range target.Replace {
			if len(intent.Observations) != 0 { // none can be of a binding that begins now
				return nil, staleObservation(n, 0, intent.Observations[0])
			}
		}
		if err := ctl.validateBindingLocked(c, target); err != nil {
			return nil, err
		}
		claims, err := ctl.validateClaimsLocked(c, previous, previous, options.Claims)
		if err != nil {
			return nil, err
		}
		ctl.mu.Lock()
		if ctl.closed {
			ctl.mu.Unlock()
			return nil, net.ErrClosed
		}
		if provisional {
			ctl.preparing--
			provisional = false
			ctl.signalLocked()
		}
		sc := &SessionControl{identity: new(byte), ctl: ctl, c: c, done: make(chan struct{}), target: target, dialAfter: maps.Clone(ctl.opts.DialAfter)}
		if hasSessionTarget(target) {
			if err := ctl.queueLocked(&sc.demand); err != nil {
				ctl.mu.Unlock()
				return nil, err
			}
		}
		ctx, cancel := context.WithCancel(ctl.ctx)
		sc.ctx, sc.cancel = ctx, cancel
		sc.demand.session = c
		sc.stopEnd = context.AfterFunc(c.ctx, cancel)
		ctl.controls++
		if ctl.bound == nil {
			ctl.bound = make(map[*SessionControl]struct{})
		}
		ctl.bound[sc] = struct{}{}
		c.control = sc
		ctl.mu.Unlock()
		c.bindingGeneration++
		sc.view.BindingGeneration = c.bindingGeneration
		sc.view.BindingCause = BindingManage
		if previous != nil {
			sc.view.PreviousGeneration = previous.view.BindingGeneration
			sc.view.BindingCause = BindingTakeOver
			if previous.ctl.cache == ctl.cache &&
				reflect.DeepEqual(previous.target.Groups, target.Groups) &&
				reflect.DeepEqual(previous.target.Replace, target.Replace) {
				previous.demand.starts.transfer(&sc.demand.starts, target.Revision)
			}
			previous.observeQualityLocked()
			previous.eligibility = candidateEligibilityState{}
			previous.cancel()
			previous.cancelBatchesLocked(nil)
			previous.observeMembersLocked(c.s.TakeMemberChanges())
			previous.ctl.dropDemand(&previous.demand)
			previous.transferFeedbackLocked(sc)
			close(previous.done)
		}
		sc.updateRecoveryLocked()
		if previous != nil {
			previous.withdrawRecoveryLocked(sc)
		}
		c.s.EnableMemberFeedback()
		// The previous binding has withdrawn its changes by now.
		sc.applyClaimsLocked(claims)
		reg := ctl.candidates()
		for _, m := range c.s.Members(nil) {
			// An attributed member keeps the key it was started or first
			// bound with, also across a takeover by another controller.
			if candidate := reg.candidate(CandidateID(m.Candidate)); candidate.ID != "" {
				if member := c.s.CandidateIdentity(m.ID); member != nil && member.AttributionLayout == "" {
					candidate.recordAttribution(member)
				}
			}
			if m.Attached && !m.Draining {
				sc.adoptMemberLocked(m)
			}
		}
		sc.publishTargetLocked()
		c.s.NotifyCapacity()
		go sc.run()
		return sc, nil
	})
}

// ownsLocked reports why this handle can no longer change its binding.
func (sc *SessionControl) ownsLocked() error {
	if sc.c.control != sc {
		return ErrStaleBinding
	}
	if sc.ctx.Err() != nil {
		return net.ErrClosed
	}
	return nil
}

// SetTarget atomically installs a validated replacement target.
func (sc *SessionControl) SetTarget(target SessionTarget) error {
	if sc == nil {
		return net.ErrClosed
	}
	return lockedError(sc.c, func() error {
		if err := sc.ownsLocked(); err != nil {
			return err
		}
		target, err := sc.ctl.validateTarget(target)
		if err != nil {
			return err
		}
		switch {
		case target.Revision < sc.target.Revision:
			return fmt.Errorf("%w: current revision is %d", ErrTargetConflict, sc.target.Revision)
		case target.Revision == sc.target.Revision:
			if reflect.DeepEqual(target, sc.target) {
				return nil
			}
			return fmt.Errorf("%w: current revision is %d", ErrTargetConflict, sc.target.Revision)
		}
		if err := sc.checkQualityLocked(target, true); err != nil {
			return err
		}
		if err := sc.ctl.validateBindingLocked(sc.c, target); err != nil {
			return err
		}
		sc.ctl.mu.Lock()
		if hasSessionTarget(target) {
			if err := sc.ctl.queueLocked(&sc.demand); err != nil {
				sc.ctl.mu.Unlock()
				return err
			}
			sc.ctl.setDemandPermitsLocked(&sc.demand, controllerPermits{})
		} else {
			sc.ctl.dropDemandLocked(&sc.demand)
		}
		sc.ctl.mu.Unlock()
		var keepBatch *CapacityChange
		if sc.renewsReplacementLocked(target) {
			keepBatch = sc.batch
			keepBatch.targetRevision = target.Revision
		}
		sc.target = target
		for id := range sc.replaced {
			if !intentsName(target.Replace, id) {
				delete(sc.replaced, id)
			}
		}
		if !targetHasAffinity(target) {
			sc.anchors, sc.view.Quotas = nil, nil
		}
		sc.view.BindingCause = BindingSetTarget
		sc.view.PreviousGeneration = 0
		sc.publishTargetLocked()
		sc.commitAffinityLocked()
		sc.cancelBatchesLocked(keepBatch)
		sc.c.s.NotifyCapacity()
		return nil
	})
}

// Refreshing only the evidence for the same retirement preserves a confirmed
// replacement and its stability interval. Other target edits cancel the batch.
func (sc *SessionControl) renewsReplacementLocked(next SessionTarget) bool {
	b := sc.batch
	if b == nil || b.cause != AttemptReplace || len(b.attempts) == 0 || !reflect.DeepEqual(sc.target.Groups, next.Groups) || len(next.Replace) == 0 || len(next.Replace) != len(sc.target.Replace) {
		return false
	}
	for _, a := range b.attempts {
		if a == nil || !a.done || a.view.Result.Reason != ReasonConfirmed {
			return false
		}
	}
	for i, old := range sc.target.Replace {
		fresh := next.Replace[i]
		if old.ID != fresh.ID || old.MinEpoch != fresh.MinEpoch || !slices.Equal(old.Members, fresh.Members) {
			return false
		}
	}
	return true
}

// SetDialAfter changes a candidate's earliest start for this session. A zero
// time clears the restriction. It has no effect on a running opener.
func (sc *SessionControl) SetDialAfter(candidate CandidateID, after time.Time) error {
	if sc == nil {
		return net.ErrClosed
	}
	if !sc.ctl.candidates().registered(candidate) {
		return ErrNoEligibleCandidate
	}
	return lockedError(sc.c, func() error {
		if err := sc.ownsLocked(); err != nil {
			return err
		}
		if after.IsZero() {
			delete(sc.dialAfter, candidate)
		} else {
			if sc.dialAfter == nil {
				sc.dialAfter = make(map[CandidateID]time.Time)
			}
			sc.dialAfter[candidate] = after
		}
		sc.c.s.NotifyCapacity()
		return nil
	})
}

// Snapshot captures target progress. Membership.Changed of the session tells when
// it changes.
func (sc *SessionControl) Snapshot() (ControllerSnapshot, error) {
	if sc == nil {
		return ControllerSnapshot{}, net.ErrClosed
	}
	var v ControllerSnapshot
	sc.c.peek(func() {
		v = sc.view
		v.Reason = controllerReason(v.Block)
		sc.ctl.mu.Lock()
		v.ExecutingOpeners, v.CleanupAttachments = sc.demand.billedOpeners, sc.demand.billedCleanup
		sc.ctl.mu.Unlock()
		v.TargetRevision = sc.target.Revision
		v.Capacity = sc.c.capacityLocked()
		v.Replacements = sc.replacementsLocked(v.Capacity)
		v.Roles = sc.rolesLocked()
		if tx := sc.batch; tx != nil {
			for _, a := range tx.attempts {
				if a != nil && a.view.ID != 0 && !a.done {
					v.Attempts = append(v.Attempts, a.view.ID)
				}
			}
		}
	})
	return v, nil
}

// Release ends management if this handle still owns the binding.
func (sc *SessionControl) Release() error {
	if sc == nil {
		return net.ErrClosed
	}
	return lockedError(sc.c, func() error {
		if sc.c.control != sc {
			return ErrStaleBinding
		}
		sc.detachLocked()
		return nil
	})
}

func (sc *SessionControl) detachLocked() {
	sc.cancel()
	sc.c.control = nil
	sc.eligibility = candidateEligibilityState{}
	sc.cancelBatchesLocked(nil)
	sc.observeQualityLocked()
	sc.observeMembersLocked(sc.c.s.TakeMemberChanges())
	sc.stopFeedbackLocked()
	sc.withdrawRecoveryLocked(nil)
	sc.ctl.dropDemand(&sc.demand)
	close(sc.done)
	sc.c.s.DisableMemberFeedback()
	sc.c.s.NotifyCapacity()
}

func (sc *SessionControl) publishTargetLocked() {
	v := sc.view
	sc.c.events.push(Event{Kind: EventTargetChanged, Revision: sc.target.Revision, BindingGeneration: v.BindingGeneration, PreviousGeneration: v.PreviousGeneration, BindingCause: v.BindingCause})
}

// Done closes after the binding is removed.
func (sc *SessionControl) Done() <-chan struct{} {
	if sc == nil {
		return closedChan
	}
	return sc.done
}

func (sc *SessionControl) wait(ch <-chan struct{}, w admissionWatch, until time.Time) {
	var timer *timeshim.ChanTimer
	var tick <-chan time.Time
	if !until.IsZero() {
		clk := sc.c.clk.source()
		timer = timeshim.NewTimerAt(clk, until)
		defer timer.Stop()
		tick = timer.C
	}
	select {
	case <-sc.ctx.Done():
	case <-ch:
	case <-w.domain:
	case <-w.cache:
	case <-tick:
	}
}

func (sc *SessionControl) currentLocked(revision uint64) bool {
	return sc.c.control == sc && sc.target.Revision == revision
}

func (sc *SessionControl) cancelBatchesLocked(keep *CapacityChange) {
	if w := sc.reservation; w != nil {
		w.releaseKey()
		w.releaseWork()
		w.releaseCleanup()
		sc.reservation = nil
	}
	for _, tx := range slices.Clone(sc.c.activeChanges()) {
		if tx.owner == sc && tx != keep {
			tx.cancelLocked()
		}
	}
}

func (ctl *SessionController) validateBindingLocked(c *Conn, t SessionTarget) error {
	reg := ctl.candidates()
	remaining := c.s.SessionPolicy().Limits.AttachmentLimit()
	for _, g := range t.Groups {
		for _, q := range g.Quotas {
			least := math.MaxInt
			for _, choice := range q.Candidates {
				candidate := reg.candidate(choice.ID)
				dirs, n := candidateDirections(candidate), len(candidate.Layout)
				if n == 0 && candidate.CanStart {
					dirs, n = Both, 1
				}
				if dirs&q.Directions != q.Directions {
					return ErrNoDirectionCoverage
				}
				least = min(least, n)
			}
			if q.Count != 0 {
				if q.Count > remaining/least {
					return ErrCapacityBlocked
				}
				remaining -= q.Count * least
			}
		}
	}
	for _, m := range c.s.Members(nil) {
		if !reg.registered(CandidateID(m.Candidate)) {
			continue
		}
		actual := c.s.CandidateIdentity(m.ID)
		if actual == nil || actual.AttributionLayout == "" {
			continue
		}
		if !reg.indexedMember(c.s, MemberID(m.ID)) {
			return configError("member %v does not match the layout registered for candidate %q", m.ID, m.Candidate)
		}
	}
	return nil
}

func (c Candidate) registeredLayout() string {
	layout := make([]byte, len(c.Layout))
	for i := range c.Layout {
		layout[i] = byte(c.Layout[i].Directions)
	}
	if len(layout) == 0 {
		return string([]byte{byte(Both)})
	}
	return string(layout)
}

// recordAttribution binds m to c under the candidate's cache key. The
// attribution is the member's feedback key from then on.
func (c Candidate) recordAttribution(m *core.Member) {
	m.AttributionKey, m.AttributionKind, m.AttributionVariant, m.AttributionLayout = c.CacheKey, uint32(c.Kind), c.Variant, c.registeredLayout()
}

// attributionKey is the cache key m's feedback is charged to; ok is false
// for a member never attributed to a candidate.
func attributionKey(m *core.Member) (key CarrierCacheKey, ok bool) {
	if m == nil || m.AttributionLayout == "" {
		return CarrierCacheKey{}, false
	}
	return CarrierCacheKey{Key: m.AttributionKey, Kind: CarrierKind(m.AttributionKind), Variant: m.AttributionVariant}, true
}

// indexedMember reports whether the member's attribution still describes
// its registered candidate. The key is not compared: a rekeyed candidate
// or another controller's key leaves the member's own key in place.
func (r *candidateRegistry) indexedMember(s *core.Session, id MemberID) bool {
	m := s.CandidateIdentity(core.MemberID(id))
	if m == nil {
		return false
	}
	c := r.candidate(CandidateID(m.Candidate))
	return c.ID != "" && m.AttributionKind == uint32(c.Kind) && m.AttributionVariant == c.Variant && m.AttributionLayout == c.registeredLayout()
}
