package zmux

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
)

// choose is pure: evaluated any number of times it records no
// suppression; its single caller (pick) reports the blocked starts, and
// the key owner's counter counts the opportunity once.
func TestControllerChooseHasNoSideEffect(t *testing.T) {
	const id = "send-only"
	candidate := Candidate{ID: id, CacheKey: id, Kind: CarrierByteStream, Layout: testMemberSpec(id, Send).Attachments,
		Opener: func(context.Context, OpenRequest) ([]PipeIO, error) { return nil, errors.New("not opened") }}
	cache := testCarrierCache(t, CarrierCacheOptions{})
	ctl, err := NewSessionController(ControllerOptions{Domain: t.Name(), Cache: cache, Candidates: []Candidate{candidate}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ctl.Close(); <-ctl.Done() }()
	sc := &SessionControl{ctl: ctl}
	p := reconcilePlan{need: Receive} // the only candidate cannot cover it
	suppressed := func() uint64 {
		return cache.RetryMetrics(id, CarrierByteStream, "").Suppressions[BlockNoEligibleCandidate]
	}
	for range 3 {
		_, _, blocked, err := sc.choose(p, nil, nil)
		if !errors.Is(err, ErrNoEligibleCandidate) || len(blocked) != 1 || !errors.Is(blocked[0].err, ErrNoDirectionCoverage) {
			t.Fatalf("choose: %v, blocked %+v", err, blocked)
		}
	}
	if n := suppressed(); n != 0 {
		t.Fatalf("choose recorded %d suppressions", n)
	}
	for range 3 {
		_, _, _, _ = sc.pick(p, nil)
	}
	if n := suppressed(); n != 1 {
		t.Fatalf("%d suppressions for one opportunity, want 1", n)
	}
}

// choose's verdict is advisory: a start another demand reserved between
// the choice and the reservation is refused by acquire, which decides
// again under the controller and cache locks, so the capacity is never
// granted twice.
func TestControllerReserveChecksAgainAfterChoose(t *testing.T) {
	const id = "shared"
	candidate := Candidate{ID: id, CacheKey: id, Kind: CarrierByteStream, Layout: testMemberSpec(id, Send).Attachments,
		Opener: func(context.Context, OpenRequest) ([]PipeIO, error) { return nil, errors.New("not opened") }}
	ctl, err := NewSessionController(ControllerOptions{Domain: t.Name(), Cache: testCarrierCache(t, CarrierCacheOptions{}),
		Candidates: []Candidate{candidate}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ctl.Close(); <-ctl.Done() }()
	sc := &SessionControl{ctl: ctl}
	if _, err := ctl.admissible(candidate, AttemptGrowth, &sc.demand, len(candidate.Layout), time.Time{}); err != nil {
		t.Fatalf("not admissible: %v", err)
	}
	var other controllerDemand
	work, _, err := ctl.acquire(candidate, AttemptGrowth, &other, len(candidate.Layout), time.Time{})
	if err != nil {
		t.Fatalf("the other demand: %v", err)
	}
	defer func() { work.releaseKey(); work.releaseWork(); work.releaseCleanup() }()
	sel := selection{candidate: candidate, intent: AttemptGrowth}
	if w, _, err := sc.reserve(reconcilePlan{}, nil, sel); w != nil || !errors.Is(err, ErrCarrierInFlight) {
		t.Fatalf("second reservation: %v, %v; want ErrCarrierInFlight", w, err)
	}
	if sc.reservation != nil {
		t.Fatal("a refused reservation was recorded")
	}
}

// The starts an affinity attempt holds back go through the one
// suppression counter: each waiting start counts once per opportunity,
// a repeat of the same opportunity adds nothing, a new attempt counts
// again.
func TestAffinityWaitingStartsCountOncePerOpportunity(t *testing.T) {
	cache := testCarrierCache(t, CarrierCacheOptions{})
	ctl, err := NewSessionController(ControllerOptions{Domain: t.Name(), Cache: cache})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ctl.Close(); <-ctl.Done() }()
	key := CarrierCacheKey{Key: "x", Kind: CarrierByteStream}
	var demand controllerDemand
	inFlight := func() uint64 { return cache.RetryMetrics("x", CarrierByteStream, "").Suppressions[BlockInFlight] }
	ctl.suppressWaitingStarts(&demand, key, 2, ErrCarrierInFlight)
	ctl.suppressWaitingStarts(&demand, key, 2, ErrCarrierInFlight)
	if n := inFlight(); n != 2 {
		t.Fatalf("%d suppressions for two waiting starts of one attempt, want 2", n)
	}
	ctl.startHappened(&demand, key)
	ctl.suppressWaitingStarts(&demand, key, 2, ErrCarrierInFlight)
	if n := inFlight(); n != 4 {
		t.Fatalf("%d suppressions after the next attempt, want 4", n)
	}
}

// The hard gates are checked in one fixed order: a start held both by the
// key's retry gate and by the host's DialAfter reports the retry gate,
// and its next start is the later of the two times.
func TestControllerGateOrderAndLatestRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(cfg *Config) { cfg.Timeouts.MaxIdleTimeout = -1 })
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		sc := installTestController(t, "gates", env, nil)
		synctest.Wait()
		now := env.client.clk.source().Now()
		key := CarrierCacheKey{Key: "repair", Kind: CarrierByteStream}
		if err := sc.ctl.cache.applyFeedback(key, CacheFailed, CarrierObservation{}, cacheFeedback{retry: 2 * time.Hour}); err != nil {
			t.Fatal(err)
		}
		retryAt := sc.ctl.cache.Score("repair", CarrierByteStream, "").retryAt()
		if retryAt.IsZero() {
			t.Fatal("no retry gate")
		}
		var revision uint64
		env.client.peek(func() { revision = sc.target.Revision })
		p := reconcilePlan{revision: revision, quota: &MemberQuota{Directions: Both}}
		for _, after := range []time.Time{now.Add(time.Minute), retryAt.Add(time.Hour)} {
			if err := sc.SetDialAfter("repair", after); err != nil {
				t.Fatal(err)
			}
			_, next, _, err := sc.choose(p, nil, nil)
			if controllerReason(err) != BlockCooling {
				t.Fatalf("dial after %v: reason %v (%v), want cooling", after.Sub(now), controllerReason(err), err)
			}
			if want := latest(retryAt, after); !next.Equal(want) {
				t.Fatalf("dial after %v: next %v, want %v", after.Sub(now), next.Sub(now), want.Sub(now))
			}
		}
	})
}

// A demand blocked for its own reason yields its place: it stays queued,
// still counting toward the pending owners, and moves to the tail.
func TestControllerSelfBlockedDemandMovesToTail(t *testing.T) {
	const id = "cooling"
	candidate := Candidate{ID: id, CacheKey: id, Kind: CarrierByteStream, Layout: testMemberSpec(id, Send).Attachments,
		Opener: func(context.Context, OpenRequest) ([]PipeIO, error) { return nil, errors.New("not opened") }}
	cache := testCarrierCache(t, CarrierCacheOptions{})
	ctl, err := NewSessionController(ControllerOptions{Domain: t.Name(), Cache: cache, Candidates: []Candidate{candidate}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ctl.Close(); <-ctl.Done() }()
	if err := cache.applyFeedback(candKey(id, candidate), CacheFailed, CarrierObservation{}, cacheFeedback{retry: time.Hour}); err != nil {
		t.Fatal(err)
	}
	var first, second, third controllerDemand
	ctl.mu.Lock()
	for _, d := range []*controllerDemand{&first, &second, &third} {
		if err := ctl.queueLocked(d); err != nil {
			t.Fatal(err)
		}
	}
	ctl.mu.Unlock()
	if _, _, err := ctl.acquire(candidate, AttemptGrowth, &first, len(candidate.Layout), time.Time{}); controllerReason(err) != BlockCooling {
		t.Fatalf("acquire: %v", err)
	}
	ctl.mu.Lock()
	order := slices.Clone(ctl.pending)
	queued := first.queued
	for _, d := range []*controllerDemand{&first, &second, &third} {
		ctl.dropDemandLocked(d)
	}
	ctl.mu.Unlock()
	if !slices.Equal(order, []*controllerDemand{&second, &third, &first}) || !queued {
		t.Fatalf("pending order after a self block: first at %d of %d", slices.Index(order, &first), len(order))
	}
}

// Sessions blocked for their own reasons (here DialAfter) while the
// domain's opener slot is busy settle: such a block holds no permits and
// changes nothing another session reads, so no session wakes another.
func TestControllerSelfBlockedSessionsSettle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		domain := NewClockDomain(timeshim.Real)
		release := make(chan struct{})
		candidate := func(id CandidateID) Candidate {
			return Candidate{ID: id, CacheKey: string(id), Kind: CarrierByteStream, Layout: testMemberSpec(id, Both).Attachments,
				Opener: func(ctx context.Context, _ OpenRequest) ([]PipeIO, error) {
					select {
					case <-release:
					case <-ctx.Done():
					}
					return nil, errors.New("not opened")
				}}
		}
		ctl, err := NewSessionController(ControllerOptions{ClockDomain: domain, Domain: t.Name(),
			Candidates: []Candidate{candidate("busy"), candidate("a"), candidate("b")},
			Limits:     ControllerLimits{ConcurrentOpeners: 1}})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { close(release); _ = ctl.Close(); <-ctl.Done() }()
		manage := func(id CandidateID, dialAfter bool) {
			cfg := mpConfig()
			cfg.Runtime.ClockDomain = domain
			sc, err := ctl.Manage(newMemMPEnv(t, cfg, cfg.Clone()).client, SessionTarget{}, ManageOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if dialAfter {
				if err := sc.SetDialAfter(id, domain.clockSource().Now().Add(time.Hour)); err != nil {
					t.Fatal(err)
				}
			}
			target := SessionTarget{Revision: 1, Groups: []GroupTarget{{ID: GroupID(id), Quotas: []MemberQuota{{
				ID: "member", Count: 1, Directions: Both, Candidates: []TargetCandidate{{ID: id}},
			}}}}}
			if err := sc.SetTarget(target); err != nil {
				t.Fatal(err)
			}
		}
		manage("busy", false)
		synctest.Wait()
		manage("a", true)
		manage("b", true)
		sequence := func() uint64 {
			ctl.mu.Lock()
			defer ctl.mu.Unlock()
			return ctl.changeSequence
		}
		// A livelock never lets the bubble settle, so bound the wakes
		// before waiting for it.
		base := sequence()
		for range 100000 {
			if sequence()-base > 1000 {
				t.Fatal("self-blocked sessions keep waking each other")
			}
			runtime.Gosched()
		}
		// Settling is the assertion: a bubble whose sessions keep waking
		// each other never does.
		synctest.Wait()
	})
}
