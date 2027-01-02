package zmux

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
)

// The binding's own reconciliation keeps growth on the adopted anchor
// although another candidate ranks first.
func TestQuotaAffinityManagedGrowth(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, cc, server := fakeConfigs(func(cfg *Config) {
			cfg.Timeouts.MaxIdleTimeout = -1
			cfg.Scheduling.Liveness = Liveness{ProbeInterval: -1, KeepAlivePeriod: -1}
			cfg.Multipath.StabilityPolicy.HoldFor = Set(time.Millisecond)
		})
		env := newMemMPEnv(t, cc, server)
		cleanupFakeMPEnv(t, env, clk)
		cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: cc.Runtime.ClockDomain})
		var candidates []Candidate
		for _, id := range []CandidateID{"x", "y"} {
			candidates = append(candidates, Candidate{ID: id, CacheKey: string(id), Kind: CarrierByteStream,
				Layout: testMemberSpec(id, Both).Attachments, Opener: testMemberOpener(env)})
		}
		for range 3 {
			_ = cache.update(CarrierCacheKey{Key: "y", Kind: CarrierByteStream}, CacheUsable, CarrierObservation{})
		}
		ctl, err := NewSessionController(ControllerOptions{Domain: t.Name(), ClockDomain: cc.Runtime.ClockDomain, Cache: cache, Candidates: candidates, Choice: ChoiceD160})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = ctl.Close(); synctest.Wait() }()
		if ctl.order(nil, false)[0].ID != "y" {
			t.Fatal("y does not lead")
		}
		env.client.locked(func() { env.client.pipes.get(0).hc.io.Carrier = CarrierByteStream })
		advanceClock(clk, time.Second) // settle the bootstrap member
		target := SessionTarget{Revision: 1, Groups: []GroupTarget{{ID: "g", Quotas: []MemberQuota{{ID: "q", Count: 3, Directions: Both,
			Candidates: []TargetCandidate{{ID: "x"}, {ID: "y"}}, Affinity: QuotaAffinity{Enabled: true}}}}}}
		sc, err := ctl.Manage(env.client, target, ManageOptions{Claims: []MemberClaim{{Candidate: "x", Pipes: []PipeID{0}}}})
		if err != nil {
			t.Fatal(err)
		}
		advanceClock(clk, time.Second)
		snap, err := sc.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		if len(snap.Capacity.Members) != 3 || snap.Unfilled != 0 {
			t.Fatalf("members = %+v unfilled %d (%v)", snap.Capacity.Members, snap.Unfilled, snap.Block)
		}
		for _, m := range snap.Capacity.Members {
			if m.Candidate != "x" {
				t.Fatalf("member on %q: %+v", m.Candidate, snap.Capacity.Members)
			}
		}
		if len(snap.Quotas) != 1 || snap.Quotas[0].Anchor != "x" || snap.AffinitySwitches != (AffinitySwitches{}) {
			t.Fatalf("affinity view = %+v %+v", snap.Quotas, snap.AffinitySwitches)
		}
	})
}

// A health reset clears the cooldown level but keeps the last fault, so a
// return hold longer than the reset interval does not end at the reset.
func TestQuotaAffinityFaultSurvivesHealthReset(t *testing.T) {
	clk := timeshim.NewFake(time.Unix(1800000000, 0))
	zero := Set(0.0)
	cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: NewClockDomain(clk), HealthReset: 10 * time.Minute,
		Backoff: Backoff{Min: time.Second, Max: time.Minute, Jitter: zero, JitterUp: zero}})
	key := CarrierCacheKey{Key: "x", Kind: CarrierByteStream}
	if err := cache.update(key, CacheFailed, CarrierObservation{}); err != nil {
		t.Fatal(err)
	}
	retry := clk.Now().Add(time.Second)
	clk.Advance(11 * time.Minute)
	if err := cache.update(key, CacheRecovered, CarrierObservation{At: clk.Now(), Duration: 10 * time.Minute}); err != nil {
		t.Fatal(err)
	}
	if level := cache.Score("x", CarrierByteStream, "").CooldownLevel; level != 0 {
		t.Fatalf("health reset kept level %d", level)
	}
	if got := cache.faultRetryAt(key); !got.Equal(retry) {
		t.Fatalf("last fault = %v, want %v", got, retry)
	}
}

// Affinity blockers report the spec's blocking reasons; degradation is
// cooling.
func TestAffinityBlockerClasses(t *testing.T) {
	for err, want := range map[error]string{
		nil:                    "",
		ErrCarrierCooling:      "cooling",
		ErrCandidateDegraded:   "cooling",
		errRefusalCooling:      "refusal_backoff",
		ErrPeerRetry:           "peer_retry",
		ErrTopologyExcluded:    "unauthorized",
		ErrNoEligibleCandidate: "unauthorized",
		ErrNoDirectionCoverage: "coverage",
	} {
		if got := affinityBlocker(err).String(); got != want {
			t.Errorf("%v -> %q, want %q", err, got, want)
		}
	}
}

// The real binding waits for the anchor's attempt in flight: with more slots
// unfilled it starts no other candidate.
func TestQuotaAffinityRealInFlightWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, cc, server := fakeConfigs(func(cfg *Config) {
			cfg.Timeouts.MaxIdleTimeout = -1
			cfg.Scheduling.Liveness = Liveness{ProbeInterval: -1, KeepAlivePeriod: -1}
			cfg.Multipath.StabilityPolicy.HoldFor = Set(time.Millisecond)
		})
		env := newMemMPEnv(t, cc, server)
		cleanupFakeMPEnv(t, env, clk)
		cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: cc.Runtime.ClockDomain})
		gate := make(chan struct{})
		var xStarts, yStarts int
		open := testMemberOpener(env)
		candidates := []Candidate{
			{ID: "x", CacheKey: "x", Kind: CarrierByteStream, Layout: testMemberSpec("x", Both).Attachments, Opener: func(ctx context.Context, req OpenRequest) ([]PipeIO, error) {
				xStarts++
				select {
				case <-gate:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				return open(ctx, req)
			}},
			{ID: "y", CacheKey: "y", Kind: CarrierByteStream, Layout: testMemberSpec("y", Both).Attachments, Opener: func(ctx context.Context, req OpenRequest) ([]PipeIO, error) {
				yStarts++
				return open(ctx, req)
			}},
		}
		for range 3 {
			_ = cache.update(CarrierCacheKey{Key: "y", Kind: CarrierByteStream}, CacheUsable, CarrierObservation{})
		}
		ctl, err := NewSessionController(ControllerOptions{Domain: t.Name(), ClockDomain: cc.Runtime.ClockDomain, Cache: cache, Candidates: candidates, Choice: ChoiceD160})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { close(gate); _ = ctl.Close(); synctest.Wait() }()
		env.client.locked(func() { env.client.pipes.get(0).hc.io.Carrier = CarrierByteStream })
		advanceClock(clk, time.Second)
		target := SessionTarget{Revision: 1, Groups: []GroupTarget{{ID: "g", Quotas: []MemberQuota{{ID: "q", Count: 4, Directions: Both,
			Candidates: []TargetCandidate{{ID: "x"}, {ID: "y"}}, Affinity: QuotaAffinity{Enabled: true}}}}}}
		sc, err := ctl.Manage(env.client, target, ManageOptions{Claims: []MemberClaim{{Candidate: "x", Pipes: []PipeID{0}}}})
		if err != nil {
			t.Fatal(err)
		}
		advanceClock(clk, time.Second)
		snap, err := sc.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		m := cache.RetryMetrics("x", CarrierByteStream, "")
		if xStarts != 1 || yStarts != 0 {
			t.Fatalf("starts x=%d y=%d, want one x and no y", xStarts, yStarts)
		}
		// The two further starts are due and held back by the attempt in flight.
		if !errors.Is(snap.Block, ErrCarrierInFlight) || snap.Unfilled != 3 || m.Suppressions[BlockInFlight] != 2 {
			t.Fatalf("block %v unfilled %d suppressions %v", snap.Block, snap.Unfilled, m.Suppressions)
		}
		advanceClock(clk, 5*time.Second) // rescans within the attempt count nothing more
		if m := cache.RetryMetrics("x", CarrierByteStream, ""); m.Suppressions[BlockInFlight] != 2 || len(m.Suppressions) != 1 {
			t.Fatalf("suppressions %v", m.Suppressions)
		}
	})
}
