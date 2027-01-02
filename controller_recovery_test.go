package zmux

import (
	"context"
	"errors"
	"fmt"
	"net"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go/internal/carrierstats"
)

func recoveryTestCandidate(id CandidateID, key string, dir Directions) Candidate {
	return Candidate{
		ID: id, CacheKey: key, Kind: CarrierByteStream,
		Layout: []AttachmentSpec{{Directions: dir}},
		Opener: func(context.Context, OpenRequest) ([]PipeIO, error) { return nil, ErrInvalidConfig },
	}
}

func newRecoveryTestController(t *testing.T, opts ControllerOptions) *SessionController {
	t.Helper()
	ctl, err := NewSessionController(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ctl.Close(); <-ctl.Done() })
	return ctl
}

func TestSharedDirectionDemandAcrossTakeover(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, cc, server := fakeConfigs(func(cfg *Config) {
			cfg.Timeouts.MaxIdleTimeout = -1
			cfg.Multipath.ResumeTimeout = time.Minute
		})
		env := newMemMPEnv(t, cc, server)
		cleanupFakeMPEnv(t, env, clk)
		dropBootstrapSend(t, env)
		synctest.Wait()
		draws := make(chan float64, 3)
		draws <- 0.5
		draws <- 0.25
		draws <- 1
		cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: cc.Runtime.ClockDomain, RecoverySamples: draws})
		out, in := recoveryTestCandidate("out", "shared", Send), recoveryTestCandidate("in", "shared", Receive)
		makeController := func(name string, list []Candidate) *SessionController {
			later := clk.Now().Add(time.Hour)
			return newRecoveryTestController(t, ControllerOptions{Domain: name, ClockDomain: cc.Runtime.ClockDomain, Cache: cache, Candidates: list, DialAfter: map[CandidateID]time.Time{out.ID: later, in.ID: later}})
		}
		key := candKey(out.CacheKey, out)
		old, err := makeController("old", []Candidate{out, in}).Manage(env.client, SessionTarget{}, ManageOptions{})
		if err != nil {
			t.Fatal(err)
		}
		failure := AttemptSnapshot{Candidate: out.ID, Cause: AttemptRecovery, Started: clk.Now(), Result: AttemptResult{Reason: ReasonDialFailed, Attribution: AttributionCarrier}}
		env.client.locked(func() { old.observeAttemptLocked(failure, key, nil, 0) })
		score := func() RecoveryCadence { return cache.Score(key.Key, key.Kind, key.Variant).Recovery }
		initial := score()
		if initial.Advances != 1 || initial.Sampled != 750*time.Millisecond {
			t.Fatalf("send demand after receive registration: %+v", initial)
		}
		next, err := makeController("new", []Candidate{in, out}).TakeOver(old, SessionTarget{}, ManageOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if got := score(); got != initial {
			t.Fatalf("handoff changed the shared sequence: %+v -> %+v", initial, got)
		}
		// The observation retains its issuing owner across the handoff.
		env.client.locked(func() { old.observeAttemptLocked(failure, key, nil, 0) })
		if got := score(); got.Advances != 2 || got.Nominal != time.Second || got.Sampled != 625*time.Millisecond {
			t.Fatalf("late failure: %+v", got)
		}
		if err := next.Release(); err != nil {
			t.Fatal(err)
		}
		env.client.locked(func() { old.observeAttemptLocked(failure, key, nil, 0) })
		if got := score(); got != (RecoveryCadence{}) {
			t.Fatalf("advanced without demand: %+v", got)
		}
		// The original session no longer owns the demand, but another
		// sharer of the key still consumes late carrier evidence.
		cache.setRecoveryDemand(env.server, key, true)
		defer cache.setRecoveryDemand(env.server, key, false)
		env.client.locked(func() { old.observeAttemptLocked(failure, key, nil, 0) })
		if got := score(); got.Advances != 1 || got.Sampled != time.Second {
			t.Fatalf("late failure with a different live session: %+v", got)
		}
	})
}

// A takeover by a controller registering the candidate under another key
// keeps the member's feedback on the member's own key: its risk interval
// is not split.
func TestFeedbackTransferKeepsMemberKey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, cc, server := fakeConfigs(func(cfg *Config) {
			cfg.Timeouts.MaxIdleTimeout = -1
			cfg.Multipath.ResumeTimeout = time.Minute
		})
		env := newMemMPEnv(t, cc, server)
		cleanupFakeMPEnv(t, env, clk)
		cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: cc.Runtime.ClockDomain})
		old := installTestController(t, "source", env, cache)
		id, err := env.client.Membership().MemberOf(0)
		if err != nil {
			t.Fatal(err)
		}
		dst := newRecoveryTestController(t, ControllerOptions{Domain: "destination", ClockDomain: cc.Runtime.ClockDomain, Cache: cache, Candidates: []Candidate{recoveryTestCandidate("repair", "destination", Both)}})
		next := &SessionControl{ctl: dst, c: env.client}
		start := clk.Now().Add(-2 * time.Second)
		env.client.locked(func() {
			f := old.feedback[id]
			f.window = time.Time{}
			f.risk = start
			f.stable = true
			cache.observeHealthyMember(f, clk.Now(), true)
			old.transferFeedbackLocked(next)
			if next.feedback[id] != f || f.key.Key != "repair" || !f.risk.Equal(start) {
				t.Fatalf("transferred feedback: %+v", f)
			}
		})
		advanceClock(clk, time.Second)
		env.client.locked(next.stopFeedbackLocked)
		if got := cache.Score("repair", CarrierByteStream, "").ExposureSeconds; got < 2.99 || got > 3 {
			t.Fatalf("member key exposure %v", got)
		}
		if got := cache.Score("destination", CarrierByteStream, "").ExposureSeconds; got != 0 {
			t.Fatalf("successor key exposure %v", got)
		}
	})
}

func TestRecoveryOrderScoresAndRegistrationTies(t *testing.T) {
	for _, choice := range []ChoicePolicy{ChoiceStatic, ChoiceD160} {
		t.Run(choice.String(), func(t *testing.T) {
			domain := NewClockDomain(timeshim.NewFake(time.Unix(0, 0)))
			cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: domain})
			a, b, c := recoveryTestCandidate("a", "a", Both), recoveryTestCandidate("b", "b", Both), recoveryTestCandidate("c", "c", Both)
			ctl := newRecoveryTestController(t, ControllerOptions{Domain: t.Name(), ClockDomain: domain, Choice: choice, Cache: cache, Candidates: []Candidate{a, b, c}})
			if err := cache.update(candKey("c", c), CacheUsable, CarrierObservation{}); err != nil {
				t.Fatal(err)
			}
			got := ctl.recoveryOrder(ctl.candidates(), []Candidate{b, c, a}, nil, nil)
			if got[0].ID != "c" || got[1].ID != "a" || got[2].ID != "b" {
				t.Fatalf("recovery order: %v %v %v", got[0].ID, got[1].ID, got[2].ID)
			}
		})
	}
}

// An unattributed failure (here a plain error that is not a carrier fault)
// must still schedule the next recovery on the cadence. Before the fix the
// round parked with no timer and the session waited for its grace to expire.
func TestUnattributedRecoveryFailureSchedulesRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, cc, server := fakeConfigs(func(cfg *Config) {
			cfg.Timeouts.MaxIdleTimeout = -1
			cfg.Multipath.ResumeTimeout = time.Hour
		})
		env := newMemMPEnv(t, cc, server)
		cleanupFakeMPEnv(t, env, clk)
		dropBootstrapSend(t, env)
		synctest.Wait()
		draws := make(chan float64, 8)
		for range 8 {
			draws <- 1
		}
		cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: cc.Runtime.ClockDomain, RecoverySamples: draws})
		c := recoveryTestCandidate("one", "k", Send)
		var starts atomic.Int32
		c.Opener = func(context.Context, OpenRequest) ([]PipeIO, error) {
			starts.Add(1)
			return nil, ErrInvalidConfig
		}
		ctl := newRecoveryTestController(t, ControllerOptions{Domain: t.Name(), ClockDomain: cc.Runtime.ClockDomain, Cache: cache, Candidates: []Candidate{c}})
		sc, err := ctl.Manage(env.client, SessionTarget{}, ManageOptions{})
		if err != nil {
			t.Fatal(err)
		}
		for i, wait := range []time.Duration{time.Second, time.Second, time.Second, 1500 * time.Millisecond} {
			synctest.Wait()
			v, err := sc.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			if got := starts.Load(); got != int32(i+1) || v.NextRetry.IsZero() || !errors.Is(v.Block, ErrInvalidConfig) {
				t.Fatalf("after %d failures: starts %d, next %v, block %v", i+1, got, v.NextRetry, v.Block)
			}
			if got := cache.Score("k", CarrierByteStream, ""); got.CooldownLevel != 0 || got.Recovery.Nominal != wait {
				t.Fatalf("unattributed failure: %+v", got)
			}
			advanceClock(clk, wait)
		}
	})
}

// A zero draw puts the retry at the failure's own commit time. The round
// must still wake for it rather than wait for an unrelated change.
func TestZeroDrawRecoveryRetriesAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, cc, server := fakeConfigs(func(cfg *Config) {
			cfg.Timeouts.MaxIdleTimeout = -1
			cfg.Multipath.ResumeTimeout = time.Hour
		})
		env := newMemMPEnv(t, cc, server)
		cleanupFakeMPEnv(t, env, clk)
		dropBootstrapSend(t, env)
		synctest.Wait()
		draws := make(chan float64, 4)
		draws <- 0
		for range 3 {
			draws <- 1
		}
		cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: cc.Runtime.ClockDomain, RecoverySamples: draws,
			RecoveryBackoff: Backoff{Jitter: Set(1.0)}})
		c := recoveryTestCandidate("one", "k", Send)
		var starts atomic.Int32
		c.Opener = func(context.Context, OpenRequest) ([]PipeIO, error) {
			starts.Add(1)
			return nil, ErrInvalidConfig
		}
		ctl := newRecoveryTestController(t, ControllerOptions{Domain: t.Name(), ClockDomain: cc.Runtime.ClockDomain, Cache: cache, Candidates: []Candidate{c}})
		if _, err := ctl.Manage(env.client, SessionTarget{}, ManageOptions{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		// The first failure drew zero; the second waits its 1 s draw.
		if got := starts.Load(); got != 2 {
			t.Fatalf("starts after a zero draw: %d", got)
		}
	})
}

// Suppressions are counted under the spec's closed blocking reasons, by
// the controller's own classification: no two reasons merge, and only a
// start's missing direction coverage reads no_eligible_candidate.
func TestSuppressionReasonUsesBlockReasons(t *testing.T) {
	for err, want := range map[error]BlockReason{
		ErrCarrierInFlight:       BlockInFlight,
		ErrCandidateAvoided:      BlockCandidateAvoided,
		ErrRecoveryWait:          BlockRecoveryWait,
		ErrCarrierCooling:        BlockCooling,
		ErrCandidateDegraded:     BlockCooling,
		ErrPeerRetry:             BlockPeerRetry,
		errRefusalCooling:        BlockRefusalBackoff,
		ErrControllerDialAfter:   BlockDialAfter,
		ErrNoDirectionCoverage:   BlockNoEligibleCandidate,
		ErrTopologyExcluded:      BlockUnauthorized,
		ErrCarrierCapacity:       BlockCapacity,
		ErrControllerExecution:   BlockExecution,
		ErrControllerCleanup:     BlockCleanup,
		ErrControllerQueueFull:   BlockQueueFull,
		ErrNoJoinCapacity:        BlockNoJoinCapacity,
		ErrChangePending:         BlockStability,
		context.DeadlineExceeded: BlockDeadline,
		ErrTargetConflict:        BlockStaleTarget,
		ErrStaleDecision:         BlockStaleDecision,
		ErrStaleBinding:          BlockOwnerClosed,
		net.ErrClosed:            BlockOwnerClosed,
	} {
		if got := suppressionReason(fmt.Errorf("handoff: %w", err)); got != want {
			t.Errorf("%v counted as %q, want %q", err, got, want)
		}
	}
	if got := suppressionReason(nil); got != BlockNone {
		t.Errorf("nil counted as %q", got)
	}
	// Apart from a start's direction coverage, a counter and the snapshot
	// name every error alike.
	for _, err := range []error{ErrStaleBinding, ErrStaleDecision, ErrControllerQueueFull, ErrControllerExecution,
		ErrControllerCleanup, ErrChangePending, errEpochPending, errRecoveryNoLongerNeeded, errors.New("unclassified")} {
		if got, want := suppressionReason(err), controllerReason(err); got != want {
			t.Errorf("%v counted as %q, reported as %q", err, got, want)
		}
	}
}

func TestLossReferenceExpiresOnSessionClock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, cc, server := fakeConfigs(func(cfg *Config) {
			cfg.Timeouts.MaxIdleTimeout = -1
			cfg.Scheduling.Liveness = Liveness{ProbeInterval: -1, KeepAlivePeriod: -1}
		})
		env := newMemMPEnv(t, cc, server)
		cleanupFakeMPEnv(t, env, clk)
		cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: cc.Runtime.ClockDomain, PerformanceWindow: time.Second})
		sc := installTestController(t, "loss", env, cache)
		id, err := env.client.Membership().MemberOf(0)
		if err != nil {
			t.Fatal(err)
		}
		counts := &carrierstats.Readout{Sent: 10, Known: true}
		sampler := carrierstats.For(counts, carrierstats.Source(CarrierSourceQUICGo), func(r *carrierstats.Readout) carrierstats.Readout { return *r })
		carrierstats.Prime(sampler)
		time.Sleep(time.Second)
		counts.Sent++
		carrierstats.Sample(sampler)
		synctest.Wait()
		env.client.locked(func() { env.client.pipes.get(0).sampler = sampler })
		loss := pipeStatsOf(t, env.client, 0).Send.Loss
		ref, ok := loss.Reference()
		if !ok || !loss.current {
			t.Fatal("missing native interval")
		}
		target := SessionTarget{Replace: []ReplaceIntent{{Members: []MemberID{id}, Observations: []QualityReference{ref}}}}
		advanceClock(clk, ref.until.Sub(clk.Now())-time.Nanosecond)
		env.client.peek(func() { err = sc.checkQualityLocked(target, true) })
		if err != nil {
			t.Fatalf("before expiry: %v", err)
		}
		advanceClock(clk, time.Nanosecond)
		env.client.peek(func() { err = sc.checkQualityLocked(target, true) })
		if !errors.Is(err, ErrStaleDecision) {
			t.Fatalf("at expiry: %v", err)
		}
		runtime.KeepAlive(counts)
	})
}

func TestRecoveryWaitsAtStrictGraceDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const grace = time.Second
		clock, client, server := fakeConfigs(func(c *Config) {
			c.Timeouts.MaxIdleTimeout = -1
			c.Multipath.ResumeTimeout = grace
		})
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clock)
		dropBootstrapSend(t, env)
		if !env.client.Info().Suspended {
			t.Fatal("session did not suspend")
		}
		candidate := recoveryTestCandidate("repair", "repair", Send)
		fence := clock.Now().Add(grace - time.Nanosecond)
		ctl := newRecoveryTestController(t, ControllerOptions{
			Domain: t.Name(), ClockDomain: client.Runtime.ClockDomain, Candidates: []Candidate{candidate},
			DialAfter: map[CandidateID]time.Time{candidate.ID: fence},
		})
		if _, err := ctl.Manage(env.client, SessionTarget{}, ManageOptions{}); err != nil {
			t.Fatal(err)
		}
		advanceClock(clock, grace)
		select {
		case <-env.client.Done():
		default:
			t.Fatal("session remained open after recovery grace expired")
		}
	})
}

func TestRecoveryWaitsForAttachmentCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock, client, server := fakeConfigs(func(c *Config) {
			c.Timeouts.MaxIdleTimeout = -1
			c.Multipath.ResumeTimeout = time.Minute
		})
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clock)
		dropBootstrapSend(t, env)
		synctest.Wait()

		policy := client.Multipath.policy()
		policy.Revision++
		policy.Limits.SteadyAttachments = 2
		policy.Limits.JoinHeadroom = new(int)
		if err := env.client.Membership().SetSessionPolicy(policy); err != nil {
			t.Fatal(err)
		}
		candidate := recoveryTestCandidate("repair", "repair", Send)
		candidate.Layout = []AttachmentSpec{{Directions: Send}, {Directions: Receive}, {Directions: Send}}
		opened := make(chan struct{}, 1)
		candidate.Opener = func(ctx context.Context, _ OpenRequest) ([]PipeIO, error) {
			opened <- struct{}{}
			<-ctx.Done()
			return nil, ctx.Err()
		}
		ctl := newRecoveryTestController(t, ControllerOptions{
			Domain: t.Name(), ClockDomain: client.Runtime.ClockDomain, Candidates: []Candidate{candidate},
		})
		sc, err := ctl.Manage(env.client, SessionTarget{}, ManageOptions{})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		view, err := sc.Snapshot()
		if err != nil {
			t.Fatalf("snapshot: %v", err)
		}
		if !errors.Is(view.Block, ErrCapacityBlocked) {
			t.Fatalf("expected recovery to wait for attachment capacity, got %v", view.Block)
		}
		select {
		case <-opened:
			t.Fatal("opened a carrier while attachment capacity was exhausted")
		default:
		}

		policy.Revision++
		policy.Limits = client.Multipath.policy().Limits
		if err := env.client.Membership().SetSessionPolicy(policy); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		select {
		case <-opened:
		default:
			t.Fatal("recovery did not wake after attachment capacity became available")
		}
	})
}

// A failed recovery candidate leaves no member behind in the capacity view.
func TestFailedRecoveryCandidateLeavesNoMember(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, cc, server := fakeConfigs(func(cfg *Config) {
			cfg.Timeouts.MaxIdleTimeout = -1
			cfg.Multipath.ResumeTimeout = time.Hour
		})
		env := newMemMPEnv(t, cc, server)
		cleanupFakeMPEnv(t, env, clk)
		dropBootstrapSend(t, env)
		synctest.Wait()
		cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: cc.Runtime.ClockDomain})
		c := recoveryTestCandidate("fail", "fail", Send)
		var starts atomic.Int32
		c.Opener = func(ctx context.Context, req OpenRequest) ([]PipeIO, error) {
			starts.Add(1)
			// One carrier opened before the host reports a failure.
			pipes, _ := testMemberOpener(env)(ctx, req)
			return pipes, ErrInvalidConfig
		}
		ctl := newRecoveryTestController(t, ControllerOptions{Domain: t.Name(), ClockDomain: cc.Runtime.ClockDomain, Cache: cache, Candidates: []Candidate{c}})
		sc, err := ctl.Manage(env.client, SessionTarget{}, ManageOptions{})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if starts.Load() == 0 {
			t.Fatal("no recovery started")
		}
		v, err := sc.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range v.Capacity.Members {
			if m.Candidate == c.ID {
				t.Fatalf("failed candidate left a member: %+v", m)
			}
		}
	})
}
