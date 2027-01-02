package zmux

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
)

func TestRecoverySuppressionCountsDueStartOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fake, client, server := fakeConfigs(func(cfg *Config) {
			cfg.Timeouts.MaxIdleTimeout = -1
			cfg.Multipath.ResumeTimeout = time.Minute
		})
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, fake)
		const id = "repair"
		opened := make(chan struct{}, 1)
		candidate := Candidate{ID: id, CacheKey: id, Kind: CarrierByteStream,
			Layout: testMemberSpec(id, Send).Attachments, Opener: func(ctx context.Context, _ OpenRequest) ([]PipeIO, error) {
				opened <- struct{}{}
				<-ctx.Done()
				return nil, ctx.Err()
			}}
		cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: client.Runtime.ClockDomain,
			Backoff: Backoff{Min: time.Second, Max: time.Second, Jitter: Set(0.0)}})
		key := candKey(id, candidate)
		if err := cache.update(key, CacheFailed, CarrierObservation{}); err != nil {
			t.Fatal(err)
		}
		ctl, err := NewSessionController(ControllerOptions{Domain: t.Name(), ClockDomain: client.Runtime.ClockDomain,
			Cache: cache, DialAfter: map[CandidateID]time.Time{id: fake.Now().Add(time.Second)}, Candidates: []Candidate{candidate}})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = ctl.Close(); <-ctl.Done() }()
		if _, err := ctl.Manage(env.client, SessionTarget{}, ManageOptions{}); err != nil {
			t.Fatal(err)
		}
		dropBootstrapSend(t, env)
		synctest.Wait()
		for range 3 {
			env.client.locked(env.client.s.NotifyCapacity)
			ctl.mu.Lock()
			ctl.signalLocked()
			ctl.mu.Unlock()
			synctest.Wait()
		}
		if m := cache.RetryMetrics(id, CarrierByteStream, ""); m.Suppressions[BlockDialAfter] != 1 || m.AttemptedStarts != 0 {
			t.Fatalf("suppression charged on rescan: %+v", m)
		}
		advanceClock(fake, time.Second)
		select {
		case <-opened:
		default:
			t.Fatal("scheduled retry did not start")
		}
		if m := cache.RetryMetrics(id, CarrierByteStream, ""); m.Suppressions[BlockDialAfter] != 1 || m.AttemptedStarts != 1 {
			t.Fatalf("after cooldown expiry: %+v", m)
		}
	})
}

func TestBootstrapSuppressionCountsScheduleOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fake := timeshim.NewFake(time.Unix(0, 0))
		domain := NewClockDomain(fake)
		const id = "bootstrap"
		cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: domain})
		opened := make(chan struct{}, 1)
		candidate := Candidate{ID: id, CacheKey: id, Kind: CarrierByteStream, CanStart: true,
			Opener: func(ctx context.Context, _ OpenRequest) ([]PipeIO, error) {
				opened <- struct{}{}
				<-ctx.Done()
				return nil, ctx.Err()
			}}
		ctl, err := NewSessionController(ControllerOptions{Domain: t.Name(), ClockDomain: domain, Cache: cache,
			Candidates: []Candidate{candidate}, DialAfter: map[CandidateID]time.Time{id: fake.Now().Add(time.Second)}})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = ctl.Close(); <-ctl.Done() }()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, _, err := ctl.Open(ctx, &Config{Runtime: RuntimeConfig{ClockDomain: domain}}, SessionTarget{})
			done <- err
		}()
		synctest.Wait()
		for range 3 {
			ctl.mu.Lock()
			ctl.signalLocked()
			ctl.mu.Unlock()
			synctest.Wait()
		}
		if m := cache.RetryMetrics(id, CarrierByteStream, ""); m.Suppressions[BlockDialAfter] != 1 || m.AttemptedStarts != 0 {
			t.Fatalf("suppression charged on wake: %+v", m)
		}
		advanceClock(fake, time.Second)
		select {
		case <-opened:
		default:
			t.Fatal("bootstrap did not start after DialAfter")
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("bootstrap: %v", err)
		}
	})
}

// A widening of the missing directions alone keeps the unstarted start's
// opportunity; withdrawing the recovery demand ends it.
func TestSuppressionNeedWideningKeepsOpportunity(t *testing.T) {
	cache := testCarrierCache(t, CarrierCacheOptions{})
	const id = "k"
	key := candKey(id, Candidate{ID: id, CacheKey: id, Kind: CarrierByteStream})
	var starts dueStarts
	report := func() {
		cache.suppressStart(key, starts.opportunity(), BlockDialAfter, nil, time.Time{}, time.Time{})
	}
	count := func() uint64 { return cache.RetryMetrics(id, CarrierByteStream, "").Suppressions[BlockDialAfter] }
	starts.prepare(reconcilePlan{revision: 1, need: Send})
	report()
	starts.prepare(reconcilePlan{revision: 1, need: Both})
	report()
	if n := count(); n != 1 {
		t.Fatalf("need widening counted the same start %d times", n)
	}
	starts.prepare(reconcilePlan{revision: 1})
	report()
	if n := count(); n != 2 {
		t.Fatalf("withdrawn recovery demand kept its opportunity: %d", n)
	}
}

// A takeover hands a recovery demand's opportunities to its successor.
func TestSuppressionTakeoverCarriesRecoveryOpportunity(t *testing.T) {
	cache := testCarrierCache(t, CarrierCacheOptions{})
	const id = "k"
	key := candKey(id, Candidate{ID: id, CacheKey: id, Kind: CarrierByteStream})
	var prev, next dueStarts
	prev.prepare(reconcilePlan{revision: 1, need: Send})
	cache.suppressStart(key, prev.opportunity(), BlockDialAfter, nil, time.Time{}, time.Time{})
	prev.transfer(&next, 2)
	next.prepare(reconcilePlan{revision: 2, need: Send})
	cache.suppressStart(key, next.opportunity(), BlockDialAfter, nil, time.Time{}, time.Time{})
	count := func() uint64 { return cache.RetryMetrics(id, CarrierByteStream, "").Suppressions[BlockDialAfter] }
	if n := count(); n != 1 {
		t.Fatalf("takeover counted the recovery start %d times", n)
	}
	// What the predecessor ends afterwards is its own.
	cache.forgetSuppressed(key, prev.opportunity().owner)
	cache.suppressStart(key, next.opportunity(), BlockDialAfter, nil, time.Time{}, time.Time{})
	if n := count(); n != 1 {
		t.Fatalf("the predecessor ended its successor's opportunity: %d", n)
	}
	// The key's start under the successor ends the inherited opportunity.
	cache.forgetSuppressed(key, next.opportunity().owner)
	cache.suppressStart(key, next.opportunity(), BlockDialAfter, nil, time.Time{}, time.Time{})
	if n := count(); n != 2 {
		t.Fatalf("start after the takeover: %d suppressions, want 2", n)
	}
}

// A recovery start is due at the later of its scheduled retry and its race
// stagger: held only by the stagger it counts no suppression, even with
// DialAfter blocking it; once the stagger passes it counts.
func TestRecoverySuppressionWaitsForRaceStagger(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fake := timeshim.NewFake(time.Unix(0, 0))
		domain := NewClockDomain(fake)
		cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: domain})
		ctl, err := NewSessionController(ControllerOptions{Domain: t.Name(), ClockDomain: domain, Cache: cache})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = ctl.Close(); <-ctl.Done() }()
		const id = "k"
		key := candKey(id, Candidate{ID: id, CacheKey: id, Kind: CarrierByteStream})
		session := new(Conn)
		cache.mu.Lock()
		cache.addDemandLocked(cache.entry(key), session)
		cache.mu.Unlock()
		demand := controllerDemand{session: session}
		demand.starts.prepare(reconcilePlan{revision: 1, need: Send})
		demand.starts.setStagger(fake.Now().Add(controllerStagger))
		count := func() uint64 { return cache.RetryMetrics(id, CarrierByteStream, "").Suppressions[BlockDialAfter] }
		ctl.suppressStart(&demand, key, time.Time{}, ErrControllerDialAfter)
		if n := count(); n != 0 {
			t.Fatalf("start held by its race stagger counted %d suppressions", n)
		}
		advanceClock(fake, controllerStagger)
		ctl.suppressStart(&demand, key, time.Time{}, ErrControllerDialAfter)
		if n := count(); n != 1 {
			t.Fatalf("due start after the stagger counted %d suppressions", n)
		}
	})
}

// The bootstrap opener fence checks the deadline after the key's gates: a
// cooling key past the attempt's deadline reports cooling, not deadline.
func TestBootstrapFenceChecksDeadlineAfterKeyGates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, cfg, _ := fakeConfigs(func(*Config) {})
		cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: cfg.Runtime.ClockDomain, Backoff: Backoff{Min: time.Minute}})
		key := CarrierCacheKey{Key: "k", Kind: CarrierByteStream}
		token, _, err := cache.admitChecked(key, AttemptGrowth, nil, time.Time{}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer token.release()
		if err := cache.applyFeedback(key, CacheFailed, CarrierObservation{}, cacheFeedback{}); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := timeshim.WithDeadline(t.Context(), clk, clk.Now().Add(time.Second))
		defer cancel()
		advanceClock(clk, 2*time.Second)
		var starts bootstrapStarts
		if _, _, err := starts.start(ctx, token, func() {}); controllerReason(err) != BlockCooling {
			t.Fatalf("fence: %v (%v), want cooling", controllerReason(err), err)
		}
	})
}
