package zmux

import (
	"context"
	"errors"
	"io"
	"net"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
)

// NetworkChanged ends the waits of earlier failures and keeps their levels; a
// time the peer asked for holds.
func TestNetworkChanged(t *testing.T) {
	clk := timeshim.NewFake(time.Unix(1800000000, 0))
	cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: NewClockDomain(clk), Backoff: Backoff{Jitter: Set(0.0)}})
	session := new(Conn)
	admit := func(key CarrierCacheKey, cause AttemptCause) error {
		token, _, err := cache.admitChecked(key, cause, session, time.Time{}, nil)
		if err == nil {
			token.release()
		}
		return err
	}
	fail := func(key CarrierCacheKey, o CacheOutcome) {
		t.Helper()
		if err := cache.update(key, o, CarrierObservation{}); err != nil {
			t.Fatal(err)
		}
	}
	key, refused, asked := rawKey("failed"), rawKey("refused"), rawKey("asked")
	cache.setRecoveryDemand(session, key, true)
	for range 3 {
		fail(key, CacheFailed)
		cache.advanceRecovery(key, clk.Now(), nil)
	}
	fail(refused, CacheRejected)
	fail(asked, CacheFailed)
	cache.mu.Lock()
	cache.entry(asked).peerRetry = clk.Now().Add(time.Minute)
	cache.mu.Unlock()
	if admit(key, AttemptGrowth) == nil || admit(refused, AttemptGrowth) == nil {
		t.Fatal("a failed candidate does not wait")
	}

	cache.NetworkChanged()
	for _, err := range []error{admit(key, AttemptGrowth), admit(key, AttemptRecovery), admit(refused, AttemptGrowth)} {
		if err != nil {
			t.Errorf("after NetworkChanged: %v", err)
		}
	}
	if err := admit(asked, AttemptGrowth); !errors.Is(err, ErrPeerRetry) {
		t.Errorf("the peer's time was ignored: %v", err)
	}
	clk.Advance(6 * time.Second)
	fail(key, CacheFailed)
	cache.advanceRecovery(key, clk.Now(), nil)
	s := cache.Score(key.Key, key.Kind, key.Variant)
	if s.CooldownLevel != 4 || s.CoolingUntil.Sub(clk.Now()) != 8*time.Second || s.Recovery.Nominal != 3*time.Second {
		t.Errorf("the next failure: %+v", s)
	}
}

// NetworkChanged stops an attempt that began before: it is not the try it grants,
// whatever it still reports.
func TestNetworkChangedDuringAttempt(t *testing.T) {
	for _, succeeds := range []bool{false, true} {
		clk := timeshim.NewFake(time.Unix(1800000000, 0))
		cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: NewClockDomain(clk)})
		key := rawKey("a")
		token, _, err := cache.admitChecked(key, AttemptGrowth, new(Conn), time.Time{}, nil)
		if err != nil {
			t.Fatal(err)
		}
		stopped := make(chan struct{})
		if _, err := token.start(clk.Now().Add(time.Minute), func() { close(stopped) }); err != nil {
			t.Fatal(err)
		}
		cache.NetworkChanged()
		<-stopped
		if succeeds { // just before it was stopped
			if err := cache.applyFeedback(key, CacheUsable, CarrierObservation{}, cacheFeedback{attempt: token.attempt}); err != nil {
				t.Fatal(err)
			}
		}
		if err := cache.applyFeedback(key, CacheFailed, CarrierObservation{}, cacheFeedback{attempt: token.attempt}); err != nil {
			t.Fatal(err)
		}
		token.release()
		want := int64(0)
		if succeeds {
			want = 1 // the later failure is a fault of its own
		}
		if s := cache.Score("a", CarrierByteStream, ""); s.CooldownLevel != want || s.CoolingUntil.After(clk.Now()) != succeeds {
			t.Errorf("connected first: %v, score %+v", succeeds, s)
		}
	}
}

// A retraction does not bring back a wait that NetworkChanged ended.
func TestNetworkChangedDuringOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newOutageRig(t, 1, 1)
		key := candKey(r.b.CacheKey, r.b)
		if err := r.cache.update(key, CacheRejected, CarrierObservation{}); err != nil {
			t.Fatal(err)
		}
		// The onset drop that the outage suspends holds the earlier wait.
		r.env.client.locked(func() {
			r.sc.onset = newOutageJournal(r.cache)
			if err := r.cache.applyFeedback(key, CacheLateDrop, CarrierObservation{}, cacheFeedback{journal: r.sc.onset}); err != nil {
				t.Error(err)
			}
		})
		r.cache.NetworkChanged()
		r.disconnect()
		r.fail(r.a)
		if s := r.score(r.b); s.CooldownLevel != 1 || s.CoolingUntil.After(r.cache.clockDomain.clockSource().Now()) {
			t.Errorf("after the retraction: %+v", s)
		}
	})
}

// A session without pipes is paced by the recovery waits alone, however long
// its candidate cools, and NetworkChanged ends the wait it is in.
func TestOutageRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, cfg, server := fakeConfigs(func(cfg *Config) {
			cfg.Timeouts.MaxIdleTimeout = -1
			cfg.Multipath.ResumeTimeout = 10 * time.Minute
		})
		env := newMemMPEnv(t, cfg, server)
		cleanupFakeMPEnv(t, env, clk)
		samples := make(chan float64, 16)
		for range cap(samples) {
			samples <- 1
		}
		cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: cfg.Runtime.ClockDomain,
			CooldownProfile: CooldownShortDropResilient, RecoverySamples: samples})
		a := recoveryTestCandidate("a", "a", Both)
		var start time.Time
		var dials []time.Duration
		down := true
		a.Opener = func(ctx context.Context, _ OpenRequest) ([]PipeIO, error) {
			dials = append(dials, clk.Now().Sub(start))
			if down {
				return nil, io.ErrUnexpectedEOF
			}
			nc, err := env.dial(ctx)
			return []PipeIO{NetPipe(nc)}, err
		}
		for range 3 {
			if err := cache.update(rawKey("a"), CacheShortDrop, CarrierObservation{}); err != nil {
				t.Fatal(err)
			}
		}
		if s := cache.Score("a", a.Kind, ""); s.CoolingUntil.Sub(clk.Now()) < 8*time.Minute {
			t.Fatalf("the candidate does not cool: %+v", s)
		}
		ctl := newRecoveryTestController(t, ControllerOptions{Domain: "outage", ClockDomain: cfg.Runtime.ClockDomain,
			Cache: cache, Candidates: []Candidate{a}})
		sc, err := ctl.Manage(env.client, SessionTarget{}, ManageOptions{})
		if err != nil {
			t.Fatal(err)
		}
		r := &outageRig{t: t, env: env, cache: cache, sc: sc}
		start = clk.Now()
		r.disconnect()
		advanceClock(clk, 8*time.Second)
		cache.NetworkChanged() // in the wait from 6.75 s to 10.125 s
		advanceClock(clk, 5*time.Second)
		down = false
		cache.NetworkChanged() // in the wait from 10.125 s to 15.1875 s
		synctest.Wait()
		const ms = time.Millisecond
		want := []time.Duration{0, 1000 * ms, 2000 * ms, 3000 * ms, 4500 * ms, 6750 * ms, 8000 * ms, 10125 * ms, 13000 * ms}
		if !slices.Equal(dials, want) {
			t.Errorf("dialed at %v, want %v", dials, want)
		}
		env.client.locked(func() {
			if sc.outageLocked() {
				t.Error("the session did not return")
			}
		})
	})
}

// NetworkChanged of the session or of a pipe that is already gone ends the wait
// for the next dial, for this attempt only.
func TestNetworkChangedRedials(t *testing.T) {
	for name, changed := range map[string]func(*Conn, *Pipe){
		"session": func(c *Conn, _ *Pipe) { c.NetworkChanged() },
		"pipe":    func(_ *Conn, p *Pipe) { p.NetworkChanged() },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk, cfg, server := fakeConfigs(func(cfg *Config) {
					cfg.Timeouts.MaxIdleTimeout = -1
					cfg.Multipath.ResumeTimeout = 10 * time.Minute
				})
				env := newMemMPEnv(t, cfg, server)
				cleanupFakeMPEnv(t, env, clk)
				samples := make(chan float64, 16)
				for range cap(samples) {
					samples <- 1
				}
				cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: cfg.Runtime.ClockDomain, RecoverySamples: samples})
				a := recoveryTestCandidate("a", "a", Both)
				var start time.Time
				var dials []time.Duration
				a.Opener = func(context.Context, OpenRequest) ([]PipeIO, error) {
					dials = append(dials, clk.Now().Sub(start))
					return nil, io.ErrUnexpectedEOF
				}
				ctl := newRecoveryTestController(t, ControllerOptions{Domain: "moved", ClockDomain: cfg.Runtime.ClockDomain,
					Cache: cache, Candidates: []Candidate{a}})
				sc, err := ctl.Manage(env.client, SessionTarget{}, ManageOptions{})
				if err != nil {
					t.Fatal(err)
				}
				lost, ok := env.client.Pipe(0)
				if !ok {
					t.Fatal("no pipe")
				}
				start = clk.Now()
				(&outageRig{t: t, env: env, cache: cache, sc: sc}).disconnect()
				advanceClock(clk, 3500*time.Millisecond)
				changed(env.client, lost) // in the wait from 3 s to 4.5 s
				synctest.Wait()
				advanceClock(clk, 2*time.Second)
				const ms = time.Millisecond
				if want := []time.Duration{0, 1000 * ms, 2000 * ms, 3000 * ms, 3500 * ms, 4500 * ms}; !slices.Equal(dials, want) {
					t.Errorf("dialed at %v, want %v", dials, want)
				}
			})
		})
	}
}

func TestShortDropAndRecoveryOptions(t *testing.T) {
	clk := timeshim.NewFake(time.Unix(1800000000, 0))
	opts := CarrierCacheOptions{ClockDomain: NewClockDomain(clk), CooldownProfile: CooldownShortDropResilient,
		ShortDropWindow: time.Minute, ShortDropCount: 2, ShortDropCooldown: 2 * time.Hour,
		Backoff:         Backoff{Min: time.Second, Jitter: Set(0.0), JitterUp: Set(0.0)},
		RecoveryBackoff: Backoff{Min: 2 * time.Second, Max: 3 * time.Second, Jitter: Set(0.0)}}
	cache := testCarrierCache(t, opts)
	key := rawKey("a")
	for i, want := range []time.Duration{time.Second, 2 * time.Second, 2 * time.Hour} {
		if err := cache.update(key, CacheShortDrop, CarrierObservation{}); err != nil {
			t.Fatal(err)
		}
		s := cache.Score("a", CarrierByteStream, "")
		if got := s.CoolingUntil.Sub(clk.Now()); got != want {
			t.Errorf("short drop %d cools for %v, want %v", i+1, got, want)
		}
		if i == 0 {
			clk.Advance(time.Minute) // the first one leaves the window
		}
	}
	cache.setRecoveryDemand(new(Conn), key, true)
	for _, want := range []time.Duration{2 * time.Second, 2500 * time.Millisecond, 3 * time.Second} {
		cache.advanceRecovery(key, clk.Now(), nil)
		if got := cache.Score("a", CarrierByteStream, "").Recovery.Sampled; got != want {
			t.Errorf("recovery wait %v, want %v", got, want)
		}
		clk.Advance(5 * time.Second)
	}
	// A cache with shorter waits takes the document and shortens them.
	data, err := cache.Export()
	if err != nil {
		t.Fatal(err)
	}
	opts.Backoff.Max, opts.ShortDropCooldown, opts.ShortDropCount = time.Minute, time.Minute, 1
	shorter := testCarrierCache(t, opts)
	if err := shorter.Import(data); err != nil {
		t.Fatal(err)
	}
	if got := shorter.Score("a", CarrierByteStream, "").CoolingUntil.Sub(clk.Now()); got != time.Minute {
		t.Errorf("imported wait %v, want %v", got, time.Minute)
	}
}

// A host's deadline covers a slow dial in full; the join that follows has
// its own.
func TestSlowDialKeepsItsDeadline(t *testing.T) {
	for _, answered := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			clk, client, server := fakeConfigs(func(c *Config) { c.Timeouts.MaxIdleTimeout = -1 })
			env := newMemMPEnv(t, client, server)
			cleanupFakeMPEnv(t, env, clk)
			view, err := capacityOf(env.client)
			if err != nil {
				t.Fatal(err)
			}
			tx, err := env.client.Membership().BeginChange(t.Context(), ChangeRequest{PolicyRevision: view.PolicyRevision, Observed: view.Observed,
				Add: []MemberSpec{testMemberSpec("", Both)}, Timeout: 10 * time.Minute})
			if err != nil {
				t.Fatal(err)
			}
			approved := make(chan struct{})
			a, err := tx.StartMember(0, func(ctx context.Context, req OpenRequest) ([]PipeIO, error) {
				select {
				case <-approved:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				if answered {
					return testMemberOpener(env)(ctx, req)
				}
				near, far := net.Pipe()
				go func() { _, _ = io.Copy(io.Discard, far) }()
				return []PipeIO{NetPipe(near)}, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			advanceClock(clk, 5*time.Minute)
			close(approved)
			synctest.Wait()
			if !answered {
				advanceClock(clk, MaxJoinTimeout-time.Nanosecond)
				if s := a.Snapshot(); s.Result.Reason != "" {
					t.Fatalf("the join ended early: %+v", s)
				}
				advanceClock(clk, time.Nanosecond)
			}
			result, err := a.Wait(t.Context())
			if err != nil || answered != (result.Reason == ReasonConfirmed) || !answered && !errors.Is(result.Err, ErrJoinTimeout) {
				t.Fatalf("answered %v: %+v, %v", answered, result, err)
			}
		})
	}
}
