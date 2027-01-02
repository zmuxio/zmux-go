//go:build zmux_interop

package zmux

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
)

func eligibilitySendReference(t *testing.T, c *Conn, validFor time.Duration) QualityReference {
	t.Helper()
	c.locked(func() {
		now := c.clk.now()
		c.s.SetNow(now)
		c.s.PublishDeliveryForTest(0, core.MeasureDelivery(now.Add(-core.Millisecond), now, 10), now.Add(core.Duration(validFor)))
	})
	ref, ok := pipeStatsOf(t, c, 0).Send.Throughput.Reference()
	if !ok {
		t.Fatal("bootstrap has no send delivery evidence")
	}
	return ref
}

func TestCandidateEligibilityLifecycleAndExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, cfg, server := fakeConfigs(func(c *Config) {
			c.Timeouts.MaxIdleTimeout = -1
			c.Scheduling.Liveness = Liveness{ProbeInterval: -1, KeepAlivePeriod: -1}
		})
		env := newMemMPEnv(t, cfg, server)
		cleanupFakeMPEnv(t, env, clk)
		c := env.client
		c.locked(func() { c.pipes.get(0).hc.io.Carrier = CarrierByteStream })
		started := make(chan OpenRequest, 1)
		candidate := recoveryTestCandidate("bound", "bound", Both)
		candidate.Opener = func(ctx context.Context, r OpenRequest) ([]PipeIO, error) {
			started <- r
			<-ctx.Done()
			return nil, ctx.Err()
		}
		opts := ControllerOptions{Domain: t.Name(), ClockDomain: cfg.Runtime.ClockDomain, Candidates: []Candidate{candidate}}
		ctl := newRecoveryTestController(t, opts)
		sc, err := ctl.Manage(c, SessionTarget{}, ManageOptions{Claims: []MemberClaim{{Candidate: candidate.ID, Pipes: []PipeID{0}}}})
		if err != nil {
			t.Fatal(err)
		}
		ref := eligibilitySendReference(t, c, time.Second)
		degraded := CandidateQualification{Candidate: candidate.ID, Direction: Send, State: EligibilityDegraded, Reference: ref}
		set := func(generation, sequence uint64, want error, facts ...CandidateQualification) {
			t.Helper()
			err := sc.SetCandidateEligibility(EligibilityUpdate{Generation: generation, Sequence: sequence, Qualifications: facts})
			if !errors.Is(err, want) {
				t.Fatalf("generation/sequence %d/%d: got %v, want %v", generation, sequence, err, want)
			}
		}
		set(1, 9, nil, degraded)
		set(1, 9, ErrEligibilityOrder)
		set(2, 1, nil)
		set(1, 100, ErrEligibilityOrder)
		wrong := degraded
		wrong.Direction = Receive
		set(2, 2, ErrStaleDecision, wrong)
		// The error names the one reference that is at fault.
		wrong.State = EligibilityHealthy
		err = sc.SetCandidateEligibility(EligibilityUpdate{Generation: 2, Sequence: 2, Qualifications: []CandidateQualification{degraded, wrong}})
		if stale, ok := errors.AsType[*StaleReferenceError](err); !ok || stale.Reference != ref || stale.Field != "Qualifications[1].Reference" {
			t.Fatalf("stale reference: %v", err)
		}
		set(2, 2, nil, degraded) // the failed update did not consume the sequence

		target := SessionTarget{Revision: 1, Groups: []GroupTarget{{ID: "g", Quotas: []MemberQuota{{
			ID: "q", Count: 2, Directions: Send, Candidates: []TargetCandidate{{ID: candidate.ID}},
			Affinity: QuotaAffinity{Enabled: true},
		}}}}}
		if err := sc.SetTarget(target); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		v, err := sc.Snapshot()
		if err != nil || !v.NextRetry.Equal(ref.until) || len(v.Quotas) != 1 || v.Quotas[0].Block != AffinityBlockerCooling {
			t.Fatalf("blocked snapshot = %+v, %v", v, err)
		}
		select {
		case r := <-started:
			t.Fatalf("opened while degraded: %+v", r)
		default:
		}
		advanceClock(clk, time.Second)
		select {
		case r := <-started:
			if r.Cause != AttemptGrowth {
				t.Fatalf("after expiry got cause %v", r.Cause)
			}
		default:
			t.Fatal("expiry did not wake ordinary selection")
		}
		set(2, 3, ErrStaleDecision, degraded)

		// Rebind while the old reference is still fresh to isolate its binding fence.
		degraded.Reference = eligibilitySendReference(t, c, time.Minute)
		opts.Domain += "/next"
		nextCtl := newRecoveryTestController(t, opts)
		next, err := nextCtl.TakeOver(sc, SessionTarget{}, ManageOptions{})
		if err != nil {
			t.Fatal(err)
		}
		set(2, 3, ErrStaleBinding)
		if err := next.SetCandidateEligibility(EligibilityUpdate{Generation: 1, Sequence: 1, Qualifications: []CandidateQualification{degraded}}); !errors.Is(err, ErrStaleDecision) {
			t.Fatalf("previous binding reference: %v", err)
		}
		if err := next.SetCandidateEligibility(EligibilityUpdate{Generation: 1, Sequence: 1}); err != nil {
			t.Fatal(err)
		}
	})
}

func TestCandidateEligibilityDirectionalSelectionAndFence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, cfg, server := fakeConfigs(func(c *Config) {
			c.Timeouts.MaxIdleTimeout = -1
			c.Scheduling.Liveness = Liveness{ProbeInterval: -1, KeepAlivePeriod: -1}
		})
		env := newMemMPEnv(t, cfg, server)
		cleanupFakeMPEnv(t, env, clk)
		c := env.client
		c.locked(func() { c.pipes.get(0).hc.io.Carrier = CarrierByteStream })
		a, b := recoveryTestCandidate("a", "a", Both), recoveryTestCandidate("b", "b", Both)
		cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: cfg.Runtime.ClockDomain})
		for range 3 {
			if err := cache.update(candKey(a.CacheKey, a), CacheUsable, CarrierObservation{}); err != nil {
				t.Fatal(err)
			}
		}
		ctl := newRecoveryTestController(t, ControllerOptions{
			Domain: t.Name(), ClockDomain: cfg.Runtime.ClockDomain, Candidates: []Candidate{a, b},
			Cache: cache, Choice: ChoiceD160,
		})
		sc, err := ctl.Manage(c, SessionTarget{}, ManageOptions{Claims: []MemberClaim{{Candidate: a.ID, Pipes: []PipeID{0}}}})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		ref := eligibilitySendReference(t, c, time.Minute)
		update := EligibilityUpdate{Generation: 1, Sequence: 1, Qualifications: []CandidateQualification{{
			Candidate: a.ID, Direction: Send, State: EligibilityDegraded, Reference: ref,
		}}}
		if err := sc.SetCandidateEligibility(update); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		choose := func(need, quota Directions, tried map[CandidateID]bool, want CandidateID) *controllerWork {
			t.Helper()
			p := reconcilePlan{need: need, eligibility: eligibilityStamp{update.Generation, update.Sequence}}
			var round *recoveryRound
			if need != 0 {
				round = &recoveryRound{tried: tried}
			} else {
				p.quota = &MemberQuota{Directions: quota, Candidates: []TargetCandidate{{ID: a.ID}, {ID: b.ID}}}
			}
			candidate, work, _, err := sc.pick(p, round)
			if work != nil {
				t.Cleanup(func() { work.releaseKey(); work.releaseWork(); work.releaseCleanup() })
			}
			if err != nil || candidate.ID != want {
				t.Fatalf("need %d quota %d: chose %q, want %q, err %v", need, quota, candidate.ID, want, err)
			}
			return work
		}
		release := func(w *controllerWork) {
			w.releaseKey()
			w.releaseWork()
			w.releaseCleanup()
		}
		upgrade := func(want CandidateID) {
			t.Helper()
			q := &MemberQuota{Directions: Send, Candidates: []TargetCandidate{{ID: a.ID}, {ID: b.ID}}}
			if got := sc.upgradeCandidate(sc.ctl.candidates(), b.ID, q); got != want {
				t.Fatalf("upgrade candidate = %q, want %q", got, want)
			}
		}
		upgrade("")
		release(choose(0, Send, nil, b.ID))
		release(choose(Send, 0, nil, b.ID))
		release(choose(Send, 0, map[CandidateID]bool{b.ID: true}, a.ID))
		work := choose(0, Receive, nil, a.ID)
		update.Sequence++
		update.Qualifications[0].RetryAt = clk.Now().Add(30 * time.Second)
		if err := sc.SetCandidateEligibility(update); err != nil {
			t.Fatal(err)
		}
		release(work)
		release(choose(0, Send, nil, b.ID))
		release(choose(Send, 0, nil, b.ID))
		release(choose(Send, 0, map[CandidateID]bool{b.ID: true}, a.ID))
		work = choose(0, Receive, nil, a.ID)
		update.Sequence++
		update.Qualifications[0].State = EligibilityHealthy
		update.Qualifications[0].RetryAt = time.Time{}
		if err := sc.SetCandidateEligibility(update); err != nil {
			t.Fatal(err)
		}
		c.peek(func() { _, err = sc.checkOpenerStart(0, a, work, clk.Now().Add(time.Minute), func() {}) })
		if !errors.Is(err, errReplan) {
			t.Fatalf("reservation survived a qualification update: %v", err)
		}
		release(work)
		release(choose(0, Send, nil, a.ID))
		upgrade(a.ID)
	})
}

func TestCandidateEligibilityRetryAfterRetirement(t *testing.T) {
	for _, hardRecovery := range []bool{false, true} {
		name := "ordinary"
		if hardRecovery {
			name = "hard_recovery"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk, cfg, server := fakeConfigs(func(c *Config) {
					c.Timeouts.MaxIdleTimeout = -1
					c.Multipath.ResumeTimeout = time.Minute
					c.Scheduling.Liveness = Liveness{ProbeInterval: -1, KeepAlivePeriod: -1}
				})
				env := newMemMPEnv(t, cfg, server)
				cleanupFakeMPEnv(t, env, clk)
				c := env.client
				c.locked(func() { c.pipes.get(0).hc.io.Carrier = CarrierByteStream })
				spare := env.addPipe(t, PipeOptions{})
				started := make(chan OpenRequest, 1)
				candidate := recoveryTestCandidate("bound", "bound", Both)
				candidate.Opener = func(ctx context.Context, r OpenRequest) ([]PipeIO, error) {
					started <- r
					<-ctx.Done()
					return nil, ctx.Err()
				}
				ctl := newRecoveryTestController(t, ControllerOptions{
					Domain: t.Name(), ClockDomain: cfg.Runtime.ClockDomain, Candidates: []Candidate{candidate},
				})
				sc, err := ctl.Manage(c, SessionTarget{}, ManageOptions{Claims: []MemberClaim{{Candidate: candidate.ID, Pipes: []PipeID{0}}}})
				if err != nil {
					t.Fatal(err)
				}
				ref := eligibilitySendReference(t, c, 4*time.Second)
				retryAt := clk.Now().Add(7 * time.Second)
				degraded := CandidateQualification{
					Candidate: candidate.ID, Direction: Send, State: EligibilityDegraded, Reference: ref, RetryAt: retryAt,
				}
				set := func(seq uint64, want error, facts ...CandidateQualification) {
					t.Helper()
					err := sc.SetCandidateEligibility(EligibilityUpdate{Generation: 1, Sequence: seq, Qualifications: facts})
					if !errors.Is(err, want) {
						t.Fatalf("sequence %d: got %v, want %v", seq, err, want)
					}
				}
				set(1, nil, degraded)
				bootstrap, ok := c.Pipe(0)
				if !ok {
					t.Fatal("missing bootstrap")
				}
				if err := bootstrap.Close(); err != nil {
					t.Fatal(err)
				}
				advanceClock(clk, 3*time.Second)
				if stats := bootstrap.Stats(); stats.EndedAt.IsZero() {
					t.Fatalf("bootstrap still has attachment state after retirement: %+v", stats)
				}
				if !clk.Now().Before(ref.until) {
					t.Fatal("evidence expired before testing retirement")
				}
				// A rejected change leaves both the retry time and sequence intact.
				degraded.RetryAt = retryAt.Add(time.Minute)
				set(2, ErrStaleDecision, degraded)
				unknown := CandidateQualification{Candidate: candidate.ID, Direction: Send, State: EligibilityUnknown}
				set(2, nil, unknown)
				set(3, nil)

				target := SessionTarget{Revision: 1, Groups: []GroupTarget{{ID: "g", Quotas: []MemberQuota{{
					ID: "q", Count: 1, Directions: Send, Candidates: []TargetCandidate{{ID: candidate.ID}},
				}}}}}
				if err := sc.SetTarget(target); err != nil {
					t.Fatal(err)
				}
				advanceClock(clk, retryAt.Add(-time.Second).Sub(clk.Now()))
				v, err := sc.Snapshot()
				if err != nil || !v.NextRetry.Equal(retryAt) || !errors.Is(v.Block, ErrCandidateDegraded) {
					t.Fatalf("blocked snapshot = %+v, %v", v, err)
				}
				select {
				case r := <-started:
					t.Fatalf("ordinary opener ran before retry time: %+v", r)
				default:
				}
				wantCause := AttemptGrowth
				if hardRecovery {
					wantCause = AttemptRecovery
					if err := spare.Abort(); err != nil {
						t.Fatal(err)
					}
					synctest.Wait()
				} else {
					advanceClock(clk, time.Second)
				}
				select {
				case r := <-started:
					if r.Cause != wantCause {
						t.Fatalf("opener cause = %v, want %v", r.Cause, wantCause)
					}
				default:
					t.Fatalf("missing %v opener at %v (retry at %v)", wantCause, clk.Now(), retryAt)
				}
			})
		})
	}
}

// TestCandidateEligibilityExpiryCreatesNoDemand locks the S28 reading: an
// end time that passes while no quota has a deficit starts nothing, and the
// next ordinary demand starts the recovered candidate at once as growth. The
// engine keeps no probation; a host that wants health windows first keeps
// the candidate out of ordinary quotas until then.
func TestCandidateEligibilityExpiryCreatesNoDemand(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, cfg, server := fakeConfigs(func(c *Config) {
			c.Timeouts.MaxIdleTimeout = -1
			c.Multipath.ResumeTimeout = time.Minute
			c.Scheduling.Liveness = Liveness{ProbeInterval: -1, KeepAlivePeriod: -1}
		})
		env := newMemMPEnv(t, cfg, server)
		cleanupFakeMPEnv(t, env, clk)
		c := env.client
		c.locked(func() { c.pipes.get(0).hc.io.Carrier = CarrierByteStream })
		env.addPipe(t, PipeOptions{})
		started := make(chan OpenRequest, 1)
		candidate := recoveryTestCandidate("old", "old", Both)
		candidate.Opener = func(ctx context.Context, r OpenRequest) ([]PipeIO, error) {
			started <- r
			<-ctx.Done()
			return nil, ctx.Err()
		}
		ctl := newRecoveryTestController(t, ControllerOptions{
			Domain: t.Name(), ClockDomain: cfg.Runtime.ClockDomain, Candidates: []Candidate{candidate},
		})
		sc, err := ctl.Manage(c, SessionTarget{}, ManageOptions{Claims: []MemberClaim{{Candidate: candidate.ID, Pipes: []PipeID{0}}}})
		if err != nil {
			t.Fatal(err)
		}
		ref := eligibilitySendReference(t, c, 4*time.Second)
		retryAt := clk.Now().Add(6 * time.Second)
		degraded := CandidateQualification{
			Candidate: candidate.ID, Direction: Send, State: EligibilityDegraded, Reference: ref, RetryAt: retryAt,
		}
		err = sc.SetCandidateEligibility(EligibilityUpdate{Generation: 1, Sequence: 1, Qualifications: []CandidateQualification{degraded}})
		if err != nil {
			t.Fatal(err)
		}
		bootstrap, ok := c.Pipe(0)
		if !ok {
			t.Fatal("missing bootstrap")
		}
		if err := bootstrap.Close(); err != nil {
			t.Fatal(err)
		}
		// The end time passes with no deficit: nothing starts for 10 s.
		advanceClock(clk, retryAt.Sub(clk.Now()))
		advanceClock(clk, 10*time.Second)
		select {
		case r := <-started:
			t.Fatalf("opener ran without demand: %+v", r)
		default:
		}
		if v, err := sc.Snapshot(); err != nil || errors.Is(v.Block, ErrCandidateDegraded) {
			t.Fatalf("snapshot after expiry = %+v, %v; want no degradation block", v, err)
		}
		target := SessionTarget{Revision: 1, Groups: []GroupTarget{{ID: "g", Quotas: []MemberQuota{{
			ID: "q", Count: 1, Directions: Send, Candidates: []TargetCandidate{{ID: candidate.ID}},
		}}}}}
		if err := sc.SetTarget(target); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		select {
		case r := <-started:
			if r.Cause != AttemptGrowth {
				t.Fatalf("opener cause = %v, want %v", r.Cause, AttemptGrowth)
			}
		default:
			t.Fatal("new demand did not start the recovered candidate")
		}
	})
}

func TestCandidateEligibilityRetryInvalidation(t *testing.T) {
	for _, change := range []string{"generation", "binding", "policy", "authorization", "healthy"} {
		t.Run(change, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk, cfg, server := fakeConfigs(func(c *Config) {
					c.Timeouts.MaxIdleTimeout = -1
					c.Scheduling.Liveness = Liveness{ProbeInterval: -1, KeepAlivePeriod: -1}
				})
				env := newMemMPEnv(t, cfg, server)
				cleanupFakeMPEnv(t, env, clk)
				c := env.client
				c.locked(func() { c.pipes.get(0).hc.io.Carrier = CarrierByteStream })
				candidate := recoveryTestCandidate("bound", "bound", Both)
				opts := ControllerOptions{Domain: t.Name(), ClockDomain: cfg.Runtime.ClockDomain, Candidates: []Candidate{candidate}}
				ctl := newRecoveryTestController(t, opts)
				sc, err := ctl.Manage(c, SessionTarget{}, ManageOptions{Claims: []MemberClaim{{Candidate: candidate.ID, Pipes: []PipeID{0}}}})
				if err != nil {
					t.Fatal(err)
				}
				q := CandidateQualification{Candidate: candidate.ID, Direction: Send, State: EligibilityDegraded,
					Reference: eligibilitySendReference(t, c, time.Second), RetryAt: clk.Now().Add(time.Minute)}
				set := func(generation, seq uint64, want error, facts ...CandidateQualification) {
					t.Helper()
					err := sc.SetCandidateEligibility(EligibilityUpdate{Generation: generation, Sequence: seq, Qualifications: facts})
					if !errors.Is(err, want) {
						t.Fatalf("generation/sequence %d/%d: got %v, want %v", generation, seq, err, want)
					}
				}
				check := func(want time.Time) {
					t.Helper()
					c.peek(func() {
						now := clk.Now()
						if got := sc.degradationUntilLocked(candidate.ID, Send, now); !got.Equal(want) {
							t.Fatalf("degradation = %v, want %v", got, want)
						}
						if got := sc.eligibilityExpiryLocked(now); !got.Equal(want) {
							t.Fatalf("eligibility timer = %v, want %v", got, want)
						}
					})
				}
				set(1, 1, nil, q)
				advanceClock(clk, time.Second)
				check(q.RetryAt)
				switch change {
				case "generation":
					set(2, 1, nil)
				case "binding":
					opts.Domain += "/next"
					next := newRecoveryTestController(t, opts)
					sc, err = next.TakeOver(sc, SessionTarget{}, ManageOptions{})
					if err != nil {
						t.Fatal(err)
					}
				case "policy", "authorization":
					v, err := capacityOf(c)
					if err != nil {
						t.Fatal(err)
					}
					policy := SessionPolicy{
						Revision: v.PolicyRevision + 1, Limits: v.Limits, RevokeJoinAuthorization: change == "authorization",
					}
					if err := c.Membership().SetSessionPolicy(policy); err != nil {
						t.Fatal(err)
					}
					if change == "authorization" {
						// Rebase just the saved policy fence to isolate the
						// authorization change, which requires a policy update.
						c.locked(func() {
							key := eligibilityKey{candidate.ID, Send}
							fact := sc.eligibility.degraded[key]
							fact.retry.scope.policy = v.PolicyRevision + 1
							sc.eligibility.degraded[key] = fact
						})
					}
				case "healthy":
					q.State = EligibilityHealthy
					set(1, 2, ErrInvalidConfig, q) // RetryAt is only valid on Degraded.
					q.RetryAt = time.Time{}
					set(1, 2, ErrStaleDecision, q)
					q.Reference = eligibilitySendReference(t, c, time.Second)
					set(1, 2, nil, q)
				}
				check(time.Time{})
			})
		})
	}
}

// A degraded direction ranks a recovery candidate after the others of its
// stage and tier only: a degraded ordinary candidate still comes before a
// standby, and before a candidate of a worse tier.
func TestCandidateEligibilityRanksWithinStageAndTier(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, cfg, server := fakeConfigs(func(c *Config) {
			c.Timeouts.MaxIdleTimeout = -1
			c.Scheduling.Liveness = Liveness{ProbeInterval: -1, KeepAlivePeriod: -1}
		})
		env := newMemMPEnv(t, cfg, server)
		cleanupFakeMPEnv(t, env, clk)
		c := env.client
		c.locked(func() { c.pipes.get(0).hc.io.Carrier = CarrierByteStream })
		a := recoveryTestCandidate("a", "a", Both)
		worse := recoveryTestCandidate("worse", "worse", Both)
		worse.Tier = 1
		standby := recoveryTestCandidate("standby", "standby", Both)
		standby.Standby = true
		peer := recoveryTestCandidate("peer", "peer", Both)
		ctl := newRecoveryTestController(t, ControllerOptions{
			Domain: t.Name(), ClockDomain: cfg.Runtime.ClockDomain, Candidates: []Candidate{a, peer, worse, standby},
		})
		sc, err := ctl.Manage(c, SessionTarget{}, ManageOptions{Claims: []MemberClaim{{Candidate: a.ID, Pipes: []PipeID{0}}}})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		update := EligibilityUpdate{Generation: 1, Sequence: 1, Qualifications: []CandidateQualification{{
			Candidate: a.ID, Direction: Send, State: EligibilityDegraded, Reference: eligibilitySendReference(t, c, time.Minute),
		}}}
		if err := sc.SetCandidateEligibility(update); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		p := reconcilePlan{need: Send, eligibility: eligibilityStamp{1, 1}}
		var order []CandidateID
		tried := map[CandidateID]bool{}
		for range 4 {
			candidate, work, _, err := sc.pick(p, &recoveryRound{tried: tried})
			if err != nil {
				t.Fatalf("after %v: %v", order, err)
			}
			work.releaseKey()
			work.releaseWork()
			work.releaseCleanup()
			order = append(order, candidate.ID)
			tried[candidate.ID] = true
		}
		if want := []CandidateID{peer.ID, a.ID, worse.ID, standby.ID}; !slices.Equal(order, want) {
			t.Fatalf("recovery order %v, want %v", order, want)
		}
	})
}

// Direction degradation takes the ordinary cooldown's place in the gate
// order: with a peer retry also pending, an ordinary start reports the
// degradation as cooling, and its next retry is the later peer retry.
func TestCandidateDegradationGatesBeforePeerRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, cfg, server := fakeConfigs(func(c *Config) {
			c.Timeouts.MaxIdleTimeout = -1
			c.Scheduling.Liveness = Liveness{ProbeInterval: -1, KeepAlivePeriod: -1}
		})
		env := newMemMPEnv(t, cfg, server)
		cleanupFakeMPEnv(t, env, clk)
		c := env.client
		c.locked(func() { c.pipes.get(0).hc.io.Carrier = CarrierByteStream })
		candidate := recoveryTestCandidate("bound", "bound", Both)
		ctl := newRecoveryTestController(t, ControllerOptions{
			Domain: t.Name(), ClockDomain: cfg.Runtime.ClockDomain, Candidates: []Candidate{candidate},
		})
		sc, err := ctl.Manage(c, SessionTarget{}, ManageOptions{Claims: []MemberClaim{{Candidate: candidate.ID, Pipes: []PipeID{0}}}})
		if err != nil {
			t.Fatal(err)
		}
		ref := eligibilitySendReference(t, c, time.Minute)
		degradedUntil := clk.Now().Add(7 * time.Second)
		peerUntil := clk.Now().Add(20 * time.Second)
		update := EligibilityUpdate{Generation: 1, Sequence: 1, Qualifications: []CandidateQualification{{
			Candidate: candidate.ID, Direction: Send, State: EligibilityDegraded, Reference: ref, RetryAt: degradedUntil,
		}}}
		if err := sc.SetCandidateEligibility(update); err != nil {
			t.Fatal(err)
		}
		cache := ctl.cache
		cache.mu.Lock()
		e := cache.entry(candKey(candidate.CacheKey, candidate))
		e.peerRetry = peerUntil
		cache.evictLocked(e)
		cache.mu.Unlock()
		target := SessionTarget{Revision: 1, Groups: []GroupTarget{{ID: "g", Quotas: []MemberQuota{{
			ID: "q", Count: 2, Directions: Send, Candidates: []TargetCandidate{{ID: candidate.ID}},
		}}}}}
		if err := sc.SetTarget(target); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		v, err := sc.Snapshot()
		if err != nil {
			t.Fatalf("snapshot: %v", err)
		}
		if v.Reason != BlockCooling || !errors.Is(v.Block, ErrCandidateDegraded) || !v.NextRetry.Equal(peerUntil) {
			t.Fatalf("snapshot reason %v, block %v, next %v, want cooling, degraded, %v", v.Reason, v.Block, v.NextRetry, peerUntil)
		}
	})
}

// The opener-entry fence checks the gates in the reservation's order: a
// key cooling since the reservation reports cooling, not the DialAfter
// also set, and the key is not marked started.
func TestOpenerFenceGateOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, cfg, server := fakeConfigs(func(c *Config) {
			c.Timeouts.MaxIdleTimeout = -1
			c.Scheduling.Liveness = Liveness{ProbeInterval: -1, KeepAlivePeriod: -1}
		})
		env := newMemMPEnv(t, cfg, server)
		cleanupFakeMPEnv(t, env, clk)
		c := env.client
		c.locked(func() { c.pipes.get(0).hc.io.Carrier = CarrierByteStream })
		a := recoveryTestCandidate("a", "a", Both)
		ctl := newRecoveryTestController(t, ControllerOptions{
			Domain: t.Name(), ClockDomain: cfg.Runtime.ClockDomain, Candidates: []Candidate{a},
		})
		sc, err := ctl.Manage(c, SessionTarget{}, ManageOptions{Claims: []MemberClaim{{Candidate: a.ID, Pipes: []PipeID{0}}}})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		p := reconcilePlan{quota: &MemberQuota{Directions: Send, Candidates: []TargetCandidate{{ID: a.ID}}}}
		_, work, _, err := sc.pick(p, nil)
		if err != nil || work == nil {
			t.Fatalf("pick: %v", err)
		}
		defer func() { work.releaseKey(); work.releaseWork(); work.releaseCleanup() }()
		key := candKey(a.CacheKey, a)
		if err := ctl.cache.applyFeedback(key, CacheFailed, CarrierObservation{}, cacheFeedback{}); err != nil {
			t.Fatal(err)
		}
		if err := sc.SetDialAfter(a.ID, clk.Now().Add(time.Hour)); err != nil {
			t.Fatal(err)
		}
		c.peek(func() { _, err = sc.checkOpenerStart(0, a, work, clk.Now().Add(time.Minute), func() {}) })
		if controllerReason(err) != BlockCooling {
			t.Fatalf("fence: %v (%v), want cooling", controllerReason(err), err)
		}
		ctl.cache.mu.Lock()
		started := !work.key.attempt.began.IsZero()
		ctl.cache.mu.Unlock()
		if started {
			t.Fatal("a refused fence marked the key started")
		}
	})
}

// The deadline is the gate after the key's own at opener entry: a start
// held there while its key starts cooling and its deadline passes reports
// cooling, not deadline.
func TestOpenerEntryChecksDeadlineAfterKeyGates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, cfg, server := fakeConfigs(func(c *Config) {
			c.Timeouts.MaxIdleTimeout = -1
			c.Scheduling.Liveness = Liveness{ProbeInterval: -1, KeepAlivePeriod: -1}
		})
		env := newMemMPEnv(t, cfg, server)
		cleanupFakeMPEnv(t, env, clk)
		c := env.client
		c.locked(func() { c.pipes.get(0).hc.io.Carrier = CarrierByteStream })
		a := recoveryTestCandidate("a", "a", Both)
		ctl := newRecoveryTestController(t, ControllerOptions{
			Domain: t.Name(), ClockDomain: cfg.Runtime.ClockDomain, Candidates: []Candidate{a},
			// The cooldown outlasts the attempt's time.
			Cache: testCarrierCache(t, CarrierCacheOptions{ClockDomain: cfg.Runtime.ClockDomain, Backoff: Backoff{Min: time.Minute}}),
		})
		sc, err := ctl.Manage(c, SessionTarget{}, ManageOptions{Claims: []MemberClaim{{Candidate: a.ID, Pipes: []PipeID{0}}}})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		p := reconcilePlan{quota: &MemberQuota{Directions: Send, Candidates: []TargetCandidate{{ID: a.ID}}}}
		_, work, _, err := sc.pick(p, nil)
		if err != nil || work == nil {
			t.Fatalf("pick: %v", err)
		}
		defer func() { work.releaseKey(); work.releaseWork(); work.releaseCleanup() }()
		v, err := capacityOf(c)
		if err != nil {
			t.Fatal(err)
		}
		tx, err := c.beginChange(t.Context(), ChangeRequest{PolicyRevision: v.PolicyRevision, Observed: v.Observed,
			Add: []MemberSpec{applyPreference(a, p.quota)}}, AttemptGrowth, sc, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Cancel() }()
		key := candKey(a.CacheKey, a)
		hook := func(conn *Conn) {
			if conn != c {
				return
			}
			// Held at opener entry: no verdict runs, the clock passes the
			// attempt's deadline and the key starts cooling.
			var deadline time.Time
			c.locked(func() {
				at := tx.attempts[0]
				at.deadlineTimer.Stop()
				tx.deadlineTimer.Stop()
				deadline = at.deadlineAt()
			})
			// The failure comes last, so that its cooldown outlasts the wait.
			clk.AdvanceTo(deadline.Add(time.Second))
			if err := ctl.cache.applyFeedback(key, CacheFailed, CarrierObservation{}, cacheFeedback{}); err != nil {
				t.Error(err)
			}
		}
		testHookOpenerEntry.Store(&hook)
		defer testHookOpenerEntry.Store(nil)
		_, err = tx.startMember(0, func(context.Context, OpenRequest) ([]PipeIO, error) {
			t.Error("the opener started")
			return nil, errors.New("unexpected")
		}, func(deadline time.Time, stop func()) (time.Time, error) {
			return sc.checkOpenerStart(0, a, work, deadline, stop)
		}, work)
		if controllerReason(err) != BlockCooling {
			t.Fatalf("opener entry: %v (%v), want cooling", controllerReason(err), err)
		}
	})
}
