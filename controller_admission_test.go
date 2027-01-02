package zmux

import (
	"context"
	"errors"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
)

func admissionQuota(id QuotaID, count int, ids ...CandidateID) MemberQuota {
	q := MemberQuota{ID: id, Count: count, Directions: Both}
	for _, id := range ids {
		q.Candidates = append(q.Candidates, TargetCandidate{ID: id})
	}
	return q
}

func TestControllerScopedReplacement(t *testing.T) {
	for _, tc := range []string{"permanent", "expiring", "waiting", "growth", "recovery", "crossed"} {
		t.Run(tc, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk, client, server := fakeConfigs(func(c *Config) {
					c.Timeouts.MaxIdleTimeout = -1
					c.Multipath.ResumeTimeout = time.Hour
					c.Multipath.StabilityPolicy.HoldFor = Set(time.Millisecond)
				})
				env := newMemMPEnv(t, client, server)
				cleanupFakeMPEnv(t, env, clk)
				sc, opens := avoidRig(t, env, "repair", "spare")
				advanceClock(clk, time.Second)
				base, err := env.client.Membership().MemberOf(0)
				if err != nil {
					t.Fatal(err)
				}
				q := admissionQuota("q", 1, "repair", "spare")
				q.Affinity = QuotaAffinity{Enabled: true, ReturnHold: -1}
				avoid := CandidateAvoidance{Candidate: "repair"}
				if tc == "expiring" || tc == "waiting" {
					avoid.Until = clk.Now().Add(time.Minute)
				}
				target := SessionTarget{Revision: 1, Groups: []GroupTarget{{ID: "g", Quotas: []MemberQuota{q}}}, Replace: []ReplaceIntent{{ID: "a", Members: []MemberID{base}, Avoid: []CandidateAvoidance{avoid}}}}
				switch tc {
				case "waiting":
					if err := sc.SetDialAfter("spare", clk.Now().Add(time.Hour)); err != nil {
						t.Fatal(err)
					}
				case "recovery":
					target.Groups[0].Quotas[0].Count = 2
					target.Replace[0].Members = []MemberID{testMember(t, env, "", Receive).Member}
					target.Replace[0].Avoid = append(target.Replace[0].Avoid, CandidateAvoidance{Candidate: "spare"})
				case "growth":
					target.Groups[0].Quotas = []MemberQuota{admissionQuota("a", 1, "repair"), admissionQuota("b", 1, "spare")}
					target.Replace[0].Avoid = append(target.Replace[0].Avoid, CandidateAvoidance{Candidate: "spare"})
				case "crossed":
					target.Groups[0].Quotas[0].Count = 2
					target.Groups[0].Quotas[0].Affinity.Enabled = false
					target.Groups[0].MaxReplaceBatch = 2
					target.Replace = append(target.Replace, ReplaceIntent{ID: "b", Members: []MemberID{base + 1}, Avoid: []CandidateAvoidance{{Candidate: "spare"}}})
					v := CapacitySnapshot{Members: []MemberSnapshot{{ID: base, Candidate: "repair", Expected: Both, Complete: true}, {ID: base + 1, Candidate: "spare", Expected: Both, Complete: true}}}
					for i, want := range []CandidateID{"spare", "repair"} {
						target.Revision = 0
						p := sc.plan(target, v, nil, false)
						got, _, err := sc.pickGroup(0, p)
						if err != nil {
							t.Fatalf("replacement %d: %v", i, err)
						}
						got.work.releaseKey()
						got.work.releaseWork()
						got.work.releaseCleanup()
						if got.candidate.ID != want || got.size != 1 || got.plan.drain[0] != base+MemberID(i) {
							t.Fatalf("replacement %d: %s size %d drain %v", i, got.candidate.ID, got.size, got.plan.drain)
						}
						v.Members[i].ID += 10
						v.Members[i].Candidate = want
					}
					return
				}
				if err := sc.SetTarget(target); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				if tc == "waiting" {
					v, e := sc.Snapshot()
					if e != nil || !v.NextRetry.Equal(avoid.Until) {
						t.Fatalf("retry %v want %v err %v", v.NextRetry, avoid.Until, e)
					}
					advanceClock(clk, time.Minute)
					if *opens["repair"] != 1 || *opens["spare"] != 0 {
						t.Fatal("expired anchor not retried")
					}
					return
				}
				if tc == "recovery" {
					pipe, ok := env.client.Pipe(0)
					if !ok {
						t.Fatal("missing bootstrap")
					}
					if err := pipe.Abort(); err != nil {
						t.Fatal(err)
					}
					synctest.Wait()
					if *opens["repair"]+*opens["spare"] == 0 {
						t.Fatal("no recovery opens")
					}
					return
				}
				if *opens["repair"] != 0 || *opens["spare"] != 1 {
					v, _ := sc.Snapshot()
					t.Fatalf("repair=%d spare=%d block=%v", *opens["repair"], *opens["spare"], v.Block)
				}
				advanceClock(clk, 2*time.Second)
				v, err := sc.Snapshot()
				if err != nil {
					t.Fatal(err)
				}
				if tc == "growth" {
					if replacementOf(t, sc).State != ReplacementPending || len(v.Capacity.Members) != 2 {
						t.Fatalf("growth took replacement: %+v", v.Replacements)
					}
				} else if replacementOf(t, sc).State != ReplacementDone || v.AffinitySwitches.Failover != 0 || v.Quotas[0].Anchor != "spare" {
					t.Fatalf("replacement %+v affinity %+v %+v", v.Replacements, v.Quotas, v.AffinitySwitches)
				}
			})
		})
	}
}

func TestControllerQuotaScan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(c *Config) { c.Timeouts.MaxIdleTimeout = -1 })
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		sc, opens := avoidRig(t, env, "b", "a", "c")
		if err := sc.ctl.cache.update(rawKey("a"), CacheRejected, CarrierObservation{}); err != nil {
			t.Fatal(err)
		}
		if err := sc.SetDialAfter("c", clk.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		target := SessionTarget{Revision: 1, Groups: []GroupTarget{{ID: "g", Quotas: []MemberQuota{admissionQuota("a", 3, "a"), admissionQuota("b", 2, "b"), admissionQuota("c", 1, "c")}}}}
		if err := sc.SetTarget(target); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		v, err := sc.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		if *opens["b"] != 1 || v.NextRetry.Sub(clk.Now()) != time.Second {
			t.Fatalf("b=%d retry=%v block=%v", *opens["b"], v.NextRetry.Sub(clk.Now()), v.Block)
		}
		advanceClock(clk, time.Second)
		if *opens["c"] != 1 {
			t.Fatalf("c=%d", *opens["c"])
		}
	})
}

func TestControllerReturnRanking(t *testing.T) {
	domain := NewClockDomain(timeshim.NewFake(time.Unix(100, 0)))
	a, b, c := recoveryTestCandidate("a", "a", Both), recoveryTestCandidate("b", "b", Both), recoveryTestCandidate("c", "c", Both)
	b.Tier = 1
	c.Standby = true
	ctl := newRecoveryTestController(t, ControllerOptions{Domain: t.Name(), ClockDomain: domain, Candidates: []Candidate{a, b, c}})
	now := domain.clockSource().Now()
	q := admissionQuota("q", 1, "a", "b", "c")
	v := affinityView{quota: &q, anchor: "c", reg: ctl.candidates(), blocks: map[CandidateID]error{"a": ErrCarrierCooling}, retry: map[CandidateID]time.Time{"a": now.Add(time.Second)}}
	if id, at, due := ctl.returnTarget(v, now); id != "b" || !due || !at.IsZero() {
		t.Errorf("ready: %s %v due=%v", id, at.Sub(now), due)
	}
	q.Affinity.ReturnHold = time.Minute
	v.retry["b"] = now.Add(-time.Second)
	if id, at, due := ctl.returnTarget(v, now); id != "b" || due || at.Sub(now) != 59*time.Second {
		t.Errorf("future: %s %v due=%v", id, at.Sub(now), due)
	}
	q.Affinity.ReturnHold = -1
	if id, _, _ := ctl.returnTarget(v, now); id != "" {
		t.Errorf("disabled: %s", id)
	}
}

func TestControllerBootstrapCacheWake(t *testing.T) {
	for _, tc := range []string{"reset", "release", "rekey", "close", "cancel"} {
		t.Run(tc, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk := timeshim.NewFake(time.Unix(100, 0))
				domain := NewClockDomain(clk)
				cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: domain})
				c := recoveryTestCandidate("a", "a", Both)
				c.CanStart = true
				c.Opener = func(ctx context.Context, _ OpenRequest) ([]PipeIO, error) { <-ctx.Done(); return nil, ctx.Err() }
				opts := ControllerOptions{Domain: t.Name(), ClockDomain: domain, Cache: cache, Candidates: []Candidate{c}}
				ctl := newRecoveryTestController(t, opts)
				opts.Domain += "-other"
				other := newRecoveryTestController(t, opts)
				var work *controllerWork
				key := "a"
				if tc == "release" || tc == "rekey" {
					if tc == "rekey" {
						key = "new"
						c.CacheKey = key
					}
					var err error
					work, _, err = other.acquire(c, AttemptBootstrap, &controllerDemand{}, 1, time.Time{})
					if err != nil {
						t.Fatal(err)
					}
					defer func() { work.releaseKey(); work.releaseWork(); work.releaseCleanup() }()
				}
				if tc != "release" {
					if err := cache.update(rawKey("a"), CacheRejected, CarrierObservation{}); err != nil {
						t.Fatal(err)
					}
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				done := make(chan error, 1)
				go func() {
					cfg := &Config{}
					cfg.Timeouts.HandshakeTimeout = 10 * time.Second
					_, _, err := ctl.Open(ctx, cfg, SessionTarget{})
					done <- err
				}()
				synctest.Wait()
				switch tc {
				case "close":
					_ = ctl.Close()
				case "cancel":
					cancel()
				case "reset":
					cache.ResetCooldowns()
				case "rekey":
					if err := ctl.RekeyCandidates(map[CandidateID]string{"a": key}); err != nil {
						t.Fatal(err)
					}
					synctest.Wait()
					if cache.RetryMetrics(key, CarrierByteStream, "").Suppressions[BlockInFlight] != 1 {
						t.Fatal("new key not checked")
					}
					work.releaseKey()
					work.releaseWork()
				case "release":
					work.releaseKey() // its opener still runs
				}
				synctest.Wait()
				want := uint64(1)
				if tc == "cancel" || tc == "close" {
					want = 0
					cache.ResetCooldowns()
					synctest.Wait()
				}
				if m := cache.RetryMetrics(key, CarrierByteStream, ""); m.AttemptedStarts != want {
					t.Errorf("starts %d want %d", m.AttemptedStarts, want)
				}
				cancel()
				if err := <-done; tc != "close" && !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
			})
		})
	}
}

// Reset the first key after its rejection, while the next group is checked.
type resetOnSuppression struct {
	timeshim.Clock
	cache *CarrierCache
}

func (c *resetOnSuppression) Now() time.Time {
	if cache := c.cache; cache != nil && cache.mu.TryLock() {
		e := cache.m[rawKey("first")]
		reset := e != nil && len(e.suppressed) > 0 && e.cooling.committed()
		cache.mu.Unlock()
		if reset {
			cache.ResetCooldown("first", CarrierByteStream, "")
		}
	}
	return c.Clock.Now()
}

func TestControllerWakeDuringScan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(c *Config) { c.Timeouts.MaxIdleTimeout = -1 })
		source := &resetOnSuppression{Clock: clk}
		domain := NewClockDomain(source)
		client.Runtime.ClockDomain = domain
		cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: domain})
		source.cache = cache
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		var candidates []Candidate
		var groups []GroupTarget
		for _, id := range []CandidateID{"first", "second"} {
			c := recoveryTestCandidate(id, string(id), Both)
			c.Opener = testMemberOpener(env)
			candidates = append(candidates, c)
			groups = append(groups, GroupTarget{ID: GroupID(id), Quotas: []MemberQuota{admissionQuota("q", 1, id)}})
			if err := cache.update(rawKey(string(id)), CacheRejected, CarrierObservation{}); err != nil {
				t.Fatal(err)
			}
		}
		ctl := newRecoveryTestController(t, ControllerOptions{Domain: t.Name(), ClockDomain: domain, Cache: cache, Candidates: candidates})
		if _, err := ctl.Manage(env.client, SessionTarget{Revision: 1, Groups: groups}, ManageOptions{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if !cache.Score("first", CarrierByteStream, "").CoolingUntil.IsZero() {
			t.Fatal("reset did not run")
		}
		if m := cache.RetryMetrics("first", CarrierByteStream, ""); m.AttemptedStarts != 1 {
			t.Fatalf("starts=%d", m.AttemptedStarts)
		}
	})
}

func TestControllerGrowthChecksSplitRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(c *Config) { c.Timeouts.MaxIdleTimeout = -1; c.Multipath.SteadyAttachments = 2 })
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		a, b := recoveryTestCandidate("split", "split", Both), recoveryTestCandidate("standby", "standby", Both)
		a.Layout = []AttachmentSpec{{Directions: Send}, {Directions: Receive}}
		b.Standby = true
		a.Opener, b.Opener = testMemberOpener(env), testMemberOpener(env)
		ctl := newRecoveryTestController(t, ControllerOptions{Domain: t.Name(), ClockDomain: client.Runtime.ClockDomain, Candidates: []Candidate{a, b}})
		target := SessionTarget{Revision: 1, Groups: []GroupTarget{{ID: "g", Quotas: []MemberQuota{admissionQuota("a", 1, a.ID), admissionQuota("b", 1, b.ID)}}}}
		sc, err := ctl.Manage(env.client, target, ManageOptions{})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		v, err := sc.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		if got := ctl.cache.RetryMetrics("standby", CarrierByteStream, "").AttemptedStarts; got != 1 {
			t.Fatalf("standby starts=%d block=%v", got, v.Block)
		}
	})
}

func TestControllerSharedLaneQuotas(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(c *Config) { c.Timeouts.MaxIdleTimeout = -1; c.Multipath.SteadyAttachments = 5 })
		client.Multipath.LocalCarriers = 2
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		physical := new(int)
		dial := testMemberOpener(env)
		var candidates []Candidate
		var quotas []MemberQuota
		for _, id := range []CandidateID{"a", "b", "c"} {
			c := recoveryTestCandidate(id, string(id), Both)
			if id == "b" {
				c.Layout = testMemberSpec(id, Send, Receive).Attachments
			}
			c.Opener = func(ctx context.Context, r OpenRequest) ([]PipeIO, error) {
				ps, err := dial(ctx, r)
				for i := range ps {
					lane := &testCarrierLane{Conn: ps[i].R.(net.Conn), physical: physical}
					ps[i].R, ps[i].W = lane, lane
				}
				return ps, err
			}
			candidates = append(candidates, c)
			quotas = append(quotas, admissionQuota(QuotaID(id), 1, id))
		}
		ctl := newRecoveryTestController(t, ControllerOptions{Domain: t.Name(), ClockDomain: client.Runtime.ClockDomain, Candidates: candidates})
		for _, id := range []string{"a", "c"} {
			if err := ctl.cache.update(rawKey(id), CacheRejected, CarrierObservation{}); err != nil {
				t.Fatal(err)
			}
		}
		sc, err := ctl.Manage(env.client, SessionTarget{Revision: 1, Groups: []GroupTarget{{ID: "g", Quotas: quotas}}}, ManageOptions{})
		if err != nil {
			t.Fatal(err)
		}
		check := func(n, unfilled int) {
			t.Helper()
			synctest.Wait()
			v, err := sc.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			if v.Capacity.OwnAttachments != n || v.Capacity.LocalCarriers != 2 || v.Unfilled != unfilled {
				t.Fatalf("attachments=%d carriers=%d unfilled=%d block=%v", v.Capacity.OwnAttachments, v.Capacity.LocalCarriers, v.Unfilled, v.Block)
			}
		}
		check(3, 2)
		ctl.cache.ResetCooldowns()
		check(5, 0)
	})
}

func TestControllerWithdrawAvoidance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(c *Config) { c.Timeouts.MaxIdleTimeout = -1 })
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		sc, _ := avoidRig(t, env, "a", "b")
		base, err := env.client.Membership().MemberOf(0)
		if err != nil {
			t.Fatal(err)
		}
		q := admissionQuota("q", 1, "a")
		q.Affinity.Enabled = true
		target := SessionTarget{Revision: 1, Groups: []GroupTarget{{ID: "g", Quotas: []MemberQuota{q}}}, Replace: []ReplaceIntent{{ID: "r", Members: []MemberID{base}, Avoid: []CandidateAvoidance{{Candidate: "a"}}}}}
		if err := sc.SetTarget(target); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		target.Revision++
		target.Replace = nil
		if err := sc.SetTarget(target); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		env.client.peek(func() {
			if len(sc.anchors[quotaKey{"g", "q"}].replacing) > 0 {
				t.Error("withdrawn replacement still active")
			}
		})
	})
}

func TestControllerResetDuringRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(c *Config) { c.Timeouts.MaxIdleTimeout = -1; c.Multipath.ResumeTimeout = time.Hour })
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		dropBootstrapSend(t, env)
		synctest.Wait()
		draws := make(chan float64, 2)
		draws <- 1
		draws <- 1
		cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: client.Runtime.ClockDomain, RecoverySamples: draws})
		a, b := recoveryTestCandidate("a", "a", Send), recoveryTestCandidate("b", "b", Send)
		a.Opener = func(ctx context.Context, _ OpenRequest) ([]PipeIO, error) {
			if cache.RetryMetrics("a", CarrierByteStream, "").AttemptedStarts > 1 {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return nil, ErrInvalidConfig
		}
		b.Opener = func(context.Context, OpenRequest) ([]PipeIO, error) {
			time.Sleep(time.Millisecond) // until the failure of a has set its cooldown
			cache.ResetCooldown("a", CarrierByteStream, "")
			return nil, ErrInvalidConfig
		}
		ctl := newRecoveryTestController(t, ControllerOptions{Domain: t.Name(), ClockDomain: client.Runtime.ClockDomain, Candidates: []Candidate{a, b}, Cache: cache})
		sc, err := ctl.Manage(env.client, SessionTarget{}, ManageOptions{})
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Millisecond)
		synctest.Wait()
		if got := cache.RetryMetrics("a", CarrierByteStream, "").AttemptedStarts; got != 2 {
			v, _ := sc.Snapshot()
			t.Fatalf("starts=%d retry=%v", got, v.NextRetry.Sub(clk.Now()))
		}
	})
}

func TestControllerBootstrapRanksAfterRekey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := timeshim.NewFake(time.Unix(100, 0))
		domain := NewClockDomain(clk)
		cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: domain})
		a, b := recoveryTestCandidate("a", "a", Both), recoveryTestCandidate("b", "b", Both)
		a.CanStart, b.CanStart = true, true
		a.Opener = func(ctx context.Context, _ OpenRequest) ([]PipeIO, error) { <-ctx.Done(); return nil, ctx.Err() }
		b.Opener = a.Opener
		if err := cache.update(rawKey("preferred"), CacheUsable, CarrierObservation{}); err != nil {
			t.Fatal(err)
		}
		at := clk.Now().Add(time.Second)
		ctl := newRecoveryTestController(t, ControllerOptions{Domain: t.Name(), ClockDomain: domain, Candidates: []Candidate{a, b}, Cache: cache, Choice: ChoiceD160, DialAfter: map[CandidateID]time.Time{"a": at, "b": at}})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { _, _, err := ctl.Open(ctx, nil, SessionTarget{}); done <- err }()
		synctest.Wait()
		if err := ctl.RekeyCandidates(map[CandidateID]string{"b": "preferred"}); err != nil {
			t.Fatal(err)
		}
		advanceClock(clk, time.Second)
		if got := cache.RetryMetrics("preferred", CarrierByteStream, "").AttemptedStarts; got != 1 {
			t.Errorf("preferred starts=%d", got)
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
}

func TestControllerAffinityMaintenanceWake(t *testing.T) {
	for _, blocked := range []string{"anchor", "better"} {
		t.Run(blocked, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk, client, server := fakeConfigs(func(c *Config) {
					c.Timeouts.MaxIdleTimeout = -1
					c.Multipath.StabilityPolicy.HoldFor = Set(time.Millisecond)
				})
				env := newMemMPEnv(t, client, server)
				cleanupFakeMPEnv(t, env, clk)
				a, b := recoveryTestCandidate("better", "better", Both), recoveryTestCandidate("anchor", "anchor", Both)
				a.Opener, b.Opener = testMemberOpener(env), testMemberOpener(env)
				ctl := newRecoveryTestController(t, ControllerOptions{Domain: t.Name(), ClockDomain: client.Runtime.ClockDomain, Candidates: []Candidate{a, b}})
				env.client.locked(func() { env.client.pipes.get(0).hc.io.Carrier = CarrierByteStream })
				advanceClock(clk, time.Second)
				if err := ctl.cache.applyFeedback(rawKey(blocked), CacheFailed, CarrierObservation{}, cacheFeedback{retry: time.Minute}); err != nil {
					t.Fatal(err)
				}
				q := admissionQuota("q", 1, "better", "anchor")
				q.Affinity = QuotaAffinity{Enabled: true, ReturnHold: time.Second}
				target := SessionTarget{Revision: 1, Groups: []GroupTarget{{ID: "g", Quotas: []MemberQuota{q}}}}
				sc, err := ctl.Manage(env.client, target, ManageOptions{Claims: []MemberClaim{{Candidate: b.ID, Pipes: []PipeID{0}}}})
				if err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				v, err := sc.Snapshot()
				if err != nil {
					t.Fatal(err)
				}
				if v.NextRetry.Sub(clk.Now()) != time.Minute {
					t.Fatalf("retry %v anchor %+v", v.NextRetry, v.Quotas)
				}
				advanceClock(clk, time.Minute)
				if n := ctl.cache.RetryMetrics("better", CarrierByteStream, "").AttemptedStarts; n != 1 {
					t.Fatalf("starts %d", n)
				}
			})
		})
	}
}

func TestControllerUnfilledCountsLogicalSlots(t *testing.T) {
	domain := NewClockDomain(timeshim.NewFake(time.Unix(100, 0)))
	c := recoveryTestCandidate("a", "a", Both)
	ctl := newRecoveryTestController(t, ControllerOptions{Domain: t.Name(), ClockDomain: domain, Candidates: []Candidate{c}})
	sc := SessionControl{ctl: ctl}
	target := SessionTarget{Groups: []GroupTarget{{ID: "g", Quotas: []MemberQuota{admissionQuota("a", 3, "a")}}}}
	if got := sc.plan(target, CapacitySnapshot{}, nil, false).deficit; got != 3 {
		t.Fatalf("deficit %d", got)
	}
}
