package zmux

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go/internal/israce"
)

// A host that keeps opening a session while the peer cannot be reached gets
// one soon after the peer returns, however long that took. Its attempts keep
// apart all the same, and calling NetworkChanged all along changes neither.
func TestOpenAfterOutage(t *testing.T) {
	for _, outage := range []time.Duration{time.Minute, 2 * time.Hour} {
		for _, changed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%v/changed=%v", outage, changed), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					l := mustNewListener(&ListenerConfig{Config: bubbleMPConfig()})
					defer func() { _ = l.Close() }()
					ctx, cancel := context.WithCancel(t.Context())
					defer func() { cancel(); time.Sleep(2 * time.Second) }()
					start := time.Now()
					dials, last, closest := 0, time.Time{}, outage
					a := recoveryTestCandidate("a", "a", Both)
					a.CanStart = true
					a.Opener = func(context.Context, OpenRequest) ([]PipeIO, error) {
						now := time.Now()
						if dials++; dials > 1 {
							closest = min(closest, now.Sub(last))
						}
						last = now
						if now.Sub(start) < outage {
							return nil, errors.New("connection refused")
						}
						c, s := net.Pipe()
						go func() { _ = l.HandlePipe(ctx, NetPipe(s), PipeHint{}) }()
						return []PipeIO{NetPipe(c)}, nil
					}
					cfg := bubbleMPConfig()
					ctl := newRecoveryTestController(t, ControllerOptions{Domain: "x", ClockDomain: cfg.Runtime.ClockDomain,
						Cache:      testCarrierCache(t, CarrierCacheOptions{ClockDomain: cfg.Runtime.ClockDomain}),
						Candidates: []Candidate{a}})
					if changed {
						go func() {
							for ctx.Err() == nil {
								ctl.cache.NetworkChanged()
								time.Sleep(time.Second)
							}
						}()
					}
					for {
						c, _, err := ctl.Open(ctx, cfg, SessionTarget{})
						if err == nil {
							c.Abort(0, "")
							break
						}
						if time.Since(start) > outage+time.Minute {
							t.Fatalf("no session a minute after the outage: %v", err)
						}
						time.Sleep(time.Second)
					}
					if took := time.Since(start) - outage; took > 5*time.Second {
						t.Errorf("opened %v after the peer returned", took)
					}
					// The pause is at least half of RecoveryBackoff.Min; each NetworkChanged lets one attempt start at once.
					if !changed && closest < 500*time.Millisecond || dials > 2*int(outage/time.Second) {
						t.Errorf("%d attempts, two of them %v apart", dials, closest)
					}
				})
			})
		}
	}
}

// Attempts that NetworkChanged or a host's Open lets precede the end of a wait
// leave the wait as it was.
func TestEarlyFailureKeepsWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		domain := bubbleMPConfig().Runtime.ClockDomain
		cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: domain})
		key := rawKey("a")
		attempt := func(cause AttemptCause) {
			t.Helper()
			work, _, err := cache.admitChecked(key, cause, nil, time.Time{}, nil)
			if err == nil {
				_, err = work.start(time.Now().Add(time.Second), func() {})
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := cache.applyFeedback(key, CacheFailed, CarrierObservation{}, cacheFeedback{attempt: work.attempt}); err != nil {
				t.Fatal(err)
			}
			work.release()
		}
		for range 10 {
			attempt(AttemptGrowth)
			time.Sleep(time.Until(cache.Score("a", CarrierByteStream, "").CoolingUntil))
		}
		attempt(AttemptGrowth)
		before := cache.Score("a", CarrierByteStream, "")
		for range 30 {
			cache.NetworkChanged()
			attempt(AttemptGrowth)
			time.Sleep(time.Second)
			attempt(AttemptBootstrap)
		}
		after := cache.Score("a", CarrierByteStream, "")
		if before.CooldownLevel != 11 || after.CooldownLevel != 11 || !after.CoolingUntil.Equal(before.CoolingUntil) {
			t.Errorf("level %d until %v, was %d until %v", after.CooldownLevel, after.CoolingUntil, before.CooldownLevel, before.CoolingUntil)
		}
		time.Sleep(time.Until(after.CoolingUntil))
		attempt(AttemptGrowth)
		if s := cache.Score("a", CarrierByteStream, ""); s.CooldownLevel != 12 {
			t.Errorf("level %d after the wait", s.CooldownLevel)
		}
	})
}

// An Open tries the candidates that do not cool first, then the cooling ones
// by the time they are due. It keeps a time the peer asked for, and says what
// it waited for.
func TestOpenCoolingOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		domain := bubbleMPConfig().Runtime.ClockDomain
		cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: domain})
		var dialed []CandidateID
		candidate := func(id string, tier uint64, err error) Candidate {
			c := recoveryTestCandidate(CandidateID(id), id, Both)
			c.Tier, c.CanStart = tier, true
			c.Opener = func(context.Context, OpenRequest) ([]PipeIO, error) {
				dialed = append(dialed, c.ID)
				return nil, err
			}
			return c
		}
		refused := errors.New("connection refused")
		for id, rounds := range map[string]int{"late": 9, "soon": 7} {
			for range rounds {
				if err := cache.update(rawKey(id), CacheFailed, CarrierObservation{}); err != nil {
					t.Fatal(err)
				}
			}
		}
		time.Sleep(2 * time.Second)
		ctl := newRecoveryTestController(t, ControllerOptions{Domain: "x", ClockDomain: domain, Cache: cache, Candidates: []Candidate{
			candidate("late", 0, refused), candidate("soon", 1, refused), candidate("asked", 2, &CarrierRetryError{RetryAfter: time.Hour}), candidate("fresh", 3, refused)}})
		start := time.Now()
		_, _, err := ctl.Open(t.Context(), &Config{Runtime: RuntimeConfig{ClockDomain: domain}}, SessionTarget{})
		if got := fmt.Sprint(dialed); got != "[asked fresh soon late]" || !errors.Is(err, ErrNoEligibleCandidate) || time.Since(start) > time.Second {
			t.Errorf("dialed %v in %v: %v", got, time.Since(start), err)
		}
		dialed = nil
		_, _, err = ctl.Open(t.Context(), &Config{Runtime: RuntimeConfig{ClockDomain: domain}}, SessionTarget{})
		wait, ok := errors.AsType[*CarrierWaitError](err)
		if !ok || !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, ErrPeerRetry) || !wait.RetryAt.Equal(start.Add(time.Hour)) || len(dialed) != 3 {
			t.Errorf("dialed %v, then %v", dialed, err)
		}
	})
}

// A peer that accepts every pipe and drops it at once is dialed less and
// less often, also where unreachable peers are tried often. A pipe that lasted
// a while is replaced at once.
func TestAcceptedAndDropped(t *testing.T) {
	for _, tc := range []struct {
		lives, longest time.Duration // the latter is RecoveryBackoff.Max
		atLeast, below int64
	}{
		{10 * time.Millisecond, 0, 5, 20},
		{10 * time.Millisecond, 2 * time.Second, 5, 20},
		{5 * time.Second, 0, 22, 26},
	} {
		t.Run(fmt.Sprintf("%v/%v", tc.lives, tc.longest), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ccfg, scfg := bubbleMPConfig(), bubbleMPConfig()
				ccfg.Multipath.ResumeTimeout, scfg.Multipath.ResumeTimeout = 10*time.Minute, 10*time.Minute
				e := newMemMPEnv(t, ccfg, scfg)
				var dials atomic.Int64
				a := recoveryTestCandidate("a", "a", Both)
				a.Opener = func(ctx context.Context, _ OpenRequest) ([]PipeIO, error) {
					dials.Add(1)
					time.Sleep(50 * time.Millisecond)
					nc, err := e.dial(ctx)
					if err != nil {
						return nil, err
					}
					time.AfterFunc(tc.lives, func() { _ = nc.Close() })
					return []PipeIO{NetPipe(nc)}, nil
				}
				ctl := newRecoveryTestController(t, ControllerOptions{Domain: "x", ClockDomain: ccfg.Runtime.ClockDomain,
					Cache: testCarrierCache(t, CarrierCacheOptions{ClockDomain: ccfg.Runtime.ClockDomain,
						RecoveryBackoff: Backoff{Max: tc.longest}}), Candidates: []Candidate{a}})
				if _, err := ctl.Manage(e.client, SessionTarget{}, ManageOptions{}); err != nil {
					t.Fatal(err)
				}
				for _, p := range e.client.Pipes() {
					_ = p.Abort()
				}
				time.Sleep(2 * time.Minute)
				t.Logf("%d dials", dials.Load())
				if n := dials.Load(); n < tc.atLeast || n > tc.below {
					t.Errorf("%d dials in 2 min", n)
				}
			})
		})
	}
}

// After an outage in which every dial timed out, one Open dials within a
// second. When the last failure is long past, it dials at once.
func TestOpenAfterTimeouts(t *testing.T) {
	for _, outage := range []time.Duration{time.Minute, time.Hour} {
		for _, timeout := range []time.Duration{10 * time.Second, 30 * time.Second} {
			t.Run(fmt.Sprintf("%v/%v", outage, timeout), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					cfg := bubbleMPConfig()
					cfg.Timeouts.HandshakeTimeout = 2 * timeout
					dialed := time.Time{}
					a := recoveryTestCandidate("a", "a", Both)
					a.CanStart = true
					a.Opener = func(context.Context, OpenRequest) ([]PipeIO, error) {
						dialed = time.Now()
						time.Sleep(timeout)
						return nil, context.DeadlineExceeded
					}
					cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: cfg.Runtime.ClockDomain})
					ctl := newRecoveryTestController(t, ControllerOptions{Domain: "x", ClockDomain: cfg.Runtime.ClockDomain,
						Cache: cache, Candidates: []Candidate{a}, Limits: ControllerLimits{AttemptTimeout: 2 * timeout}})
					open := func() time.Duration {
						asked := time.Now()
						_, _, _ = ctl.Open(t.Context(), cfg, SessionTarget{})
						return dialed.Sub(asked)
					}
					for start := time.Now(); time.Since(start) < outage; {
						open()
					}
					if d := open(); d < 0 || d > time.Second {
						t.Errorf("dialed %v after a failure", d)
					}
					time.Sleep(10 * time.Second)
					if d := open(); d < 0 || d > 500*time.Millisecond {
						t.Errorf("dialed %v after the call, 10 s after a failure", d)
					}
					time.Sleep(max(time.Until(cache.Score("a", CarrierByteStream, "").CoolingUntil), 0) + time.Hour)
					if d := open(); d != 0 {
						t.Errorf("dialed %v after the call, long after the cooldown", d)
					}
				})
			})
		}
	}
}

// Pipes of many sessions that share a candidate and are lost together are
// one loss, soon after they joined as well: each session redials at once.
// A peer that keeps dropping what it accepted is dialed less often.
func TestSharedCandidateDrops(t *testing.T) {
	const sessions = 20
	for _, serverDrops := range []bool{false, true} {
		t.Run(fmt.Sprintf("drops=%v", serverDrops), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ccfg := bubbleMPConfig()
				var cache *CarrierCache
				var dials atomic.Int64
				var envs []*mpEnv
				for i := range sessions {
					cfg, scfg := ccfg.Clone(), bubbleMPConfig()
					cfg.Multipath.ResumeTimeout, scfg.Multipath.ResumeTimeout = 10*time.Minute, 10*time.Minute
					e := newMemMPEnv(t, cfg, scfg)
					envs = append(envs, e)
					if cache == nil {
						cache = testCarrierCache(t, CarrierCacheOptions{ClockDomain: cfg.Runtime.ClockDomain})
					}
					a := recoveryTestCandidate("a", "a", Both)
					a.Opener = func(ctx context.Context, _ OpenRequest) ([]PipeIO, error) {
						dials.Add(1)
						time.Sleep(20 * time.Millisecond)
						nc, err := e.dial(ctx)
						if err == nil && serverDrops {
							time.AfterFunc(10*time.Millisecond, func() { _ = nc.Close() })
						}
						return []PipeIO{NetPipe(nc)}, err
					}
					ctl := newRecoveryTestController(t, ControllerOptions{Domain: strconv.Itoa(i), ClockDomain: cfg.Runtime.ClockDomain,
						Cache: cache, Candidates: []Candidate{a}})
					e.client.peek(func() { e.client.pipes.get(0).hc.io.Carrier = CarrierByteStream })
					if _, err := ctl.Manage(e.client, SessionTarget{}, ManageOptions{Claims: []MemberClaim{{Candidate: "a", Pipes: []PipeID{0}}}}); err != nil {
						t.Fatal(err)
					}
				}
				restart := func() {
					// Another session's attempt is in progress, so none
					// redials before all have lost their pipes.
					work, _, err := cache.admitChecked(rawKey("a"), AttemptBootstrap, nil, time.Time{}, nil)
					if err != nil {
						t.Fatal(err)
					}
					defer work.release()
					for _, e := range envs {
						for _, p := range e.server.Pipes() {
							_ = p.Abort()
						}
					}
					synctest.Wait()
				}
				time.Sleep(500 * time.Millisecond)
				restart()
				if serverDrops {
					time.Sleep(10 * time.Minute)
					if n := dials.Load(); n < 30 || n > 200 {
						t.Errorf("%d dials in 10 min", n)
					}
					return
				}
				for round := range 2 {
					// One dial at a time; only the second loss in a row costs a wait.
					time.Sleep(sessions*25*time.Millisecond + time.Duration(round)*time.Second)
					if n := dials.Load(); n != sessions*int64(round+1) {
						t.Fatalf("restart %d: %d dials of %d sessions", round+1, n, sessions)
					}
					restart()
				}
			})
		})
	}
}

// Hosts that lost their peer at the same moment and open again at the same
// moments do not dial it at the same moments when it returns.
func TestOpenSpreadsFleet(t *testing.T) {
	if israce.On {
		t.Skip("statistics over many hosts: runs without the race detector")
	}
	const fleet = 1000
	for _, tc := range []struct {
		host, answer, atLeast time.Duration // the host's pause, the time of a dial, the spread of nine tenths
	}{
		{0, 50 * time.Millisecond, 500 * time.Millisecond},
		{5 * time.Second, 50 * time.Millisecond, 500 * time.Millisecond},
		{5 * time.Second, 3 * time.Second, 500 * time.Millisecond},
		// The Open ends at its deadline, so its period is fixed and the
		// spread is that of one stagger, half a second.
		{5 * time.Second, time.Hour, 400 * time.Millisecond},
	} {
		t.Run(fmt.Sprintf("%v/%v", tc.host, tc.answer), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := bubbleMPConfig()
				ctx, cancel := context.WithCancel(t.Context())
				back := time.Now().Add(time.Minute)
				first := make([]time.Time, fleet) // each host's first dial after the return
				var hosts sync.WaitGroup
				for i := range fleet {
					var dialed sync.Once
					a := recoveryTestCandidate("a", "a", Both)
					a.CanStart = true
					a.Opener = func(ctx context.Context, _ OpenRequest) ([]PipeIO, error) {
						if now := time.Now(); !now.Before(back) {
							dialed.Do(func() { first[i] = now })
						}
						select {
						case <-time.After(tc.answer):
						case <-ctx.Done():
						}
						return nil, errors.New("connection refused")
					}
					ctl := newRecoveryTestController(t, ControllerOptions{Domain: strconv.Itoa(i), ClockDomain: cfg.Runtime.ClockDomain,
						Cache: testCarrierCache(t, CarrierCacheOptions{ClockDomain: cfg.Runtime.ClockDomain}), Candidates: []Candidate{a}})
					hosts.Go(func() {
						for ctx.Err() == nil {
							_, _, _ = ctl.Open(ctx, cfg, SessionTarget{})
							time.Sleep(tc.host)
						}
					})
				}
				time.Sleep(time.Minute + 20*time.Second)
				cancel()
				hosts.Wait()
				synctest.Wait() // for the openers that were cancelled
				slices.SortFunc(first, time.Time.Compare)
				if first[0].IsZero() {
					t.Fatal("a host did not dial")
				}
				if spread := first[fleet*95/100].Sub(first[fleet*5/100]); spread < tc.atLeast {
					t.Errorf("nine tenths of the hosts dialed within %v", spread)
				}
				for i := fleet / 20; i < fleet; i++ {
					if d := first[i].Sub(first[i-fleet/20]); d < 10*time.Millisecond {
						t.Fatalf("%d hosts dialed within %v", fleet/20, d)
					}
				}
			})
		})
	}
}

// An Open's attempt draws the pause before the next one once: when its answer
// is overdue, when it fails or at its deadline, whichever comes first. The
// pause stays with the key if the cache has dropped the key's entry by then.
func TestOpenAttemptPausesOnce(t *testing.T) {
	failed := func(work keyReservation) {
		_ = work.cache.applyFeedback(work.cacheKey(), CacheFailed, CarrierObservation{}, cacheFeedback{attempt: work.attempt})
		work.release()
	}
	expired := func(work keyReservation) {
		work.release() // the deadline frees the key before the opener returns
		work.timedOut()
	}
	evicted := func(work keyReservation) {
		work.release()
		_ = work.cache.applyFeedback(rawKey("b"), CacheUsable, CarrierObservation{}, cacheFeedback{})
		work.timedOut()
	}
	for _, tc := range []struct {
		name    string
		overdue bool
		end     func(keyReservation)
	}{
		{"failed", false, failed},
		{"expired", false, expired},
		{"evicted", false, evicted},
		{"overdue, failed", true, failed},
		{"overdue, expired", true, expired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: bubbleMPConfig().Runtime.ClockDomain, MaxEntries: 1})
				key := rawKey("a")
				work, _, err := cache.admitChecked(key, AttemptBootstrap, nil, time.Time{}, nil)
				if err == nil {
					_, err = work.start(time.Now().Add(time.Minute), func() {})
				}
				if err != nil {
					t.Fatal(err)
				}
				drawn := func() time.Time {
					cache.mu.Lock()
					defer cache.mu.Unlock()
					if e := cache.m[key]; e != nil {
						return e.openPause.from
					}
					return time.Time{}
				}
				want := time.Now().Add(time.Minute)
				if tc.overdue {
					time.Sleep(30 * time.Second)
					work.markOverdue()
					want = time.Now()
				}
				time.Sleep(time.Until(work.attempt.began.Add(time.Minute)))
				tc.end(work)
				if got := drawn(); !got.Equal(want) {
					t.Errorf("pause drawn %v after the start, want %v", got.Sub(work.attempt.began), want.Sub(work.attempt.began))
				}
			})
		})
	}
}
