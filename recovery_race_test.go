package zmux

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go/internal/israce"
)

// A session without pipes dials its equal paths at once, so the time without
// one is that of the path that works, whichever ranks first. A standby and a
// lower tier start once the others had their time.
func TestRecoveryDialsPathsTogether(t *testing.T) {
	const answer = 50 * time.Millisecond
	for _, tc := range []struct {
		name string
		set  func(*Candidate)
		want time.Duration
	}{
		{"equal", func(*Candidate) {}, answer},
		{"standby", func(c *Candidate) { c.Standby = true }, controllerStagger + answer},
		{"tier", func(c *Candidate) { c.Tier = 1 }, controllerStagger + answer},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				domain := bubbleMPConfig().Runtime.ClockDomain
				e := recoveryRaceSession(t, domain)
				a, b := recoveryTestCandidate("a", "a", Both), recoveryTestCandidate("b", "b", Both)
				a.Opener = func(ctx context.Context, _ OpenRequest) ([]PipeIO, error) {
					<-ctx.Done()
					return nil, ctx.Err()
				}
				b.Opener = func(ctx context.Context, r OpenRequest) ([]PipeIO, error) {
					time.Sleep(answer)
					return testMemberOpener(e)(ctx, r)
				}
				tc.set(&b)
				recoveryRaceControl(t, e, domain, nil, a, b)
				dropPipes(e)
				if took := waitPipe(t, e.client, 20*time.Second); took < tc.want || took > tc.want+10*time.Millisecond {
					t.Errorf("a pipe after %v, want %v", took, tc.want)
				}
			})
		})
	}
}

// Sessions that share two paths and lose their pipes together have them side
// by side: one that dials already leaves the other path to those that wait.
func TestRecoveryRaceYieldsPaths(t *testing.T) {
	const sessions, answer = 12, 100 * time.Millisecond
	synctest.Test(t, func(t *testing.T) {
		domain := bubbleMPConfig().Runtime.ClockDomain
		cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: domain})
		var envs []*mpEnv
		for range sessions {
			e := recoveryRaceSession(t, domain)
			open := func(ctx context.Context, r OpenRequest) ([]PipeIO, error) {
				select {
				case <-time.After(answer):
					return testMemberOpener(e)(ctx, r)
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			a, b := recoveryTestCandidate("a", "a", Both), recoveryTestCandidate("b", "b", Both)
			a.Opener, b.Opener = open, open
			recoveryRaceControl(t, e, domain, cache, a, b)
			envs = append(envs, e)
		}
		start := time.Now()
		for _, e := range envs {
			for _, p := range e.server.Pipes() {
				_ = p.Abort()
			}
		}
		synctest.Wait()
		for _, e := range envs {
			waitPipe(t, e.client, time.Minute)
		}
		// Two at a time, and one turn more for the first session's second dial.
		if took := time.Since(start); took > (sessions/2+1)*answer+50*time.Millisecond {
			t.Errorf("%d sessions back after %v", sessions, took)
		}
	})
}

// Hosts that lose the same peer at once dial it again at different times,
// also with two paths each.
func TestRecoverySpreadsFleet(t *testing.T) {
	if israce.On {
		t.Skip("statistics over many hosts: runs without the race detector")
	}
	const fleet, outage = 500, 20 * time.Second
	synctest.Test(t, func(t *testing.T) {
		domain := bubbleMPConfig().Runtime.ClockDomain
		got := make(chan int, 1<<16)
		start := time.Now()
		var back atomic.Bool
		first := make([][2]atomic.Int64, fleet)
		for i := range fleet {
			e := recoveryRaceSession(t, domain)
			var paths []Candidate
			for p := range 2 {
				c := recoveryTestCandidate(CandidateID(strconv.Itoa(p)), strconv.Itoa(p), Both)
				c.Opener = func(context.Context, OpenRequest) ([]PipeIO, error) {
					got <- p
					if back.Load() {
						first[i][p].CompareAndSwap(0, int64(time.Since(start)))
					}
					return nil, errors.New("connection refused")
				}
				paths = append(paths, c)
			}
			recoveryRaceControl(t, e, domain, nil, paths...)
			t.Cleanup(func() { e.client.Abort(0, ""); e.server.Abort(0, "") })
			for _, p := range e.server.Pipes() {
				_ = p.Abort()
			}
		}
		time.Sleep(outage)
		back.Store(true)
		before := len(got)
		time.Sleep(time.Minute)
		for p := range 2 {
			var at []time.Duration
			for i := range first {
				if d := first[i][p].Load(); d != 0 {
					at = append(at, time.Duration(d))
				}
			}
			slices.Sort(at)
			if len(at) < fleet*9/10 {
				t.Fatalf("path %d: %d of %d hosts dialed", p, len(at), fleet)
			}
			for i := fleet / 10; i < len(at); i++ {
				if d := at[i] - at[i-fleet/10]; d < 50*time.Millisecond {
					t.Fatalf("path %d: %d hosts dialed within %v", p, fleet/10, d)
				}
			}
		}
		t.Logf("%d dials in %v", before, outage)
	})
}

func recoveryRaceSession(t *testing.T, domain *ClockDomain) *mpEnv {
	t.Helper()
	cc, sc := bubbleMPConfig(), bubbleMPConfig()
	cc.Multipath.ResumeTimeout, sc.Multipath.ResumeTimeout = 2*time.Minute, 2*time.Minute
	cc.Runtime.ClockDomain, sc.Runtime.ClockDomain = domain, domain
	return newMemMPEnv(t, cc, sc)
}

// recoveryRaceControl manages e's client with candidates, whose state cache
// holds if it is not nil.
func recoveryRaceControl(t *testing.T, e *mpEnv, domain *ClockDomain, cache *CarrierCache, candidates ...Candidate) {
	t.Helper()
	if cache == nil {
		cache = testCarrierCache(t, CarrierCacheOptions{ClockDomain: domain})
	}
	ctl := newRecoveryTestController(t, ControllerOptions{Domain: fmt.Sprintf("%p", e), ClockDomain: domain, Cache: cache, Candidates: candidates})
	if _, err := ctl.Manage(e.client, SessionTarget{}, ManageOptions{}); err != nil {
		t.Fatal(err)
	}
}

// A reconnection takes back the wait its own failures drew, not one that
// another failure drew after a reset with the same numbers.
func TestRetractionKeepsLaterRound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newOutageRig(t, 1, 1)
		r.disconnect()
		r.fail(r.b)
		first := r.score(r.b).Recovery
		r.cache.ResetCooldown(r.b.CacheKey, r.b.Kind, r.b.Variant)
		r.cache.advanceRecovery(candKey(r.b.CacheKey, r.b), r.env.client.clk.source().Now(), nil)
		second := r.score(r.b).Recovery
		if first.Nominal != second.Nominal || first.Sampled != second.Sampled || first.Advances != second.Advances {
			t.Fatalf("the rounds differ: %+v, %+v", first, second)
		}
		r.env.client.locked(r.sc.connectivityLocked)
		if got := r.score(r.b).Recovery; got != second {
			t.Fatalf("the later wait became %+v, want %+v", got, second)
		}
	})
}

// A snapshot of a cache with longer waits is imported, and its wait ends after
// this cache's own longest.
func TestImportShortensCooldown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cache := testCarrierCache(t, CarrierCacheOptions{Backoff: Backoff{Min: 30 * time.Second, Max: 30 * time.Minute, Jitter: Set(0.2), JitterUp: Set(0.2)}})
		at := time.Now().UTC().Format(time.RFC3339)
		const longest = 36 * time.Minute
		snapshot := fmt.Sprintf(`{"exported_at":%q,"entries":[{"key":"k","kind":%q,"variant":"","cooling":{"at":%q,"age_ns":0,"nominal_ms":1800000,"remaining_ms":%d}}]}`,
			at, CarrierByteStream, at, longest.Milliseconds()+1)
		if err := cache.Import([]byte(snapshot)); err != nil {
			t.Fatal(err)
		}
		if left := time.Until(cache.Score("k", CarrierByteStream, "").CoolingUntil); left != longest {
			t.Errorf("%v left, want %v", left, longest)
		}
	})
}
