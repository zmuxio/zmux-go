package zmux

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go/internal/core"
)

func rawKey(key string) CarrierCacheKey { return CarrierCacheKey{Key: key, Kind: CarrierRaw} }

// cacheState reads a key's admission and recovery state without creating
// its entry.
func cacheState(cache *CarrierCache, key CarrierCacheKey, c *Conn) (inFlight, demand, waiting bool) {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	e := cache.m[key]
	if e == nil {
		return false, false, false
	}
	_, demand = e.demands[c]
	for _, w := range e.waiters {
		waiting = waiting || w == c
	}
	return e.inFlight, demand, waiting
}

func TestRekeyCandidatesIsAtomic(t *testing.T) {
	domain := NewClockDomain(timeshim.NewFake(time.Unix(0, 0)))
	a, b := recoveryTestCandidate("a", "a", Send), recoveryTestCandidate("b", "b", Receive)
	ctl := newRecoveryTestController(t, ControllerOptions{Domain: t.Name(), ClockDomain: domain, Candidates: []Candidate{a, b}})
	before := ctl.candidates()
	for _, tc := range []struct {
		keys map[CandidateID]string
		want error
	}{
		{map[CandidateID]string{"a": "a2", "missing": "x"}, ErrNoEligibleCandidate},
		{map[CandidateID]string{"a": "a2", "b": ""}, ErrInvalidConfig},
	} {
		if err := ctl.RekeyCandidates(tc.keys); !errors.Is(err, tc.want) {
			t.Fatalf("%v: %v, want %v", tc.keys, err, tc.want)
		}
		if ctl.candidates() != before {
			t.Fatalf("%v changed the candidate table", tc.keys)
		}
	}
	if err := ctl.RekeyCandidates(map[CandidateID]string{"a": "a2"}); err != nil {
		t.Fatal(err)
	}
	after := ctl.candidates()
	if after.candidate("a").CacheKey != "a2" || after.candidate("b").CacheKey != "b" ||
		after.position("a") != 0 || after.position("b") != 1 || before.candidate("a").CacheKey != "a" {
		t.Fatalf("rekeyed table: %+v", after.list)
	}
	if after.recovery[rawKey("a2")] != Send || after.recovery[rawKey("a")] != 0 {
		t.Fatalf("recovery directions: %v", after.recovery)
	}
	if err := ctl.RekeyCandidates(map[CandidateID]string{"a": "a2"}); err != nil || ctl.candidates() != after {
		t.Fatalf("an unchanged key replaced the table: %v", err)
	}
}

// An attempt admitted before a rekey charges its result and releases its
// token on the old key; the member keeps the old key for its feedback and
// is not retired; the next attempt is admitted under the new key.
func TestRekeyKeepsMemberAndAttemptKeys(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(cfg *Config) { cfg.Timeouts.MaxIdleTimeout = -1 })
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: client.Runtime.ClockDomain})
		entered, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		dial := testMemberOpener(env)
		x := Candidate{ID: "x", CacheKey: "old", Kind: CarrierRaw, Layout: testMemberSpec("x", Both).Attachments,
			Opener: func(ctx context.Context, req OpenRequest) ([]PipeIO, error) {
				once.Do(func() { close(entered) })
				<-release
				return dial(ctx, req)
			}}
		ctl := newRecoveryTestController(t, ControllerOptions{Domain: t.Name(), ClockDomain: client.Runtime.ClockDomain, Cache: cache, Candidates: []Candidate{x}})
		sc, err := ctl.Manage(env.client, SessionTarget{Revision: 1, Groups: []GroupTarget{{ID: "g",
			Quotas: []MemberQuota{{ID: "q", Count: 1, Directions: Both, Candidates: []TargetCandidate{{ID: "x"}}}}}}}, ManageOptions{})
		if err != nil {
			t.Fatal(err)
		}
		<-entered
		if err := ctl.RekeyCandidates(map[CandidateID]string{"x": "new"}); err != nil {
			t.Fatal(err)
		}
		if old, _, _ := cacheState(cache, rawKey("old"), env.client); !old {
			t.Fatal("the admitted attempt lost its token on the old key")
		}
		if fresh, _, _ := cacheState(cache, rawKey("new"), env.client); fresh {
			t.Fatal("the new key holds the admitted attempt's token")
		}
		close(release)
		synctest.Wait()

		var member MemberID
		view, err := sc.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range view.Capacity.Members {
			if m.Candidate == "x" {
				member = m.ID
				if m.Draining {
					t.Fatal("rekey retired the member")
				}
			}
		}
		if member == 0 {
			t.Fatalf("no member confirmed: block %v", view.Block)
		}
		env.client.peek(func() {
			if key, _ := attributionKey(env.client.s.CandidateIdentity(core.MemberID(member))); key != rawKey("old") {
				t.Errorf("member attribution %+v", key)
			}
			if f := sc.feedback[member]; f == nil || f.key != rawKey("old") {
				t.Errorf("member feedback %+v", f)
			}
		})
		if old, _, _ := cacheState(cache, rawKey("old"), env.client); old {
			t.Fatal("the attempt's token was not released on the old key")
		}
		if cache.Score("old", CarrierRaw, "").SuccessWeight == 0 || cache.Score("new", CarrierRaw, "").Weight != 0 {
			t.Fatal("the attempt's result was not charged to the old key")
		}

		// The member's drop is charged to its own key.
		env.client.locked(func() {
			sc.observeMembersLocked([]core.MemberHealthChange{{ID: core.MemberID(member), At: env.client.clk.now(), Failed: true}})
		})
		if cache.Score("old", CarrierRaw, "").ShortDropWeight == 0 || cache.Score("new", CarrierRaw, "").ShortDropWeight != 0 {
			t.Fatal("the drop was not charged to the member's key")
		}
		// The next start is admitted under the candidate's new key.
		grown := SessionTarget{Revision: 2, Groups: []GroupTarget{{ID: "g",
			Quotas: []MemberQuota{{ID: "q", Count: 2, Directions: Both, Candidates: []TargetCandidate{{ID: "x"}}}}}}}
		if err := sc.SetTarget(grown); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		view, err = sc.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		var next MemberID
		for _, m := range view.Capacity.Members {
			if m.Candidate == "x" && m.ID != member {
				next = m.ID
			}
		}
		if next == 0 {
			t.Fatalf("no second member: block %v", view.Block)
		}
		env.client.peek(func() {
			if key, _ := attributionKey(env.client.s.CandidateIdentity(core.MemberID(next))); key != rawKey("new") {
				t.Errorf("second member attribution %+v", key)
			}
		})
		if cache.Score("new", CarrierRaw, "").SuccessWeight == 0 {
			t.Fatal("the second member was not admitted under the new key")
		}
	})
}

// A rekey withdraws the session's recovery demand from the old key and
// registers it on the new one.
func TestRekeyMovesRecoveryDemand(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(cfg *Config) {
			cfg.Timeouts.MaxIdleTimeout = -1
			cfg.Multipath.ResumeTimeout = time.Minute
		})
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		dropBootstrapSend(t, env)
		synctest.Wait()
		cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: client.Runtime.ClockDomain})
		out := recoveryTestCandidate("out", "k1", Send)
		ctl := newRecoveryTestController(t, ControllerOptions{Domain: t.Name(), ClockDomain: client.Runtime.ClockDomain, Cache: cache,
			Candidates: []Candidate{out}, DialAfter: map[CandidateID]time.Time{out.ID: clk.Now().Add(time.Hour)}})
		if _, err := ctl.Manage(env.client, SessionTarget{}, ManageOptions{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if _, demand, _ := cacheState(cache, rawKey("k1"), env.client); !demand {
			t.Fatal("no recovery demand before the rekey")
		}
		if err := ctl.RekeyCandidates(map[CandidateID]string{out.ID: "k2"}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if _, demand, waiting := cacheState(cache, rawKey("k1"), env.client); demand || waiting {
			t.Fatalf("old key keeps demand %v, waiter %v", demand, waiting)
		}
		if _, demand, _ := cacheState(cache, rawKey("k2"), env.client); !demand {
			t.Fatal("no recovery demand on the new key")
		}
	})
}

// A takeover by a controller registering the candidate under another key
// binds; the member keeps its key and feedback.
func TestTakeOverAcrossCacheKeys(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(c *Config) { c.Timeouts.MaxIdleTimeout = -1 })
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		old := installTestController(t, "current", env, nil)
		synctest.Wait()
		candidate := old.ctl.candidates().list[0]
		candidate.CacheKey = "different"
		ctl := newRecoveryTestController(t, ControllerOptions{Domain: "successor", ClockDomain: client.Runtime.ClockDomain, Cache: old.ctl.cache, Candidates: []Candidate{candidate}})
		next, err := ctl.TakeOver(old, SessionTarget{Revision: 1}, ManageOptions{})
		if err != nil {
			t.Fatal(err)
		}
		id, err := env.client.Membership().MemberOf(0)
		if err != nil {
			t.Fatal(err)
		}
		env.client.peek(func() {
			if key, _ := attributionKey(env.client.s.CandidateIdentity(core.MemberID(id))); key != rawKey("repair") {
				t.Errorf("attribution %+v", key)
			}
			if f := next.feedback[id]; f == nil || f.key != rawKey("repair") {
				t.Errorf("feedback %+v", f)
			}
		})
	})
}

// Concurrent rekeys and planning read one table per decision; run with -race.
func TestRekeyConcurrentWithPlanning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(cfg *Config) { cfg.Timeouts.MaxIdleTimeout = -1 })
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		ctl := newTestController(t, "rekey-race", env, nil)
		sc, err := ctl.Manage(env.client, SessionTarget{Revision: 1, Groups: []GroupTarget{{ID: "g",
			Quotas: []MemberQuota{{ID: "q", Count: 3, Directions: Both, Candidates: []TargetCandidate{{ID: "repair"}}}}}}}, ManageOptions{})
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			for i := range 64 {
				if err := ctl.RekeyCandidates(map[CandidateID]string{"repair": []string{"a", "b"}[i%2]}); err != nil {
					t.Error(err)
					return
				}
			}
		}()
		<-done
		synctest.Wait()
		view, err := sc.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		members := 0
		env.client.peek(func() {
			for _, m := range view.Capacity.Members {
				if m.Candidate != "repair" {
					continue
				}
				members++
				if key, ok := attributionKey(env.client.s.CandidateIdentity(core.MemberID(m.ID))); !ok || key.Key != "a" && key.Key != "b" && key.Key != "repair" {
					t.Errorf("member %d attribution %+v", m.ID, key)
				}
			}
		})
		if members != 3 {
			t.Fatalf("%d members, block %v", members, view.Block)
		}
	})
}
