package zmux

import (
	"context"
	"testing"
	"testing/synctest"
)

// A short group whose starts are all gated does not hold back another short
// group: the pass goes on to it at once instead of waiting for the gate. The
// rotation moves past a group only once its change began.
func TestControllerGatedGroupPassesToNextShortGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(c *Config) { c.Timeouts.MaxIdleTimeout = -1 })
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: env.client.clk.domain})
		if err := cache.update(CarrierCacheKey{Key: "a", Kind: CarrierByteStream}, CacheFailed, CarrierObservation{}); err != nil {
			t.Fatal(err)
		}
		if cache.Score("a", CarrierByteStream, "").CoolingUntil.IsZero() {
			t.Fatal("a is not cooling")
		}
		seen := make(chan CandidateID, 8)
		dial := testMemberOpener(env)
		opener := func(id CandidateID) CarrierOpener {
			return func(ctx context.Context, req OpenRequest) ([]PipeIO, error) {
				seen <- id
				return dial(ctx, req)
			}
		}
		candidate := func(id CandidateID) Candidate {
			return Candidate{ID: id, CacheKey: string(id), Kind: CarrierByteStream, CanStart: true,
				Layout: []AttachmentSpec{{Directions: Both}}, Opener: opener(id)}
		}
		ctl := newRecoveryTestController(t, ControllerOptions{Domain: t.Name(), ClockDomain: env.client.clk.domain, Cache: cache,
			Candidates: []Candidate{candidate("a"), candidate("b")}})
		quota := func(id CandidateID, count int) []MemberQuota {
			return []MemberQuota{{ID: "q", Count: count, Directions: Both, Candidates: []TargetCandidate{{ID: id}}}}
		}
		// ga comes first in the rotation and is cooling; gb is short too.
		target := SessionTarget{Revision: 1, Groups: []GroupTarget{{ID: "ga", Quotas: quota("a", 1)}, {ID: "gb", Quotas: quota("b", 2)}}}
		env.client.peek(func() { env.client.pipes.get(0).hc.io.Carrier = CarrierByteStream })
		sc, err := ctl.Manage(env.client, target, ManageOptions{Claims: []MemberClaim{{Candidate: "b", Pipes: []PipeID{0}}}})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		select {
		case id := <-seen:
			if id != "b" {
				t.Fatalf("opened %s, want b", id)
			}
		default:
			t.Fatal("the pass waited for the cooling group instead of starting gb")
		}
		synctest.Wait()
		if sc.lastGroup != "gb" {
			t.Fatalf("last group %q, want gb", sc.lastGroup)
		}

		// A change that fails to begin leaves the rotation where it was.
		var capacity CapacitySnapshot
		var p reconcilePlan
		other := GroupTarget{ID: "gz", Quotas: quota("b", 1)}
		env.client.peek(func() {
			capacity = env.client.capacityLocked()
			p = reconcilePlan{revision: sc.target.Revision, eligibility: sc.eligibility.stamp, group: &other, quota: &other.Quotas[0]}
		})
		capacity.PolicyRevision++
		picked, _, err := sc.pickGroup(p.revision, p)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sc.reconcile(capacity, picked); err == nil || firedAttempt(err) {
			t.Fatalf("reconcile with a stale policy: %v", err)
		}
		synctest.Wait()
		if sc.lastGroup != "gb" {
			t.Fatalf("last group %q after a change that did not begin, want gb", sc.lastGroup)
		}
	})
}
