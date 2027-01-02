package zmux

import (
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
)

func TestQuotaRolesManaged(t *testing.T) {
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
		ctl, err := NewSessionController(ControllerOptions{Domain: t.Name(), ClockDomain: cc.Runtime.ClockDomain, Cache: cache, Candidates: candidates})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = ctl.Close(); synctest.Wait() }()
		env.client.locked(func() { env.client.pipes.get(0).hc.io.Carrier = CarrierByteStream })
		advanceClock(clk, time.Second)
		target := func(revision uint64, percent int) SessionTarget {
			return SessionTarget{Revision: revision, Groups: []GroupTarget{{ID: "g", Quotas: []MemberQuota{{ID: "q", Count: 3,
				Directions: Both, Candidates: []TargetCandidate{{ID: "x"}, {ID: "y"}}, PrimaryPercent: percent}}}}}
		}
		invalid := SessionTarget{Revision: 1, Groups: []GroupTarget{{ID: "g", Quotas: []MemberQuota{{ID: "q",
			Count: 1, Directions: Both, Candidates: []TargetCandidate{{ID: "x"}}, PrimaryPercent: 101}}}}}
		if _, err := ctl.Manage(env.client, invalid, ManageOptions{Claims: []MemberClaim{{Candidate: "x", Pipes: []PipeID{0}}}}); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("percent 101: %v", err)
		}
		sc, err := ctl.Manage(env.client, target(1, 67), ManageOptions{Claims: []MemberClaim{{Candidate: "x", Pipes: []PipeID{0}}}})
		if err != nil {
			t.Fatal(err)
		}
		check := func(primaries int) {
			t.Helper()
			advanceClock(clk, time.Second)
			snap, err := sc.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			if len(snap.Capacity.Members) != 3 || len(snap.Roles) != 1 && primaries < 3 {
				t.Fatalf("members %+v roles %+v", snap.Capacity.Members, snap.Roles)
			}
			standby := 0
			env.client.peek(func() {
				for _, m := range snap.Capacity.Members {
					for _, id := range m.Pipes {
						var pi core.PipeSnapshot
						env.client.s.PipeReadings(uint64(id), env.client.clk.now(), &pi)
						if pi.Standby != pi.ReceiveStandby {
							t.Errorf("pipe %d directions disagree: %+v", id, pi)
						}
						if pi.Standby {
							standby++
						}
					}
				}
			})
			if standby != 3-primaries {
				t.Fatalf("standby pipes %d, want %d (roles %+v)", standby, 3-primaries, snap.Roles)
			}
			if len(snap.Roles) == 1 && (len(snap.Roles[0].Primary) != primaries || len(snap.Roles[0].Standby) != 3-primaries) {
				t.Fatalf("roles %+v, want %d primaries", snap.Roles, primaries)
			}
		}
		check(2)
		// Applying the same roles notifies nothing; a flip notifies a
		// capacity change.
		synctest.Wait()
		changed := env.client.Membership().Changed()
		snap, err := sc.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		var target0 SessionTarget
		env.client.peek(func() { target0 = sc.target })
		slot := targetSlot{group: &target0.Groups[0], quota: &target0.Groups[0].Quotas[0]}
		var prefs []matchedPreference
		for _, m := range snap.Capacity.Members {
			prefs = append(prefs, matchedPreference{slot: slot, member: m, standby: slices.Contains(snap.Roles[0].Standby, m.ID)})
		}
		sc.applyPreferences(target0.Revision, prefs)
		select {
		case <-changed:
			t.Fatal("unchanged roles notified a capacity change")
		default:
		}
		prefs[0].standby = !prefs[0].standby
		sc.applyPreferences(target0.Revision, prefs)
		select {
		case <-changed:
		default:
			t.Fatal("a role flip did not notify a capacity change")
		}
		check(2) // the binding restores the ratio
		if err := sc.SetTarget(target(2, 34)); err != nil {
			t.Fatal(err)
		}
		check(1)
		if err := sc.SetTarget(target(3, 0)); err != nil {
			t.Fatal(err)
		}
		check(3)
	})
}
