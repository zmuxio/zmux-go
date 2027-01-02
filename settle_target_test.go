package zmux

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

// Renewing a replacement's evidence while its batch waits for Settle keeps
// the batch under the new revision. The wait must withdraw the demand that
// SetTarget queued and park, not spin on arbitration signals.
func TestRenewedReplacementWaitsForSettle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(cfg *Config) {
			cfg.Timeouts.MaxIdleTimeout = -1
			cfg.Multipath.ResumeTimeout = time.Hour
		})
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		sc := installTestController(t, "settle", env, nil)
		base, err := env.client.Membership().MemberOf(0)
		if err != nil {
			t.Fatal(err)
		}
		target := func(revision uint64) SessionTarget {
			return SessionTarget{Revision: revision, Groups: []GroupTarget{{ID: "main",
				Quotas: []MemberQuota{{ID: "member", Count: 1, Directions: Both, Candidates: []TargetCandidate{{ID: "repair"}}}},
			}}, Replace: []ReplaceIntent{{ID: "replace", Members: []MemberID{base}}}}
		}
		if err := sc.SetTarget(target(1)); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		for revision := uint64(2); revision < 6; revision++ {
			if err := sc.SetTarget(target(revision)); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			v, err := sc.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			if !errors.Is(v.Block, ErrChangePending) || v.Reason != BlockStability || sc.ctl.Snapshot().PendingOwners != 0 {
				t.Fatalf("revision %d: block %v, pending owners %d", revision, v.Block, sc.ctl.Snapshot().PendingOwners)
			}
		}
	})
}

func TestReplacementBatchHeadroom(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		batch, headroom, want int
	}{
		{"default", 0, 2, 1},
		{"two", 2, 2, 2},
		{"clamped", 2, 1, 1},
		{"no_headroom", 2, 0, 0},
		{"half_group", 3, 3, 2},
		{"full_steady_one_headroom", 3, 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk, client, server := fakeConfigs(func(cfg *Config) {
					cfg.Timeouts.MaxIdleTimeout = -1
					cfg.Multipath.SteadyAttachments = 3
					cfg.Multipath.JoinHeadroom = &tc.headroom
				})
				env := newMemMPEnv(t, client, server)
				cleanupFakeMPEnv(t, env, clk)
				old := []MemberID{
					testMember(t, env, "repair", Both).Member,
					testMember(t, env, "repair", Both).Member,
				}
				sc := installTestController(t, "replacement-batch", env, nil)
				base, err := env.client.Membership().MemberOf(0)
				if err != nil {
					t.Fatal(err)
				}
				old = append(old, base)
				target := SessionTarget{Revision: 1, Groups: []GroupTarget{{
					ID: "pool", MaxReplaceBatch: tc.batch,
					Quotas: []MemberQuota{{ID: "service", Count: 3, Directions: Both, Candidates: []TargetCandidate{{ID: "repair"}}}},
				}}, Replace: []ReplaceIntent{{ID: "migrate", Members: old}}}
				if err := sc.SetTarget(target); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				view, err := sc.Snapshot()
				if err != nil {
					t.Fatal(err)
				}
				if got := view.Capacity.OwnAttachments; got != 3+tc.want {
					t.Fatalf("attachments = %d, want %d (block %v)", got, 3+tc.want, view.Block)
				}
				if tc.want == 0 && !errors.Is(view.Block, ErrNoJoinCapacity) {
					t.Fatalf("block = %v, want no_join_capacity", view.Block)
				}
			})
		})
	}
}

// A free steady slot admits a replacement without JoinHeadroom: the
// controller asks the same room function as the batch admission.
func TestReplacementUsesFreeSteadySlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(cfg *Config) {
			cfg.Timeouts.MaxIdleTimeout = -1
			cfg.Multipath.SteadyAttachments = 3
			cfg.Multipath.JoinHeadroom = new(0)
		})
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		old := testMember(t, env, "repair", Both).Member
		sc := installTestController(t, "replacement-free-slot", env, nil)
		target := SessionTarget{Revision: 1, Groups: []GroupTarget{{
			ID:     "pool",
			Quotas: []MemberQuota{{ID: "service", Count: 2, Directions: Both, Candidates: []TargetCandidate{{ID: "repair"}}}},
		}}, Replace: []ReplaceIntent{{ID: "migrate", Members: []MemberID{old}}}}
		if err := sc.SetTarget(target); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		view, err := sc.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		if got := view.Capacity.OwnAttachments; got != 3 || errors.Is(view.Block, ErrNoJoinCapacity) {
			t.Fatalf("attachments = %d, want 3 (block %v)", got, view.Block)
		}
	})
}

func TestSessionPolicyUpdatesStabilityHold(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(cfg *Config) {
			cfg.Timeouts.MaxIdleTimeout = -1
		})
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		member := testMember(t, env, "old", Both)
		p, _ := env.client.Pipe(member.Pipes[0])
		if err := p.Revalidate(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		advanceClock(clk, 5*time.Second-time.Microsecond)
		initial := p.Stats().Health
		if initial.Send.Settled {
			t.Fatal("settled before the default five seconds")
		}
		advanceClock(clk, time.Microsecond)
		first := p.Stats().Health
		if !first.Send.Settled {
			t.Fatal("did not settle at the default five seconds")
		}

		policy := client.Multipath.policy()
		policy.Revision = 1
		policy.StabilityPolicy.HoldFor = Set(time.Duration(0))
		if err := env.client.Membership().SetSessionPolicy(policy); err != nil {
			t.Fatal(err)
		}
		next := testMember(t, env, "new", Both)
		p, _ = env.client.Pipe(next.Pipes[0])
		env.client.locked(func() {
			if err := env.client.s.RevalidatePipe(uint64(next.Pipes[0]), env.client.clk.now()); err != nil {
				t.Error(err)
			}
			h, _ := env.client.s.PipeHealth(uint64(next.Pipes[0]))
			if h.Send.Settled {
				t.Error("zero hold settled before a round trip")
			}
		})
		synctest.Wait()
		h := p.Stats().Health
		if !h.Send.Settled || h.Send.Proof == PipeHealthProofNone {
			t.Fatalf("new policy did not settle with current proof: %+v", h.Send)
		}
	})
}
