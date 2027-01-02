package zmux

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

// A ReplaceIntent the binding carried out is reported done and no longer
// takes part in staleness checks: its evidence (here a reference that no
// longer matches anything) cannot make the binding's later retirements
// stale, and the host does not have to submit the target again.
func TestReplaceIntentDoneStopsBlocking(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(cfg *Config) {
			cfg.Timeouts.MaxIdleTimeout = -1
			cfg.Multipath.ResumeTimeout = time.Hour
		})
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		sc := installTestController(t, "replace", env, nil)
		base, err := env.client.Membership().MemberOf(0)
		if err != nil {
			t.Fatal(err)
		}
		target := SessionTarget{Revision: 1, Groups: []GroupTarget{{ID: "main",
			Quotas: []MemberQuota{{ID: "member", Count: 1, Directions: Both, Candidates: []TargetCandidate{{ID: "repair"}}}},
		}}, Replace: []ReplaceIntent{{ID: "replace", Members: []MemberID{base}}}}
		if err := sc.SetTarget(target); err != nil {
			t.Fatal(err)
		}
		state := func() ReplacementState {
			t.Helper()
			v, err := sc.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			if len(v.Replacements) != 1 || v.Replacements[0].Member != base || v.Replacements[0].Intent != "replace" {
				t.Fatalf("replacements %+v", v.Replacements)
			}
			return v.Replacements[0]
		}
		if s := state(); s.State != ReplacementPending {
			t.Fatalf("before the replacement: %+v", s)
		}
		for range 120 {
			advanceClock(clk, time.Second)
			if state().State != ReplacementPending {
				break
			}
		}
		if s := state(); s.State != ReplacementDone || s.Reason != "retired" {
			t.Fatalf("after the replacement: %+v", s)
		}
		// Evidence that no longer matches anything is not checked any more.
		stale := target
		stale.Replace = []ReplaceIntent{{ID: "replace", Members: []MemberID{base}, Observations: []QualityReference{{binding: &evidenceBinding{member: base}}}}}
		var check error
		env.client.locked(func() { check = sc.checkQualityLocked(stale, false) })
		if check != nil {
			t.Fatalf("a satisfied intent's evidence: %v", check)
		}
		v, err := sc.Snapshot()
		if err != nil {
			t.Fatalf("snapshot: %v", err)
		}
		if len(v.Capacity.Members) == 0 {
			t.Fatalf("members %v", v.Capacity.Members)
		}
		live := v.Capacity.Members[0].ID
		pending := stale
		pending.Replace = []ReplaceIntent{{ID: "other", Members: []MemberID{live}, Observations: []QualityReference{{binding: &evidenceBinding{member: live}}}}}
		env.client.locked(func() { check = sc.checkQualityLocked(pending, false) })
		if !errors.Is(check, ErrStaleDecision) {
			t.Fatalf("an unsatisfied intent's stale evidence: %v", check)
		}
	})
}

// avoidRig manages env with candidates "repair" and "spare", counting each
// one's opens.
func avoidRig(t *testing.T, env *mpEnv, ids ...CandidateID) (*SessionControl, map[CandidateID]*int) {
	t.Helper()
	opens := map[CandidateID]*int{}
	var cands []Candidate
	for _, id := range ids {
		n := new(int)
		opens[id] = n
		open := testMemberOpener(env)
		cands = append(cands, Candidate{ID: id, CacheKey: string(id), Layout: testMemberSpec("", Both).Attachments, Kind: CarrierByteStream,
			Opener: func(ctx context.Context, r OpenRequest) ([]PipeIO, error) { *n++; return open(ctx, r) }})
	}
	ctl, err := NewSessionController(ControllerOptions{Domain: "avoid", ClockDomain: env.client.clk.domain, Candidates: cands})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ctl.Close(); <-ctl.Done() })
	env.client.peek(func() { env.client.pipes.get(0).hc.io.Carrier = CarrierByteStream })
	sc, err := ctl.Manage(env.client, SessionTarget{}, ManageOptions{Claims: []MemberClaim{{Candidate: ids[0], Pipes: []PipeID{0}}}})
	if err != nil {
		t.Fatal(err)
	}
	return sc, opens
}

func replacementOf(t *testing.T, sc *SessionControl) ReplacementState {
	t.Helper()
	v, err := sc.Snapshot()
	if err != nil {
		t.Fatalf("snapshot: %v", err)
		return ReplacementState{}
	}
	if len(v.Replacements) != 1 {
		t.Fatalf("want one replacement, got %+v", v.Replacements)
	}
	return v.Replacements[0]
}

// A replacement skips a candidate its intent avoids, and uses it again
// once the avoidance expired.
func TestReplaceIntentAvoidsCandidate(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cands []CandidateID
		until time.Duration // 0: while the intent is pending
	}{
		{"skipped", []CandidateID{"repair", "spare"}, 0},
		{"expires", []CandidateID{"repair"}, 10 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk, client, server := fakeConfigs(func(cfg *Config) {
					cfg.Timeouts.MaxIdleTimeout = -1
					cfg.Multipath.ResumeTimeout = time.Hour
				})
				env := newMemMPEnv(t, client, server)
				cleanupFakeMPEnv(t, env, clk)
				sc, opens := avoidRig(t, env, tc.cands...)
				base, err := env.client.Membership().MemberOf(0)
				if err != nil {
					t.Fatal(err)
				}
				var refs []TargetCandidate
				for _, id := range tc.cands {
					refs = append(refs, TargetCandidate{ID: id})
				}
				avoid := CandidateAvoidance{Candidate: "repair"}
				if tc.until != 0 {
					avoid.Until = clk.Now().Add(tc.until)
				}
				target := SessionTarget{Revision: 1, Groups: []GroupTarget{{ID: "main",
					Quotas: []MemberQuota{{ID: "member", Count: 1, Directions: Both, Candidates: refs}},
				}}, Replace: []ReplaceIntent{{ID: "replace", Members: []MemberID{base}, Avoid: []CandidateAvoidance{avoid}}}}
				if err := sc.SetTarget(target); err != nil {
					t.Fatal(err)
				}
				if tc.until != 0 {
					advanceClock(clk, tc.until-time.Second)
					if *opens["repair"] != 0 || replacementOf(t, sc).State != ReplacementPending {
						t.Fatalf("avoided candidate opened %d times, %+v", *opens["repair"], replacementOf(t, sc))
					}
				}
				for range 120 {
					advanceClock(clk, time.Second)
					if replacementOf(t, sc).State != ReplacementPending {
						break
					}
				}
				if s := replacementOf(t, sc); s.State != ReplacementDone {
					t.Fatalf("replacement %+v", s)
				}
				if tc.until == 0 && (*opens["repair"] != 0 || *opens["spare"] == 0) {
					t.Fatalf("opens repair %d spare %d", *opens["repair"], *opens["spare"])
				}
				if tc.until != 0 && *opens["repair"] == 0 {
					t.Fatal("the candidate stayed avoided after expiry")
				}
			})
		})
	}
}
