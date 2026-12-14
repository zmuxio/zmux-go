package zmux

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

type causeRecord struct {
	cause AttemptCause
	stage OpenStage
}

// causeOpener records each request's cause and stage, then dials the
// environment, or fails with fail.
func causeOpener(e *mpEnv, seen chan<- causeRecord, fail error) CarrierOpener {
	dial := testMemberOpener(e)
	return func(ctx context.Context, req OpenRequest) ([]PipeIO, error) {
		seen <- causeRecord{req.Cause, req.Stage}
		if fail != nil {
			return nil, fail
		}
		return dial(ctx, req)
	}
}

func wantCause(t *testing.T, seen <-chan causeRecord, cause AttemptCause, stage OpenStage) {
	t.Helper()
	synctest.Wait()
	select {
	case r := <-seen:
		if r.cause != cause || r.stage != stage {
			t.Fatalf("opener saw %+v, want %s/%v", r, cause, stage)
		}
	default:
		t.Fatalf("no %s request", cause)
	}
}

// TestOpenRequestCausePerPath checks the cause each start path hands to
// the opener (audit item 4).
func TestOpenRequestCausePerPath(t *testing.T) {
	setup := func(t *testing.T, edit func(*Config)) (*mpEnv, func(time.Duration)) {
		t.Helper()
		clk, client, server := fakeConfigs(func(c *Config) {
			c.MaxIdleTimeout = -1
			if edit != nil {
				edit(c)
			}
		})
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		return env, func(d time.Duration) { advanceClock(clk, d) }
	}
	controller := func(t *testing.T, env *mpEnv, cache *CarrierCache, open CarrierOpener) *SessionController {
		t.Helper()
		return newRecoveryTestController(t, ControllerOptions{Domain: t.Name(), ClockDomain: env.client.clk.domain, Cache: cache,
			Candidates: []Candidate{{ID: "c", CacheKey: "c", Kind: CarrierRaw, CanStart: true, Attachments: []AttachmentSpec{{Directions: Both}}, Open: open}}})
	}
	manage := func(t *testing.T, ctl *SessionController, env *mpEnv, target SessionTarget) *SessionControl {
		t.Helper()
		env.client.peek(func() { env.client.pipes.get(0).hc.io.Carrier = CarrierRaw })
		sc, err := ctl.Manage(env.client, target, ManageOptions{BootstrapCandidate: "c"})
		if err != nil {
			t.Fatal(err)
		}
		return sc
	}
	grow := SessionTarget{Revision: 1, Groups: []GroupTarget{{ID: "g", Quotas: []MemberQuota{{ID: "q", Count: 2, Directions: Both, Candidates: []TargetCandidate{{ID: "c"}}}}}}}

	t.Run("bootstrap", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			env, _ := setup(t, nil)
			seen := make(chan causeRecord, 4)
			ctl := controller(t, env, nil, causeOpener(env, seen, nil))
			c, _, err := ctl.Open(t.Context(), &Config{ClockDomain: env.client.clk.domain, PipeAuth: mpConfig().PipeAuth}, SessionTarget{})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { c.Abort(0, ""); synctest.Wait() }()
			wantCause(t, seen, AttemptBootstrap, OpenBootstrap)
		})
	})
	t.Run("growth", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			env, _ := setup(t, nil)
			cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: env.client.clk.domain})
			seen := make(chan causeRecord, 4)
			ctl := controller(t, env, cache, causeOpener(env, seen, errors.New("refused")))
			manage(t, ctl, env, grow)
			wantCause(t, seen, AttemptGrowth, OpenJoin)
			if adv := cache.Score("c", CarrierRaw, "").Recovery.Advances; adv != 0 {
				t.Fatalf("a growth failure advanced recovery %d times", adv)
			}
		})
	})
	t.Run("recovery", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			env, _ := setup(t, func(c *Config) { c.ResumeTimeout = time.Minute })
			dropBootstrapSend(t, env)
			synctest.Wait()
			seen := make(chan causeRecord, 4)
			ctl := controller(t, env, nil, causeOpener(env, seen, nil))
			if _, err := ctl.Manage(env.client, SessionTarget{}); err != nil {
				t.Fatal(err)
			}
			wantCause(t, seen, AttemptRecovery, OpenJoin)
		})
	})
	t.Run("replace", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			env, _ := setup(t, nil)
			seen := make(chan causeRecord, 4)
			ctl := controller(t, env, nil, causeOpener(env, seen, nil))
			target := SessionTarget{Revision: 1, Groups: []GroupTarget{{ID: "g", Quotas: []MemberQuota{{ID: "q", Count: 1, Directions: Both, Candidates: []TargetCandidate{{ID: "c"}}}}}}}
			sc := manage(t, ctl, env, target)
			synctest.Wait()
			old, err := env.client.MemberOf(0)
			if err != nil {
				t.Fatal(err)
			}
			target.Revision++
			target.Replace = []ReplaceIntent{{ID: "rotate", Members: []MemberID{old}}}
			if err := sc.SetTarget(target); err != nil {
				t.Fatal(err)
			}
			wantCause(t, seen, AttemptReplace, OpenJoin)
		})
	})
	t.Run("manual", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			env, _ := setup(t, nil)
			seen := make(chan causeRecord, 4)
			tx := testChange(t, env.client, []MemberSpec{testMemberSpec("", Both)})
			a, err := tx.StartMember(0, causeOpener(env, seen, nil))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := a.Wait(t.Context()); err != nil {
				t.Fatal(err)
			}
			wantCause(t, seen, AttemptManual, OpenJoin)
			if a.Snapshot().Cause != AttemptManual {
				t.Fatalf("snapshot %+v", a.Snapshot())
			}
			_, _ = tx.Commit()
		})
	})
}
