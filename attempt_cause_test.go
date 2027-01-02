package zmux

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

type causeRecord struct {
	cause      AttemptCause
	stage      OpenStage
	credential CarrierCredential
}

// causeOpener records each request's cause and stage, then dials the
// environment, or fails with fail.
func causeOpener(e *mpEnv, seen chan<- causeRecord, fail error) CarrierOpener {
	dial := testMemberOpener(e)
	return func(ctx context.Context, req OpenRequest) ([]PipeIO, error) {
		seen <- causeRecord{req.Cause, req.Stage, req.Credential}
		if fail != nil {
			return nil, fail
		}
		return dial(ctx, req)
	}
}

func wantCause(t *testing.T, seen <-chan causeRecord, cause AttemptCause, stage OpenStage, credential CarrierCredential) {
	t.Helper()
	synctest.Wait()
	select {
	case r := <-seen:
		if r.cause != cause || r.stage != stage || r.credential != credential {
			t.Fatalf("opener saw %+v, want %s/%v", r, cause, stage)
		}
	default:
		t.Fatalf("no %s request", cause)
	}
}

// TestOpenRequestCausePerPath checks the cause each start path hands to
// the opener (audit item 4).
func TestOpenRequestCausePerPath(t *testing.T) {
	setup := func(t *testing.T, edit func(*Config)) *mpEnv {
		t.Helper()
		clk, client, server := fakeConfigs(func(c *Config) {
			c.Timeouts.MaxIdleTimeout = -1
			if edit != nil {
				edit(c)
			}
		})
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		return env
	}
	controller := func(t *testing.T, env *mpEnv, cache *CarrierCache, open CarrierOpener) *SessionController {
		t.Helper()
		return newRecoveryTestController(t, ControllerOptions{Domain: t.Name(), ClockDomain: env.client.clk.domain, Cache: cache,
			Candidates: []Candidate{{ID: "c", CacheKey: "c", Kind: CarrierByteStream, CanStart: true, Layout: []AttachmentSpec{{Directions: Both}}, Opener: open}}})
	}
	manage := func(t *testing.T, ctl *SessionController, env *mpEnv, target SessionTarget) *SessionControl {
		t.Helper()
		env.client.peek(func() { env.client.pipes.get(0).hc.io.Carrier = CarrierByteStream })
		sc, err := ctl.Manage(env.client, target, ManageOptions{Claims: []MemberClaim{{Candidate: "c", Pipes: []PipeID{0}}}})
		if err != nil {
			t.Fatal(err)
		}
		return sc
	}
	cred := new(entryProbe)
	grow := SessionTarget{Credential: cred, Revision: 1, Groups: []GroupTarget{{ID: "g", Quotas: []MemberQuota{{ID: "q", Count: 2, Directions: Both, Candidates: []TargetCandidate{{ID: "c"}}}}}}}

	t.Run("bootstrap", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			env := setup(t, nil)
			seen := make(chan causeRecord, 4)
			ctl := controller(t, env, nil, causeOpener(env, seen, nil))
			c, _, err := ctl.Open(t.Context(), &Config{Runtime: RuntimeConfig{ClockDomain: env.client.clk.domain}, Multipath: MultipathConfig{PipeAuth: mpConfig().Multipath.PipeAuth}}, SessionTarget{Credential: cred})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { c.Abort(0, ""); synctest.Wait() }()
			wantCause(t, seen, AttemptBootstrap, OpenBootstrap, cred)
		})
	})
	t.Run("growth", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			env := setup(t, nil)
			cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: env.client.clk.domain})
			seen := make(chan causeRecord, 4)
			ctl := controller(t, env, cache, causeOpener(env, seen, errors.New("refused")))
			manage(t, ctl, env, grow)
			wantCause(t, seen, AttemptGrowth, OpenJoin, cred)
			if adv := cache.Score("c", CarrierByteStream, "").Recovery.Advances; adv != 0 {
				t.Fatalf("a growth failure advanced recovery %d times", adv)
			}
		})
	})
	t.Run("recovery", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			env := setup(t, func(c *Config) { c.Multipath.ResumeTimeout = time.Minute })
			dropBootstrapSend(t, env)
			synctest.Wait()
			seen := make(chan causeRecord, 4)
			ctl := controller(t, env, nil, causeOpener(env, seen, nil))
			if _, err := ctl.Manage(env.client, SessionTarget{Credential: cred}, ManageOptions{}); err != nil {
				t.Fatal(err)
			}
			wantCause(t, seen, AttemptRecovery, OpenJoin, cred)
		})
	})
	t.Run("replace", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			env := setup(t, nil)
			seen := make(chan causeRecord, 4)
			ctl := controller(t, env, nil, causeOpener(env, seen, nil))
			target := SessionTarget{Credential: cred, Revision: 1, Groups: []GroupTarget{{ID: "g", Quotas: []MemberQuota{{ID: "q", Count: 1, Directions: Both, Candidates: []TargetCandidate{{ID: "c"}}}}}}}
			sc := manage(t, ctl, env, target)
			synctest.Wait()
			old, err := env.client.Membership().MemberOf(0)
			if err != nil {
				t.Fatal(err)
			}
			target.Revision++
			target.Replace = []ReplaceIntent{{ID: "rotate", Members: []MemberID{old}}}
			if err := sc.SetTarget(target); err != nil {
				t.Fatal(err)
			}
			wantCause(t, seen, AttemptReplace, OpenJoin, cred)
		})
	})
	t.Run("manual", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			env := setup(t, nil)
			seen := make(chan causeRecord, 4)
			v, err := capacityOf(env.client)
			if err != nil {
				t.Fatal(err)
			}
			tx, err := env.client.Membership().BeginChange(t.Context(), ChangeRequest{PolicyRevision: v.PolicyRevision, Observed: v.Observed, Credential: cred, Add: []MemberSpec{testMemberSpec("", Both)}})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Cancel() }()
			a, err := tx.StartMember(0, causeOpener(env, seen, nil))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := a.Wait(t.Context()); err != nil {
				t.Fatal(err)
			}
			wantCause(t, seen, AttemptManual, OpenJoin, cred)
			if a.Snapshot().Cause != AttemptManual {
				t.Fatalf("snapshot %+v", a.Snapshot())
			}
			_, _ = tx.Commit()
		})
	})
}

func TestConcurrentPinID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(c *Config) { c.Timeouts.MaxIdleTimeout = -1 })
		e := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, e, clk)
		st, err := e.client.TryOpenBi()
		if err != nil {
			t.Fatal(err)
		}
		before := e.client.Stats().Streams.OpenedLocally
		if _, ok := st.ID(); ok {
			t.Fatal("ID pinned by query")
		}
		ids := make(chan StreamID, 2)
		for range 2 {
			go func() {
				id, err := st.PinID()
				if err != nil {
					t.Error(err)
				}
				ids <- id
			}()
		}
		a, b := <-ids, <-ids
		if id, ok := st.ID(); !ok || id != a || a != b || e.client.Stats().Streams.OpenedLocally != before+1 {
			t.Fatalf("pin IDs %v %v query %v %v", a, b, id, ok)
		}
		if err := st.Flush(); err != nil {
			t.Fatal(err)
		}
		peer, err := e.server.AcceptBi(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if id, ok := peer.ID(); !ok || id != a {
			t.Fatalf("peer ID %v %v", id, ok)
		}
	})
}
