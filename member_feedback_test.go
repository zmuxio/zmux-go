package zmux

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
)

func newTestController(t *testing.T, name string, env *mpEnv, cache *CarrierCache) *SessionController {
	t.Helper()
	opts := ControllerOptions{Domain: name, ClockDomain: env.client.clk.domain, Candidates: []Candidate{
		{ID: "repair", CacheKey: "repair", Layout: testMemberSpec("", Both).Attachments, Kind: CarrierByteStream, Opener: testMemberOpener(env)},
	}, Cache: cache}
	ctl, err := NewSessionController(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ctl.Close(); <-ctl.Done() })
	return ctl
}

func installTestController(t *testing.T, name string, env *mpEnv, cache *CarrierCache) *SessionControl {
	t.Helper()
	ctl := newTestController(t, name, env, cache)
	// The Join environment supplies the scripted carrier kind at handoff.
	env.client.peek(func() { env.client.pipes.get(0).hc.io.Carrier = CarrierByteStream })
	sc, err := ctl.Manage(env.client, SessionTarget{}, ManageOptions{Claims: []MemberClaim{{Candidate: "repair", Pipes: []PipeID{0}}}})
	if err != nil {
		t.Fatal(err)
	}
	// Bootstrap ACKs can still publish RTT and minimum RTT after Manage.
	// Finish those reads before the caller supplies its own observations.
	synctest.Wait()
	return sc
}

func TestQualityWithdrawalIsFieldSpecific(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(cfg *Config) { cfg.Timeouts.MaxIdleTimeout = -1 })
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		sc := installTestController(t, "withdraw", env, nil)
		id, err := env.client.Membership().MemberOf(0)
		if err != nil {
			t.Fatal(err)
		}
		c := env.client
		advanceClock(clk, 25*time.Millisecond) // the longest wait for the bootstrap acknowledgements
		// Base needs a round trip of the empty pipe. The bootstrap records may
		// have overlapped.
		if p, ok := c.Pipe(0); !ok || p.Revalidate() != nil {
			t.Fatal("cannot probe the first pipe")
		}
		synctest.Wait()
		advanceClock(clk, 25*time.Millisecond)
		now := c.clk.now()
		c.locked(func() {
			c.s.RecordMinimumRTT(0, core.Millisecond, now, 0)
			c.s.RecordProtocolRTT(0, 2*core.Millisecond, now, 0)
		})
		rtt := pipeStatsOf(t, c, 0).RTT
		smoothed, ok := rtt.Smoothed.Reference()
		base, found := rtt.Base.Reference()
		if !ok || !found {
			t.Fatalf("missing initial estimates: %+v", rtt)
		}
		c.locked(func() {
			c.s.WithdrawMeasurement(0, core.CurrentRTTEvidence)
			c.s.RecordProtocolRTT(0, 3*core.Millisecond, now, 0)
		})
		for _, tc := range []struct {
			ref  QualityReference
			want error
		}{{smoothed, ErrStaleDecision}, {base, nil}} {
			target := SessionTarget{Replace: []ReplaceIntent{{Members: []MemberID{id}, Observations: []QualityReference{tc.ref}}}}
			c.peek(func() { err = sc.checkQualityLocked(target, true) })
			if !errors.Is(err, tc.want) {
				t.Errorf("field %v: %v, want %v", tc.ref.field, err, tc.want)
			}
		}
		// A new target or policy leaves the measurement as it was.
		if err := sc.SetTarget(SessionTarget{Revision: 1}); err != nil {
			t.Fatal(err)
		}
		policy := c.Membership().SessionPolicy()
		policy.Revision++
		if err := c.Membership().SetSessionPolicy(policy); err != nil {
			t.Fatal(err)
		}
		if err := sc.SetTarget(SessionTarget{Revision: 2, Replace: []ReplaceIntent{{ID: "r", Members: []MemberID{id}, Observations: []QualityReference{base}}}}); err != nil {
			t.Errorf("after a new target and policy: %v", err)
		}
		if until := base.Until(); !until.After(c.clk.wall(c.clk.now())) || !(QualityReference{}).Until().IsZero() {
			t.Errorf("valid until %v", until)
		}
		// The error names the one reference that is at fault.
		target := SessionTarget{Replace: []ReplaceIntent{{Members: []MemberID{id}}, {Members: []MemberID{id}, Observations: []QualityReference{base, smoothed}}}}
		c.peek(func() { err = sc.checkQualityLocked(target, true) })
		if stale, ok := errors.AsType[*StaleReferenceError](err); !ok || stale.Reference != smoothed || stale.Field != "Replace[1].Observations[1]" {
			t.Errorf("stale reference: %v", err)
		}
	})
}

func TestSurvivalKeepsOriginalWindowAcrossTakeover(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newClaimEnv(t)
		e.settle()
		cache := func(window time.Duration) *CarrierCache {
			return testCarrierCache(t, CarrierCacheOptions{ClockDomain: e.cfg.Runtime.ClockDomain, DropWindow: window})
		}
		old := installTestController(t, "previous", e.mpEnv, cache(10*time.Second))
		next := cache(time.Second)
		advanceClock(e.clk, 2*time.Second)
		if err := next.update(CarrierCacheKey{Key: "repair", Kind: CarrierByteStream}, CacheFailed, CarrierObservation{}); err != nil {
			t.Fatal(err)
		}
		ctl := newTestController(t, "next", e.mpEnv, next)
		if _, err := ctl.TakeOver(old, SessionTarget{}, ManageOptions{}); err != nil {
			t.Fatal(err)
		}
		advanceClock(e.clk, 8*time.Second)
		if score := next.Score("repair", CarrierByteStream, ""); score.SurvivalWeight == 0 || score.CooldownLevel != 1 {
			t.Fatalf("pre-fault member: %+v", score)
		}
	})
}
