package zmux

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// A confirmed replacement that waits for Settle can drop with every other
// carrier. Its member is gone, so the batch can never commit: the controller
// must give it up and redial for recovery at once, not wait for the batch
// deadline.
func TestOutageEndsAPendingBatchWhoseMemberDropped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(cfg *Config) {
			cfg.MaxIdleTimeout = -1
			cfg.ResumeTimeout = time.Hour
			cfg.JoinTimeout = time.Minute
			cfg.StabilityPolicy.HoldFor = Set(time.Minute)
			cfg.Liveness.ProbeInterval = -1
			cfg.Liveness.KeepAlivePeriod = -1
		})
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		var dials atomic.Int32
		open := testMemberOpener(env)
		ctl, err := NewSessionController(ControllerOptions{Domain: "pending-outage", ClockDomain: env.client.clk.domain, Candidates: []Candidate{
			{ID: "repair", CacheKey: "repair", Attachments: testMemberSpec("", Both).Attachments, Kind: CarrierRaw,
				Open: func(ctx context.Context, req OpenRequest) ([]PipeIO, error) {
					dials.Add(1)
					return open(ctx, req)
				}},
		}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ctl.Close(); <-ctl.Done() })
		env.client.peek(func() { env.client.pipes[0].hc.io.Carrier = CarrierRaw })
		base, err := env.client.MemberOf(0)
		if err != nil {
			t.Fatal(err)
		}
		sc, err := ctl.Manage(env.client, SessionTarget{Revision: 1, Groups: []GroupTarget{{ID: "main",
			Quotas: []MemberQuota{{ID: "member", Count: 1, Directions: Both, Candidates: []TargetCandidate{{ID: "repair"}}}},
		}}, Replace: []ReplaceIntent{{ID: "replace", Members: []MemberID{base}}}}, ManageOptions{BootstrapCandidate: "repair"})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		v, err := sc.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		if dials.Load() != 1 || !errors.Is(v.Block, ErrChangePending) {
			t.Fatalf("replacement: %d dials, block %v", dials.Load(), v.Block)
		}
		abortAllPipes(env)
		// No clock advance: the recovery dial follows the outage directly.
		if dials.Load() != 2 {
			v, _ := sc.Snapshot()
			t.Fatalf("%d dials after the outage, block %v", dials.Load(), v.Block)
		}
	})
}

// The growth NPS reported: a split member, confirmed but not yet peer-attached
// on its send-only half, drops with every other carrier before it commits.
func TestOutageEndsAPendingGrowthWhoseMemberDropped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(cfg *Config) {
			cfg.MaxIdleTimeout = -1
			cfg.ResumeTimeout = time.Hour
			cfg.JoinTimeout = time.Minute
			cfg.Liveness.ProbeInterval = -1
			cfg.Liveness.KeepAlivePeriod = -1
		})
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		var dials atomic.Int32
		open := testMemberOpener(env)
		ctl, err := NewSessionController(ControllerOptions{Domain: "pending-growth", ClockDomain: env.client.clk.domain, Candidates: []Candidate{
			{ID: "repair", CacheKey: "repair", Attachments: testMemberSpec("", Both).Attachments, Kind: CarrierRaw, Open: open},
			{ID: "split", CacheKey: "split", Attachments: testMemberSpec("", Send, Receive).Attachments, Kind: CarrierRaw,
				Open: func(ctx context.Context, req OpenRequest) ([]PipeIO, error) {
					dials.Add(1)
					return open(ctx, req)
				}},
		}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ctl.Close(); <-ctl.Done() })
		env.client.peek(func() { env.client.pipes[0].hc.io.Carrier = CarrierRaw })
		sc, err := ctl.Manage(env.client, SessionTarget{Revision: 1, Groups: []GroupTarget{{ID: "main",
			Quotas: []MemberQuota{{ID: "member", Count: 2, Directions: Both, Candidates: []TargetCandidate{{ID: "split"}}}},
		}}}, ManageOptions{BootstrapCandidate: "repair"})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		v, err := sc.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		if dials.Load() != 1 || !errors.Is(v.Block, ErrChangePending) {
			t.Fatalf("growth: %d dials, block %v", dials.Load(), v.Block)
		}
		abortAllPipes(env)
		// No clock advance: the recovery dial follows the outage directly.
		if dials.Load() < 2 {
			v, _ := sc.Snapshot()
			t.Fatalf("%d dials after the outage, block %v", dials.Load(), v.Block)
		}
	})
}

// abortAllPipes aborts every client pipe and lets the session settle.
func abortAllPipes(env *mpEnv) {
	var ids []PipeID
	env.client.peek(func() {
		for id := range env.client.pipes {
			ids = append(ids, PipeID(id))
		}
	})
	for _, id := range ids {
		if p, ok := env.client.Pipe(id); ok {
			_ = p.Abort()
		}
	}
	synctest.Wait()
}
