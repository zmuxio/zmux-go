package zmux

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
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
	confirmedBatchOutage(t, false)
}

// A growth commits at its confirmation. Dropping its member with every other
// carrier leaves nothing to roll back: recovery redials at once and the
// growth's quota is refilled afterwards.
func TestOutageEndsAConfirmedGrowthWhoseMemberDropped(t *testing.T) {
	confirmedBatchOutage(t, true)
}

// confirmedBatchOutage runs the cross-language lock 5 scenario: the bootstrap
// member "base" and a confirmed Join of "c" (a growth with a split layout, or
// a replacement of base waiting for Settle) drop together. The same
// observables are asserted in zmux-rs tests/pending_outage.rs and zmux-java
// LocksAuditTest.
func confirmedBatchOutage(t *testing.T, growth bool) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(cfg *Config) {
			cfg.Timeouts.MaxIdleTimeout = -1
			cfg.Multipath.ResumeTimeout = time.Hour
			cfg.Timeouts.JoinTimeout = time.Minute
			cfg.Multipath.StabilityPolicy.HoldFor = Set(time.Hour)
			cfg.Scheduling.Liveness.ProbeInterval = -1
			cfg.Scheduling.Liveness.KeepAlivePeriod = -1
		})
		var mu sync.Mutex
		causes := map[AttemptID]AttemptCause{}
		type seen struct {
			text    string
			attempt AttemptID
		}
		var events []seen
		batches := map[uint64]int{}
		client.Hooks.Tracer = &Tracer{Event: func(_ SessionID, ev Event) {
			mu.Lock()
			defer mu.Unlock()
			if ev.Kind < EventTargetChanged || ev.Kind > EventRedialFinished {
				return
			}
			if _, ok := batches[ev.Batch]; !ok && ev.Batch != 0 {
				batches[ev.Batch] = len(batches) + 1
			}
			e := ev.Kind.String()
			if ev.Batch != 0 {
				e += fmt.Sprintf(" #%d", batches[ev.Batch])
			}
			var attempt AttemptID
			if ev.Kind == EventRedialCalled {
				attempt = ev.Attempt // its cause is resolved once the opener recorded it
			}
			if ev.Kind == EventRedialFinished {
				e += " " + string(ev.Outcome)
			}
			events = append(events, seen{e, attempt})
		}}
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		open := testMemberOpener(env)
		record := func(ctx context.Context, req OpenRequest) ([]PipeIO, error) {
			mu.Lock()
			causes[req.Attempt] = req.Cause
			mu.Unlock()
			return open(ctx, req)
		}
		layout := testMemberSpec("", Both).Attachments
		if growth {
			layout = testMemberSpec("", Send, Receive).Attachments
		}
		ctl, err := NewSessionController(ControllerOptions{Domain: "pending-outage", ClockDomain: env.client.clk.domain, Candidates: []Candidate{
			// base ranks behind c, so recovery redials c whatever evidence scores them.
			{ID: "base", CacheKey: "base", Layout: testMemberSpec("", Both).Attachments, Kind: CarrierByteStream, Tier: 1, Opener: record},
			{ID: "c", CacheKey: "c", Layout: layout, Kind: CarrierByteStream, Opener: record},
		}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ctl.Close(); <-ctl.Done() })
		env.client.peek(func() { env.client.pipes.get(0).hc.io.Carrier = CarrierByteStream })
		base, err := env.client.Membership().MemberOf(0)
		if err != nil {
			t.Fatal(err)
		}
		quota := func(id QuotaID, candidate CandidateID) MemberQuota {
			return MemberQuota{ID: id, Count: 1, Directions: Both, Candidates: []TargetCandidate{{ID: candidate}}}
		}
		target := SessionTarget{Revision: 1, Groups: []GroupTarget{{ID: "main", Quotas: []MemberQuota{quota("member", "c")}}}}
		if growth {
			target.Groups[0].Quotas = []MemberQuota{quota("base", "base"), quota("member", "c")}
		} else {
			target.Replace = []ReplaceIntent{{ID: "replace", Members: []MemberID{base}}}
		}
		sc, err := ctl.Manage(env.client, target, ManageOptions{Claims: []MemberClaim{{Candidate: "base", Pipes: []PipeID{0}}}})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		check := func(stage string, block error, members, own int, want []string) {
			t.Helper()
			v, err := sc.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			c := v.Capacity
			blocked := v.Block == nil
			if block != nil {
				blocked = errors.Is(v.Block, block)
			}
			if !blocked || len(v.Attempts) != 0 || len(c.Members) != members || c.OwnAttachments != own || c.Reserved != 0 || c.PendingPeerJoins != 0 || c.Covered != Both {
				t.Fatalf("%s: block %v, attempts %v, unfilled %d, %d members, %d own, %d reserved, %d pending peer joins, covered %v",
					stage, v.Block, v.Attempts, v.Unfilled, len(c.Members), c.OwnAttachments, c.Reserved, c.PendingPeerJoins, c.Covered)
			}
			mu.Lock()
			defer mu.Unlock()
			var got []string
			for _, e := range events {
				if e.attempt != 0 {
					e.text += " " + string(causes[e.attempt])
				}
				got = append(got, e.text)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("%s: events %q, want %q", stage, got, want)
			}
			events = nil
		}
		if growth {
			check("confirmed", nil, 2, 3, []string{"TargetChanged", "BatchReserved #1", "RedialCalled #1 growth", "RedialFinished #1 confirmed"})
		} else {
			check("confirmed", ErrChangePending, 2, 2, []string{"TargetChanged", "BatchReserved #1", "RedialCalled #1 replace", "RedialFinished #1 confirmed"})
		}
		outage := clk.Now()
		abortAllPipes(env)
		// No clock advance: the recovery dial follows the outage directly.
		if !clk.Now().Equal(outage) {
			t.Fatalf("the clock moved by %v", clk.Now().Sub(outage))
		}
		if growth {
			check("recovered", nil, 2, 3, []string{"BatchReserved #2", "RedialCalled #2 recovery", "RedialFinished #2 confirmed",
				"BatchReserved #3", "RedialCalled #3 growth", "RedialFinished #3 confirmed"})
		} else {
			check("recovered", nil, 1, 1, []string{"BatchRolledBack #1", "BatchReserved #2", "RedialCalled #2 recovery", "RedialFinished #2 confirmed"})
		}
		// Recovery came from c, a growth refill from base.
		want := []CandidateID{"c"}
		if growth {
			want = append(want, "base")
		}
		var got []CandidateID
		v, _ := sc.Snapshot()
		for _, m := range v.Capacity.Members {
			got = append(got, m.Candidate)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("members %v, want %v", got, want)
		}
	})
}

// The growth NPS reported: a split member, confirmed but not yet peer-attached
// on its send-only half, drops with every other carrier before it commits.
func TestOutageEndsAPendingGrowthWhoseMemberDropped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(cfg *Config) {
			cfg.Timeouts.MaxIdleTimeout = -1
			cfg.Multipath.ResumeTimeout = time.Hour
			cfg.Timeouts.JoinTimeout = time.Minute
			cfg.Scheduling.Liveness.ProbeInterval = -1
			cfg.Scheduling.Liveness.KeepAlivePeriod = -1
		})
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		var dials atomic.Int32
		open := testMemberOpener(env)
		ctl, err := NewSessionController(ControllerOptions{Domain: "pending-growth", ClockDomain: env.client.clk.domain, Candidates: []Candidate{
			{ID: "repair", CacheKey: "repair", Layout: testMemberSpec("", Both).Attachments, Kind: CarrierByteStream, Opener: open},
			{ID: "split", CacheKey: "split", Layout: testMemberSpec("", Send, Receive).Attachments, Kind: CarrierByteStream,
				Opener: func(ctx context.Context, req OpenRequest) ([]PipeIO, error) {
					dials.Add(1)
					return open(ctx, req)
				}},
		}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ctl.Close(); <-ctl.Done() })
		env.client.peek(func() { env.client.pipes.get(0).hc.io.Carrier = CarrierByteStream })
		sc, err := ctl.Manage(env.client, SessionTarget{Revision: 1, Groups: []GroupTarget{{ID: "main",
			Quotas: []MemberQuota{{ID: "member", Count: 2, Directions: Both, Candidates: []TargetCandidate{{ID: "split"}}}},
		}}}, ManageOptions{Claims: []MemberClaim{{Candidate: "repair", Pipes: []PipeID{0}}}})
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

// abortAllPipes aborts every client pipe in one session commit, so the
// controller observes the whole outage at once and never an intermediate
// state, and lets the session settle.
func abortAllPipes(env *mpEnv) {
	env.client.locked(func() {
		for id := range env.client.pipes.all {
			_ = env.client.s.RemovePipe(id, false)
		}
	})
	synctest.Wait()
}
