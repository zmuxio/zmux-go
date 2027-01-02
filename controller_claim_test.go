package zmux

import (
	"context"
	"errors"
	"net"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go/internal/core"
)

// claimEnv is a real session whose host adds raw pipes itself, next to
// controllers that count every opener call.
type claimEnv struct {
	*mpEnv
	t     *testing.T
	clk   *timeshim.Fake
	cfg   *Config
	opens int  // written by openers, read after synctest.Wait
	fail  bool // set before Manage: every opener fails
}

func newClaimEnv(t *testing.T) *claimEnv {
	t.Helper()
	// Probes keep the evidence of stability current.
	return newClaimEnvProbing(t, Liveness{ProbeInterval: time.Second, KeepAlivePeriod: -1})
}

func newClaimEnvProbing(t *testing.T, liveness Liveness) *claimEnv {
	t.Helper()
	clk, client, server := fakeConfigs(func(c *Config) {
		c.Timeouts.MaxIdleTimeout = -1
		c.Scheduling.Liveness = liveness
		c.Multipath.StabilityPolicy.HoldFor = Set(time.Millisecond)
		c.Multipath.SteadyAttachments = 8
	})
	env := newMemMPEnv(t, client, server)
	cleanupFakeMPEnv(t, env, clk)
	env.client.locked(func() { env.client.pipes.get(0).hc.io.Carrier = CarrierByteStream })
	return &claimEnv{mpEnv: env, t: t, clk: clk, cfg: client}
}

func (e *claimEnv) add(o PipeOptions) PipeID {
	e.t.Helper()
	p, err := e.pipeDialer()(e.t.Context())
	if err != nil {
		e.t.Fatal(err)
	}
	p.Carrier = CarrierByteStream
	pipe, err := e.client.AddPipe(e.t.Context(), p, o)
	if err != nil {
		e.t.Fatal(err)
	}
	return pipe.ID()
}

func (e *claimEnv) candidate(id CandidateID, dirs ...Directions) Candidate {
	open := testMemberOpener(e.mpEnv)
	return Candidate{ID: id, CacheKey: string(id), Kind: CarrierByteStream, Layout: testMemberSpec(id, dirs...).Attachments,
		Opener: func(ctx context.Context, r OpenRequest) ([]PipeIO, error) {
			e.opens++
			if e.fail {
				return nil, errors.New("no carrier")
			}
			return open(ctx, r)
		}}
}

func (e *claimEnv) controller(name string, candidates ...Candidate) *SessionController {
	e.t.Helper()
	return newRecoveryTestController(e.t, ControllerOptions{Domain: e.t.Name() + name, ClockDomain: e.cfg.Runtime.ClockDomain, Candidates: candidates})
}

func (e *claimEnv) manage(ctl *SessionController, target SessionTarget, claims ...MemberClaim) *SessionControl {
	e.t.Helper()
	sc, err := ctl.Manage(e.client, target, ManageOptions{Claims: claims})
	if err != nil {
		e.t.Fatal(err)
	}
	return sc
}

func (e *claimEnv) hold(id PipeID, on bool) {
	e.t.Helper()
	p, ok := e.client.Pipe(id)
	if !ok {
		e.t.Fatalf("no pipe %d", id)
	}
	if err := p.Update(PipeUpdate{Hold: Set(on)}); err != nil {
		e.t.Fatal(err)
	}
}

// settle runs the session and its controller until nothing is due.
func (e *claimEnv) settle() { advanceClock(e.clk, time.Second) }

func (e *claimEnv) members() []MemberSnapshot {
	e.t.Helper()
	v, err := capacityOf(e.client)
	if err != nil {
		e.t.Fatal(err)
	}
	return v.Members
}

// serving lists the pipes of candidate id's members that do not drain.
func (e *claimEnv) serving(id CandidateID) []PipeID {
	var pipes []PipeID
	for _, m := range e.members() {
		if m.Candidate == id && !m.Draining {
			pipes = append(pipes, m.Pipes...)
		}
	}
	slices.Sort(pipes)
	return pipes
}

func (e *claimEnv) wantServing(id CandidateID, want ...PipeID) {
	e.t.Helper()
	if got := e.serving(id); !slices.Equal(got, want) {
		e.t.Fatalf("candidate %q serves on pipes %v, want %v: %+v", id, got, want, e.members())
	}
}

func (e *claimEnv) wantOpens(n int) {
	e.t.Helper()
	synctest.Wait()
	if e.opens != n {
		e.t.Fatalf("%d openers ran, want %d", e.opens, n)
	}
}

func claimTarget(revision uint64, count int, ids ...CandidateID) SessionTarget {
	q := MemberQuota{ID: "q", Count: count, Directions: Both}
	for _, id := range ids {
		q.Candidates = append(q.Candidates, TargetCandidate{ID: id})
	}
	return SessionTarget{Revision: revision, Groups: []GroupTarget{{ID: "g", Quotas: []MemberQuota{q}}}}
}

func claimOf(id CandidateID, pipes ...PipeID) MemberClaim {
	return MemberClaim{Candidate: id, Pipes: pipes}
}

func setClaimTarget(t *testing.T, sc *SessionControl, target SessionTarget) {
	t.Helper()
	if err := sc.SetTarget(target); err != nil {
		t.Fatal(err)
	}
}

func TestClaimAtBindingFillsQuota(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newClaimEnv(t)
		added := e.add(PipeOptions{})
		e.settle()
		sc := e.manage(e.controller("", e.candidate("x", Both)), claimTarget(1, 2, "x"), claimOf("x", 0), claimOf("x", added))
		e.settle()
		e.wantOpens(0)
		e.wantServing("x", 0, added)
		if v, err := sc.Snapshot(); err != nil || v.Unfilled != 0 {
			t.Fatalf("unfilled %d, %v (%v)", v.Unfilled, err, v.Block)
		}
		setClaimTarget(t, sc, claimTarget(2, 1, "x"))
		e.settle()
		e.wantServing("x", 0)
		e.wantOpens(0)
	})
}

func TestClaimAfterBinding(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newClaimEnv(t)
		e.settle()
		sc := e.manage(e.controller("", e.candidate("x", Both), e.candidate("y", Both)), claimTarget(1, 1, "x"), claimOf("x", 0))
		claimed, unclaimed := e.add(PipeOptions{}), e.add(PipeOptions{})
		e.settle()
		if err := sc.Claim(claimOf("y", claimed)); err != nil {
			t.Fatal(err)
		}
		member, err := e.client.Membership().MemberOf(claimed)
		if err != nil {
			t.Fatal(err)
		}
		e.client.peek(func() {
			key, ok := attributionKey(e.client.s.CandidateIdentity(core.MemberID(member)))
			f := sc.feedback[member]
			if !ok || key.Key != "y" || f == nil || f.key != key {
				t.Errorf("attribution %+v %v, feedback %+v", key, ok, f)
			}
		})
		// The target does not want y: the claim alone wakes the planner, which
		// drains it and leaves the unclaimed pipe alone.
		e.settle()
		e.wantServing("y")
		e.wantServing("x", 0)
		e.wantServing("", unclaimed)

		// The other pipe claimed for x fills the quota's second slot. Until the
		// target has one, an empty target keeps the claimed member.
		setClaimTarget(t, sc, SessionTarget{Revision: 2})
		if err := sc.Claim(claimOf("x", unclaimed)); err != nil {
			t.Fatal(err)
		}
		setClaimTarget(t, sc, claimTarget(3, 2, "x"))
		e.settle()
		e.wantServing("x", 0, unclaimed)
		e.wantOpens(0)
	})
}

func TestUnclaimedPipeStaysWithHost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newClaimEnv(t)
		added := e.add(PipeOptions{})
		e.settle()
		sc := e.manage(e.controller("", e.candidate("x", Both), e.candidate("y", Both)), claimTarget(1, 2, "x"), claimOf("x", 0))
		e.settle()
		e.wantOpens(1)
		setClaimTarget(t, sc, claimTarget(2, 1, "y"))
		e.settle()
		e.wantServing("x")
		e.wantServing("", added)
	})
}

// Upload and download pipes become one member, which keeps the lowest ID and
// the earliest join time and drains as a whole.
func TestClaimMergesPipesIntoOneMember(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newClaimEnv(t)
		up := e.add(PipeOptions{Direction: DirectionSendOnly})
		advanceClock(e.clk, time.Minute)
		down := e.add(PipeOptions{Direction: DirectionReceiveOnly})
		e.settle()
		before := e.members()
		cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: e.cfg.Runtime.ClockDomain})
		ctl := newRecoveryTestController(t, ControllerOptions{Domain: t.Name(), ClockDomain: e.cfg.Runtime.ClockDomain, Cache: cache,
			Candidates: []Candidate{e.candidate("x", Both), e.candidate("split", Receive, Send)}})
		sc := e.manage(ctl, SessionTarget{}, claimOf("x", 0))
		if err := sc.Claim(claimOf("split", down, up)); err != nil {
			t.Fatal(err)
		}
		after := e.members()
		if len(before) != 3 || len(after) != 2 {
			t.Fatalf("members %+v became %+v", before, after)
		}
		m := after[1]
		slices.Sort(m.Pipes)
		if m.ID != before[1].ID || !m.JoinedAt.Equal(before[1].JoinedAt) || !before[2].JoinedAt.After(m.JoinedAt) ||
			!slices.Equal(m.Pipes, []PipeID{up, down}) || m.Attachments != 2 || !m.Complete || m.Expected != Both || m.Stable != Both {
			t.Fatalf("merged member %+v, from %+v", m, before[1:])
		}
		e.settle()
		e.client.peek(func() {
			if len(sc.feedback) != 2 || sc.feedback[m.ID] == nil || sc.feedback[m.ID].expected != Both || !sc.feedback[m.ID].stable {
				t.Errorf("feedback %+v", sc.feedback)
			}
		})
		if s := cache.Score("split", CarrierByteStream, ""); s.CooldownLevel != 0 || !s.CoolingUntil.IsZero() {
			t.Fatalf("the retired ID counted as a failure: %+v", s)
		}
		setClaimTarget(t, sc, claimTarget(1, 1, "split"))
		e.settle()
		e.wantServing("split", up, down)
		setClaimTarget(t, sc, claimTarget(2, 1, "x"))
		// x drained with the first target, so x is opened before split drains.
		e.settle()
		e.wantServing("split")
		e.wantOpens(1)
	})
}

// A coverage loss of the second pipe reaches the merged member's feedback,
// and its fault is charged once to the claimed candidate.
func TestClaimedMemberReportsFault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newClaimEnv(t)
		up, down := e.add(PipeOptions{Direction: DirectionSendOnly}), e.add(PipeOptions{Direction: DirectionReceiveOnly})
		e.settle()
		ctl := e.controller("", e.candidate("x", Both), e.candidate("split", Send, Receive))
		sc := e.manage(ctl, SessionTarget{}, claimOf("x", 0), claimOf("split", up, down))
		advanceClock(e.clk, 2*time.Minute) // past the short-drop window
		id, err := e.client.Membership().MemberOf(up)
		if err != nil {
			t.Fatal(err)
		}
		e.client.locked(func() {
			e.client.s.PipeEnded(uint64(down), 0, false, false, net.ErrClosed, nil, e.client.clk.now())
		})
		e.client.peek(func() {
			if f := sc.feedback[id]; f == nil || f.stable || !f.failedRound {
				t.Errorf("feedback after the fault: %+v", f)
			}
		})
	})
}

func TestClaimHeldPipe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newClaimEnv(t)
		held := e.add(PipeOptions{Hold: true})
		e.settle()
		sc := e.manage(e.controller("", e.candidate("x", Both)), claimTarget(1, 2, "x"), claimOf("x", 0), claimOf("x", held))
		e.settle()
		e.wantOpens(0)
		e.wantServing("x", 0, held)
		m := e.members()[1]
		stable := func() (stable bool) {
			e.client.peek(func() { stable = sc.feedback[m.ID].stable })
			return stable
		}
		if !m.Complete || m.Held != 1 || stable() {
			t.Fatalf("held member %+v, stable %v", m, stable())
		}
		hold := func(on bool) {
			t.Helper()
			e.hold(held, on)
			e.settle()
			if stable() == on {
				t.Fatalf("hold %v left the feedback stable=%v", on, stable())
			}
		}
		hold(false)
		hold(true)
	})
}

// Feedback starts from the coverage at binding, so a hold right after it is
// an edge, also on a receive-only pipe.
func TestHoldAfterBindingEndsStableFeedback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, dirs := range []Directions{Both, Receive} {
			e := newClaimEnv(t)
			member := testMember(t, e.mpEnv, "x", dirs)
			e.client.locked(func() { e.client.s.ObserveStability(uint64(member.Pipes[0])) })
			e.settle()
			sc := e.manage(e.controller(dirs.String(), e.candidate("x", dirs)), SessionTarget{})
			stable := func() (stable bool) {
				e.client.peek(func() { stable = sc.feedback[member.Member].stable })
				return stable
			}
			if !stable() {
				t.Fatalf("%v: the member did not settle", dirs)
			}
			e.hold(member.Pipes[0], true)
			if stable() {
				t.Errorf("%v: a held member is still stable", dirs)
			}
		}
	})
}

func TestClaimRefusals(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newClaimEnv(t)
		pipe, other, draining := e.add(PipeOptions{}), e.add(PipeOptions{}), e.add(PipeOptions{})
		pair := testMember(t, e.mpEnv, "", Send, Receive).Pipes
		e.client.locked(func() {
			for _, id := range append(pair, draining) {
				e.client.pipes.get(uint64(id)).hc.io.Carrier = CarrierByteStream
			}
		})
		e.settle()
		kind, variant := e.candidate("kind", Both), e.candidate("variant", Both)
		kind.Kind, variant.Variant = CarrierQUIC, "v"
		ctl := e.controller("", e.candidate("x", Both), e.candidate("y", Both), e.candidate("split", Send, Receive),
			e.candidate("up", Send), e.candidate("triple", Both, Send, Receive), kind, variant)
		sc := e.manage(ctl, SessionTarget{}, claimOf("x", 0), claimOf("y", other))

		// The drain stays in progress: nothing runs until the clock moves.
		e.client.locked(func() {
			if err := e.client.s.DrainAttachments([]uint64{uint64(draining)}); err != nil {
				t.Error(err)
			}
			for _, tc := range []struct {
				name  string
				claim MemberClaim
				err   error
				text  string
			}{
				{"unregistered", claimOf("missing", pipe), ErrNoEligibleCandidate, "not registered"},
				{"no pipes", claimOf("x"), ErrInvalidConfig, "names no pipe"},
				{"repeated pipe", claimOf("x", pipe, pipe), ErrInvalidConfig, "claimed twice"},
				{"unknown pipe", claimOf("x", 1000), ErrUnknownMember, "no pipe"},
				{"kind", claimOf("kind", pipe), ErrInvalidConfig, "uses"},
				{"variant", claimOf("variant", pipe), ErrInvalidConfig, "uses"},
				{"layout count", claimOf("split", pipe), ErrInvalidConfig, "layout"},
				{"layout direction", claimOf("x", pair[0]), ErrInvalidConfig, "layout"},
				{"draining", claimOf("x", draining), ErrInvalidConfig, "confirmed and available"},
				{"other candidate", claimOf("x", other), ErrInvalidConfig, "already belongs"},
				{"part of a member", claimOf("up", pair[0]), ErrInvalidConfig, "only some pipes"},
				{"extended member", claimOf("triple", append([]PipeID{0}, pair...)...), ErrInvalidConfig, "already belongs"},
			} {
				before, seq := e.client.s.Members(nil), e.client.capacityLocked().Observed
				claims, err := ctl.validateClaimsLocked(e.client, nil, nil, []MemberClaim{tc.claim})
				if claims != nil || !errors.Is(err, tc.err) || !strings.Contains(err.Error(), tc.text) {
					t.Errorf("%s: %v, want %v (%s)", tc.name, err, tc.err, tc.text)
				}
				if after := e.client.capacityLocked().Observed; after != seq || len(e.client.s.Members(nil)) != len(before) {
					t.Errorf("%s changed the session", tc.name)
				}
			}
		})
		if err := sc.Claim(claimOf("missing", pipe)); !errors.Is(err, ErrNoEligibleCandidate) {
			t.Fatalf("claim: %v", err)
		}
		if err := sc.Claim(claimOf("x", pipe)); err != nil {
			t.Fatalf("the refusals left pipe %d unclaimable: %v", pipe, err)
		}
	})
}

// The pipe of an unfinished join is not claimable.
func TestClaimUnconfirmedPipe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newClaimEnv(t)
		e.settle()
		ctl := e.controller("", e.candidate("x", Both))
		sc := e.manage(ctl, SessionTarget{}, claimOf("x", 0))
		// The far end of this carrier never answers the join.
		near, far := net.Pipe()
		defer func() { _ = far.Close() }()
		p := NetPipe(near)
		p.Carrier = CarrierByteStream
		go func() { _, _ = e.client.AddPipe(t.Context(), p, PipeOptions{}) }()
		synctest.Wait()
		members := e.members()
		if len(members) != 2 || members[1].Complete {
			t.Fatalf("members %+v", members)
		}
		id := members[1].Pipes[0]
		if err := sc.Claim(claimOf("x", id)); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("claim of an unconfirmed pipe: %v", err)
		}
	})
}

func TestClaimPeerPipe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newClaimEnv(t)
		id := e.add(PipeOptions{})
		e.settle()
		e.server.locked(func() {
			for _, id := range []uint64{0, uint64(id)} {
				e.server.pipes.get(id).hc.io.Carrier = CarrierByteStream
			}
		})
		ctl := e.controller("", e.candidate("x", Both))
		if _, err := ctl.Manage(e.server, SessionTarget{}, ManageOptions{Claims: []MemberClaim{claimOf("x", 0), claimOf("x", id)}}); !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), "peer joined") {
			t.Fatalf("claim of the peer's pipe: %v", err)
		}
		if _, err := ctl.Manage(e.server, SessionTarget{}, ManageOptions{Claims: []MemberClaim{claimOf("x", 0)}}); err != nil {
			t.Fatalf("the accepting side could not claim the bootstrap: %v", err)
		}
	})
}

// A member that an unfinished change drains or added is not claimable; the
// drains of the binding being replaced do not count.
func TestClaimDuringCapacityChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newClaimEnv(t)
		pipe := e.add(PipeOptions{})
		e.settle()
		member := e.members()[1].ID
		slow := e.candidate("slow", Both)
		slow.Opener = func(ctx context.Context, _ OpenRequest) ([]PipeIO, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		x := e.candidate("x", Both)
		x.Opener = slow.Opener
		first, second := e.controller("1", x, slow), e.controller("2", e.candidate("x", Both))
		begin := func() *CapacityChange {
			t.Helper()
			v, err := capacityOf(e.client)
			if err != nil {
				t.Fatal(err)
			}
			tx, err := e.client.Membership().BeginChange(t.Context(), ChangeRequest{PolicyRevision: v.PolicyRevision, Observed: v.Observed,
				Add: []MemberSpec{testMemberSpec("", Both)}, Drain: []MemberID{member}, Timeout: time.Minute})
			if err != nil {
				t.Fatal(err)
			}
			return tx
		}
		tx := begin()
		if _, err := first.Manage(e.client, SessionTarget{}, ManageOptions{Claims: []MemberClaim{claimOf("x", pipe)}}); !errors.Is(err, ErrChangePending) {
			t.Fatalf("claim of a draining member: %v", err)
		}
		_ = tx.Cancel()
		sc := e.manage(first, SessionTarget{}, claimOf("x", 0))
		tx = begin()
		if err := sc.Claim(claimOf("x", pipe)); !errors.Is(err, ErrChangePending) {
			t.Fatalf("claim of a draining member: %v", err)
		}
		added := startTestMember(t, tx, testMemberOpener(e.mpEnv)).Pipes[0]
		e.client.locked(func() { e.client.pipes.get(uint64(added)).hc.io.Carrier = CarrierByteStream })
		if err := sc.Claim(claimOf("x", added)); !errors.Is(err, ErrChangePending) {
			t.Fatalf("claim of an uncommitted member: %v", err)
		}
		// The host's change outlives the binding, so a takeover is refused too.
		for _, id := range []PipeID{pipe, added} {
			if _, err := second.TakeOver(sc, SessionTarget{}, ManageOptions{Claims: []MemberClaim{claimOf("x", id)}}); !errors.Is(err, ErrChangePending) {
				t.Fatalf("takeover claiming pipe %d of a host change: %v", id, err)
			}
		}
		_ = tx.Cancel()

		// The binding's own change ends with it, and its drains with that.
		target := claimTarget(1, 2, "x", "slow")
		target.Replace = []ReplaceIntent{{ID: "r", Members: []MemberID{member}}}
		setClaimTarget(t, sc, target)
		synctest.Wait()
		if err := sc.Claim(claimOf("x", pipe)); !errors.Is(err, ErrChangePending) {
			t.Fatalf("claim of a member the controller replaces: %v", err)
		}
		taken, err := second.TakeOver(sc, SessionTarget{}, ManageOptions{Claims: []MemberClaim{claimOf("x", pipe)}})
		if err != nil {
			t.Fatal(err)
		}
		e.settle()
		e.wantServing("x", 0, pipe)
		// Repeating a claim in force changes nothing, so no change blocks it.
		tx = begin()
		if err := taken.Claim(claimOf("x", pipe)); err != nil {
			t.Fatalf("repeated claim of a draining member: %v", err)
		}
		_ = tx.Cancel()
	})
}

func TestClaimBatchIsAtomic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newClaimEnv(t)
		pipe := e.add(PipeOptions{})
		e.settle()
		ctl := e.controller("", e.candidate("x", Both))
		for _, claims := range [][]MemberClaim{
			{claimOf("x", 0), claimOf("x", 1000)},
			{claimOf("x", 0), claimOf("x", pipe), claimOf("x", 0)},
		} {
			sc, err := ctl.Manage(e.client, claimTarget(1, 2, "x"), ManageOptions{Claims: claims})
			if sc != nil || err == nil {
				t.Fatalf("bound with claims %+v", claims)
			}
			e.settle()
			e.wantServing("", 0, pipe)
			if v := ctl.Snapshot(); v.PendingOwners != 0 {
				t.Fatalf("a refused binding left a pending owner: %+v", v)
			}
		}
		e.manage(ctl, claimTarget(1, 2, "x"), claimOf("x", 0), claimOf("x", pipe))
		e.settle()
		e.wantServing("x", 0, pipe)
		e.wantOpens(0)
	})
}

func TestClaimAtTakeOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newClaimEnv(t)
		pipe := e.add(PipeOptions{})
		e.settle()
		first, second := e.controller("1", e.candidate("x", Both)), e.controller("2", e.candidate("x", Both), e.candidate("y", Both))
		old := e.manage(first, claimTarget(1, 1, "x"), claimOf("x", 0))
		e.settle()
		if _, err := second.TakeOver(old, claimTarget(1, 2, "x"), ManageOptions{Claims: []MemberClaim{claimOf("x", pipe), claimOf("y", 0)}}); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("takeover changing an attribution: %v", err)
		}
		e.wantServing("", pipe)
		setClaimTarget(t, old, claimTarget(2, 1, "x"))
		next, err := second.TakeOver(old, claimTarget(1, 2, "x"), ManageOptions{Claims: []MemberClaim{claimOf("x", 0), claimOf("x", pipe)}})
		if err != nil {
			t.Fatal(err)
		}
		e.settle()
		e.wantServing("x", 0, pipe)
		e.wantOpens(0)
		if err := old.Claim(claimOf("x", 0)); !errors.Is(err, ErrStaleBinding) {
			t.Fatalf("claim through the replaced handle: %v", err)
		}
		if err := next.Release(); err != nil {
			t.Fatal(err)
		}
		if err := next.Claim(claimOf("x", 0)); !errors.Is(err, ErrStaleBinding) {
			t.Fatalf("claim through the released handle: %v", err)
		}
		if err := (*SessionControl)(nil).Claim(claimOf("x", 0)); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("claim through no handle: %v", err)
		}
	})
}

func TestRepeatedClaimChangesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newClaimEnv(t)
		up, down := e.add(PipeOptions{Direction: DirectionSendOnly}), e.add(PipeOptions{Direction: DirectionReceiveOnly})
		e.settle()
		sc := e.manage(e.controller("", e.candidate("split", Send, Receive)), SessionTarget{}, claimOf("split", up, down))
		e.settle()
		var before, after uint64
		e.client.peek(func() { before = e.client.capacityLocked().Observed })
		f := sc.feedback[e.members()[1].ID]
		if err := sc.Claim(claimOf("split", down, up)); err != nil {
			t.Fatal(err)
		}
		e.client.peek(func() { after = e.client.capacityLocked().Observed })
		if after != before || len(e.members()) != 2 || sc.feedback[e.members()[1].ID] != f {
			t.Fatalf("a repeated claim changed the session: %d to %d, %+v", before, after, e.members())
		}
	})
}

// A claim leaves the attempt running for the same slot alone; the member it
// adds beyond the quota drains.
func TestClaimDuringAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newClaimEnv(t)
		pipe := e.add(PipeOptions{})
		e.settle()
		release := make(chan struct{})
		candidate := e.candidate("x", Both)
		open := candidate.Opener
		candidate.Opener = func(ctx context.Context, r OpenRequest) ([]PipeIO, error) {
			<-release
			return open(ctx, r)
		}
		sc := e.manage(e.controller("", candidate), claimTarget(1, 2, "x"), claimOf("x", 0))
		synctest.Wait()
		if err := sc.Claim(claimOf("x", pipe)); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if v, err := sc.Snapshot(); err != nil || len(v.Attempts) != 1 {
			t.Fatalf("the claim ended the attempt: %+v, %v", v.Attempts, err)
		}
		close(release)
		e.settle()
		e.wantOpens(1)
		e.wantServing("x", 0, pipe)
	})
}

// The claimed candidate's topology applies to every pipe of the member.
func TestClaimAppliesCandidateTopology(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newClaimEnv(t)
		up, down := e.add(PipeOptions{Direction: DirectionSendOnly}), e.add(PipeOptions{Direction: DirectionReceiveOnly})
		e.settle()
		e.client.locked(func() {
			policy := e.client.s.SessionPolicy()
			policy.Revision++
			policy.Topology = map[string]core.Directions{"split": core.DirectionReceive}
			if err := e.client.s.SetSessionPolicy(policy, false); err != nil {
				t.Error(err)
			}
		})
		sc := e.manage(e.controller("", e.candidate("split", Send, Receive)), SessionTarget{})
		if err := sc.Claim(claimOf("split", down, up)); err != nil {
			t.Fatal(err)
		}
		if m := e.members()[1]; m.Covered != Receive || m.Expected != Both {
			t.Fatalf("member of an excluded direction: %+v", m)
		}
	})
}

func TestMaintainThreeAfterCarrierLoss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newClaimEnv(t)
		left := e.add(PipeOptions{})
		carrier, err := e.dial(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		pipe, err := e.client.AddPipe(t.Context(), NetPipe(carrier), PipeOptions{})
		if err != nil {
			t.Fatal(err)
		}
		right := pipe.ID()
		e.settle()
		samples := make(chan float64, 1)
		samples <- 1
		domain := e.cfg.Runtime.ClockDomain
		cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: domain, OrdinarySamples: samples})
		ctl := newRecoveryTestController(t, ControllerOptions{Domain: t.Name(), ClockDomain: domain, Cache: cache, Candidates: []Candidate{e.candidate("x", Both)}})
		e.manage(ctl, claimTarget(1, 3, "x"), claimOf("x", 0), claimOf("x", left), claimOf("x", right))
		e.settle()
		e.wantServing("x", 0, left, right)
		if err := carrier.SetReadDeadline(time.Now()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if s := cache.Score("x", CarrierByteStream, ""); s.CooldownLevel != 1 || s.CoolingUntil.IsZero() {
			t.Fatalf("loss did not start cooldown: %+v", s)
		}
		advanceClock(e.clk, time.Second-time.Nanosecond)
		e.wantOpens(0)
		advanceClock(e.clk, time.Nanosecond)
		e.wantOpens(1)
		if got := e.serving("x"); len(got) != 3 || slices.Contains(got, right) {
			t.Fatalf("after replacement: %v", got)
		}
	})
}
