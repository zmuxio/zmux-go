package zmux

import (
	"net"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// newQuietEnv is a claimEnv where nothing probes an idle pipe on its own: a
// move that waits for a member to settle has to ask for the evidence.
func newQuietEnv(t *testing.T) *claimEnv {
	t.Helper()
	return newClaimEnvProbing(t, quietLiveness)
}

var quietLiveness = Liveness{ProbeInterval: -1, KeepAlivePeriod: -1, StandbyProbe: -1, DeadTimeout: -1}

// wantUnsettled checks that waiting alone settles none of the pipes.
func (e *claimEnv) wantUnsettled(pipes ...PipeID) {
	e.t.Helper()
	advanceClock(e.clk, time.Hour)
	for _, m := range e.members() {
		for _, id := range m.Pipes {
			if slices.Contains(pipes, id) && m.Stable != 0 {
				e.t.Fatalf("pipe %d settled without a request: %+v", id, m)
			}
		}
	}
}

// muteConn takes writes without delivering them once muted.
type muteConn struct {
	net.Conn
	muted *atomic.Bool
}

func (c muteConn) Write(b []byte) (int, error) {
	if c.muted.Load() {
		return len(b), nil
	}
	return c.Conn.Write(b)
}

// addMutable adds a pipe that delivers nothing more once muted.
func (e *claimEnv) addMutable(muted *atomic.Bool) *Pipe {
	e.t.Helper()
	nc, err := e.dial(e.t.Context())
	if err != nil {
		e.t.Fatal(err)
	}
	io := NetPipe(muteConn{nc, muted})
	io.Carrier = CarrierByteStream
	p, err := e.client.AddPipe(e.t.Context(), io, PipeOptions{})
	if err != nil {
		e.t.Fatal(err)
	}
	return p
}

func affinityTarget(count int, hold time.Duration, ids ...CandidateID) SessionTarget {
	target := claimTarget(1, count, ids...)
	target.Groups[0].Quotas[0].Affinity = QuotaAffinity{Enabled: true, ReturnHold: hold}
	return target
}

func TestReturnAsksForEvidenceOfTheAnchor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newQuietEnv(t)
		e.wantUnsettled(0)
		e.manage(e.controller("", e.candidate("x", Both), e.candidate("y", Both)),
			affinityTarget(1, time.Minute, "x", "y"), claimOf("y", 0))
		e.settle()
		e.wantOpens(1)
		if got := e.serving("x"); len(got) != 1 || len(e.serving("y")) != 0 {
			t.Fatalf("no return to x: %+v", e.members())
		}
	})
}

// A kept member settles the anchor; the return does not wait for the member
// it replaces, which can never settle here.
func TestReturnReplacesAnUnsettledMember(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newQuietEnv(t)
		var muted atomic.Bool
		added := e.addMutable(&muted).ID()
		e.wantUnsettled(0, added)
		muted.Store(true)
		e.client.locked(func() { e.client.s.ObserveStability(0) })
		e.settle()
		kept := claimOf("y", 0)
		kept.Keep = true
		e.manage(e.controller("", e.candidate("x", Both), e.candidate("y", Both)),
			affinityTarget(2, time.Minute, "x", "y"), kept, claimOf("y", added))
		e.wantOpens(1)
		e.settle()
		e.wantServing("y", 0)
		if len(e.serving("x")) != 1 {
			t.Fatalf("no return to x: %+v", e.members())
		}
	})
}

func TestMixedMemberReplacementAsksForEvidenceOfTheAnchor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newQuietEnv(t)
		foreign := e.add(PipeOptions{})
		e.wantUnsettled(0, foreign)
		e.manage(e.controller("", e.candidate("x", Both), e.candidate("y", Both)),
			affinityTarget(2, -1, "x", "y"), claimOf("y", 0), claimOf("x", foreign))
		e.settle()
		e.wantOpens(1)
		if got := e.serving("y"); len(got) != 2 || len(e.serving("x")) != 0 {
			t.Fatalf("the member off the anchor stayed: %+v", e.members())
		}
	})
}

// A due return goes before a mixed member, which then moves only once.
func TestReturnGoesBeforeMixedMember(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newQuietEnv(t)
		foreign := e.add(PipeOptions{})
		e.wantUnsettled(0, foreign)
		e.manage(e.controller("", e.candidate("x", Both), e.candidate("y", Both), e.candidate("z", Both)),
			affinityTarget(2, time.Minute, "x", "y", "z"), claimOf("y", 0), claimOf("z", foreign))
		e.settle()
		e.wantOpens(2)
		if got := e.serving("x"); len(got) != 2 {
			t.Fatalf("not all members returned to x: %+v", e.members())
		}
	})
}

// upgradeController ranks x over y by score.
func (e *claimEnv) upgradeController() *SessionController {
	e.t.Helper()
	cache := testCarrierCache(e.t, CarrierCacheOptions{ClockDomain: e.cfg.Runtime.ClockDomain})
	for range 3 {
		if err := cache.update(CarrierCacheKey{Key: "x", Kind: CarrierByteStream}, CacheUsable, CarrierObservation{}); err != nil {
			e.t.Fatal(err)
		}
	}
	return newRecoveryTestController(e.t, ControllerOptions{Domain: e.t.Name(), ClockDomain: e.cfg.Runtime.ClockDomain,
		Cache: cache, Choice: ChoiceD160, Candidates: []Candidate{e.candidate("y", Both), e.candidate("x", Both)}})
}

func TestUpgradeAsksForEvidenceOfTheMember(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newQuietEnv(t)
		e.wantUnsettled(0)
		e.manage(e.upgradeController(), claimTarget(1, 1, "x", "y"), claimOf("y", 0))
		e.settle()
		e.wantOpens(1)
		if got := e.serving("x"); len(got) != 1 || len(e.serving("y")) != 0 {
			t.Fatalf("no upgrade to x: %+v", e.members())
		}
	})
}

func TestPrimaryRoleAsksForEvidenceOfTheStandby(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newQuietEnv(t)
		better := e.add(PipeOptions{})
		e.wantUnsettled(0, better)
		target := func(revision uint64, count int) SessionTarget {
			target := claimTarget(revision, count, "x", "y")
			target.Groups[0].Quotas[0].PrimaryPercent = 50
			return target
		}
		sc := e.manage(e.controller("", e.candidate("x", Both), e.candidate("y", Both)), target(1, 1), claimOf("y", 0))
		synctest.Wait()
		// y is primary. An empty target drains neither until there are two.
		setClaimTarget(t, sc, SessionTarget{Revision: 2})
		if err := sc.Claim(claimOf("x", better)); err != nil {
			t.Fatal(err)
		}
		setClaimTarget(t, sc, target(3, 2))
		e.settle()
		e.wantOpens(0)
		m, err := e.client.Membership().MemberOf(better)
		if err != nil {
			t.Fatal(err)
		}
		if v, err := sc.Snapshot(); err != nil || len(v.Roles) != 1 || !slices.Equal(v.Roles[0].Primary, []MemberID{m}) {
			t.Fatalf("roles %+v, want member %d primary (%v)", v.Roles, m, err)
		}
	})
}

// One request stays outstanding however often the controller plans, also on a
// pipe that never answers it: more passes send nothing, neither while the pipe
// is active nor once it is suspect.
func TestRepeatedPlanningKeepsOneEvidenceRequest(t *testing.T) {
	patient := quietLiveness
	patient.SuspectFloor = time.Hour
	for name, liveness := range map[string]Liveness{"active": patient, "suspect": quietLiveness} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := newClaimEnvProbing(t, liveness)
				var muted atomic.Bool
				p := e.addMutable(&muted)
				e.wantUnsettled(p.ID())
				muted.Store(true)
				e.fail = true // the quota cannot replace the pipe once it is suspect
				sent := func() uint64 { return pipeDetails(t, p).PingsSent }
				before := sent()
				sc := e.manage(e.upgradeController(), claimTarget(1, 1, "x", "y"), claimOf("y", p.ID()))
				synctest.Wait()
				if n := sent() - before; n != 1 {
					t.Fatalf("%d requests, want 1", n)
				}
				revision := uint64(1)
				for range 20 {
					planned := sent()
					for range 10 {
						revision++
						setClaimTarget(t, sc, claimTarget(revision, 1, "x", "y"))
						synctest.Wait()
					}
					if n := sent() - planned; n != 0 {
						t.Fatalf("10 more passes sent %d pings", n)
					}
					advanceClock(e.clk, 10*time.Second)
				}
				if n := pipeDetails(t, p).SuspectCount; (n != 0) != (name == "suspect") {
					t.Fatalf("the pipe was suspect %d times", n)
				}
				if n := sent() - before; name == "active" && n != 1 {
					t.Fatalf("%d pings in all, want 1", n)
				}
			})
		})
	}
}

func TestMaintenanceSkipsWideReplacement(t *testing.T) {
	for _, mode := range []string{"return", "upgrade"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := newQuietEnv(t)
				other := e.add(PipeOptions{})
				policy := e.cfg.Multipath.policy()
				policy.Revision++
				policy.Limits.SteadyAttachments = 2
				policy.Limits.JoinHeadroom = new(1)
				if mode == "upgrade" {
					policy.Limits.JoinHeadroom = new(int)
				}
				if err := e.client.Membership().SetSessionPolicy(policy); err != nil {
					t.Fatal(err)
				}
				e.client.locked(func() { e.client.s.ObserveStability(0); e.client.s.ObserveStability(uint64(other)) })
				e.settle()
				target := affinityTarget(1, time.Minute, "wide", "a")
				q := affinityTarget(1, time.Minute, "small", "b").Groups[0].Quotas[0]
				q.ID = "r"
				target.Groups[0].Quotas = append(target.Groups[0].Quotas, q)
				candidates := []Candidate{e.candidate("wide", Both, Both), e.candidate("small", Both), e.candidate("a", Both), e.candidate("b", Both)}
				opts := ControllerOptions{Domain: t.Name(), ClockDomain: e.cfg.Runtime.ClockDomain, Candidates: candidates}
				if mode == "upgrade" {
					target.Groups[0].Quotas[0].Affinity = QuotaAffinity{}
					opts.Choice = ChoiceD160
					opts.Cache = testCarrierCache(t, CarrierCacheOptions{ClockDomain: opts.ClockDomain})
					for _, key := range []string{"wide", "small"} {
						for range 3 {
							if err := opts.Cache.update(CarrierCacheKey{Key: key, Kind: CarrierByteStream}, CacheUsable, CarrierObservation{}); err != nil {
								t.Fatal(err)
							}
						}
					}
				}
				sc := e.manage(newRecoveryTestController(t, opts), target, claimOf("a", 0), claimOf("b", other))
				if mode == "upgrade" {
					e.settle()
					e.wantOpens(0)
					if err := sc.SetDialAfter("small", e.clk.Now().Add(2*time.Second)); err != nil {
						t.Fatal(err)
					}
					policy.Revision++
					policy.Limits.JoinHeadroom = new(1)
					if err := e.client.Membership().SetSessionPolicy(policy); err != nil {
						t.Fatal(err)
					}
					e.settle()
					e.wantOpens(0)
					if snap, err := sc.Snapshot(); err != nil || snap.Reason != BlockNoJoinCapacity || !snap.NextRetry.IsZero() {
						t.Fatalf("lower-priority timer replaced capacity wait: %+v, %v", snap, err)
					}
					advanceClock(e.clk, 2*time.Second)
				}
				e.settle()
				e.wantOpens(1)
				e.wantServing("a", 0)
				if snap, err := sc.Snapshot(); err != nil || snap.Reason != BlockNoJoinCapacity || !snap.NextRetry.IsZero() {
					t.Fatalf("waiting for wide return: %+v, %v", snap, err)
				}
				if len(e.serving("small")) != 1 {
					t.Fatalf("small replacement skipped: %+v", e.members())
				}
				policy.Revision++
				policy.Limits.SteadyAttachments = 3
				if err := e.client.Membership().SetSessionPolicy(policy); err != nil {
					t.Fatal(err)
				}
				e.settle()
				e.wantOpens(2)
				if len(e.serving("wide")) != 2 {
					t.Fatalf("wide replacement skipped: %+v", e.members())
				}
			})
		})
	}
}

// With no Join headroom, the surplus member must leave before a replacement can start.
func TestSurplusBeforeMaintenance(t *testing.T) {
	for _, mode := range []string{"upgrade", "rotation"} {
		for _, order := range []string{"first", "last"} {
			t.Run(mode+"/"+order, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					e := newQuietEnv(t)
					extra := e.add(PipeOptions{})
					policy := e.cfg.Multipath.policy()
					policy.Revision++
					policy.Limits.SteadyAttachments = 2
					policy.Limits.JoinHeadroom = new(int)
					if err := e.client.Membership().SetSessionPolicy(policy); err != nil {
						t.Fatal(err)
					}
					e.client.locked(func() { e.client.s.ObserveStability(0) })
					e.settle()
					target := claimTarget(1, 1, "x", "y")
					candidates := []Candidate{e.candidate("x", Both), e.candidate("y", Both), e.candidate("extra", Both)}
					if order == "first" {
						candidates[1], candidates[2] = candidates[2], candidates[1]
					}
					opts := ControllerOptions{Domain: t.Name(), ClockDomain: e.cfg.Runtime.ClockDomain, Candidates: candidates}
					if mode == "upgrade" {
						opts.Choice = ChoiceD160
						opts.Cache = testCarrierCache(t, CarrierCacheOptions{ClockDomain: opts.ClockDomain})
						for range upgradeHandshakes {
							if err := opts.Cache.update(CarrierCacheKey{Key: "x", Kind: CarrierByteStream}, CacheUsable, CarrierObservation{}); err != nil {
								t.Fatal(err)
							}
						}
					} else {
						target.Groups[0].Rotation.MaxAge = time.Minute
						advanceClock(e.clk, time.Minute)
					}
					e.manage(newRecoveryTestController(t, opts), target, claimOf("y", 0), claimOf("extra", extra))
					e.settle()
					e.wantServing("extra")
					e.wantOpens(1)
					if len(e.serving("x")) != 1 {
						t.Fatalf("replacement did not take the freed slot: %+v", e.members())
					}
				})
			})
		}
	}
}
