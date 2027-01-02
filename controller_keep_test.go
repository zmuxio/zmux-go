package zmux

import (
	"context"
	"errors"
	"net"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func keepOf(id CandidateID, pipes ...PipeID) MemberClaim {
	return MemberClaim{Candidate: id, Pipes: pipes, Keep: true}
}

func (e *claimEnv) member(pipe PipeID) MemberSnapshot {
	e.t.Helper()
	for _, m := range e.members() {
		if slices.Contains(m.Pipes, pipe) {
			return m
		}
	}
	e.t.Fatalf("no member has pipe %d", pipe)
	return MemberSnapshot{}
}

// A surplus drains managed members, however old the kept ones are, and
// neither a surplus of kept members nor a target without them drains one.
func TestKeptMemberOutlivesTarget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newClaimEnv(t)
		second, kept := e.add(PipeOptions{}), e.add(PipeOptions{})
		e.settle()
		sc := e.manage(e.controller("", e.candidate("x", Both), e.candidate("y", Both)), claimTarget(1, 3, "x"),
			claimOf("x", 0), claimOf("x", second), keepOf("x", kept))
		e.settle()
		if !e.member(kept).Kept || e.member(0).Kept {
			t.Fatalf("members: %+v", e.members())
		}
		setClaimTarget(t, sc, claimTarget(2, 2, "x"))
		e.settle()
		e.wantServing("x", 0, kept)
		if err := sc.Claim(keepOf("x", 0)); err != nil {
			t.Fatal(err)
		}
		setClaimTarget(t, sc, claimTarget(3, 1, "x"))
		e.settle()
		e.wantServing("x", 0, kept)
		e.wantOpens(0)
		setClaimTarget(t, sc, claimTarget(4, 0, "y"))
		e.settle()
		e.wantServing("x", 0, kept)
		// Handing one back to the controller drains it.
		setClaimTarget(t, sc, claimTarget(5, 1, "x"))
		if err := sc.Claim(claimOf("x", 0)); err != nil {
			t.Fatal(err)
		}
		e.settle()
		e.wantServing("x", kept)
		e.wantOpens(0)
	})
}

func TestKeptMemberDoesNotRotate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newClaimEnv(t)
		target := claimTarget(1, 1, "x")
		target.Groups[0].Rotation.MaxAge = time.Minute
		sc := e.manage(e.controller("", e.candidate("x", Both)), target, keepOf("x", 0))
		advanceClock(e.clk, 5*time.Minute)
		e.wantServing("x", 0)
		e.wantOpens(0)
		if err := sc.Claim(claimOf("x", 0)); err != nil {
			t.Fatal(err)
		}
		e.settle()
		if got := e.serving("x"); len(got) != 1 || got[0] == 0 {
			t.Fatalf("a managed member past its age serves on %v", got)
		}
		e.wantOpens(1)
	})
}

// Affinity converges on the anchor without the kept members off it.
func TestKeptMemberLeavesAffinityAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newClaimEnv(t)
		second, kept := e.add(PipeOptions{}), e.add(PipeOptions{})
		e.settle()
		target := claimTarget(1, 3, "x", "y")
		target.Groups[0].Quotas[0].Affinity.Enabled = true
		sc := e.manage(e.controller("", e.candidate("x", Both), e.candidate("y", Both)), target,
			claimOf("x", 0), claimOf("x", second), keepOf("y", kept))
		advanceClock(e.clk, time.Minute)
		e.wantServing("x", 0, second)
		e.wantServing("y", kept)
		e.wantOpens(0)
		if err := sc.Claim(claimOf("y", kept)); err != nil {
			t.Fatal(err)
		}
		advanceClock(e.clk, time.Minute)
		e.wantServing("y")
		e.wantOpens(1)
	})
}

// The host still retires a kept member, and the quota is filled again when
// it goes, by itself or on the host's word.
func TestKeptMemberIsReplacedByTheHost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newClaimEnv(t)
		kept := e.add(PipeOptions{})
		e.settle()
		sc := e.manage(e.controller("", e.candidate("x", Both)), claimTarget(1, 2, "x"), claimOf("x", 0), keepOf("x", kept))
		e.settle()
		target := claimTarget(2, 2, "x")
		target.Replace = []ReplaceIntent{{ID: "r", Members: []MemberID{e.member(kept).ID}}}
		setClaimTarget(t, sc, target)
		e.settle()
		e.wantOpens(1)
		got := e.serving("x")
		if len(got) != 2 || got[0] != 0 || got[1] == kept {
			t.Fatalf("serving %v after the host replaced pipe %d", got, kept)
		}
		if err := sc.Claim(keepOf("x", got[1])); err != nil {
			t.Fatal(err)
		}
		p, _ := e.client.Pipe(got[1])
		if err := p.Abort(); err != nil {
			t.Fatal(err)
		}
		e.settle()
		e.wantOpens(2)
		if again := e.serving("x"); len(again) != 2 || again[1] == got[1] {
			t.Fatalf("serving %v after pipe %d ended", again, got[1])
		}
	})
}

func TestUnclaimReturnsMemberToHost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newClaimEnv(t)
		pipe := e.add(PipeOptions{})
		e.settle()
		sc := e.manage(e.controller("", e.candidate("x", Both)), claimTarget(1, 2, "x"), claimOf("x", 0), keepOf("x", pipe))
		e.settle()
		before := e.member(pipe)
		for range 2 {
			if err := sc.Unclaim(before.ID); err != nil {
				t.Fatal(err)
			}
		}
		e.settle()
		after := e.member(pipe)
		if after.ID != before.ID || !after.JoinedAt.Equal(before.JoinedAt) || after.Candidate != "" || after.Kept || after.Draining {
			t.Fatalf("unclaimed member %+v, was %+v", after, before)
		}
		if faults := sc.ctl.cache.RetryMetrics("x", CarrierByteStream, "").Faults; faults != 0 {
			t.Fatalf("unclaiming counted %d faults", faults)
		}
		e.wantOpens(1)
		if got := e.serving("x"); len(got) != 2 {
			t.Fatalf("the quota was not filled again: %v", got)
		}
		// It can be claimed again; the surplus drains as usual.
		if err := sc.Claim(claimOf("x", pipe)); err != nil {
			t.Fatal(err)
		}
		e.settle()
		if got := e.serving("x"); len(got) != 2 {
			t.Fatalf("serving %v after the second claim", got)
		}
		if err := sc.Unclaim(1 << 40); !errors.Is(err, ErrUnknownMember) {
			t.Fatalf("unclaim of an unknown member: %v", err)
		}
		if err := sc.Release(); err != nil {
			t.Fatal(err)
		}
		if err := sc.Unclaim(before.ID); !errors.Is(err, ErrStaleBinding) {
			t.Fatalf("unclaim through a released handle: %v", err)
		}
	})
}

// Keeping or unclaiming a member withdraws the controller's replacement of
// it, but not a change of the host.
func TestWithholdMemberBeingReplaced(t *testing.T) {
	for name, withhold := range map[string]func(*SessionControl, MemberID) error{
		"keep":    func(sc *SessionControl, _ MemberID) error { return sc.Claim(keepOf("x", 0)) },
		"unclaim": func(sc *SessionControl, id MemberID) error { return sc.Unclaim(id) },
	} {
		for _, stage := range []string{"opening", "settling"} {
			t.Run(name+"/"+stage, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					e := newClaimEnv(t)
					candidate := e.candidate("x", Both)
					open, entered := candidate.Opener, 0
					candidate.Opener = func(ctx context.Context, r OpenRequest) ([]PipeIO, error) {
						entered++
						if stage == "opening" && entered == 1 {
							<-ctx.Done()
							return nil, ctx.Err()
						}
						return open(ctx, r)
					}
					target := claimTarget(1, 1, "x")
					target.Groups[0].Rotation.MaxAge = time.Minute
					sc := e.manage(e.controller("", candidate), target, claimOf("x", 0))
					e.settle()
					for step := 0; entered == 0 && step < 700; step++ {
						e.clk.Advance(100 * time.Millisecond)
						synctest.Wait()
					}
					if entered != 1 || sc.batch == nil {
						t.Fatalf("%d openers ran, change %v", entered, sc.batch)
					}
					id := e.member(0).ID
					if err := withhold(sc, id); err != nil {
						t.Fatal(err)
					}
					advanceClock(e.clk, 30*time.Second)
					if m := e.member(0); m.Draining || m.ID != id {
						t.Fatalf("the withheld member: %+v", m)
					}
					if got := e.serving("x"); len(got) != 1 {
						t.Fatalf("serving %v: %+v", got, e.members())
					}
				})
			})
		}
	}
	t.Run("host", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			e := newClaimEnv(t)
			pipe := e.add(PipeOptions{})
			e.settle()
			sc := e.manage(e.controller("", e.candidate("x", Both)), claimTarget(1, 2, "x"), claimOf("x", 0), claimOf("x", pipe))
			e.settle()
			v, err := capacityOf(e.client)
			if err != nil {
				t.Fatal(err)
			}
			id := e.member(pipe).ID
			tx, err := e.client.Membership().BeginChange(t.Context(), ChangeRequest{PolicyRevision: v.PolicyRevision, Observed: v.Observed,
				Add: []MemberSpec{testMemberSpec("", Both)}, Drain: []MemberID{id}, Timeout: time.Minute})
			if err != nil {
				t.Fatal(err)
			}
			for _, err := range []error{sc.Claim(keepOf("x", pipe)), sc.Unclaim(id)} {
				if !errors.Is(err, ErrChangePending) {
					t.Fatalf("withheld from a host change: %v", err)
				}
			}
			if m := e.member(pipe); m.Kept || m.Candidate != "x" {
				t.Fatalf("a refused call changed %+v", m)
			}
			startTestMember(t, tx, testMemberOpener(e.mpEnv))
			setClaimTarget(t, sc, claimTarget(2, 1, "x"))
			_, err = tx.Commit()
			for range 3 {
				if !errors.Is(err, ErrChangePending) {
					break
				}
				e.settle() // its new member becomes stable
				_, err = tx.Commit()
			}
			if err != nil {
				t.Fatalf("the host's change after a new target: %v", err)
			}
		})
	})
}

func TestKeepSurvivesBindings(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newClaimEnv(t)
		kept := e.add(PipeOptions{})
		e.settle()
		first, second := e.controller("1", e.candidate("x", Both)), e.controller("2", e.candidate("x", Both))
		sc := e.manage(first, claimTarget(1, 2, "x"), claimOf("x", 0), keepOf("x", kept))
		if err := sc.Release(); err != nil {
			t.Fatal(err)
		}
		sc = e.manage(first, claimTarget(1, 1, "x"))
		e.settle()
		e.wantServing("x", kept)
		next, err := second.TakeOver(sc, claimTarget(1, 0, "x"), ManageOptions{})
		if err != nil {
			t.Fatal(err)
		}
		e.settle()
		e.wantServing("x", kept)
		if _, err := first.TakeOver(next, claimTarget(1, 1, "x"), ManageOptions{Claims: []MemberClaim{claimOf("x", kept)}}); err != nil {
			t.Fatal(err)
		}
		if e.member(kept).Kept {
			t.Fatal("the takeover's claim did not end the keep")
		}
	})
}

// Nothing is started for a candidate without an opener; its quota falls back
// to the others, and waits quietly without any.
func TestClaimOnlyCandidate(t *testing.T) {
	started := Candidate{ID: "given", CacheKey: "given", Kind: CarrierByteStream, CanStart: true}
	_, err := NewSessionController(ControllerOptions{Domain: t.Name(), Candidates: []Candidate{started}})
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("a claim-only candidate that can start: %v", err)
	}
	synctest.Test(t, func(t *testing.T) {
		e := newClaimEnv(t)
		pipe := e.add(PipeOptions{})
		e.settle()
		given := Candidate{ID: "given", CacheKey: "given", Kind: CarrierByteStream}
		sc := e.manage(e.controller("", given, e.candidate("x", Both)), claimTarget(1, 2, "given", "x"), claimOf("given", 0), claimOf("given", pipe))
		e.settle()
		e.wantOpens(0)
		e.wantServing("given", 0, pipe)
		p, _ := e.client.Pipe(pipe)
		if err := p.Abort(); err != nil {
			t.Fatal(err)
		}
		e.settle()
		e.wantOpens(1)
		if got := e.serving("x"); len(got) != 1 {
			t.Fatalf("x serves on %v", got)
		}
		setClaimTarget(t, sc, claimTarget(2, 2, "given"))
		advanceClock(e.clk, time.Hour)
		e.wantOpens(1)
		v, err := sc.Snapshot()
		if err != nil || v.Unfilled != 1 || v.Reason != BlockNoEligibleCandidate || !v.NextRetry.IsZero() {
			t.Fatalf("snapshot %+v, %v", v, err)
		}
	})
}

// The controller drains nothing by its own choice while a host change is
// unfinished: neither the newcomer, which is beyond the quota until the
// change ends, nor another member. It plans again when the change ends.
func TestHostChangePausesTheControllersDrains(t *testing.T) {
	for _, commit := range []bool{true, false} {
		t.Run(map[bool]string{true: "commit", false: "rollback"}[commit], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := newClaimEnv(t)
				pipe := e.add(PipeOptions{})
				e.settle()
				sc := e.manage(e.controller("", e.candidate("x", Both)), claimTarget(1, 2, "x"), claimOf("x", 0), claimOf("x", pipe))
				e.settle()
				v, err := capacityOf(e.client)
				if err != nil {
					t.Fatal(err)
				}
				r := ChangeRequest{PolicyRevision: v.PolicyRevision, Observed: v.Observed, Drain: []MemberID{e.member(pipe).ID}, Timeout: time.Minute}
				if commit {
					r.Add = []MemberSpec{testMemberSpec("x", Both)}
				}
				tx, err := e.client.Membership().BeginChange(t.Context(), r)
				if err != nil {
					t.Fatal(err)
				}
				if commit {
					startTestMember(t, tx, testMemberOpener(e.mpEnv))
				} else {
					setClaimTarget(t, sc, claimTarget(2, 1, "x"))
				}
				before := e.serving("x")
				for range 3 {
					e.settle()
				}
				if got := e.serving("x"); !slices.Equal(got, before) || len(got) != 2+len(r.Add) {
					t.Fatalf("serving %v during the host's change, %v before", got, before)
				}
				if commit {
					if _, err := tx.Commit(); err != nil {
						t.Fatal(err)
					}
				} else if err := tx.Cancel(); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				got := e.serving("x")
				if commit && (len(got) != 2 || got[0] != 0 || got[1] == pipe) || !commit && !slices.Equal(got, []PipeID{0}) {
					t.Fatalf("serving %v after the host's change", got)
				}
				e.settle() // the drained pipe ends
			})
		})
	}
}

// pausedConn holds its writes back while paused.
type pausedConn struct {
	net.Conn
	mu     sync.Mutex
	paused chan struct{}
}

func (c *pausedConn) pause() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.paused = make(chan struct{})
}

func (c *pausedConn) resume() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.paused != nil {
		close(c.paused)
		c.paused = nil
	}
}

func (c *pausedConn) Write(b []byte) (int, error) {
	c.mu.Lock()
	paused := c.paused
	c.mu.Unlock()
	if paused != nil {
		<-paused
	}
	return c.Conn.Write(b)
}

func (c *pausedConn) Close() error {
	c.resume()
	return c.Conn.Close()
}

// A member that is suspect when it is bound is observed from the binding on.
// The outage from before is not charged; a fault after the recovery is.
func TestMemberSuspectAtTheBindingIsObserved(t *testing.T) {
	for _, recovers := range []bool{true, false} {
		t.Run(map[bool]string{true: "recovers", false: "dies"}[recovers], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := newClaimEnv(t)
				nc, err := e.dial(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				conn := &pausedConn{Conn: nc}
				p := NetPipe(conn)
				p.Carrier = CarrierByteStream
				pipe, err := e.client.AddPipe(t.Context(), p, PipeOptions{})
				if err != nil {
					t.Fatal(err)
				}
				e.settle()
				ctl := e.controller("", e.candidate("x", Both))
				if err := e.manage(ctl, SessionTarget{Revision: 1}, claimOf("x", pipe.ID())).Release(); err != nil {
					t.Fatal(err)
				}
				conn.pause()
				for range 60 {
					if !e.member(pipe.ID()).Complete {
						break
					}
					advanceClock(e.clk, 100*time.Millisecond)
				}
				if e.member(pipe.ID()).Complete {
					t.Fatal("the member is not suspect")
				}
				e.manage(ctl, SessionTarget{Revision: 1})
				faults := func() uint64 { return ctl.cache.RetryMetrics("x", CarrierByteStream, "").Faults }
				want := uint64(0)
				if recovers {
					conn.resume()
					for range 3 {
						e.settle()
					}
					if !e.member(pipe.ID()).Complete {
						t.Fatal("the member did not recover")
					}
					want = 1
				}
				if n := faults(); n != 0 {
					t.Fatalf("%d faults before the pipe broke", n)
				}
				_ = conn.Close()
				e.settle()
				if n := faults(); n != want {
					t.Fatalf("%d faults, want %d", n, want)
				}
			})
		})
	}
}
