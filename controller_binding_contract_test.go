package zmux

import (
	"errors"
	"net"
	"testing"
	"testing/synctest"

	"github.com/djylb/timeshim"
)

// Both successors prepare while the session lock prevents either commit.
// The losing comparison must release its grant without disturbing the winner.
func TestTakeOverCompetingPreparedHandles(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(c *Config) { c.Timeouts.MaxIdleTimeout = -1 })
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		old := installTestController(t, "initial", env, nil)
		candidate := old.ctl.candidates().list[0]
		newCtl := func(name string) *SessionController {
			ctl, err := NewSessionController(ControllerOptions{ClockDomain: client.Runtime.ClockDomain, Domain: name, Candidates: []Candidate{candidate}})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = ctl.Close(); <-ctl.Done() })
			return ctl
		}
		type result struct {
			handle *SessionControl
			err    error
		}
		results := make(chan result, 2)
		first, second := newCtl("first"), newCtl("second")
		env.client.locked(func() {
			for _, ctl := range []*SessionController{first, second} {
				go func() {
					h, e := ctl.TakeOver(old, SessionTarget{Revision: 1}, ManageOptions{})
					results <- result{h, e}
				}()
				for {
					s := ctl.Snapshot()
					if s.ProvisionalEntries == 1 {
						break
					}
					<-s.Changed
				}
			}
		})
		var winner *SessionControl
		var rejected int
		for range 2 {
			r := <-results
			switch {
			case r.err == nil && r.handle != nil:
				if winner != nil {
					t.Fatal("both successors committed")
				}
				winner = r.handle
			case errors.Is(r.err, ErrStaleBinding) && r.handle == nil:
				rejected++
			default:
				t.Fatalf("unexpected takeover: %v, %v", r.handle, r.err)
			}
		}
		if winner == nil || rejected != 1 {
			t.Fatalf("winner %v, stale comparisons %d", winner, rejected)
		}
		s, e := winner.Snapshot()
		if e != nil || s.BindingGeneration != old.view.BindingGeneration+1 || s.PreviousGeneration != old.view.BindingGeneration || first.Snapshot().ProvisionalEntries+second.Snapshot().ProvisionalEntries != 0 {
			t.Fatalf("handoff: %+v, %v", s, e)
		}
		if err := old.Release(); !errors.Is(err, ErrStaleBinding) {
			t.Fatalf("release of predecessor: %v", err)
		}
	})
}

func TestTakeOverFailureLeavesBindingUntouched(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(c *Config) { c.Timeouts.MaxIdleTimeout = -1 })
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		old := installTestController(t, "current", env, nil)
		synctest.Wait()
		before, err := old.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		// A different cache key is no conflict: see TestTakeOverAcrossCacheKeys.
		for _, bad := range []string{"kind", "layout", "clock", "unregistered", "closed", "queue-full"} {
			candidate := old.ctl.candidates().list[0]
			domain := client.Runtime.ClockDomain
			var options ManageOptions
			want := ErrInvalidConfig
			switch bad {
			case "kind":
				candidate.Kind = CarrierQUIC
			case "layout":
				candidate.Layout = []AttachmentSpec{{Directions: Send}, {Directions: Receive}}
			case "clock":
				domain = NewClockDomain(timeshim.NewFake(clk.Now()))
				want = ErrClockDomainMismatch
			case "unregistered":
				options = ManageOptions{Claims: []MemberClaim{{Candidate: "missing", Pipes: []PipeID{0}}}}
				want = ErrNoEligibleCandidate
			case "closed":
				want = net.ErrClosed
			case "queue-full":
				want = ErrControllerQueueFull
			}
			ctl, err := NewSessionController(ControllerOptions{Domain: bad, ClockDomain: domain, Candidates: []Candidate{candidate},
				Limits: ControllerLimits{PendingOwners: 1}})
			if err != nil {
				t.Fatal(err)
			}
			switch bad {
			case "closed":
				_ = ctl.Close()
			case "queue-full":
				ctl.mu.Lock()
				ctl.preparing++ // another owner holds the only pending slot
				ctl.mu.Unlock()
			}
			h, err := ctl.TakeOver(old, SessionTarget{Revision: 1}, options)
			if bad == "queue-full" {
				ctl.mu.Lock()
				ctl.preparing--
				ctl.mu.Unlock()
			}
			_ = ctl.Close()
			<-ctl.Done()
			if h != nil || !errors.Is(err, want) {
				t.Fatalf("%s: handle %v, error %v, want %v", bad, h, err, want)
			}
			after, err := old.Snapshot()
			if err != nil || after.BindingGeneration != before.BindingGeneration || after.TargetRevision != before.TargetRevision || after.Capacity.Observed != before.Capacity.Observed {
				t.Fatalf("%s changed the old binding: %+v, %v", bad, after, err)
			}
			if err := old.SetTarget(SessionTarget{}); err != nil {
				t.Fatalf("%s changed ownership: %v", bad, err)
			}
		}
	})
}
