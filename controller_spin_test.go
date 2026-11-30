package zmux

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

// A start refused for capacity ends the pass: the controller waits for a
// capacity change or the Join backoff instead of planning again at once on
// the wake its own suppression caused. Under synctest a busy pass would keep
// the clock from advancing.
func TestControllerCapacityBlockWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(cfg *Config) {
			cfg.MaxIdleTimeout = -1
			cfg.SessionPolicy.Limits.SteadyAttachments = 2 // the bootstrap pipe and one more
		})
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		sc, opens := avoidRig(t, env, "repair", "spare")
		target := SessionTarget{Revision: 1, Groups: []GroupTarget{
			{ID: "a", Quotas: []MemberQuota{{ID: "m", Count: 3, Directions: Both, Candidates: []TargetCandidate{{ID: "repair"}}}}},
			{ID: "b", Quotas: []MemberQuota{{ID: "m", Count: 1, Directions: Both, Candidates: []TargetCandidate{{ID: "spare"}}}}},
		}}
		if err := sc.SetTarget(target); err != nil {
			t.Fatal(err)
		}
		advanceClock(clk, 10*time.Second)
		v, err := sc.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		if !errors.Is(v.Block, ErrCapacityBlocked) {
			t.Fatalf("block %v", v.Block)
		}
		if n := *opens["repair"] + *opens["spare"]; n > 2 {
			t.Fatalf("%d opens without capacity", n)
		}
	})
}
