package zmux

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go/shaping"
)

// TestShapeBudgetContinuousAcrossPipeLifecycle locks that the cover account
// is the session's, not a pipe's: a Join, losing a pipe, suspension and
// Resume, and re-installing the policy with a larger Initial never re-grant
// the budget, and two different shaping machines draw on one balance
// (audit item 1). With PerMB zero, cover.Left + cover.ConsumedBytes −
// PerSec·t stays at Initial through every step.
func TestShapeBudgetContinuousAcrossPipeLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(c *Config) {
			c.MaxIdleTimeout = -1
			c.ResumeTimeout = time.Minute
		})
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		c := env.client
		const initial, perSec = 100_000, 1_000
		budget := func(initial uint64) func() shaping.Budget {
			return func() shaping.Budget {
				return withCover(shaping.Lightweight(), shaping.Account{Ceiling: 1 << 40, Initial: initial, PerSec: perSec})
			}
		}
		// Cover injections are what the account pays for. The bootstrap
		// pipe and every later one run different machines on one balance.
		factory := func(p ShapedPipe) shaping.Shaper {
			pad := 19
			if p.PipeID != 0 {
				pad = 37
			}
			var id uint64
			return &fnShaper{event: func(e *shaping.Event, r *shaping.Effects) {
				switch e.Kind {
				case shaping.EventStart, shaping.EventInjectionAccepted, shaping.EventInjectionRejected:
					r.Set, r.HasWake, r.Wake = shaping.EffectWake, true, e.Now+time.Second
				case shaping.EventTimer:
					id++
					r.Set = shaping.EffectInject
					r.Injection = shaping.Injection{ID: id, NotBefore: e.Now, PadBytes: pad}
				default:
				}
			}}
		}
		origin := clk.Now()
		mustSetShaper(t, c, factory, budget(initial))
		var spent uint64
		check := func(step string, spends bool) {
			t.Helper()
			synctest.Wait()
			m := shapingAccount(c, "cover")
			earned := uint64(clk.Now().Sub(origin) / time.Second * perSec)
			if m.Left+m.ConsumedBytes != initial+earned {
				t.Fatalf("%s: left %d + spent %d, want %d (%+v)", step, m.Left, m.ConsumedBytes, initial+earned, m)
			}
			if spends && m.ConsumedBytes <= spent {
				t.Fatalf("%s: nothing drawn from the account (spent %d)", step, m.ConsumedBytes)
			}
			spent = m.ConsumedBytes
		}
		check("installed", false)
		advanceClock(clk, 3*time.Second)
		check("bootstrap cover", true)
		_ = testMember(t, env, "", Both)
		check("join", false)
		advanceClock(clk, 3*time.Second)
		check("cover over both machines", true)
		boot, _ := c.Pipe(0)
		if err := boot.Abort(); err != nil {
			t.Fatal(err)
		}
		check("bootstrap pipe closed", false)
		advanceClock(clk, 3*time.Second)
		check("cover on the joined pipe", true)
		for _, p := range c.Pipes() {
			_ = p.Abort()
		}
		synctest.Wait()
		if !c.ConnectionState().Suspended {
			t.Fatal("losing every pipe did not suspend the session")
		}
		advanceClock(clk, 3*time.Second)
		check("suspended", false)
		_ = testMember(t, env, "", Both)
		if c.ConnectionState().Suspended {
			t.Fatal("the session did not resume")
		}
		check("resumed", false)
		advanceClock(clk, 3*time.Second)
		check("cover after resume", true)
		before := shapingAccount(c, "cover").Left
		mustSetShaper(t, c, factory, budget(4*initial))
		if after := shapingAccount(c, "cover").Left; after > before {
			t.Fatalf("SetShaper re-granted the budget: %d -> %d", before, after)
		}
		check("policy re-installed", false)
	})
}
