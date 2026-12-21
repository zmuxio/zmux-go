package zmux

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go/shaping"
)

func TestConnWireAccountContinuity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const initial = 128
		client, server := mpConfig(), mpConfig()
		client.Multipath.ResumeTimeout, server.Multipath.ResumeTimeout = time.Minute, time.Minute
		client.Shaping.Shaper = &ShapingPolicy{
			Budget: func() shaping.Budget {
				return withCover(shaping.Lightweight(), shaping.Account{Ceiling: 512, Initial: initial})
			},
			Factory: func(p ShapedPipe) shaping.Shaper {
				requested := false
				return &fnShaper{caps: shaping.CapOutbound, event: func(e *shaping.Event, r *shaping.Effects) {
					if p.PipeID == 0 && e.Kind == shaping.EventOutbound && e.Data && !requested {
						requested = true
						r.Set = shaping.EffectInject
						r.Injection = shaping.Injection{ID: 1, PadBytes: 19, NotBefore: e.Now}
					}
				}}
			},
		}
		env := newMemMPEnv(t, client, server)
		c := env.client
		check := func(stage string, left, spent uint64) {
			t.Helper()
			synctest.Wait()
			if m := shapingAccount(c, "cover"); m.Left != left || m.ConsumedBytes != spent {
				t.Fatalf("%s: balance/debits %d/%d, want %d/%d", stage, m.Left, m.ConsumedBytes, left, spent)
			}
		}
		check("dial A", initial, 0)
		transfer(t, c, env.server, 1)
		synctest.Wait()
		spent := shapingAccount(c, "cover").ConsumedBytes
		if spent == 0 || spent >= initial {
			t.Fatalf("expected a partial debit on A, got %d", spent)
		}
		left := initial - spent
		check("cover on A", left, spent)
		b := env.addPipe(t, PipeOptions{})
		check("join B", left, spent)
		a, ok := c.Pipe(0)
		if !ok {
			t.Fatal("missing bootstrap pipe")
		}
		if err := a.Abort(); err != nil {
			t.Fatal(err)
		}
		check("close A", left, spent)
		if err := b.Abort(); err != nil {
			t.Fatal(err)
		}
		check("close B", left, spent)
		if !c.Info().Suspended {
			t.Fatal("session did not suspend")
		}
		env.addPipe(t, PipeOptions{})
		check("resume", left, spent)
		if c.Info().Suspended {
			t.Fatal("session did not resume")
		}
		policy := &ShapingPolicy{Budget: func() shaping.Budget {
			return withCover(shaping.Lightweight(), shaping.Account{Ceiling: 512, Initial: 512})
		}}
		if err := c.Shaping().SetShaper(policy); err != nil {
			t.Fatal(err)
		}
		check("replace policy", left, spent)
		t.Logf("initial %d, cover debit %d, retained balance %d", initial, spent, left)
	})
}
