package zmux

import (
	"context"
	"slices"
	"sync"
	"testing"

	"github.com/zmuxio/zmux-go/shaping"
)

// A handshake shaper of a Join sees each side's own label of the carrier, the
// one that the pipe's statistics have.
func TestHandshakeVariant(t *testing.T) {
	var mu sync.Mutex
	var seen []string
	note := func(side string) func(*Config) {
		return func(cfg *Config) {
			cfg.Shaping.Shaper = &ShapingPolicy{Handshake: func(v *shaping.HandshakeView, _ *shaping.UnitPlan) bool {
				mu.Lock()
				defer mu.Unlock()
				seen = append(seen, side+" "+v.Message+" "+v.Variant)
				return true
			}}
		}
	}
	e := newAtkEnv(t, atkOpts{client: note("client"), server: note("server"), listener: func(lc *ListenerConfig) {
		lc.Admission = &Admission{Decide: func(context.Context, CarrierInfo, []byte) Decision {
			return Decision{Verdict: VerdictAccept, Variant: "accepted"}
		}}
	}})
	for _, variant := range []string{"dialed", ""} {
		io := NetPipe(e.dial(e.addr))
		io.Variant = variant
		p, err := e.c.AddPipe(e.ctx, io, PipeOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if got := pipeStatsOf(t, e.c, p.ID()).Variant; got != variant {
			t.Fatalf("statistics name %q, want %q", got, variant)
		}
		mu.Lock()
		if !slices.Contains(seen, "client hello "+variant) || !slices.Contains(seen, "server reply accepted") {
			t.Errorf("the shapers saw %q", seen)
		}
		seen = nil
		mu.Unlock()
	}
}
