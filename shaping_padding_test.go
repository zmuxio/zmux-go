package zmux

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go/shaping"
)

// shapedMPConfig is mpConfig with shaping enabled under Lightweight, whose
// open account "handshake" meters handshake padding; a session without
// shaping has no accounts.
func shapedMPConfig() *Config {
	c := mpConfig()
	c.Shaping = &ShapingPolicy{}
	return c
}

// A handshake's padding is metered once by the session its carrier becomes part
// of: at the start, and on either side of a join.
func TestHandshakePaddingOnEveryAttachment(t *testing.T) {
	const serverPad, clientPad = 700, 1000
	e := newMPEnvOn(t, shapedMPConfig(), &ListenerConfig{Config: shapedMPConfig(), InstanceID: []byte("instance"),
		WrapPipe: WrapPipeFunc(func(_ context.Context, p PipeIO, _ PipeHint) (PipeIO, error) {
			p.HandshakeWrites[0] = shaping.HandshakeWrite{At: time.Now(), Allowance: serverPad, Extra: serverPad}
			return p, nil
		})})
	if got := e.server.ShapingReadings().Accounts["handshake"].ConsumedBytes; got != serverPad {
		t.Fatalf("server after start: %d", got)
	}
	nc, err := net.Dial("tcp", e.ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	p := NetPipe(nc)
	p.HandshakeWrites[0] = shaping.HandshakeWrite{At: time.Now(), Allowance: clientPad, Extra: clientPad}
	added, err := e.client.AddPipe(ctx, p, PipeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got := e.client.ShapingReadings().Accounts["handshake"].ConsumedBytes; got != clientPad {
		t.Fatalf("client after join: %d", got)
	}
	for {
		ev, err := e.server.NextEvent(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if ev.Kind == EventPipeJoined && ev.PipeID == added.ID() {
			break
		}
	}
	if got := e.server.ShapingReadings().Accounts["handshake"].ConsumedBytes; got != 2*serverPad {
		t.Fatalf("server after join: %d", got)
	}
}

// A join that fails before its pipe starts spends none of its carrier's
// handshake padding.
func TestHandshakePaddingNotSpentOnFailedJoin(t *testing.T) {
	e := newMPEnv(t, shapedMPConfig(), shapedMPConfig())
	before := e.client.ShapingReadings().Accounts["handshake"].ConsumedBytes
	a, b := net.Pipe()
	_ = b.Close() // the join's Hello fails
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	p := NetPipe(a)
	p.HandshakeWrites[0] = shaping.HandshakeWrite{At: time.Now(), Allowance: 1000, Extra: 1000}
	if _, err := e.client.AddPipe(ctx, p, PipeOptions{}); err == nil {
		t.Fatal("join on a dead carrier succeeded")
	}
	if got := e.client.ShapingReadings().Accounts["handshake"].ConsumedBytes; got != before {
		t.Fatalf("spent %d after a failed join, want %d", got, before)
	}
}

// SetShaper without a budget function installs Lightweight: the cover
// account of the previous budget is no longer in force, so it pays nothing.
func TestSetShaperNilBudgetIsUnset(t *testing.T) {
	e := newMPEnv(t, mpConfig(), mpConfig())
	mustSetShaper(t, e.client, func(ShapedPipe) shaping.Shaper { return nil }, func() shaping.Budget {
		b := withCover(shaping.Lightweight(), shaping.Account{Ceiling: 5, Initial: 5})
		b.NoInjection = true
		return b
	})
	if got := shapingAccount(e.client, "cover").Left; got != 5 {
		t.Fatalf("left %d with a budget", got)
	}
	mustSetShaper(t, e.client, func(ShapedPipe) shaping.Shaper { return nil }, nil)
	eff := lockedValue(e.client, e.client.s.ShapeLimitsInForce)
	_, coverCharge := lockedValue(e.client, e.client.s.ShapeNames).Charge("cover")
	if left := shapingAccount(e.client, "cover").Left; left != 0 || coverCharge || eff.NoInjection {
		t.Fatalf("left %d, cover charge %v, limits %+v", left, coverCharge, eff)
	}
}

// The layer asks for parameters before sending its Reply. Even if none can
// be carried, that request has already drawn the session's direction budget.
func TestEstablishKeepsFirstBudget(t *testing.T) {
	const extra = 248
	cfg := mpConfig()
	var draws int
	cfg.Shaping = &ShapingPolicy{Budget: func() shaping.Budget {
		draws++
		if draws > 1 {
			return shaping.Lightweight()
		}
		return shaping.Budget{
			Accounts: map[string]shaping.Account{"handshake": {Kind: shaping.KindBalance, Ceiling: 100000, Initial: 100000}},
			Charges:  map[string][][]string{"handshake": {{"handshake"}}},
			Defaults: map[shaping.UnitClass]string{shaping.ClassHandshake: "handshake"},
		}
	}}
	e := newMPEnvOn(t, mpConfig(), &ListenerConfig{
		Config:        mpConfig(),
		SessionConfig: func(context.Context, *CarrierInfo, any) (*Config, error) { return cfg, nil },
		WrapPipe: WrapPipeFunc(func(_ context.Context, p PipeIO, h PipeHint) (PipeIO, error) {
			h.FirstBytes.Bytes(RecordSealed, nil)
			p.HandshakeWrites[0] = shaping.HandshakeWrite{At: time.Now(), Allowance: extra, Extra: extra}
			return p, nil
		}),
	})
	a := e.server.ShapingReadings().Accounts
	if _, ongoing := a["ongoing"]; ongoing || draws != 1 || a["handshake"].ConsumedBytes != extra || a["handshake"].Left != 100000-extra {
		t.Fatalf("%d budget draws, accounts %+v", draws, a)
	}
}
