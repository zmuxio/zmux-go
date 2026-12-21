package zmux

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go/shaping"
)

// shapedMPConfig is mpConfig with shaping enabled under Lightweight, whose
// open account "handshake" meters handshake padding; a session without
// shaping has no accounts.
func shapedMPConfig() *Config {
	c := mpConfig()
	c.Shaping.Shaper = &ShapingPolicy{}
	return c
}

func paidWrite(b shaping.Budget, n uint64) shaping.HandshakeWrite {
	var h HandshakePayer
	if h.Allowance(b, shaping.Limits{}, nil, 0) < n {
		panic("insufficient test handshake budget")
	}
	r, ok := h.Receipt(0, n)
	if !ok {
		panic("unpaid test handshake")
	}
	return shaping.HandshakeWrite{At: time.Now(), Allowance: n, Extra: n, Charge: r}
}

// A handshake's padding is metered once by the session its carrier becomes part
// of: at the start, and on either side of a join.
func TestHandshakePaddingOnEveryAttachment(t *testing.T) {
	const serverPad, clientPad = 700, 1000
	e := newMPEnvOn(t, shapedMPConfig(), &ListenerConfig{Config: shapedMPConfig(), InstanceID: []byte("instance"),
		WrapPipe: WrapPipeFunc(func(_ context.Context, p PipeIO, _ PipeHint) (PipeIO, error) {
			p.HandshakeWrites[0] = paidWrite(shaping.Lightweight(), serverPad)
			return p, nil
		})})
	if got := e.server.Shaping().Readings().Accounts["handshake"].ConsumedBytes; got != serverPad {
		t.Fatalf("server after start: %d", got)
	}
	nc, err := net.Dial("tcp", e.ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	p := NetPipe(nc)
	p.HandshakeWrites[0] = paidWrite(shaping.Lightweight(), clientPad)
	added, err := e.client.AddPipe(ctx, p, PipeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got := e.client.Shaping().Readings().Accounts["handshake"].ConsumedBytes; got != clientPad {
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
	if got := e.server.Shaping().Readings().Accounts["handshake"].ConsumedBytes; got != 2*serverPad {
		t.Fatalf("server after join: %d", got)
	}
}

// A join that fails before its pipe starts spends none of its carrier's
// handshake padding.
func TestHandshakePaddingNotSpentOnFailedJoin(t *testing.T) {
	e := newMPEnv(t, shapedMPConfig(), shapedMPConfig())
	before := e.client.Shaping().Readings().Accounts["handshake"].ConsumedBytes
	a, b := net.Pipe()
	_ = b.Close() // the join's Hello fails
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	p := NetPipe(a)
	p.HandshakeWrites[0] = paidWrite(shaping.Lightweight(), 1000)
	if _, err := e.client.AddPipe(ctx, p, PipeOptions{}); err == nil {
		t.Fatal("join on a dead carrier succeeded")
	}
	if got := e.client.Shaping().Readings().Accounts["handshake"].ConsumedBytes; got != before {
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

// An offer the layer cannot fit still selects the session's base Config.
// Asking for the record must not draw its direction budget.
func TestEstablishKeepsFirstBudget(t *testing.T) {
	const extra = 248
	cfg := mpConfig()
	var draws int
	budget := func() shaping.Budget {
		return shaping.Budget{
			Accounts: map[string]shaping.Account{"handshake": {Kind: shaping.KindBalance, Ceiling: 100000, Initial: 100000}},
			Charges:  map[string][][]string{"handshake": {{"handshake"}}},
			Defaults: map[shaping.UnitClass]string{shaping.ClassHandshake: "handshake"},
		}
	}
	cfg.Shaping.Shaper = &ShapingPolicy{Budget: func() shaping.Budget {
		draws++
		if draws > 1 {
			return shaping.Lightweight()
		}
		return budget()
	}}
	e := newMPEnvOn(t, mpConfig(), &ListenerConfig{
		Config:      mpConfig(),
		OfferConfig: func(context.Context, *OfferRequest) *Config { return cfg },
		WrapPipe: WrapPipeFunc(func(_ context.Context, p PipeIO, h PipeHint) (PipeIO, error) {
			if o, err := h.Setup.Offer(RecordSealed, FramingRecords, nil); err != nil || len(o.Record()) == 0 || draws != 0 {
				t.Error("expected an offer before the direction budget was drawn")
			}
			p.HandshakeWrites[0] = paidWrite(budget(), extra)
			return p, nil
		}),
	})
	a := e.server.Shaping().Readings().Accounts
	if _, ongoing := a["ongoing"]; ongoing || draws != 1 || a["handshake"].ConsumedBytes != extra || a["handshake"].Left != 100000-extra {
		t.Fatalf("%d budget draws, accounts %+v", draws, a)
	}
}

// A real shortfall must reach the caller of HandlePipe and the listener
// counters even when standalone parameters reached the peer first.
func TestHandshakeBudgetRejection(t *testing.T) {
	cfg := &Config{Shaping: ShapingConfig{Shaper: &ShapingPolicy{Budget: func() shaping.Budget {
		b := shaping.Lightweight()
		b.Accounts["handshake"] = shaping.Account{Kind: shaping.KindBalance, Initial: 1, Ceiling: 1}
		return b
	}}}}
	l := mustNewListener(&ListenerConfig{Config: cfg, WrapPipe: WrapPipeFunc(func(_ context.Context, p PipeIO, _ PipeHint) (PipeIO, error) {
		b := shaping.Lightweight()
		b.Accounts["handshake"] = shaping.Account{Initial: 2, Ceiling: 2}
		p.HandshakeWrites[0] = paidWrite(b, 2)
		return p, nil
	})})
	defer func() { _ = l.Close() }()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	a, b := net.Pipe()
	done := make(chan error, 1)
	go func() { done <- l.HandlePipe(ctx, NetPipe(b), PipeHint{}) }()
	client, err := Start(ctx, NetPipe(a), RoleClient, nil)
	if err == nil {
		err = client.Wait()
	}
	serverErr := <-done
	if err == nil || serverErr == nil || !strings.Contains(serverErr.Error(), "shaping") || l.Stats().Rejected != 1 {
		t.Fatalf("Start = %v, HandlePipe = %v, stats %+v", err, serverErr, l.Stats())
	}
}

func TestHandshakeFailureBeforeEarlyReturn(t *testing.T) {
	a, b := net.Pipe()
	defer func() { _ = b.Close() }()
	p := NetPipe(a)
	p.HandshakeWrites[0] = paidWrite(shaping.Lightweight(), 2)
	cfg := &Config{Security: SecurityConfig{EarlyData: EarlyData{ReturnBeforeEstablished: true}}, Shaping: ShapingConfig{Shaper: &ShapingPolicy{Budget: func() shaping.Budget {
		budget := shaping.Lightweight()
		budget.Accounts["handshake"] = shaping.Account{Kind: shaping.KindBalance, Initial: 1, Ceiling: 1}
		return budget
	}}}}
	c, err := Start(t.Context(), p, RoleClient, cfg)
	if c != nil {
		defer c.Abort(0, "")
	}
	if c != nil || !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Start returned connection %v, error %v", c != nil, err)
	}
}

func TestHandshakeChargePreservesPayment(t *testing.T) {
	b := shaping.Lightweight()
	b.Accounts["handshake"] = shaping.Account{Initial: 20, Ceiling: 100}
	b.Accounts["second"] = shaping.Account{Initial: 100, Ceiling: 100}
	b.Charges[b.Defaults[shaping.ClassHandshake]] = [][]string{{"handshake", "second"}}
	var writes shaping.HandshakeWrites
	var h HandshakePayer
	for i, extra := range []uint64{10, 110} {
		allowance := h.Allowance(b, shaping.Limits{}, writes[:i], 0)
		if allowance < extra || i == 1 && allowance != 110 {
			t.Fatalf("message %d allowance %d", i, allowance)
		}
		r, ok := h.Receipt(0, extra)
		if !ok {
			t.Fatalf("message %d unpaid", i)
		}
		writes[i] = shaping.HandshakeWrite{At: time.Now(), Extra: extra, Allowance: extra, Charge: r}
	}
	// Neither the sender's later edits nor the receiver's larger balance
	// may redirect the second message's payment.
	final := b.Clone()
	b.Charges[b.Defaults[shaping.ClassHandshake]][0][0] = "changed"
	final.Accounts["handshake"] = shaping.Account{Initial: 100, Ceiling: 100}
	cfg := shapedMPConfig()
	cfg.Shaping.Shaper.Budget = func() shaping.Budget { return final }
	e := newMPEnvOn(t, shapedMPConfig(), &ListenerConfig{Config: cfg,
		WrapPipe: WrapPipeFunc(func(_ context.Context, p PipeIO, _ PipeHint) (PipeIO, error) {
			p.HandshakeWrites = writes
			return p, nil
		})})
	r := e.server.Shaping().Readings().Accounts
	if r["handshake"].ConsumedBytes != 20 || r["handshake"].ShortBytes != 100 || r["second"].ConsumedBytes != 100 {
		t.Fatalf("payment changed: %+v", r)
	}
}

func TestCarriedGrantKeepsPendingLocator(t *testing.T) {
	cfg := mpConfig()
	cfg.MaxIncomingStreams = 256
	cfg.Windows.InitialConnectionReceiveWindow = 32 << 20
	cfg.Timeouts.JoinTimeout = time.Second
	l := mustNewListener(&ListenerConfig{Config: cfg, MemoryBudget: NewMemoryBudget(16 << 20)})
	defer func() { _ = l.Close() }()
	for _, tc := range []struct {
		streams, window int64
		wantErr         bool
	}{
		{256, 32 << 20, false},
		{512, 24 << 20, false},
		{127, 32 << 20, true},
		{256, 1 << 20, true},
	} {
		bp := l.newBootstrap(newAttachment(l, false))
		offer, err := bp.replyOffer(t.Context(), nil, RecordSealed, FramingRecords, nil, new(SetupControl))
		if err != nil || len(offer.Record()) == 0 || bp.cc.Local.MaxStreamsBidi != 128 {
			t.Fatal("missing initial grant")
		}
		if err := offer.Prepare(); err != nil {
			t.Fatal(err)
		}
		offer.Commit()
		window := bp.cc.Local.InitialMaxData
		if window <= 1<<20 || window >= 24<<20 {
			t.Fatalf("expected a memory-limited grant, got %d", window)
		}
		loc := string(bp.cc.Local.Locator)
		before := l.registry.joinTarget(loc)
		final := cfg.Clone()
		final.MaxIncomingStreams, final.Windows.InitialConnectionReceiveWindow = tc.streams, tc.window
		final.Timeouts.JoinTimeout = 10 * time.Second
		err = bp.adoptOffer(final)
		after := l.registry.joinTarget(loc)
		bp.discardTest()
		if tc.wantErr {
			if !errors.Is(err, ErrInvalidConfig) {
				t.Errorf("accepted grant above target %+v: %v", tc, err)
			}
			continue
		}
		if err != nil || bp.cc.Local.MaxStreamsBidi != 128 || bp.cc.Local.InitialMaxData != window ||
			before == nil || after != before {
			t.Errorf("target %+v: adopt %v, pending locator %v -> %v", tc, err, before, after)
		}
	}
	if got := l.cfg.MemoryBudget.Used(); got != 0 {
		t.Fatalf("offer leaked %d bytes", got)
	}
}

func TestJoinPaymentFailureIsLocal(t *testing.T) {
	for _, name := range []string{"outgoing", "incoming", "incoming with activation"} {
		t.Run(name, func(t *testing.T) {
			cc, sc := shapedMPConfig(), shapedMPConfig()
			short := func() shaping.Budget {
				b := shaping.Lightweight()
				b.Accounts["handshake"] = shaping.Account{Initial: 1, Ceiling: 2}
				return b
			}
			cc.Shaping.Shaper.Budget, sc.Shaping.Shaper.Budget = short, short
			if name == "incoming with activation" {
				sc.Hooks.BeforeActive = func(_ context.Context, p ActivePoint) error {
					if !p.Bootstrap {
						t.Error("activation ran before payment")
					}
					return nil
				}
			}
			e := newMemMPEnv(t, cc, sc)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			budget := short()
			budget.Accounts["handshake"] = shaping.Account{Initial: 2, Ceiling: 2}
			write := paidWrite(budget, 2)
			a, b := net.Pipe()
			cp, sp := NetPipe(a), NetPipe(b)
			if name == "outgoing" {
				cp.HandshakeWrites[0] = write
			} else {
				sp.HandshakeWrites[0] = write
			}
			done := make(chan error, 1)
			go func() { done <- e.lst.HandlePipe(ctx, sp, PipeHint{}) }()
			_, clientErr := e.client.AddPipe(ctx, cp, PipeOptions{})
			serverErr := <-done
			local := serverErr
			if name == "outgoing" {
				local = clientErr
			}
			if !errors.Is(local, ErrInvalidConfig) {
				t.Errorf("lost payment error: client %v, server %v", clientErr, serverErr)
			}
			for _, c := range []*Conn{e.client, e.server} {
				if _, err := c.Observation().Ping(ctx); err != nil {
					t.Fatalf("bootstrap failed: %v", err)
				}
				if got := c.Shaping().Readings().Accounts["handshake"]; got.Left != 1 || got.ConsumedBytes != 0 {
					t.Fatalf("partial transfer: %+v", got)
				}
			}
		})
	}
}
