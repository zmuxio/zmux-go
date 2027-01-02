package seal_test

import (
	"bytes"
	"context"
	"errors"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/seal"
	"github.com/zmuxio/zmux-go/seal/proto"
	"github.com/zmuxio/zmux-go/shaping"
)

type writesConn struct {
	net.Conn
	n  []int
	mu sync.Mutex
}

func (c *writesConn) Write(b []byte) (int, error) {
	c.mu.Lock()
	c.n = append(c.n, len(b))
	c.mu.Unlock()
	return c.Conn.Write(b)
}

func (c *writesConn) writes() []int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]int(nil), c.n...)
}

func testHandshakeBudget() shaping.Budget {
	return shaping.Lightweight()
}

func byName(want map[string]int) shaping.HandshakeShaper {
	return func(v *shaping.HandshakeView, p *shaping.UnitPlan) bool {
		p.PadTo = want[v.Handshake+"/"+v.Message]
		return true
	}
}

// The three messages of an Establish reach their lengths on the carrier, under
// the name of the profile's handshake.
func TestEstablishWireLengths(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	sh := byName(map[string]int{
		proto.HandshakeEstablish + "/hello": 1500, proto.HandshakeEstablish + "/reply": 1700, proto.HandshakeEstablish + "/finish": 800,
	})
	for _, tc := range []struct {
		profile             proto.Profile
		hello, reply, final int
	}{
		{proto.ProfileEstablishPSK, 1500, 1700, 800},
		{proto.ProfileEstablishPSKAES, 1500, 1700, 800},
	} {
		f := newFixture(t)
		f.client.AllowedProfiles = []proto.Profile{tc.profile}
		f.client.ShapingBudget = testHandshakeBudget()
		f.server.ShapingBudget = f.client.ShapingBudget
		f.client.Shaper, f.server.Shaper = sh, sh
		a, b := net.Pipe()
		ca, cb := &writesConn{Conn: a}, &writesConn{Conn: b}
		cp, sp, cerr, serr := establishPair(t, ctx, &f.client, &f.server, zmux.NetPipe(ca), zmux.NetPipe(cb))
		if cerr != nil || serr != nil {
			t.Fatal(tc.profile, cerr, serr)
		}
		if cp.HandshakeWrites[0].Extra == 0 || sp.HandshakeWrites[0].Extra == 0 {
			t.Fatalf("%v: padding reported: client %d, server %d", tc.profile, cp.HandshakeWrites[0].Extra, sp.HandshakeWrites[0].Extra)
		}
		_ = cp.W.Close()
		_ = sp.W.Close()
		cw, sw := ca.writes(), cb.writes()
		if len(cw) != 2 || cw[0] != tc.hello || cw[1] != tc.final || len(sw) != 1 || sw[0] != tc.reply {
			t.Fatalf("%v: client writes %v, server writes %v", tc.profile, cw, sw)
		}
	}
}

// An Establish is asked under the name "establish" only: a plan for another
// name is never applied to it.
func TestEstablishHandshakeName(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var mu sync.Mutex
	var names, variants []string
	sh := func(v *shaping.HandshakeView, p *shaping.UnitPlan) bool {
		mu.Lock()
		names = append(names, v.Handshake+"/"+v.Message)
		variants = append(variants, v.Variant)
		mu.Unlock()
		if v.Handshake != "future_handshake" {
			return false
		}
		p.PadTo = 5000
		return true
	}
	f := newFixture(t)
	f.client.Shaper, f.server.Shaper = sh, sh
	a, b := net.Pipe()
	dialed, accepted := zmux.NetPipe(a), zmux.NetPipe(b)
	dialed.Variant, accepted.Variant = "dialed", "accepted"
	cp, sp, cerr, serr := establishPair(t, ctx, &f.client, &f.server, dialed, accepted)
	if cerr != nil || serr != nil {
		t.Fatal(cerr, serr)
	}
	_ = cp.W.Close()
	_ = sp.W.Close()
	if cp.HandshakeWrites[0].Extra != 0 || sp.HandshakeWrites[0].Extra != 0 {
		t.Fatalf("padded: client %d, server %d", cp.HandshakeWrites[0].Extra, sp.HandshakeWrites[0].Extra)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, n := range names {
		if !strings.HasPrefix(n, "establish/") {
			t.Fatalf("asked %v", names)
		}
	}
	if len(names) != 3 {
		t.Fatalf("asked %v", names)
	}
	if want := []string{"dialed", "accepted", "dialed"}; !slices.Equal(variants, want) {
		t.Fatalf("variants %q, want %q", variants, want)
	}
}

// A failing hook is no plan, and limits apply to a plan.
func TestEstablishHookPanicAndLimits(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	run := func(mod func(*fixture)) [2]int {
		f := newFixture(t)
		mod(f)
		a, b := net.Pipe()
		ca := &writesConn{Conn: a}
		cp, sp, cerr, serr := establishPair(t, ctx, &f.client, &f.server, zmux.NetPipe(ca), zmux.NetPipe(b))
		if cerr != nil || serr != nil {
			t.Fatal(cerr, serr)
		}
		_ = cp.W.Close()
		_ = sp.W.Close()
		w := ca.writes()
		return [2]int{w[0], w[1]}
	}
	base := run(func(*fixture) {})
	got := run(func(f *fixture) {
		f.client.Shaper = func(*shaping.HandshakeView, *shaping.UnitPlan) bool { panic("x") }
	})
	if got != base {
		t.Fatalf("panic: %v, want %v", got, base)
	}
	got = run(func(f *fixture) {
		f.client.Shaper = byName(map[string]int{proto.HandshakeEstablish + "/hello": 900})
		f.client.ShapingLimits.NoPadding = true
	})
	if got != base {
		t.Fatalf("no padding: %v, want %v", got, base)
	}
}

// Hello, Reply and Confirm of a Join reach their lengths on the carrier; the
// Reply stays within 3 times what it received where that applies.
func TestJoinWireLengths(t *testing.T) {
	for _, tc := range []struct {
		name         string
		mode         zmux.RecordMode
		within       bool
		reply, wantR int
	}{
		{"sealed", zmux.RecordSealed, false, 1500, 1500},
		{"trusted", zmux.RecordTrusted, false, 1500, 1500},
		{"bound", zmux.RecordBound, false, 1500, 1500},
		{"sealed-limit", zmux.RecordSealed, true, 60000, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			f := newFixture(t)
			f.server.AllowRecordMode = anyMode
			exp := bytes.Repeat([]byte{7}, 32)
			hello := 1300
			if tc.within {
				hello = 0
			}
			sh := byName(map[string]int{"join/hello": hello, "join/hello_early": hello, "join/reply": tc.reply, "join/confirm": 800})
			var mu sync.Mutex
			var accepted []*writesConn
			wrapConn := func(nc net.Conn) zmux.PipeIO {
				if tc.mode == zmux.RecordBound {
					return zmux.NetPipe(&secureConn{Conn: nc, exp: exp})
				}
				return zmux.NetPipe(nc)
			}
			wrap := func(ctx context.Context, p zmux.PipeIO, h zmux.PipeHint) (zmux.PipeIO, error) {
				wc := &writesConn{Conn: p.W.(net.Conn)}
				mu.Lock()
				accepted = append(accepted, wc)
				mu.Unlock()
				return f.server.WrapPipe(ctx, wrapConn(wc), h)
			}
			l, addr := listen(t, ctx, &zmux.ListenerConfig{
				Config:   &zmux.Config{Multipath: zmux.MultipathConfig{SteadyAttachments: 4}, Security: zmux.SecurityConfig{AllowRecordMode: anyMode}, Shaping: zmux.ShapingConfig{Shaper: &zmux.ShapingPolicy{Budget: testHandshakeBudget, Handshake: sh}}},
				WrapPipe: zmux.WrapPipeFunc(wrap),
			})
			cc := f.client
			cc.RecordMode = tc.mode
			p, err := seal.Establish(ctx, wrapConn(dial(t, addr)), &cc)
			if err != nil {
				t.Fatal(err)
			}
			c, err := zmux.Start(ctx, p, zmux.RoleClient, &zmux.Config{Multipath: zmux.MultipathConfig{SteadyAttachments: 4}, Shaping: zmux.ShapingConfig{Shaper: &zmux.ShapingPolicy{Budget: testHandshakeBudget, Handshake: sh}}, Security: zmux.SecurityConfig{RecordPolicy: func(zmux.RecordPolicyInput) zmux.RecordMode { return tc.mode }}})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = c.Close() }()
			s, err := l.Accept(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = s.Close() }()
			echo(t, ctx, c, s)
			jc := &writesConn{Conn: dial(t, addr)}
			if _, err := c.AddPipe(ctx, wrapConn(jc), zmux.PipeOptions{}); err != nil {
				t.Fatalf("join: %v", err)
			}
			echo(t, ctx, c, s)
			cw := jc.writes()
			mu.Lock()
			sw := accepted[len(accepted)-1].writes()
			mu.Unlock()
			if len(cw) < 1 || len(sw) < 1 {
				t.Fatalf("writes %v %v", cw, sw)
			}
			if tc.within {
				if sw[0] > 3*cw[0] || sw[0] < 3*cw[0]-3 {
					t.Fatalf("hello %d, reply %d", cw[0], sw[0])
				}
				return
			}
			if cw[0] != hello || sw[0] != tc.wantR {
				t.Fatalf("client %v, server %v", cw, sw)
			}
			if tc.mode != zmux.RecordBound && (len(cw) < 2 || cw[1] != 800) {
				t.Fatalf("confirm: client %v", cw)
			}
			st := c.Shaping().Readings()
			if _, cover := st.Accounts["cover"]; st.Accounts["handshake"].ConsumedBytes == 0 || st.Accounts["ongoing"].ConsumedBytes != 0 || cover {
				t.Fatalf("readings %+v", st)
			}
		})
	}
}

// Shaping counts application data in the length of each message: with one
// plan, data of 0, 1, 100 and 256 bytes gives the same lengths on the carrier.
func TestEstablishShapingHidesAppData(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	sh := byName(map[string]int{
		proto.HandshakeEstablish + "/hello": 1536, proto.HandshakeEstablish + "/reply": 1536, proto.HandshakeEstablish + "/finish": 512,
	})
	var first []int
	for _, n := range []int{0, 1, 100, 256} {
		f := newFixture(t)
		f.client.ShapingBudget = testHandshakeBudget()
		f.server.ShapingBudget = testHandshakeBudget()
		f.client.Shaper, f.server.Shaper = sh, sh
		data := func(context.Context, seal.AppDataRequest) ([]byte, error) { return bytes.Repeat([]byte{1}, n), nil }
		f.client.AppData, f.server.AppData = data, data
		a, b := net.Pipe()
		ca, cb := &writesConn{Conn: a}, &writesConn{Conn: b}
		cp, sp, cerr, serr := establishPair(t, ctx, &f.client, &f.server, zmux.NetPipe(ca), zmux.NetPipe(cb))
		if cerr != nil || serr != nil {
			t.Fatal(n, cerr, serr)
		}
		_ = cp.W.Close()
		_ = sp.W.Close()
		got := append(ca.writes(), cb.writes()...)
		t.Logf("app data %d: writes %v", n, got)
		if first == nil {
			first = got
		} else if !slices.Equal(got, first) {
			t.Fatalf("app data %d: writes %v, with none %v", n, got, first)
		}
	}
}

func establishBudget() shaping.Budget {
	balance := shaping.Account{Kind: shaping.KindBalance, Initial: 100000, Ceiling: 100000}
	return shaping.Budget{
		Accounts: map[string]shaping.Account{"wire": balance, "handshake": balance},
		Charges:  map[string][][]string{"wire": {{"wire"}}, "handshake": {{"handshake"}}},
		Defaults: map[shaping.UnitClass]string{
			shaping.ClassRecord: "wire", shaping.ClassDatagram: "wire",
			shaping.ClassCover: "wire", shaping.ClassHandshake: "handshake",
		},
	}
}

type firstRecordPadding struct {
	start chan<- shaping.Meters
}

func (firstRecordPadding) Capabilities() shaping.Caps { return shaping.CapPlan | shaping.CapBudget }
func (f firstRecordPadding) OnEvent(e *shaping.Event, _ *shaping.Effects) {
	if e.Kind == shaping.EventStart && f.start != nil {
		m := e.Meters
		m.Accounts = slices.Clone(m.Accounts)
		select {
		case f.start <- m:
		default:
		}
	}
}
func (firstRecordPadding) BeginRecords() shaping.RecordCursor {
	return shaping.RecordFunc(func(v shaping.RecordView) (p shaping.RecordPlan) {
		if v.Seq == 0 {
			p.Pad = 113
		}
		return p
	})
}

func TestEstablishSessionBudget(t *testing.T) {
	t.Run("same", func(t *testing.T) { checkEstablishBudget(t, false) })
	t.Run("reordered", func(t *testing.T) { checkEstablishBudget(t, true) })
}

func checkEstablishBudget(t *testing.T, reordered bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	f := newFixture(t)
	sh := byName(map[string]int{"establish/hello": 1500, "establish/reply": 1450, "establish/finish": 800})
	f.client.Shaper, f.server.Shaper = sh, sh
	f.client.ShapingBudget, f.server.ShapingBudget = establishBudget(), establishBudget()
	if reordered {
		// Handle 2 in seal selects handshake, but in the session it
		// selects wire. The session must resolve the original selection.
		f.client.ShapingBudget.Charges["extra"] = [][]string{{"wire"}}
		f.client.Shaper = func(v *shaping.HandshakeView, p *shaping.UnitPlan) bool {
			p.Charge, _ = v.Charges.Charge("handshake")
			return sh(v, p)
		}
	}
	cfg := &zmux.Config{Shaping: zmux.ShapingConfig{Shaper: &zmux.ShapingPolicy{
		Factory:         func(zmux.ShapedPipe) shaping.Shaper { return firstRecordPadding{} },
		DirectionBudget: func(zmux.Role) func() shaping.Budget { return establishBudget },
	}}}
	reply := make(chan shaping.HandshakeWrites, 1)
	// Exercise both a stable selection and a one-shot selection. The
	// listener must retain the first configuration it draws.
	selected := cfg
	l, addr := listen(t, ctx, &zmux.ListenerConfig{
		SessionConfig: func(context.Context, *zmux.SessionRequest) (*zmux.Config, error) {
			c := selected
			if !reordered {
				selected = nil
			}
			return c, nil
		},
		WrapPipe: zmux.WrapPipeFunc(func(ctx context.Context, p zmux.PipeIO, h zmux.PipeHint) (zmux.PipeIO, error) {
			q, err := f.server.WrapPipe(ctx, p, h)
			reply <- q.HandshakeWrites
			return q, err
		}),
	})
	p, err := seal.Establish(ctx, zmux.NetPipe(dial(t, addr)), &f.client)
	if err != nil {
		t.Fatal(err)
	}
	client, err := zmux.Start(ctx, p, zmux.RoleClient, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Abort(0, "")
	server, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Abort(0, "")
	settleFirstRecords(t, ctx, client, server)
	check := func(side string, c *zmux.Conn, writes shaping.HandshakeWrites) {
		t.Helper()
		want := writes[0].Extra + writes[1].Extra
		a := c.Shaping().Readings().Accounts
		if _, ongoing := a["ongoing"]; ongoing || len(a) != 2 || want == 0 || a["handshake"].ConsumedBytes != want ||
			a["handshake"].CreditedBytes != 100000 || a["handshake"].Left != 100000-want ||
			a["wire"].CreditedBytes != 100000 || a["wire"].ConsumedBytes != 113 {
			t.Errorf("%s: want handshake %d and wire 113, got %+v", side, want, a)
		}
	}
	check("server", server, <-reply)
	check("client", client, p.HandshakeWrites)
}

// The first answer can reach the client before the server has settled its
// write. A subsequent request from the same writer must follow settlement.
func settleFirstRecords(t *testing.T, ctx context.Context, client, server *zmux.Conn) {
	t.Helper()
	for _, c := range []*zmux.Conn{client, server} {
		if _, err := c.Observation().Ping(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

// The reply carries the transport parameters before the Gate has the
// client's message 3. Only the committed peer can select the session.
func TestReplyBudgetAfterCommit(t *testing.T) {
	for _, tc := range []struct {
		name    string
		pad     int
		delay   time.Duration
		wantErr string
	}{
		{"padding", 1800, 0, ""},
		{"delay", 0, time.Millisecond, ""},
		{"both", 1800, time.Millisecond, ""},
		{"plain", 0, 0, ""},
		{"unset", 1800, 0, "shaping"},
		{"shortfall", 1800, 0, "shaping"},
		{"redirect", 1800, 0, "shaping"},
		{"transport", 1800, 0, "transport parameters"},
		{"budget error", 1800, 0, "budget callback"},
		{"config error", 1800, 0, "denied"},
		{"config panic", 1800, 0, "panicked"},
		{"padding disabled", 1800, 0, "shaping"},
		{"pause disabled", 0, time.Millisecond, "shaping"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			f := newFixture(t)
			f.server.Shaper = func(_ *shaping.HandshakeView, p *shaping.UnitPlan) bool {
				p.PadTo, p.Delay = tc.pad, tc.delay
				return true
			}
			if tc.name != "unset" {
				f.server.ShapingBudget = establishBudget()
				f.server.ShapingBudget.MaxAddedDelay = time.Millisecond
			}
			start := make(chan shaping.Meters, 1)
			mp := &zmux.Config{Multipath: zmux.MultipathConfig{SteadyAttachments: 4, ResumeTimeout: time.Minute}}
			var calls, draws int
			var reply shaping.HandshakeWrite
			l, err := zmux.NewListener(&zmux.ListenerConfig{
				Config: mp,
				SessionConfig: func(_ context.Context, r *zmux.SessionRequest) (*zmux.Config, error) {
					calls++
					var cfg *zmux.Config
					if peer := r.Admitted.(*seal.Peer); peer.Value == "client 1" && bytes.Equal(peer.Handle, f.handle) {
						cfg = mp.Clone()
						cfg.Shaping.Shaper = &zmux.ShapingPolicy{
							Factory: func(zmux.ShapedPipe) shaping.Shaper { return firstRecordPadding{start} },
							Budget: func() shaping.Budget {
								draws++
								b := establishBudget()
								b.MaxAddedDelay = time.Millisecond
								switch tc.name {
								case "budget error":
									panic("budget")
								case "shortfall":
									b.Accounts["handshake"] = shaping.Account{Kind: shaping.KindBalance, Ceiling: 1, Initial: 1}
								case "redirect":
									b.Charges["handshake"] = [][]string{{"wire"}}
								}
								return b
							},
						}
						switch tc.name {
						case "config panic":
							panic("config")
						case "config error":
							return nil, errors.New("denied")
						case "padding disabled":
							cfg.Shaping.Limits.NoPadding = true
						case "pause disabled":
							cfg.Shaping.Limits.NoPause = true
						case "transport":
							cfg.MaxIncomingStreams = 7
						}
					}
					return cfg, nil
				},
				WrapPipe: zmux.WrapPipeFunc(func(ctx context.Context, p zmux.PipeIO, h zmux.PipeHint) (zmux.PipeIO, error) {
					q, err := f.server.WrapPipe(ctx, p, h)
					reply = q.HandshakeWrites[0]
					return q, err
				}),
			})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = l.Close() }()
			left, right := net.Pipe()
			done := make(chan error, 1)
			go func() { done <- l.HandlePipe(ctx, zmux.NetPipe(right), zmux.PipeHint{}) }()
			reader := &readCount{Conn: left}
			p, err := seal.Establish(ctx, zmux.NetPipe(reader), &f.client)
			if err != nil {
				t.Fatal(err, <-done)
			}
			before := reader.reads()
			m, err := p.R.(zmux.MessageReader).ReadMessage(zmux.MaxRecordSize)
			if err != nil {
				zmux.ClosePipeIO(p)
				t.Fatal(err, <-done)
			}
			inReply := reader.reads() == before
			size := m.Len()
			client, err := zmux.Start(ctx, zmux.PrefixedMessagePipe(p, m, nil), zmux.RoleClient, mp)
			if client != nil {
				defer client.Abort(0, "")
			}
			serverErr := <-done
			wantDraws := 1
			if tc.name == "transport" || strings.HasPrefix(tc.name, "config ") {
				wantDraws = 0
			}
			if !inReply || size == 0 || calls != 1 || draws != wantDraws {
				t.Fatalf("in Reply %v, parameters size %d, SessionConfig calls %d, draws %d, HandlePipe %v", inReply, size, calls, draws, serverErr)
			}
			if reply.Delay != tc.delay || (reply.Extra != 0) != (tc.pad != 0) || tc.pad != 0 && reply.Baseline+reply.Extra != uint64(tc.pad) {
				t.Fatalf("Reply %+v", reply)
			}
			if tc.wantErr != "" {
				if serverErr == nil || !strings.Contains(serverErr.Error(), tc.wantErr) || l.Stats().Rejected != 1 {
					t.Fatalf("HandlePipe = %v, want %q rejection, stats %+v", serverErr, tc.wantErr, l.Stats())
				}
				code := zmux.TransportConnectionRefused
				if tc.name == "config panic" || tc.name == "budget error" {
					code = zmux.TransportInternalError
				}
				checkRemoteClose(t, ctx, client, err, code)
				return
			}
			if serverErr != nil || err != nil {
				t.Fatalf("HandlePipe = %v, Start = %v", serverErr, err)
			}
			server, err := l.Accept(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer server.Abort(0, "")
			settleFirstRecords(t, ctx, client, server)
			select {
			case m := <-start:
				if m.WireOut != reply.Baseline+reply.Extra || len(m.Accounts) != 2 ||
					m.Accounts[0].Consumed != reply.Extra || m.Accounts[1].Left != 100000 {
					t.Fatalf("first shaper event %+v, reply %+v", m, reply)
				}
			default:
				t.Fatal("missing first shaper event")
			}
			a := server.Shaping().Readings().Accounts
			if len(a) != 2 || a["handshake"].ConsumedBytes != reply.Extra ||
				a["handshake"].Left != 100000-reply.Extra || a["wire"].ConsumedBytes != 113 ||
				server.Shaping().Stats().StallSpent != tc.delay {
				t.Fatalf("want handshake %d, delay %v and wire 113, got %+v, %+v", reply.Extra, tc.delay, a, server.Shaping().Stats())
			}
		})
	}
}
