package zmux

import (
	"context"
	"errors"
	"io"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/leakcheck"
	"github.com/zmuxio/zmux-go/shaping"
	"github.com/zmuxio/zmux-go/varint"
)

// shapedParams is the record of the parameters record a shaped
// listener writes first on a new carrier, before reading anything of it:
// its sessions pad every record to padTo, with floor as the padding
// budget, on a session clock that never moves.
func shapedParams(t *testing.T, padTo int, floor uint64) (wireLen, padding int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cfg := mpConfig()
	cfg.Runtime.ClockDomain = NewClockDomain(timeshim.NewFake(time.Unix(1, 0)))
	k := &kindRecorder{padTo: padTo}
	cfg.Shaping.Shaper = &ShapingPolicy{Factory: k.factory, Budget: func() shaping.Budget { return windowBudget(50000, floor, time.Second) }}
	l := mustNewListener(&ListenerConfig{Config: cfg})
	defer func() { _ = l.Close() }()
	a, b := tcpPair(t)
	defer func() { _ = a.Close() }()
	go func() { _ = l.HandlePipe(ctx, NetPipe(secureTestConn{b}), PipeHint{}) }()
	_ = a.SetReadDeadline(time.Now().Add(5 * time.Second))
	rec := readParamsRecord(t, a)
	return len(rec), paramsPadding(rec)
}

func paramsPadding(rec []byte) int {
	// Size, then the QX_TRANSPORT_PARAMETERS frame (type, length, block);
	// the rest of the record is padding.
	_, n := varint.ConsumeVarint(rec)
	_, m := varint.ConsumeVarint(rec[n:])
	size, q := varint.ConsumeVarint(rec[n+m:])
	return len(rec) - (n + m + q + int(size))
}

// A known Establish uses the session's plan for its first standalone
// record. With room in the padding budget, a pad_to
// of 300 makes the whole record, Size field included, 300 bytes (raw TCP:
// no carrier overhead or tag).
func TestShapedListenerParamsPadTo(t *testing.T) {
	if n, _ := shapedParams(t, 300, 1<<20); n != 300 {
		t.Fatalf("shaped parameters record %d bytes, want 300", n)
	}
}

// The padding budget caps the first record (the window floor is all its
// padding may take, with no baseline before it): pad_to 300 under a floor
// of 40 bytes gives the unpadded record (its length varies with the GREASE
// parameter) with exactly 40 bytes of padding.
func TestShapedListenerParamsPadCapped(t *testing.T) {
	for _, floor := range []uint64{1, 40, 100} {
		n, pad := shapedParams(t, 300, floor)
		if pad != int(floor) || n >= 300 {
			t.Fatalf("floor %d: record %d bytes with %d padding, want the floor's %d", floor, n, pad, floor)
		}
	}
}

// readRecorder records what a carrier read.
type readRecorder struct {
	net.Conn
	mu  sync.Mutex
	got []byte
}

func (r *readRecorder) Read(p []byte) (int, error) {
	n, err := r.Conn.Read(p)
	r.mu.Lock()
	r.got = append(r.got, p[:n]...)
	r.mu.Unlock()
	return n, err
}

func (r *readRecorder) read() []byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.got)
}

// A shared carrier sends the candidate parameters before the Join Reply.
// Only the bootstrap draws a direction budget or selects a session.
func TestShapedListenerJoinGetsParamsThenReply(t *testing.T) {
	leakcheck.Check(t)
	cfg := mpConfig()
	var draws, selections atomic.Int32
	observed := make(chan uint64, 1)
	cfg.Shaping.Shaper = &ShapingPolicy{
		Factory: func(ShapedPipe) shaping.Shaper {
			return &fnShaper{caps: shaping.CapPlan | shaping.CapBudget, event: func(e *shaping.Event, _ *shaping.Effects) {
				if e.Kind == shaping.EventStart && e.Pipe != 0 {
					select {
					case observed <- e.Meters.WireOut:
					default:
					}
				}
			}, plan: func(v *shaping.RecordView, rp *shaping.RecordPlan) {
				if v.Seq == 0 {
					rp.PadTo = 300
				}
			}}
		},
		Budget: func() shaping.Budget {
			draws.Add(1)
			return windowBudget(50000, 1<<20, time.Second)
		},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	l := mustNewListener(&ListenerConfig{Config: cfg, SessionConfig: func(context.Context, *SessionRequest) (*Config, error) {
		selections.Add(1)
		return cfg, nil
	}})
	defer func() { _ = l.Close() }()
	handle := func() (net.Conn, <-chan error, *offerCounter) {
		a, b := net.Pipe()
		done := make(chan error, 1)
		count := &offerCounter{Conn: b}
		go func() { done <- l.HandlePipe(ctx, NetPipe(count), PipeHint{}) }()
		return a, done, count
	}
	a, bootstrapDone, _ := handle()
	client, err := Start(ctx, NetPipe(a), RoleClient, mpConfig())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close(); waitDone(t, client) })
	server, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close(); waitDone(t, server) })
	b, joinDone, count := handle()
	join := &readRecorder{Conn: b}
	if _, err := client.AddPipe(ctx, NetPipe(join), PipeOptions{}); err != nil {
		t.Fatal(err)
	}
	got := join.read()
	cl, n := core.Classify(got, MaxRecordSize)
	if cl != core.ClassSession || n != 300 || paramsPadding(got[:n]) <= 0 {
		t.Fatalf("the join carrier starts with %v of %d bytes, want shaped parameters", cl, n)
	}
	if len(got) == n {
		t.Fatal("no Reply after the parameters")
	}
	select {
	case wireOut := <-observed:
		if wireOut != count.beforeRecords.Load() {
			t.Fatalf("Join WireOut %d, want parameters and Reply %d", wireOut, count.beforeRecords.Load())
		}
	case <-ctx.Done():
		t.Fatal("Join did not install its shaper")
	}
	if draws.Load() != 1 || selections.Load() != 1 {
		t.Fatalf("got %d budget draws and %d selections for one session", draws.Load(), selections.Load())
	}
	// HandlePipe releases its classification reservation on return. The
	// sessions or the peer can finish independently of these handlers.
	for _, done := range []<-chan error{bootstrapDone, joinDone} {
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("listener setup: %v", err)
			}
		case <-ctx.Done():
			t.Fatalf("waiting for listener setup: %v", ctx.Err())
		}
	}
	_ = client.Close()
	_ = server.Close()
	waitDone(t, client)
	waitDone(t, server)
	if after := l.budget.Used(); after != 0 {
		t.Fatalf("listener budget %d after setup and sessions ended, want 0", after)
	}
}

// The two writes before the Join's first session record are the offer and Reply.
type offerCounter struct {
	net.Conn
	beforeRecords atomic.Uint64
	writes        int
}

func (c *offerCounter) Write(b []byte) (int, error) {
	n, err := c.Conn.Write(b)
	c.writes++
	if c.writes <= 2 {
		c.beforeRecords.Add(uint64(n))
	}
	return n, err
}

func TestSharedOfferAndUnclassifiedCloseUseCandidate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := &Config{Shaping: ShapingConfig{Shaper: &ShapingPolicy{Factory: func(ShapedPipe) shaping.Shaper {
			return &fnShaper{caps: shaping.CapPlan, plan: func(v *shaping.RecordView, p *shaping.RecordPlan) {
				p.PadTo = 300 - int(v.Seq)*100
			}}
		}}}}
		l := mustNewListener(&ListenerConfig{Config: cfg})
		defer func() { _ = l.Close() }()
		a, b := net.Pipe()
		defer func() { _ = a.Close() }()
		done := make(chan error, 1)
		go func() { done <- l.HandlePipe(t.Context(), NetPipe(b), PipeHint{}) }()
		first := readParamsRecord(t, a)
		_ = l.Close()
		last, err := io.ReadAll(a)
		if serverErr := <-done; serverErr == nil || err != nil || len(first) != 300 || len(last) != 200 {
			t.Fatalf("parameters %d, close %d, setup %v, read %v", len(first), len(last), serverErr, err)
		}
	})
}

// The recipient pays the candidate's ClassRecord receipt once, together
// with prior Establish writes. Its own local requirements apply as well.
func TestSharedOfferPayment(t *testing.T) {
	for _, refuse := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}}
			cfg.Shaping.Shaper = &ShapingPolicy{Factory: func(ShapedPipe) shaping.Shaper {
				return &fnShaper{caps: shaping.CapPlan, plan: func(_ *shaping.RecordView, p *shaping.RecordPlan) {
					p.PadTo, p.Delay = 512, time.Millisecond
				}}
			}}
			cfg.Shaping.Limits = shaping.Limits{Accounts: map[string]shaping.Account{
				"cap": {Initial: 33, Ceiling: 33},
			}, Require: []shaping.Requirement{{Account: "cap", Classes: []shaping.UnitClass{shaping.ClassRecord}}}}
			l := mustNewListener(&ListenerConfig{Config: cfg, SessionConfig: func(context.Context, *SessionRequest) (*Config, error) {
				final := cfg.Clone()
				if refuse {
					final.Shaping.Limits.Accounts["cap"] = shaping.Account{Initial: 32, Ceiling: 32}
				}
				return final, nil
			}})
			defer func() { _ = l.Close() }()
			raw := newCountingCarrier()
			wait := newAttachment(l, true)
			wait.clock.outerComplete(l.clk.Now()) // the carrier handshake completed
			defer wait.release()
			wait.pipe = owned(raw.pipe())
			wait.pipe.HandshakeWrites[0] = paidWrite(shaping.Lightweight(), 7)
			bp := l.newBootstrap(wait)
			defer bp.discardTest()
			if err := bp.sendShared(t.Context(), wait); err != nil {
				t.Fatal(err)
			}
			if n := paramsPadding(bp.offer.record); n != 33 {
				t.Fatalf("candidate padding %d", n)
			}
			err := bp.establish(t.Context(), wait, CarrierIdentity{})
			if refuse {
				if !errors.Is(err, errHandshakePayment) {
					t.Fatalf("underfunded offer: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			<-bp.offer.write.done
			synctest.Wait()
			r := bp.driver.c.Shaping().Readings()
			if r.ClippedBytes != uint64(512-len(bp.offer.record)) || r.Accounts["handshake"].ConsumedBytes != 7 || r.Accounts["ongoing"].ConsumedBytes != 33 ||
				r.Accounts["ongoing"].BaselineBytes != uint64(len(bp.offer.record)-33) || r.Local["cap"].ConsumedBytes != 33 || bp.driver.c.Shaping().Stats().StallSpent != time.Millisecond {
				t.Fatalf("record %d, readings %+v, stats %+v", len(bp.offer.record), r, bp.driver.c.Shaping().Stats())
			}
		})
	}
}
