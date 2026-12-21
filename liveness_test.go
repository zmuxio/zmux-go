package zmux

import (
	"context"
	"errors"
	"io"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"

	"github.com/djylb/timeshim"
)

// countConn counts the writes on a carrier.
type countConn struct {
	net.Conn
	n atomic.Int64
}

func (c *countConn) Write(b []byte) (int, error) {
	c.n.Add(1)
	return c.Conn.Write(b)
}

// Zero fields are the defaults, Liveness round-trips, and an invalid value
// is ErrInvalidConfig with nothing changed.
func TestSetLivenessValidation(t *testing.T) {
	a, b := tcpPair(t)
	c, _ := pair(t, a, b, &Config{Scheduling: Scheduling{Liveness: Liveness{KeepAlivePeriod: 5 * time.Second}}}, nil)
	l := c.Tuning().Liveness()
	if l.KeepAlivePeriod != 5*time.Second || l.SuspectFloor != 250*time.Millisecond || l.DeadTimeout != 0 ||
		l.ProbeInterval != 15*time.Second || l.StandbyProbe != time.Second || l.ProbeJitter != DefaultProbeJitter {
		t.Fatalf("initial %+v", l)
	}
	for _, bad := range []Liveness{
		{KeepAlivePeriod: time.Millisecond}, {SuspectFloor: -1}, {SuspectFloor: time.Millisecond},
		{DeadTimeout: 500 * time.Millisecond}, {ProbeInterval: time.Millisecond},
		{StandbyProbe: time.Millisecond}, {ProbeJitter: 1},
	} {
		if err := c.Tuning().SetLiveness(bad); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("%+v: %v", bad, err)
		}
		if got := c.Tuning().Liveness(); got != l {
			t.Fatalf("%+v changed the settings to %+v", bad, got)
		}
	}
	if err := c.Tuning().SetLiveness(l); err != nil || c.Tuning().Liveness() != l {
		t.Fatalf("round trip: %v, %+v", err, c.Tuning().Liveness())
	}
	if err := c.Tuning().SetLiveness(Liveness{}); err != nil {
		t.Fatal(err)
	}
	want := Liveness{KeepAlivePeriod: DefaultKeepAlivePeriod, SuspectFloor: 250 * time.Millisecond,
		StandbyProbe: time.Second, ProbeInterval: 15 * time.Second, ProbeJitter: DefaultProbeJitter}
	if got := c.Tuning().Liveness(); got != want {
		t.Fatalf("zero value: %+v", got)
	}
	off := Liveness{KeepAlivePeriod: -1, StandbyProbe: -1, ProbeInterval: -1, ProbeJitter: -1, DeadTimeout: 3 * time.Second}
	if err := c.Tuning().SetLiveness(off); err != nil {
		t.Fatal(err)
	}
	if got := c.Tuning().Liveness(); got.KeepAlivePeriod != -1 || got.StandbyProbe != -1 || got.ProbeInterval != -1 ||
		got.ProbeJitter != -1 || got.DeadTimeout != 3*time.Second {
		t.Fatalf("off: %+v", got)
	}
	off.DeadTimeout = -time.Minute
	if err := c.Tuning().SetLiveness(off); err != nil || c.Tuning().Liveness().DeadTimeout != -1 {
		t.Fatalf("DeadTimeout off: %v, %+v", err, c.Tuning().Liveness())
	}
}

// A keep-alive period turned on while the session runs takes effect at
// once on an idle session.
func TestSetLivenessKeepAliveRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := net.Pipe()
		cc := &countConn{Conn: a}
		c, _ := pair(t, cc, b, &Config{Scheduling: Scheduling{Liveness: Liveness{KeepAlivePeriod: -1}}, Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}}, &Config{Scheduling: Scheduling{Liveness: Liveness{KeepAlivePeriod: -1}}, Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}})
		synctest.Sleep(200 * time.Millisecond)
		cc.n.Store(0)
		synctest.Sleep(1200 * time.Millisecond)
		if n := cc.n.Load(); n != 0 {
			t.Fatalf("%d writes with keep-alive off", n)
		}
		if err := c.Tuning().SetLiveness(Liveness{KeepAlivePeriod: time.Second, ProbeJitter: -1}); err != nil {
			t.Fatal(err)
		}
		synctest.Sleep(2500 * time.Millisecond)
		if n := cc.n.Load(); n < 2 {
			t.Fatalf("%d writes in 2.5 s with a 1 s keep-alive", n)
		}
	})
}

// Pipe.SetLiveness validates as PipeOptions does and fails on a retired
// pipe; the settings race with traffic and session changes cleanly.
func TestPipeSetLiveness(t *testing.T) {
	e := newMPEnv(t, mpConfig(), mpConfig())
	p := e.addPipe(t, PipeOptions{Liveness: Set(PipeLiveness{ProbeInterval: 5 * time.Second})})
	for _, bad := range []PipeLiveness{{SuspectFloor: time.Millisecond}, {DeadTimeout: time.Millisecond},
		{ProbeInterval: time.Millisecond}, {ProbeJitter: 1}} {
		if err := p.Update(PipeUpdate{Liveness: Set(bad)}); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("%+v: %v", bad, err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	received := make(chan error, 1)
	go func() {
		st, err := e.server.AcceptBi(ctx)
		if err == nil {
			_, err = io.Copy(io.Discard, st)
		}
		received <- err
	}()
	st, err := e.client.OpenBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	start := make(chan struct{})
	wg.Go(func() {
		<-start
		buf := make([]byte, 16<<10)
		for range 64 {
			if _, err := st.Write(buf); err != nil {
				t.Error(err)
				return
			}
		}
	})
	wg.Go(func() {
		<-start
		for i := range 200 {
			l := Liveness{ProbeInterval: time.Duration(1+i%5) * time.Second, DeadTimeout: time.Duration(1+i%3) * time.Second}
			if err := e.client.Tuning().SetLiveness(l); err != nil {
				t.Error(err)
				return
			}
			_ = e.client.Tuning().Liveness()
		}
	})
	wg.Go(func() {
		<-start
		for i := range 200 {
			var err error
			if i%2 == 0 {
				err = p.Update(PipeUpdate{Liveness: Set(PipeLiveness{ProbeInterval: 2 * time.Second, ProbeJitter: -1})})
			} else {
				err = p.Update(PipeUpdate{Liveness: Clear[PipeLiveness]()})
			}
			if err != nil {
				t.Error(err)
				return
			}
			_ = e.server.Tuning().RaiseIncomingStreams(int64(300+i), 0)
		}
	})
	close(start)
	wg.Wait()
	_ = st.Close()
	select {
	case err := <-received:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	waitTestSignal(t, p.Done(), "pipe retirement")
	if err := p.Update(PipeUpdate{Liveness: Set(PipeLiveness{})}); !errors.Is(err, ErrPipeGone) {
		t.Fatalf("retired pipe: %v", err)
	}
}

// A server that grants 8 bidirectional streams at first (before the
// application has authenticated its peer, say) raises the limit later:
// the ninth stream waits until then.
func TestRaiseIncomingStreams(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := net.Pipe()
		domain := NewClockDomain(timeshim.Real)
		budget := NewMemoryBudget(1 << 30)
		c, s := pair(t, a, b, &Config{Runtime: RuntimeConfig{ClockDomain: domain}}, &Config{Runtime: RuntimeConfig{ClockDomain: domain}, MaxIncomingStreams: 8, MemoryBudget: budget})
		ctx := t.Context()
		var streams [8]*Stream
		for i := range streams {
			st, err := c.OpenBi(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := st.Write([]byte{1}); err != nil {
				t.Fatal(err)
			}
			streams[i] = st
		}
		opened := make(chan error, 1)
		go func() { _, err := c.OpenBi(ctx); opened <- err }()
		synctest.Wait()
		select {
		case err := <-opened:
			t.Fatalf("ninth stream returned before the raise: %v", err)
		default:
		}
		for _, bad := range [][2]int64{{-1, 0}, {0, -1}, {MaxStreamCredit + 1, 0}, {0, MaxStreamCredit + 1}} {
			if err := s.Tuning().RaiseIncomingStreams(bad[0], bad[1]); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("%v: %v", bad, err)
			}
		}
		if err := s.Tuning().RaiseIncomingStreams(4, 0); err != nil { // below: no-op
			t.Fatal(err)
		}
		if err := s.Tuning().RaiseIncomingStreams(16, 0); err != nil {
			t.Fatal(err)
		}
		if err := <-opened; err != nil {
			t.Fatalf("after the raise: %v", err)
		}
		// Keep the original streams alive until the ninth opens.
		runtime.KeepAlive(streams)
		if err := s.Tuning().RaiseIncomingStreams(MaxStreamCredit, MaxStreamCredit); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("unfunded stream grant: %v", err)
		}
		if err := budget.SetLimit(-1); err != nil {
			t.Fatal(err)
		}
		if err := s.Tuning().RaiseIncomingStreams(MaxStreamCredit, MaxStreamCredit); err != nil {
			t.Fatalf("a raise to MaxStreamCredit: %v", err)
		}
	})
}

// MaxStreamCredit is 2^60: a constant index outside the array fails to compile.
var _ = [1]struct{}{}[MaxStreamCredit-1<<60]

// TestMaxStreamCredit (N19) checks the maximum target separately from
// the first funded batch of streams (SPEC.md Section 8.5).
func TestMaxStreamCredit(t *testing.T) {
	for _, cfg := range []*Config{{MaxIncomingStreams: MaxStreamCredit + 1}, {MaxIncomingUniStreams: MaxStreamCredit + 1}} {
		a, b := net.Pipe()
		_, err := Start(context.Background(), NetPipe(a), RoleClient, cfg)
		_ = a.Close()
		_ = b.Close()
		if !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("%+v: %v", cfg, err)
		}
	}
	cfg := &Config{MaxIncomingStreams: MaxStreamCredit, MaxIncomingUniStreams: MaxStreamCredit, MemoryBudget: NewMemoryBudget(-1)}
	cc, err := cfg.coreConfig(core.RoleResponder, core.RoleResponder)
	if err != nil {
		t.Fatal(err)
	}
	if cc.Local.MaxStreamsBidi != 1<<60 || cc.Local.MaxStreamsUni != 1<<60 {
		t.Fatalf("targets %d, %d", cc.Local.MaxStreamsBidi, cc.Local.MaxStreamsUni)
	}
	a, b := net.Pipe()
	c, _ := pair(t, a, b, nil, cfg)
	bidi, uni, ok := lockedTriple(c, func() (uint64, uint64, bool) {
		p, ok := c.s.PeerParams()
		return p.MaxStreamsBidi, p.MaxStreamsUni, ok
	})
	if !ok || bidi != 128 || uni != 256 {
		t.Fatalf("advertised %d, %d (%v)", bidi, uni, ok)
	}
}

// The public path-quality reasons are the core's classifications, value for value.
func TestPipePathQualityReasonsMatchCore(t *testing.T) {
	for _, c := range []struct {
		public PipePathQualityReason
		core   core.PathQualityReason
	}{
		{PipePathQualityUnknown, core.PathQualityUnknown},
		{PipePathQualityHealthySibling, core.PathQualityHealthySibling},
		{PipePathQualityLocalStall, core.PathQualityLocalStall},
		{PipePathQualityShared, core.PathQualityShared},
		{PipePathQualityRestored, core.PathQualityRestored},
	} {
		if uint8(c.public) != uint8(c.core) {
			t.Fatalf("public reason %d, core reason %d", c.public, c.core)
		}
	}
}
