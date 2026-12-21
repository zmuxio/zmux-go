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

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/leakcheck"
)

func TestListenerMemoryBudget(t *testing.T) {
	leakcheck.Check(t)
	const budget = 256 << 10
	var abandoned atomic.Int32
	l := mustNewListener(&ListenerConfig{MemoryBudget: NewMemoryBudget(budget), Config: &Config{},
		OnAbandon: func(_ CarrierIdentity, err error) {
			if !errors.Is(err, ErrMemoryBudget) {
				t.Errorf("abandoned for %v", err)
			}
			abandoned.Add(1)
		}})
	defer func() { _ = l.Close() }()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	dial := func() (*Conn, error) {
		cl, sv := net.Pipe()
		server := make(chan error, 1)
		go func() { server <- l.HandlePipe(ctx, NetPipe(sv), PipeHint{}) }()
		c, err := Start(ctx, NetPipe(cl), RoleClient, nil)
		if err != nil {
			_ = cl.Close()
		}
		if got := <-server; got != nil && !errors.Is(got, ErrMemoryBudget) {
			t.Errorf("handle pipe: %v", got)
		}
		return c, err
	}
	// An unfunded listener refuses after its own parameters:
	// the client may see both records complete before the close arrives.
	if c, err := dial(); err == nil {
		<-c.Done()
		if err := c.Wait(); !errors.Is(err, ErrConnectionRefused) {
			t.Fatalf("admitted a session without room for its minimum receive window: %v", err)
		}
	} else if !errors.Is(err, ErrConnectionRefused) {
		t.Fatalf("unfunded session: %v", err)
	}
	if n := l.Adapter().MemoryUsed(); n != 0 {
		t.Fatalf("rejected bootstrap holds %d bytes", n)
	}
	if st := l.Stats(); st.Refused != 1 || abandoned.Load() != 1 {
		t.Fatalf("unfunded session: stats %+v, abandoned %d", st, abandoned.Load())
	}
	if err := l.cfg.MemoryBudget.SetLimit(2 << 20); err != nil {
		t.Fatal(err)
	}
	c, err := dial()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { c.Abort(0, ""); _ = c.Wait() }()
	s, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { s.Abort(0, ""); _ = s.Wait() }()
	if w := s.s.LocalParams().InitialMaxData; w < 16<<10 || w >= 1<<20 {
		t.Fatalf("initial connection window %d was never reduced", w)
	}
	if used := l.Adapter().MemoryUsed(); used > l.cfg.MemoryBudget.Limit() {
		t.Fatalf("budget exceeded: %d", used)
	}
	if n := abandoned.Load(); n != 1 {
		t.Fatalf("abandoned %d times", n)
	}
}

// Transitions keep their snapshots even while an earlier callback blocks.
func TestMemoryPressureSnapshots(t *testing.T) {
	leakcheck.Check(t)
	const budget = 64 << 20 // an empty budget has room for an admission

	notes := make(chan PressureEvent, 16)
	gate := make(chan struct{})
	openGate := sync.OnceFunc(func() { close(gate) })
	var first sync.Once
	l := mustNewListener(&ListenerConfig{MemoryBudget: NewMemoryBudget(budget)})
	l.cfg.MemoryBudget.OnPressure(func(ev PressureEvent) {
		notes <- ev
		first.Do(func() { <-gate }) // the first call does not return until released
	})
	defer func() { _ = l.Close() }()
	defer openGate()
	a := l.Adapter()

	a.ChargeMemory(budget) // pressure starts
	if n := <-notes; n.Used != budget || n.Limit != budget {
		t.Fatalf("start note %+v", n)
	}
	a.ChargeMemory(-budget) // ends, and starts again, while the hook still runs
	a.ChargeMemory(budget)
	openGate()
	n := <-notes
	if n.Sequence != 3 || !n.Pressure || n.Used != budget || !a.MemoryPressure() {
		t.Fatalf("the note after the flap %+v, pressure %v", n, a.MemoryPressure())
	}
	a.ChargeMemory(-budget)
	if n := <-notes; n.Used != 0 {
		t.Fatalf("relief note %+v", n)
	}
}

func TestSharedBudgetMultipath(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := NewMemoryBudget(24 << 20)
		cfg := mpConfig()
		cfg.Windows.InitialStreamReceiveWindow, cfg.Windows.MaxStreamReceiveWindow = 32<<10, 4<<20
		cfg.Windows.InitialConnectionReceiveWindow, cfg.Windows.MaxConnectionReceiveWindow = 256<<10, 8<<20
		cfg.MaxIncomingStreams, cfg.MaxIncomingUniStreams = 32, -1
		cfg.Windows.SendBuffer, cfg.MemoryBudget = 1<<20, b
		cfg.Datagram.SendBytes, cfg.Datagram.ReceiveBytes = 256<<10, 256<<10
		cfg.Multipath.ResumeTimeout = time.Minute
		t.Cleanup(func() {
			if n := b.Used(); n != 0 {
				t.Errorf("leaked %d", n)
			}
		})
		inbound := cfg.Clone()
		inbound.MemoryBudget = nil
		lcfg := &ListenerConfig{Config: inbound, MemoryBudget: b}
		lcfg.Limits.SessionReceiveGrowthLimit = 2 << 20
		e := newMemMPEnvOn(t, cfg, lcfg)
		extra := e.addPipe(t, PipeOptions{})
		ctx := t.Context()
		echoOnce(t, ctx, e.client, e.server)
		echoOnce(t, ctx, e.server, e.client)
		first, _ := e.client.Pipe(0)
		_ = extra.Abort()
		_ = first.Abort()
		synctest.Wait()
		e.addPipe(t, PipeOptions{})
		echoOnce(t, ctx, e.client, e.server)
		var writers, peers [2]*Stream
		// An orphan cleanup would cancel the writer during exhaustion.
		defer func() { runtime.KeepAlive(peers) }()
		for i := range writers {
			st, err := e.client.OpenBi(ctx)
			if err != nil {
				t.Fatal(err)
			}
			writers[i] = st
			if _, err = st.Write([]byte{1}); err != nil {
				t.Fatal(err)
			}
			peer, err := e.server.AcceptBi(ctx)
			if err != nil {
				t.Fatal(err)
			}
			peers[i] = peer
		}
		synctest.Wait()
		t.Logf("before exhaustion used=%d", b.Used())
		held := b.Limit() - b.Used()
		if held <= 0 || !e.lst.Adapter().ChargeMemory(held) {
			t.Fatal("exhaustion")
		}
		defer func() {
			if held != 0 {
				e.lst.Adapter().ChargeMemory(-held)
			}
		}()
		if !b.Pressure() || !errors.Is(b.SetLimit(0), ErrInvalidConfig) || b.Limit() != 24<<20 {
			t.Fatal("non-atomic limit or missing pressure")
		}
		data := make([]byte, 1<<20)
		for _, st := range writers {
			for {
				n, err := st.TryWrite(data)
				if err != nil || n == len(data) {
					t.Fatalf("try write %d %v", n, err)
				}
				if n == 0 {
					break
				}
				synctest.Wait()
			}
		}
		results := make(chan error, 2)
		go func() {
			n, err := writers[0].WaitWritable(ctx)
			if n == 0 && err == nil {
				err = errors.New("woke without room")
			}
			results <- err
		}()
		go func() { _, err := writers[1].Write([]byte{2}); results <- err }()
		synctest.Wait()
		if len(results) != 0 {
			t.Fatal("write succeeded without backing")
		}
		if !e.lst.Adapter().ChargeMemory(-held) {
			t.Fatal("release")
		}
		held = 0
		for range writers {
			if err := <-results; err != nil {
				t.Fatal(err)
			}
		}
		if b.Pressure() {
			t.Fatal("pressure remained after refund")
		}
		for _, st := range writers {
			st.Reset(0)
		}
	})
}

// Charge only the dialing endpoints to the shared budget. Each open
// connection also has a live carrier reader outside the core reservation.
func TestDefaultAdmission24MiB(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := NewMemoryBudget(24 << 20)
		// The sessions run on the bubble's clock: the host clock of some
		// platforms (QueryPerformanceCounter on Windows) does not follow
		// synctest time, so the delayed PIPE_ACK below would wait real time.
		cfg := &Config{MemoryBudget: b, Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}}
		t.Cleanup(func() {
			if b.Used() != 0 {
				t.Errorf("closed sessions retained %d", b.Used())
			}
		})
		// ACK timing observations are optional backing beyond the carrier: a
		// session keeps their pages across short gaps and gives them back
		// under pressure, and whether the handshake left any depends on how
		// its batches were cut. The unit is the fixed part; the ledger must
		// still equal what the sessions hold.
		fixed := func(c *Conn) int64 {
			m := c.Stats().Memory
			return int64(m.Committed - (m.LiveUniqueBacking - m.CarrierBacking))
		}
		var unit int64
		var conns []*Conn
		for {
			a, peer := net.Pipe()
			c, _ := pair(t, a, peer, cfg, &Config{Runtime: RuntimeConfig{ClockDomain: cfg.Runtime.ClockDomain}})
			synctest.Wait()
			// Let the default delayed PIPE_ACK settle the last handshake
			// batch. Quiescence alone can leave its paid cursors in flight.
			time.Sleep(25 * time.Millisecond)
			synctest.Wait()
			snap := b.Snapshot()
			mem := c.Stats().Memory
			if len(conns) == 0 {
				unit = fixed(c)
				t.Logf("core=%d reader=%d unit=%d", mem.CoreCommitted, mem.CarrierCommitted, unit)
				if b.Used() != int64(mem.Committed) || mem.CarrierCommitted != uint64(receiveFlightSize(a)) {
					t.Fatal("unexpected carrier charge")
				}
			}
			if snap.Committed > uint64(snap.Limit) || snap.Committed != snap.CoreCommitted+snap.CarrierCommitted {
				t.Fatal("snapshot cut")
			}
			w := c.s.LocalParams().InitialMaxData
			if w != 1<<20 {
				t.Logf("full=%d partial=%d used=%d remaining=%d", len(conns), w, b.Used(), b.Limit()-b.Used())
				if len(conns) != int(b.Limit()/unit) || w < 16<<10 || w > 1<<20 {
					t.Fatal("incorrect fit")
				}
				break
			}
			conns = append(conns, c)
			var held uint64
			for i, x := range conns {
				if got := fixed(x); got != unit {
					t.Fatalf("session %d of %d: fixed commitments %d", i+1, len(conns), got)
				}
				held += x.Stats().Memory.Committed
			}
			if b.Used() != int64(held) {
				t.Fatalf("%d sessions hold %d, the budget %d", len(conns), held, b.Used())
			}
			// Probe the minimum with the same grant predicate as bootstrap.
			cc, err := cfg.coreConfig(core.RoleInitiator, core.RoleInitiator)
			if err != nil {
				t.Fatal(err)
			}
			left := b.Limit() - b.Used() - receiveFlightSize(a)
			cc.Budget = core.NewBudget(uint64(max(0, left)))
			if cc.ReserveReceive() != nil {
				if len(conns) < 8 {
					t.Fatal("fewer than eight full endpoints", len(conns))
				}
				t.Logf("full=%d partial=none used=%d remaining=%d", len(conns), b.Used(), b.Limit()-b.Used())
				break
			}
			cc.ReleaseReserved()
		}
		a, peer := net.Pipe()
		defer func() { _ = peer.Close() }()
		if c, err := Start(t.Context(), NetPipe(a), RoleClient, cfg); !errors.Is(err, ErrMemoryBudget) {
			if c != nil {
				c.Abort(0, "")
				_ = c.Wait()
			}
			t.Fatalf("additional session: %v", err)
		}
	})
}

func TestPressureRegistration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, limit := range []int64{0, 1} {
			m := NewMemoryBudget(limit)
			m.OnPressure(func(PressureEvent) {})
			m.OnPressure(func(PressureEvent) {})
			m.OnPressure(nil)
			if m.Used() != 0 {
				t.Fatal("host hook charged")
			}
		}
		m := NewMemoryBudget(1)
		l := mustNewListener(&ListenerConfig{MemoryBudget: m})
		defer func() { _ = l.Close() }()
		if cancel, err := l.SubscribePressure(func(PressureEvent) {}); !errors.Is(err, ErrMemoryBudget) || cancel != nil || m.Used() != 0 || len(l.pressureSubscriptions) != 0 {
			t.Fatal(err, m.Used())
		}
		if err := m.SetLimit(1024); err != nil {
			t.Fatal(err)
		}
		gate := make(chan struct{})
		cancel, err := l.SubscribePressure(func(PressureEvent) { <-gate })
		if err != nil {
			t.Fatal(err)
		}
		cost := m.Used()
		if cost == 0 || m.Snapshot().MetadataReserve != uint64(cost) {
			t.Fatal(cost)
		}
		if err := m.SetLimit(cost); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		cancel()
		cancel()
		if m.Used() != cost {
			t.Fatal("refunded running delivery")
		}
		close(gate)
		synctest.Wait()
		if m.Used() != 0 {
			t.Fatal(m.Used())
		}
	})
}

type panicEarlyCarrier struct{ net.Conn }

func (*panicEarlyCarrier) UsedEarlyData() bool                { panic("early carrier") }
func (*panicEarlyCarrier) HandshakeComplete() <-chan struct{} { return nil }

// A listener reserves receive credit before the carrier's properties are
// known. Once the session owns it, only that session can refund it.
func TestBootstrapReservationFailure(t *testing.T) {
	for _, phase := range []string{"bind", "early", "present"} {
		t.Run(phase, func(t *testing.T) {
			leakcheck.Check(t)
			cfg := &Config{MemoryBudget: new(MemoryBudget)}
			cc, err := cfg.coreConfig(core.RoleResponder, core.RoleResponder)
			if err != nil {
				t.Fatal(err)
			}
			if err := cc.ReserveReceive(); err != nil {
				t.Fatal(err)
			}
			a, b := net.Pipe()
			defer func() { _ = b.Close() }()
			p := NetPipe(a)
			if phase == "present" {
				defer func() { _ = a.Close() }()
				p.Liveness.SuspectFloor = -1
				bp := &bootstrap{cfg: cfg, cc: cc, owner: newAttachment(nil, false)}
				err := bp.present(p)
				bp.discardTest()
				if !errors.Is(err, ErrInvalidConfig) || cfg.MemoryBudget.Used() != 0 {
					t.Fatalf("presentation: %v, committed %d", err, cfg.MemoryBudget.Used())
				}
				return
			}
			want := ErrInvalidConfig
			if phase == "bind" {
				p.Liveness.SuspectFloor = -1
			} else {
				p = NetPipe(&panicEarlyCarrier{a})
				want = errRejected
			}
			c, err := startCore(t.Context(), p, cfg, cc, nil, nil, nil, nil)
			if !errors.Is(err, want) {
				t.Fatalf("bootstrap: %v, want %v", err, want)
			}
			if c != nil {
				waitDone(t, c)
			}
			if err := a.SetDeadline(time.Time{}); !errors.Is(err, net.ErrClosed) && !errors.Is(err, io.ErrClosedPipe) {
				t.Fatalf("carrier still open: %v", err)
			}
			if used := cfg.MemoryBudget.Used(); used != 0 {
				t.Fatalf("after failed bootstrap: %d bytes committed", used)
			}
		})
	}
}
