package zmux

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/leakcheck"
	"github.com/zmuxio/zmux-go/internal/streamref"
)

// TestStreamTryWrite: TryWrite takes the prefix that fits now and never
// waits; with WaitWritable it moves a large buffer whole, and after the
// stream's end it reports the error.
func TestStreamTryWrite(t *testing.T) {
	leakcheck.Check(t)
	a, b := tcpPair(t)
	cfg := &Config{Windows: Windows{SendBuffer: 64 << 10}}
	client, server := pair(t, a, b, cfg, cfg)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	st, err := client.OpenBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte("0123456789abcdef"), 1<<16) // 1 MiB
	n, err := st.TryWrite(data)
	if err != nil || n == 0 || n >= len(data) {
		t.Fatalf("first TryWrite %d, %v", n, err)
	}
	got := make(chan []byte, 1)
	go func() {
		rs, err := server.AcceptBi(ctx)
		if err != nil {
			got <- nil
			return
		}
		b, _ := io.ReadAll(rs)
		got <- b
	}()
	polls, writes := 0, 0
	for n < len(data) {
		room, err := st.WaitWritable(ctx)
		polls++
		if err != nil || room == 0 {
			t.Fatal(room, err)
		}
		m, err := st.TryWrite(data[n:])
		if err != nil {
			t.Fatal(err)
		}
		if uint64(m) < min(room, uint64(len(data)-n)) {
			t.Fatalf("ready with %d, TryWrite took %d", room, m)
		}
		n += m
		writes++
	}
	if polls != writes {
		t.Fatalf("%d waits for %d writes: a ready wait whose write took nothing", polls, writes)
	}
	_ = st.Close()
	if b := <-got; !bytes.Equal(b, data) {
		t.Fatalf("received %d bytes", len(b))
	}
	if m, err := st.TryWrite([]byte{1}); err == nil || m != 0 {
		t.Fatalf("after Close: %d, %v", m, err)
	}
	us, err := client.TryOpenUni()
	if err != nil {
		t.Fatal(err)
	}
	if m, err := us.TryWrite([]byte("uni")); err != nil || m != 3 {
		t.Fatalf("uni TryWrite %d, %v", m, err)
	}
	us.Reset(0)
}

// TestStreamWaitWritableIsRoomNotCredit: WaitWritable is ready exactly when
// TryWrite takes bytes. Room without credit (a stream not yet opened to a
// peer that granted nothing) is ready; a full buffer with credit left
// (the peer's carrier stalls) is not, cancelled waits consume nothing,
// and the carrier's resuming makes it ready again.
func TestStreamWaitWritableIsRoomNotCredit(t *testing.T) {
	leakcheck.Check(t)
	synctest.Test(t, testStreamWaitWritableIsRoomNotCredit)
}

func testStreamWaitWritableIsRoomNotCredit(t *testing.T) {
	t.Helper()
	a, b := net.Pipe()
	gb := &gatedConn{Conn: b}
	domain := NewClockDomain(timeshim.Real)
	scfg := &Config{Runtime: RuntimeConfig{ClockDomain: domain}, Windows: Windows{InitialStreamReceiveWindow: 32 << 20, MaxStreamReceiveWindow: 32 << 20, InitialConnectionReceiveWindow: 32 << 20, MaxConnectionReceiveWindow: 32 << 20}}
	client, server := pair(t, a, gb, &Config{Runtime: RuntimeConfig{ClockDomain: domain}, Windows: Windows{SendBuffer: 64 << 10}}, scfg)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	st, err := client.OpenBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	big := make([]byte, 256<<10)
	if _, err := st.Write(big[:1]); err != nil {
		t.Fatal(err)
	}
	rs, err := server.AcceptBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	go func() { _, _ = io.Copy(io.Discard, rs) }()
	// Stall the peer's carrier, then fill it and the buffer: no write
	// takes anything for a while.
	gb.stall()
	defer gb.resume()
	waitWritable := func() (uint64, error) {
		wctx, wcancel := context.WithCancel(ctx)
		defer wcancel()
		type result struct {
			err  error
			room uint64
		}
		ready := make(chan result, 1)
		go func() {
			room, err := st.WaitWritable(wctx)
			ready <- result{err: err, room: room}
		}()
		synctest.Wait()
		select {
		case r := <-ready:
			return r.room, r.err
		default:
			wcancel()
			r := <-ready
			return r.room, r.err
		}
	}
	for {
		room, err := waitWritable()
		if err != nil {
			if !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			break
		}
		if m, _ := st.TryWrite(big); uint64(m) < min(room, uint64(len(big))) {
			t.Fatalf("ready with %d, TryWrite took %d", room, m)
		}
	}
	if st.SendCapacity() == 0 {
		t.Fatalf("credit should be left; written %d", st.Stats().Send.BytesWritten)
	}
	for range 3 {
		if room, err := waitWritable(); room != 0 || !errors.Is(err, context.Canceled) {
			t.Fatalf("WaitWritable with a full buffer: %d, %v", room, err)
		}
	}
	if m, err := st.TryWrite([]byte{1}); m != 0 || err != nil {
		t.Fatalf("full buffer took %d, %v", m, err)
	}
	gb.resume()
	room, err := st.WaitWritable(ctx)
	if err != nil || room == 0 {
		t.Fatal(room, err)
	}
	if m, err := st.TryWrite(big); err != nil || uint64(m) < min(room, uint64(len(big))) {
		t.Fatalf("ready with %d, TryWrite took %d, %v", room, m, err)
	}
	st.Reset(1)
	if _, err := st.WaitWritable(ctx); err == nil {
		t.Fatal("ready after Reset")
	}
}

// TestStreamCloseWakesWaitWritable: Close of the sending part ends a
// WaitWritable that waits in another goroutine.
func TestStreamCloseWakesWaitWritable(t *testing.T) {
	leakcheck.Check(t)
	synctest.Test(t, func(t *testing.T) {
		a, b := net.Pipe()
		gb := &gatedConn{Conn: b}
		scfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}, Windows: Windows{InitialStreamReceiveWindow: 32 << 20, MaxStreamReceiveWindow: 32 << 20, InitialConnectionReceiveWindow: 32 << 20, MaxConnectionReceiveWindow: 32 << 20}}
		client, server := pair(t, a, gb, &Config{Runtime: RuntimeConfig{ClockDomain: scfg.Runtime.ClockDomain}, Windows: Windows{SendBuffer: 64 << 10}}, scfg)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		st, err := client.OpenBi(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.Write([]byte{1}); err != nil {
			t.Fatal(err)
		}
		rs, err := server.AcceptBi(ctx)
		if err != nil {
			t.Fatal(err)
		}
		go func() { _, _ = io.Copy(io.Discard, rs) }()
		gb.stall()
		defer gb.resume()
		big := make([]byte, 256<<10)
		for {
			n, err := st.TryWrite(big)
			if err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			if n == 0 {
				break
			}
		}
		done := make(chan error, 1)
		go func() {
			_, err := st.WaitWritable(ctx)
			done <- err
		}()
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("WaitWritable returned before Close: %v", err)
		default:
		}
		_ = st.Close()
		select {
		case err := <-done:
			if err == nil {
				t.Fatal("ready after Close")
			}
		case <-ctx.Done():
			t.Fatal("Close did not wake WaitWritable")
		}
	})
}

// gatedConn stalls the reads that start between stall and resume.
type gatedConn struct {
	net.Conn
	gate atomic.Pointer[chan struct{}]
}

func (g *gatedConn) stall() {
	ch := make(chan struct{})
	g.gate.Store(&ch)
}

func (g *gatedConn) resume() {
	if p := g.gate.Swap(nil); p != nil {
		close(*p)
	}
}

func (g *gatedConn) Read(p []byte) (int, error) {
	if ch := g.gate.Load(); ch != nil {
		<-*ch
	}
	return g.Conn.Read(p)
}

// Keep all bytes provisional. No socket or peer progress can race the cuts.
func TestWriteWaitOwnership(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := core.DefaultConfig()
		cfg.HoldFirstFlight = true
		cfg.Budget = core.NewBudget(32 << 20)
		if err := cfg.ReserveReceive(); err != nil {
			t.Fatal(err)
		}
		domain := NewClockDomain(timeshim.NewFake(time.Now()))
		c := newConn(&Config{Runtime: RuntimeConfig{ClockDomain: domain}}, cfg, newClock(domain))
		defer c.Abort(0, "")
		st, err := c.TryOpenBi()
		if err != nil {
			t.Fatal(err)
		}
		b := cfg.Budget
		if n, err := st.TryWrite(make([]byte, 128<<10)); n != 128<<10 || err != nil {
			t.Fatal(n, err)
		}
		b.SetLimit(b.Used())
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		results := make(chan error, 2)
		observe := func(ctx context.Context) {
			n, err := st.WaitWritable(ctx)
			if n == 0 && err == nil {
				err = io.ErrNoProgress
			}
			results <- err
		}
		go observe(ctx)
		go observe(t.Context())
		synctest.Wait()
		if v := b.Snapshot(); v.WaitingObservers != 2 || v.WaitingConsumers != 0 || !streamref.Get(st).wmu.TryLock() {
			t.Fatal(v)
		}
		streamref.Get(st).wmu.Unlock()
		cancel()
		if !errors.Is(<-results, context.Canceled) {
			t.Fatal("observer cancellation")
		}
		go func() { _, err := st.Write([]byte{1}); results <- err }()
		synctest.Wait()
		// Without credit the writer takes no turn in the budget.
		if v := b.Snapshot(); v.WaitingConsumers != 0 || v.WaitingObservers != 2 {
			t.Fatal(v)
		}
		b.SetLimit(b.Used() + 32<<10)
		synctest.Wait()
		for range 2 {
			select {
			case err := <-results:
				if err != nil {
					t.Fatal(err)
				}
			default:
				t.Fatal("lost wake")
			}
		}
		if v := b.Snapshot(); v.WaitingConsumers+v.WaitingObservers+v.OfferedBytes != 0 {
			t.Fatal(v)
		}
	})
}

func TestWriteTurnInterrupt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := core.DefaultConfig()
		cfg.HoldFirstFlight = true
		domain := NewClockDomain(timeshim.Real)
		c := newConn(&Config{Runtime: RuntimeConfig{ClockDomain: domain}}, cfg, newClock(domain))
		defer c.Abort(0, "")
		st, err := c.TryOpenBi()
		if err != nil || !streamref.Get(st).wmu.TryLock() {
			t.Fatal(err)
		}
		defer streamref.Get(st).wmu.Unlock()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		result := make(chan error, 2)
		go func() { _, err := st.WaitWritable(ctx); result <- err }()
		go func() { _, err := st.Write([]byte{1}); result <- err }()
		synctest.Wait()
		if len(result) != 0 {
			t.Fatal("ignored active writer")
		}
		cancel()
		if err := <-result; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		if err := st.SetWriteDeadline(time.Now()); err != nil {
			t.Fatal(err)
		}
		if err := <-result; !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatal(err)
		}
	})
}

func TestWriteTurnFIFO(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := core.DefaultConfig()
		cfg.HoldFirstFlight = true
		domain := NewClockDomain(timeshim.Real)
		c := newConn(&Config{Runtime: RuntimeConfig{ClockDomain: domain}}, cfg, newClock(domain))
		defer c.Abort(0, "")
		st, err := c.TryOpenBi()
		if err != nil || !streamref.Get(st).wmu.TryLock() {
			t.Fatal(err)
		}
		const writers, turns = 6, 8
		got, resume := make(chan int), make(chan struct{})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		cancelled := make(chan error, 1)
		for id := range writers {
			go func() {
				for range turns {
					if err := streamref.Get(st).lockWrite(t.Context()); err != nil {
						t.Error(err)
						return
					}
					c.locked(func() {
						if n, err := c.s.Write(streamref.Get(st).st, []byte{byte(id)}, false); n != 1 || err != nil {
							t.Error(n, err)
						}
					})
					got <- id
					<-resume
					streamref.Get(st).wmu.Unlock()
				}
			}()
			synctest.Wait()
			if id == 2 {
				go func() { cancelled <- streamref.Get(st).lockWrite(ctx) }()
				synctest.Wait()
			}
		}
		cancel()
		if err := <-cancelled; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		streamref.Get(st).wmu.Unlock()
		for i := range writers * turns {
			if id := <-got; id != i%writers || streamref.Get(st).wmu.TryLock() {
				t.Fatalf("turn %d went to writer %d", i, id)
			}
			resume <- struct{}{}
			// Let the former holder join the tail before the next release.
			synctest.Wait()
		}
		if !streamref.Get(st).wmu.TryLock() {
			t.Fatal("turn not released")
		}
		streamref.Get(st).wmu.Unlock()
	})
}

func TestWriteTurnNoAlloc(t *testing.T) {
	var turn writeTurn
	n := testing.AllocsPerRun(100, func() {
		if !turn.TryLock() {
			t.Fatal("busy")
		}
		turn.Unlock()
	})
	if n != 0 {
		t.Fatal(n)
	}
}

func TestCreditObserversIndependent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := core.DefaultConfig()
		cfg.HoldFirstFlight = true
		domain := NewClockDomain(timeshim.Real)
		c := newConn(&Config{Runtime: RuntimeConfig{ClockDomain: domain}}, cfg, newClock(domain))
		defer c.Abort(0, "")
		st, err := c.TryOpenBi()
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		result := make(chan error, 2)
		for _, parent := range []context.Context{ctx, t.Context()} {
			go func() { _, err := st.WaitSendCapacity(parent, 1); result <- err }()
		}
		synctest.Wait()
		if n, err := st.TryWrite([]byte{1}); n != 1 || err != nil || len(result) != 0 {
			t.Fatal(n, err, len(result))
		}
		cancel()
		if err := <-result; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		c.Abort(0, "")
		if err := <-result; err == nil {
			t.Fatal("credit after close")
		}
	})
}
