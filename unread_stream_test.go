package zmux

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go/internal/israce"
)

// settled is longer than any retransmission, probe or credit exchange of
// an in-memory session. After it only the peer's reader can move a stream.
const settled = 20 * time.Second

func budgetPair(t *testing.T, cfg *Config, b *MemoryBudget) *mpEnv {
	t.Helper()
	cfg.MemoryBudget = b
	inbound := cfg.Clone()
	inbound.MemoryBudget = nil
	t.Cleanup(func() {
		synctest.Wait()
		if b.Used() != 0 {
			t.Errorf("%d bytes left", b.Used())
		}
	})
	return newMemMPEnvOn(t, cfg, &ListenerConfig{Config: inbound, MemoryBudget: b})
}

func (e *mpEnv) finish() {
	e.client.Abort(0, "")
	e.server.Abort(0, "")
	_, _ = e.client.Wait(), e.server.Wait()
}

type endless struct{ piece int }

func (r endless) Read(p []byte) (int, error) { return min(len(p), r.piece), nil }

// unreadWriters are the ways to fill a stream without end.
var unreadWriters = []struct {
	name string
	run  func(context.Context, *SendStream) error
}{
	{"small", func(_ context.Context, st *SendStream) error { return writeForever(st, 100) }},
	{"block", func(_ context.Context, st *SendStream) error { return writeForever(st, 16384) }},
	{"large", func(_ context.Context, st *SendStream) error { return writeForever(st, 4<<20) }},
	{"reader", func(_ context.Context, st *SendStream) error { _, err := st.ReadFrom(endless{1000}); return err }},
	{"chunk", func(ctx context.Context, st *SendStream) error {
		for {
			if err := st.WriteChunk(ctx, Chunk{Data: make([]byte, 40000)}); err != nil {
				return err
			}
		}
	}},
}

func writeForever(st *SendStream, piece int) error {
	p := make([]byte, piece)
	for {
		if _, err := st.Write(p); err != nil {
			return err
		}
	}
}

func appWritten(st *SendStream) (n uint64) {
	st.h.c.locked(func() { n = st.h.c.s.SpliceWriteOffset(st.h.st) })
	return n
}

// Streams whose peer never reads run until they really stop. Then every
// other stream of the session still moves, whatever the limit.
func TestUnreadStreamLeavesWorkspace(t *testing.T) {
	const window, size = 64 << 10, 1 << 20
	type unread struct {
		streams, pipes          int
		limit                   string
		backlog, reverse, early bool
	}
	var cases []unread
	for _, streams := range []int{1, 8} {
		for _, limit := range []string{"zero", "one", "used"} {
			for bits := range 8 {
				cases = append(cases, unread{streams, 1 + bits&1, limit, bits&2 != 0, bits&4 != 0, len(cases)%2 == 0})
			}
		}
	}
	every := 1
	if israce.On {
		every = 5 // a sample; all run without the race detector
	}
	for i, c := range cases {
		for j, w := range unreadWriters {
			if c.streams == 1 && (i+j)%2 != 0 {
				continue
			}
			if (i+j)%every != 0 {
				continue
			}
			synctest.Test(t, func(t *testing.T) {
				b := NewMemoryBudget(-1)
				cfg := mpConfig()
				cfg.Windows.InitialStreamReceiveWindow = window
				e := budgetPair(t, cfg, b)
				ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
				defer cancel()
				echoOnce(t, ctx, e.client, e.server)
				for range c.pipes - 1 {
					e.addPipe(t, PipeOptions{})
				}
				from, to := e.client, e.server
				if c.reverse {
					from, to = to, from
				}
				open := func() (*SendStream, *ReceiveStream) {
					st, err := from.OpenUni(ctx)
					if err == nil {
						err = st.Flush()
					}
					if err != nil {
						t.Fatal(c, w.name, err)
					}
					in, err := to.AcceptUni(ctx)
					if err != nil {
						t.Fatal(c, w.name, err)
					}
					return st, in
				}
				var st *SendStream
				var in *ReceiveStream
				if c.early {
					st, in = open()
				}
				lower := func() {
					b.SetLimit(map[string]int64{"zero": 0, "one": 1, "used": b.Used()}[c.limit])
				}
				if !c.backlog {
					lower()
				}
				start := b.Used()
				var stalled []*SendStream
				var unread []*ReceiveStream // a dropped handle stops its stream
				for range c.streams {
					out, in := open()
					stalled = append(stalled, out)
					unread = append(unread, in)
					go func() { _ = w.run(ctx, out) }()
				}
				synctest.Sleep(settled)
				if c.backlog {
					lower()
					start = b.Used()
					synctest.Sleep(settled)
				}
				for _, out := range stalled {
					n := appWritten(out)
					if n < window/2 || !c.backlog && c.limit != "used" && n > window {
						t.Errorf("%+v %s: an unread stream took %d", c, w.name, n)
					}
				}
				if !c.early {
					st, in = open()
				}
				go func() { _, _ = st.Write(make([]byte, size)); _ = st.Close() }()
				if n, err := io.Copy(io.Discard, in); n != size || err != nil {
					t.Errorf("%+v %s: read %d, %v", c, w.name, n, err)
				}
				if n := b.Used(); n > max(start, b.Limit()) {
					t.Errorf("%+v %s: use grew from %d to %d", c, w.name, start, n)
				}
				runtime.KeepAlive(unread)
				e.finish()
			})
		}
	}
}

// Streams that use up the credit of the whole session stop it, as MAX_DATA
// demands. What they hold leaves as soon as the application reads.
func TestUnreadStreamsReturnConnectionCredit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const size = 512 << 10
		b := NewMemoryBudget(-1)
		e := budgetPair(t, mpConfig(), b)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		echoOnce(t, ctx, e.client, e.server)
		b.SetLimit(0)
		var in []*ReceiveStream
		sent := make(chan error, 8)
		for range cap(sent) {
			st, err := e.client.OpenUni(ctx)
			if err != nil {
				t.Fatal(err)
			}
			go func() {
				_, err := st.Write(make([]byte, size))
				sent <- errors.Join(err, st.Close())
			}()
			r, err := e.server.AcceptUni(ctx)
			if err != nil {
				t.Fatal(err)
			}
			in = append(in, r)
		}
		synctest.Sleep(settled)
		if len(sent) != 0 {
			t.Fatal("an unread stream finished")
		}
		// One stream alone could not go on. The credit it returns also
		// serves the others.
		var readers sync.WaitGroup
		for i, r := range in {
			readers.Go(func() {
				if n, err := io.Copy(io.Discard, r); n != size || err != nil {
					t.Errorf("stream %d: read %d, %v", i, n, err)
				}
			})
		}
		readers.Wait()
		for range cap(sent) {
			if err := <-sent; err != nil {
				t.Fatal(err)
			}
		}
		e.finish()
	})
}

// Open streams keep their index. They must not use up the workspace that
// writes need.
func TestIdleStreamsLeaveWorkspace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := NewMemoryBudget(-1)
		e := budgetPair(t, mpConfig(), b)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		var last, peer *Stream
		var held []*Stream // a dropped handle stops its stream
		for range 100 {
			st, err := e.client.OpenBi(ctx)
			if err == nil {
				err = st.Flush()
			}
			if err != nil {
				t.Fatal(err)
			}
			in, err := e.server.AcceptBi(ctx)
			if err != nil {
				t.Fatal(err)
			}
			last, peer = st, in
			held = append(held, st, in)
		}
		b.SetLimit(0)
		want := bytes.Repeat([]byte("zmux"), 64<<10)
		go func() { _, _ = last.Write(want); _ = last.Close() }()
		if got, err := io.ReadAll(peer); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("read %d, %v", len(got), err)
		}
		runtime.KeepAlive(held)
		e.finish()
	})
}

// Packets that wait for the credit of an unread stream do not hold the
// workspace, and go on when the application reads.
func TestUnreadPacketStreamLeavesWorkspace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := NewMemoryBudget(-1)
		cfg := mpConfig()
		cfg.Windows.InitialStreamReceiveWindow = 64 << 10
		e := budgetPair(t, cfg, b)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		echoOnce(t, ctx, e.client, e.server)
		b.SetLimit(0)
		const packets = 200
		var sent atomic.Int64
		out, in := openPackets(t, ctx, e.client, e.server)
		w, r := mustPackets(t, out, &PacketOptions{Policy: PacketStreamOnly}), mustPackets(t, in, nil)
		go func() {
			for i := range packets {
				if err := w.SendPacket(ctx, 0, seqPacket(i, 1000), DatagramSendOptions{}); err != nil {
					t.Error(i, err)
					return
				}
				sent.Add(1)
			}
		}()
		synctest.Sleep(settled)
		if n := sent.Load(); n < 32 || n > 66 {
			t.Errorf("%d packets sent into a window of 64", n)
		}
		echoOnce(t, ctx, e.client, e.server)
		// The reader goes on without loans while the application keeps
		// a view of another stream.
		st, view := heldView(t, ctx, e)
		defer view.Release()
		defer runtime.KeepAlive(st)
		for range packets {
			if _, err := r.ReceivePacket(ctx, nil); err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		if n := sent.Load(); n != packets {
			t.Errorf("sent %d", n)
		}
		_ = w.Close()
		if _, err := r.ReceivePacket(ctx, nil); !errors.Is(err, io.EOF) {
			t.Error("after close:", err)
		}
		e.finish()
	})
}

// heldView keeps the whole loan allowance of the server busy.
func heldView(t *testing.T, ctx context.Context, e *mpEnv) (*ReceiveStream, Chunk) {
	t.Helper()
	out, err := e.client.OpenUni(ctx)
	if err != nil {
		t.Fatal(err)
	}
	go func() { _, _ = out.Write(make([]byte, 32<<10)) }()
	in, err := e.server.AcceptUni(ctx)
	if err != nil {
		t.Fatal(err)
	}
	synctest.Sleep(settled)
	view, err := in.ReadChunk(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	return in, view
}

// stuckConn takes nothing between stick and its close.
type stuckConn struct {
	net.Conn
	stuck  atomic.Bool
	once   sync.Once
	closed chan struct{}
}

func (c *stuckConn) Write(p []byte) (int, error) {
	if c.stuck.Load() {
		<-c.closed
		return 0, net.ErrClosed
	}
	return c.Conn.Write(p)
}

func (c *stuckConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

// What unread streams wrote ends with a reset or a stop, and what a carrier
// no longer takes with the carrier. Neither keeps any workspace, whatever
// the urgency of the streams: the session goes on as it did before.
func TestEndedOutputLeavesWorkspace(t *testing.T) {
	for _, end := range []string{"reset", "stop", "blocked", "aborted"} {
		for _, urgency := range []Urgency{UrgencyHighest, UrgencyDefault, UrgencyLowest} {
			t.Run(fmt.Sprint(end, urgency), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) { endedOutput(t, end, urgency) })
			})
		}
	}
}

func endedOutput(t *testing.T, end string, urgency Urgency) {
	t.Helper()
	b := NewMemoryBudget(-1)
	cfg := mpConfig()
	cfg.Windows.InitialStreamReceiveWindow = 64 << 10
	e := budgetPair(t, cfg, b)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	echoOnce(t, ctx, e.client, e.server)
	b.SetLimit(0)
	idle := b.Used()
	for round := range 4 {
		var carrier *stuckConn
		var pipe *Pipe
		if end == "blocked" || end == "aborted" {
			nc, err := e.dial(ctx)
			if err != nil {
				t.Fatal(err)
			}
			carrier = &stuckConn{Conn: nc, closed: make(chan struct{})}
			if pipe, err = e.client.AddPipe(ctx, NetPipe(carrier), PipeOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		var writers sync.WaitGroup
		var outs []*SendStream
		var ins []*ReceiveStream
		for i := range 8 {
			st, err := e.client.OpenUni(ctx)
			if err == nil {
				st.SetPriority(urgency, false)
				err = st.Flush()
			}
			if err != nil {
				t.Fatal(err)
			}
			in, err := e.server.AcceptUni(ctx)
			if err != nil {
				t.Fatal(err)
			}
			outs, ins = append(outs, st), append(ins, in)
			if i == 4 && carrier != nil {
				carrier.stuck.Store(true)
			}
			writers.Go(func() { _ = writeForever(st, 5000) })
		}
		synctest.Sleep(settled)
		// Under way next to the streams that wait.
		echoOnce(t, ctx, e.client, e.server)
		if end == "aborted" && pipe != nil {
			_ = pipe.Abort()
			echoOnce(t, ctx, e.client, e.server)
		}
		for i := range outs {
			if end == "stop" {
				ins[i].Stop(1)
			} else {
				outs[i].Reset(1)
			}
		}
		writers.Wait()
		if pipe != nil {
			_ = pipe.Abort()
			<-pipe.Done()
		}
		if end != "stop" {
			for _, in := range ins { // a stream counts until its end is read
				if _, err := io.Copy(io.Discard, in); err == nil {
					t.Error("a reset stream ended without an error")
				}
			}
		}
		synctest.Sleep(settled)
		echoOnce(t, ctx, e.client, e.server)
		if round == 0 {
			idle = max(idle, b.Used()) // what one round leaves pooled
		} else if n := b.Used(); n > idle {
			t.Errorf("round %d: use grew from %d to %d", round, idle, n)
		}
	}
	e.finish()
}
