package zmuxquic

import (
	"context"
	"errors"
	"io"
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/varint"
)

type earlyDataWriter struct {
	net.Conn
	stream *qStream
	done   chan struct{}
}

func (w *earlyDataWriter) UsedEarlyData() bool                { return w.stream.UsedEarlyData() }
func (w *earlyDataWriter) HandshakeComplete() <-chan struct{} { return w.done }

// Drive the first read with a single record containing both parameters and
// application data. Control the per-stream provenance independently of the
// TLS ticket and packet arrival order.
func TestQUICFirstReadWithApplicationData(t *testing.T) {
	for _, early := range []bool{false, true} {
		name := "after_handshake"
		if early {
			name = "early_read_ahead"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			local, peer := net.Pipe()
			defer func() { _ = local.Close() }()
			drained := make(chan struct{})
			defer func() { _ = peer.Close(); <-drained }()
			_ = peer.SetDeadline(time.Now().Add(5 * time.Second))
			q := &qStream{}
			if early {
				q.in = &earlyIn{}
				q.in.received.Store(true)
			}
			w := &earlyDataWriter{Conn: local, stream: q, done: make(chan struct{})}
			close(w.done)
			body := wire.AppendTransportParams(nil, nil)
			body = append(wire.AppendStreamHeader(body, 1, 0, 1, true, true), 'x')
			record := append(varint.AppendVarint(nil, uint64(len(body))), body...)
			sent := make(chan error, 1)
			go func() {
				defer close(drained)
				_, err := peer.Write(record)
				sent <- err
				_, _ = io.Copy(io.Discard, peer)
			}()
			c, err := zmux.Start(ctx, zmux.PipeIO{R: local, W: w}, zmux.RoleClient, &zmux.Config{})
			if c != nil {
				defer func() { c.Abort(0, ""); _ = c.Wait() }()
			}
			if writeErr := <-sent; writeErr != nil {
				t.Fatal(writeErr)
			}
			if early {
				var transport *zmux.TransportError
				if !errors.As(err, &transport) || transport.ErrorCode != zmux.TransportProtocolViolation {
					t.Fatalf("early mixed record: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			stream, err := c.AcceptStream(ctx)
			if err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(stream)
			if err != nil || string(data) != "x" {
				t.Fatalf("received %q, %v", data, err)
			}
		})
	}
}

func TestQUICDefaultBudgetAdmits64FullWindows(t *testing.T) {
	const sessions = 64
	const window = 1 << 20
	cfg := mpConfig()
	cfg.InitialStreamReceiveWindow = 2 * window
	// Keep inbound records ordered for the FIN marker below.
	cfg.MaxLanes = 1
	e := newEnv(t, cfg)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	payload := make([]byte, window)
	var clients, servers []*zmux.Conn
	var streams []*zmux.Stream
	t.Cleanup(func() {
		for i, c := range clients {
			c.Abort(0, "")
			if i < len(servers) {
				servers[i].Abort(0, "")
			}
		}
		for _, c := range clients {
			_ = c.Wait()
		}
		for _, s := range servers {
			_ = s.Wait()
		}
	})
	for i := range sessions {
		c, err := Dial(ctx, e.ln.Addr().String(), e.cli, nil, mpConfig())
		if err != nil {
			t.Fatalf("dial session %d: %v", i, err)
		}
		clients = append(clients, c)
		s, err := e.lst.Accept(ctx)
		if err != nil {
			t.Fatalf("accept session %d: %v", i, err)
		}
		servers = append(servers, s)
		// Open the marker before filling the connection window. Its
		// preamble uses byte credit, but its later FIN needs none.
		marker, err := c.OpenUniStreamSync(ctx)
		if err != nil {
			t.Fatalf("session %d open marker: %v", i, err)
		}
		if err := marker.Flush(); err != nil {
			t.Fatalf("session %d flush marker preamble: %v", i, err)
		}
		end, err := s.AcceptUniStream(ctx)
		if err != nil {
			t.Fatalf("session %d accept marker: %v", i, err)
		}
		st, err := c.OpenStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		streams = append(streams, st)
		deadline, _ := ctx.Deadline()
		_ = st.SetWriteDeadline(deadline)
		if n, err := st.Write(payload); n != window || err != nil {
			t.Fatalf("session %d wrote %d bytes: %v", i, n, err)
		}
		// Flush hands the stream data to the transport without reading it.
		if err := st.Flush(); err != nil {
			t.Fatalf("session %d flush: %v", i, err)
		}
		// The marker FIN follows the flushed data on the only carrier,
		// so the whole window can be observed without reading from it.
		if err := marker.Close(); err != nil {
			t.Fatalf("session %d finish marker: %v", i, err)
		}
		_ = end.SetReadDeadline(deadline)
		if n, err := end.Read(make([]byte, 1)); n != 0 || !errors.Is(err, io.EOF) {
			t.Fatalf("session %d received marker: %d, %v", i, n, err)
		}
		if got := s.ConnectionStats().RecvBuffered; got != window {
			t.Fatalf("session %d retained %d bytes, want %d", i, got, window)
		}
	}
	runtime.KeepAlive(streams)
	used := e.lst.Adapter().MemoryUsed()
	if used <= sessions*window || used > 1<<30 {
		t.Fatalf("listener charged %d bytes", used)
	}
	t.Logf("%d sessions each retained %d bytes, listener charged %d bytes", sessions, window, used)
	path, err := quic.DialAddr(ctx, e.ln.Addr().String(), e.cli, testQUIC(nil))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = path.CloseWithError(0, "") }()
	pipe, err := ConnPipe(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clients[0].AddPipe(ctx, pipe, zmux.PipeOptions{}); err != nil {
		t.Fatalf("Join with all windows full: %v", err)
	}
}

func TestEarlyReadBudget(t *testing.T) {
	l := mustNewListener(&zmux.ListenerConfig{Config: mpConfig()})
	defer func() { _ = l.Close() }()
	a := l.Adapter()
	// Leave exactly one early read in the default listener budget.
	const held = 1<<30 - earlyReadLimit
	if !a.ChargeMemory(held) {
		t.Fatal("cannot reserve the other bytes")
	}
	defer a.ChargeMemory(-held)
	for _, discard := range []bool{false, true} {
		e := &earlyIn{done: make(chan struct{})}
		if !e.reserve(a) || a.MemoryUsed()-held != earlyReadLimit {
			t.Fatal("missing precharge")
		}
		denied := &earlyIn{done: make(chan struct{})}
		if denied.reserve(a) || !errors.Is(denied.err, zmux.ErrMemoryBudget) {
			t.Fatal("overcommitted")
		}
		e.buf = append(e.buf, 1, 2)
		e.ended = true
		close(e.done)
		var buf [1]byte
		if n, ok, err := e.read(buf[:]); err != nil || !ok || n != 1 {
			t.Fatalf("read %d bytes, %t %v", n, ok, err)
		}
		if a.MemoryUsed()-held != earlyReadLimit {
			t.Fatal("partial read refunded backing")
		}
		if discard {
			e.discard()
		} else {
			if n, ok, err := e.read(buf[:]); err != nil || !ok || n != 1 {
				t.Fatalf("read %d bytes, %t %v", n, ok, err)
			}
		}
		e.discard()
		if a.MemoryUsed()-held != 0 {
			t.Fatal("reservation leaked")
		}
	}
}
