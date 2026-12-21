package zmux

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go/internal/core"
)

// TestListenerCloseEndsBacklog: a session waiting for Accept when the
// listener closes is ended, not left without an owner, and Accept reports
// the close.
// HS-35.
func TestListenerCloseEndsBacklog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		cfg := atkConfig()
		// The net.Pipe cannot half-close, so session teardown may need the
		// linger timer. Keep its clock in the same bubble as the deadline.
		cfg.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
		l := mustNewListener(&ListenerConfig{Config: cfg})
		defer func() { _ = l.Close() }()
		client, server := net.Pipe()
		defer func() { _ = client.Close(); _ = server.Close() }()
		queued := make(chan error, 1)
		go func() { queued <- l.HandlePipe(ctx, NetPipe(server), PipeHint{}) }()
		c, err := Start(ctx, NetPipe(client), RoleClient, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Abort(0, "")
		// Start can return after reading provisional parameters. A successful
		// HandlePipe confirms that the server reached the accept backlog.
		if err := <-queued; err != nil {
			t.Fatal(err)
		}
		_ = l.Close()
		select {
		case <-c.Context().Done():
		case <-ctx.Done():
			t.Fatal("the session the listener never handed out still runs")
		}
		if _, err := l.Accept(ctx); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("Accept after Close: %v", err)
		}
		waitDone(t, c)
	})
}

// closeOnWrite closes a listener at the session's first write on its
// carrier, after the parameters the listener sent before classifying it
// (SPEC.md Section 13.2 rule 7), which let the client count the session
// established.
// It offers CloseWrite as the TCP connection under it does: without it the
// session can only close the socket, and a socket closed with the client's
// data unread is reset (on Windows at once), which drops the
// CONNECTION_CLOSE the client has not read yet.
type closeOnWrite struct {
	net.Conn
	l    *Listener
	head []byte // under mu: the parameters record, until complete
	once sync.Once
	mu   sync.Mutex
	past bool // under mu
}

func (w *closeOnWrite) CloseWrite() error { return w.Conn.(*net.TCPConn).CloseWrite() }

func (w *closeOnWrite) Write(b []byte) (int, error) {
	w.mu.Lock()
	past := w.past
	if !past {
		w.head = append(w.head, b...)
		cl, n := core.Classify(w.head, MaxRecordSize)
		w.past = cl != core.ClassMore && (cl != core.ClassSession || n > 0)
	}
	w.mu.Unlock()
	if past {
		w.once.Do(func() { _ = w.l.Close() })
	}
	return w.Conn.Write(b)
}

// HS-35. The first server write crosses the listener cutoff while the
// bootstrap is provisional. Both paths through establishment send code zero.
func TestListenerCloseInHandshakeSendsClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	l := mustNewListener(&ListenerConfig{Config: atkConfig()})
	returned := make(chan struct{})
	addr := atkServe(t, func(c net.Conn) {
		_ = l.HandlePipe(ctx, NetPipe(&closeOnWrite{Conn: c, l: l}), PipeHint{})
		close(returned)
	})
	nc, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = nc.Close() }()
	// The server's close may reach the client before Start returns.
	c, err := Start(ctx, NetPipe(nc), RoleClient, atkConfig())
	if err == nil {
		select {
		case <-c.Context().Done():
			err = context.Cause(c.Context())
		case <-ctx.Done():
			t.Fatal("the session the listener never handed out still runs")
		}
		_ = c.Close()
	}
	var te *TransportError
	var ae *ApplicationError
	zeroCode := errors.As(err, &te) && te.ErrorCode == 0 || errors.As(err, &ae) && ae.ErrorCode == 0
	if !zeroCode {
		t.Fatalf("the client did not get the server's close: %v", err)
	}
	<-returned
}
