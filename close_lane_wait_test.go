package zmux

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/netx"
	"github.com/djylb/timeshim"
)

// slowAckConn is a client carrier on a slow path: what the server writes
// is taken at once, as a socket's send buffer would, and delivered 400 ms
// later. Its writes stop once stalled, so the server's data is never
// acknowledged.
type slowAckConn struct {
	net.Conn
	stall  chan struct{}
	resume chan struct{}
	in     chan []byte
	rest   []byte
	once   sync.Once
}

func newSlowAckConn(c net.Conn) *slowAckConn {
	s := &slowAckConn{Conn: c, stall: make(chan struct{}), resume: make(chan struct{}), in: make(chan []byte, 1024)}
	type timed struct {
		b  []byte
		at time.Time
	}
	q := make(chan timed, 1024)
	go func() {
		defer close(q)
		for {
			b := make([]byte, 64<<10)
			n, err := c.Read(b)
			if n > 0 {
				q <- timed{b[:n], time.Now().Add(400 * time.Millisecond)}
			}
			if err != nil {
				return
			}
		}
	}()
	go func() {
		defer close(s.in)
		for x := range q {
			time.Sleep(time.Until(x.at))
			s.in <- x.b
		}
	}()
	return s
}

func (c *slowAckConn) Read(b []byte) (int, error) {
	if len(c.rest) == 0 {
		chunk, ok := <-c.in
		if !ok {
			return 0, net.ErrClosed
		}
		c.rest = chunk
	}
	n := copy(b, c.rest)
	c.rest = c.rest[n:]
	return n, nil
}

func (c *slowAckConn) Write(b []byte) (int, error) {
	select {
	case <-c.stall:
		<-c.resume
	default:
	}
	return c.Conn.Write(b)
}

func (c *slowAckConn) unstall() { c.once.Do(func() { close(c.resume) }) }

// A close whose CONNECTION_CLOSE waits for the peer to acknowledge the lanes
// still hands it over within CloseWithError's bound when the lane wait
// (the linger timeout of a slow path) would outlast it. The carriers were
// aborted without it before, and the peer took its end for a lost pipe
// instead of the application close.
func TestCloseLaneWaitHandsOverWithinBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := mpConfig()
		cfg.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
		scfg := mpConfig()
		scfg.Runtime.ClockDomain = cfg.Runtime.ClockDomain
		ln := netx.NewChanListener(nil, 0)
		var slow *slowAckConn
		e := startMPEnv(t, cfg, &ListenerConfig{Config: scfg, InstanceID: []byte("instance")}, ln,
			func(ctx context.Context) (net.Conn, error) {
				c, err := ln.Dial(ctx, nil)
				if err != nil || slow != nil {
					return c, err
				}
				slow = newSlowAckConn(c)
				return slow, nil
			})
		defer slow.unstall()
		// Round trips over the slow path: the linger timeout reaches past
		// closeLimit.
		for range 4 {
			st, err := e.server.TryOpenBi()
			if err != nil {
				t.Fatal(err)
			}
			_, _ = st.Write([]byte("x"))
			_ = st.Close()
			time.Sleep(time.Second)
		}
		close(slow.stall) // the client's acknowledgements stop
		st, err := e.server.TryOpenBi()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.Write([]byte("unacknowledged")); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		start := time.Now()
		_ = e.server.CloseWithError(9, "auth")
		if d := time.Since(start); d > closeLimit {
			t.Fatalf("CloseWithError returned after %v", d)
		}
		slow.unstall() // the client's own close can go out
		<-e.client.Done()
		var ae *ApplicationError
		if err := e.client.Wait(); !errors.As(err, &ae) || ae.ErrorCode != 9 {
			t.Fatalf("client ended with %v, want the application close", err)
		}
	})
}
