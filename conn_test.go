package zmux

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net"
	"os"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go/internal/teststream"

	"github.com/zmuxio/zmux-go/internal/leakcheck"
	"github.com/zmuxio/zmux-go/internal/testscale"
)

// bubbleConfig keeps protocol deadlines and Go timers on the same clock.
// The default Windows counter runs independently of synctest time.
func bubbleConfig() *Config {
	return &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}}
}

// pair returns a client and a server session over a carrier pair.
func pair(t testing.TB, a, b net.Conn, ccfg, scfg *Config) (*Conn, *Conn) {
	t.Helper()
	c, s := startTestPair(t, a, b, ccfg, scfg)
	t.Cleanup(func() {
		_ = c.Close()
		_ = s.Close()
		waitDone(t, c)
		waitDone(t, s)
	})
	return c, s
}

func startTestPair(t testing.TB, a, b net.Conn, ccfg, scfg *Config) (*Conn, *Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testscale.D(5*time.Second))
	defer cancel()
	type res struct {
		c   *Conn
		err error
	}
	ch := make(chan res, 1)
	go func() {
		s, err := Start(ctx, NetPipe(b), RoleServer, scfg)
		ch <- res{s, err}
	}()
	c, err := Start(ctx, NetPipe(a), RoleClient, ccfg)
	if err != nil {
		_ = a.Close()
		_ = b.Close()
		if peer := <-ch; peer.c != nil {
			waitDone(t, peer.c)
		}
		t.Fatal(err)
	}
	r := <-ch
	if r.err != nil {
		_ = a.Close()
		_ = b.Close()
		waitDone(t, c)
		t.Fatal(r.err)
	}
	return c, r.c
}

func waitDone(t testing.TB, c *Conn) {
	t.Helper()
	done := make(chan struct{})
	go func() { _ = c.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(testscale.D(10 * time.Second)):
		buf := make([]byte, 1<<20)
		buf = buf[:runtime.Stack(buf, true)]
		t.Fatalf("session did not end\n%+v\n%+v\n%s", c.Stats(), allPipes(c), buf)
	}
}

func tcpPair(t testing.TB) (net.Conn, net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	ch := make(chan net.Conn, 1)
	go func() {
		c, _ := ln.Accept()
		ch <- c
	}()
	a, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	return a, <-ch
}

func carriers() map[string]func(testing.TB) (net.Conn, net.Conn) {
	return map[string]func(testing.TB) (net.Conn, net.Conn){
		"pipe": func(testing.TB) (net.Conn, net.Conn) { return net.Pipe() },
		"tcp":  tcpPair,
	}
}

func TestEcho(t *testing.T) {
	for name, mk := range carriers() {
		t.Run(name, func(t *testing.T) {
			leakcheck.Check(t)
			a, b := mk(t)
			c, s := pair(t, a, b, nil, nil)
			go func() {
				st, err := s.AcceptBi(context.Background())
				if err != nil {
					return
				}
				_, _ = io.Copy(st, st)
				_ = st.Close()
			}()
			st, err := c.OpenBi(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			msg := make([]byte, 300000)
			_, _ = rand.Read(msg)
			go func() {
				_, _ = st.Write(msg)
				_ = st.Close()
			}()
			got, err := io.ReadAll(st)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, msg) {
				t.Fatalf("echo mismatch: %d bytes", len(got))
			}
		})
	}
}

func TestManyStreams(t *testing.T) {
	leakcheck.Check(t)
	a, b := tcpPair(t)
	c, s := pair(t, a, b, nil, nil)
	go func() {
		for {
			st, err := s.AcceptBi(context.Background())
			if err != nil {
				return
			}
			go func() {
				_, _ = io.Copy(st, st)
				_ = st.Close()
			}()
		}
	}()
	errs := make(chan error, 50)
	for i := range 50 {
		go func() {
			st, err := c.OpenBi(context.Background())
			if err != nil {
				errs <- err
				return
			}
			msg := bytes.Repeat([]byte{byte(i)}, 20000)
			go func() { _, _ = st.Write(msg); _ = st.Close() }()
			got, err := io.ReadAll(st)
			if err == nil && !bytes.Equal(got, msg) {
				err = errors.New("mismatch")
			}
			errs <- err
		}()
	}
	for range 50 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
}

func TestCloseWakesReaders(t *testing.T) {
	leakcheck.Check(t)
	synctest.Test(t, func(t *testing.T) {
		a, b := net.Pipe()
		c, s := pair(t, a, b, &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}}, &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}})
		st, _ := c.OpenBi(context.Background())
		_, _ = st.Write([]byte("x"))
		ss, err := s.AcceptBi(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		errc := make(chan error, 1)
		go func() {
			buf := make([]byte, 10)
			_, _ = ss.Read(buf)
			_, err := ss.Read(buf)
			errc <- err
		}()
		synctest.Wait()
		c.Abort(7, "bye")
		select {
		case err := <-errc:
			var ae *ApplicationError
			if !errors.As(err, &ae) || ae.ErrorCode != 7 || !ae.Remote {
				t.Fatalf("read error %v", err)
			}
			if !errors.Is(err, net.ErrClosed) {
				t.Fatal("not net.ErrClosed")
			}
		case <-time.After(time.Minute):
			t.Fatal("reader not woken")
		}
		runtime.KeepAlive(st) // a collected handle would reset the stream first
	})
}

func TestDeadlines(t *testing.T) {
	leakcheck.Check(t)
	synctest.Test(t, func(t *testing.T) {
		a, b := net.Pipe()
		c, s := pair(t, a, b, &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}, Windows: Windows{SendBuffer: 64 << 10}}, &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}, Windows: Windows{InitialStreamReceiveWindow: 4096, MaxStreamReceiveWindow: 4096}})
		st, _ := c.OpenBi(context.Background())
		_, _ = st.Write([]byte("x"))
		ss, err := s.AcceptBi(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		_, _ = ss.Read(make([]byte, 1))
		// A deadline set while a read is blocked without one interrupts it.
		errc := make(chan error, 1)
		go func() {
			_, err := ss.Read(make([]byte, 1))
			errc <- err
		}()
		synctest.Wait()
		_ = ss.SetReadDeadline(time.Now().Add(10 * time.Millisecond))
		select {
		case err := <-errc:
			if !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("read: %v", err)
			}
		case <-time.After(time.Minute):
			t.Fatal("blocked read not interrupted by a new deadline")
		}
		// Cleared, the stream reads again.
		_ = ss.SetReadDeadline(time.Time{})
		_, _ = st.Write([]byte("y"))
		if _, err := io.ReadFull(ss, make([]byte, 1)); err != nil {
			t.Fatal(err)
		}
		// A write blocked on flow control, then a deadline.
		go func() {
			_, err := st.Write(make([]byte, 1<<20))
			errc <- err
		}()
		synctest.Wait()
		_ = st.SetWriteDeadline(time.Now())
		select {
		case err := <-errc:
			if !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("write: %v", err)
			}
		case <-time.After(time.Minute):
			t.Fatal("blocked write not interrupted by a new deadline")
		}
		runtime.KeepAlive(st)
		runtime.KeepAlive(ss)
	})
}

// A panic under the session lock ends the session with INTERNAL_ERROR.
func TestPanicClosesWithInternalError(t *testing.T) {
	leakcheck.Check(t)
	a, b := net.Pipe()
	c, s := pair(t, a, b, nil, nil)
	c.locked(func() { panic("boom") })
	var te *TransportError
	if err := c.Wait(); !errors.As(err, &te) || te.Remote || te.ErrorCode != TransportInternalError {
		t.Fatalf("session ended with %v", err)
	}
	waitDone(t, s)
}

// echoOnce echoes one message over a new stream of c served by s.
func echoOnce(t *testing.T, ctx context.Context, c, s *Conn) {
	t.Helper()
	teststream.Echo(t, ctx, c.OpenBi, s.AcceptBi, bytes.Repeat([]byte("zmux"), 4096))
}
