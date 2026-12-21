// Package testinput exercises the server's input cutoff through real listeners.
package testinput

import (
	"crypto/tls"
	"net"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/internal/carrierio"
	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/testcert"
	"github.com/zmuxio/zmux-go/internal/wire"
)

// Server provides a TLS socket and a session listener with a frozen clock.
type Server struct {
	net.Listener
	accepted    chan net.Conn
	Sessions    *zmux.Listener
	TLS, Client *tls.Config
	clock       *timeshim.Fake
}

func New(t *testing.T) *Server {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	clk := timeshim.NewFake(time.Now())
	cfg := &zmux.Config{Runtime: zmux.RuntimeConfig{ClockDomain: zmux.NewClockDomain(clk)}, Timeouts: zmux.Timeouts{MaxIdleTimeout: time.Minute}}
	cfg.Scheduling.Liveness.KeepAlivePeriod = -1
	l, err := zmux.NewListener(&zmux.ListenerConfig{Config: cfg})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	cert, roots := testcert.Local(t)
	return &Server{Listener: zmux.UnderTLS(ln), accepted: make(chan net.Conn, 1), Sessions: l, clock: clk,
		TLS: &tls.Config{Certificates: []tls.Certificate{cert}}, Client: &tls.Config{RootCAs: roots, ServerName: testcert.LocalName}}
}

func (s *Server) Accept() (net.Conn, error) {
	c, err := s.Listener.Accept()
	if err == nil {
		s.accepted <- c
	}
	return c, err
}

// Check stops the reader below TLS, then advances to the idle deadline
// with a whole record queued. No reactor or clock turn releases the gate.
func (s *Server) Check(t *testing.T, send func([]byte) error) {
	t.Helper()
	write := func(record []byte) {
		if err := send(record); err != nil {
			t.Fatal(err)
		}
	}
	write(wire.AppendTransportParams(nil, nil))
	c, err := s.Sessions.Accept(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	lower := <-s.accepted
	defer func() { c.Abort(0, ""); _ = lower.Close(); s.clock.Advance(time.Minute); _ = c.Wait() }()
	input := carrierio.InputOf(lower)
	if input == nil || carrierstats.TCPConnOf(lower) != input.TCP {
		t.Fatal("server lost the TCP input observer below TLS")
	}
	raw, err := lower.(syscall.Conn).SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	held, resume := make(chan struct{}), make(chan struct{})
	var once sync.Once
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	// Wait for the first stream to pass through TLS. A ping would
	// generate a response that could restart the idle timer.
	start, _ := input.Position()
	stop := func(pos uint64) {
		if pos > start {
			once.Do(func() { close(held); <-resume })
		}
	}
	input.Next.Store(&stop)
	write(append(wire.AppendStreamHeader(nil, 0, 0, 1, true, false), 'a'))
	if _, err := c.AcceptBi(t.Context()); err != nil {
		t.Fatal(err)
	}
	<-held
	write(append(wire.AppendStreamHeader(nil, 4, 0, 1, true, false), 'x'))
	err = raw.Read(func(fd uintptr) bool {
		var b [1]byte
		_, _, e := syscall.Recvfrom(int(fd), b[:], syscall.MSG_PEEK)
		return e != syscall.EAGAIN
	})
	if err != nil {
		t.Fatal(err)
	}
	s.clock.Advance(time.Minute)
	if next := input.Next.Load(); next == nil || next == &stop {
		t.Fatal("idle timer bypassed queued TLS input")
	}
	release()
	if _, err := c.AcceptBi(t.Context()); err != nil {
		t.Fatal(err)
	}
}
