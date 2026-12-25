//go:build zmux_interop

package zmux

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go/internal/carrierio"
	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/wire"
)

// Pause the reader between a record's size and body. RawConn.Read owns
// the socket's read lock, so only the kernel can have the body.
func TestTimerReadsReplyAfterPause(t *testing.T) {
	clk := timeshim.NewFake(time.Now())
	cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(clk)}, Timeouts: Timeouts{MaxIdleTimeout: time.Minute}}
	cfg.Scheduling.Liveness.KeepAlivePeriod = -1
	a, b := tcpPair(t)
	defer func() { _ = b.Close() }()
	params := wire.AppendTransportParams(nil, nil)
	if _, err := b.Write(append([]byte{byte(len(params))}, params...)); err != nil {
		t.Fatal(err)
	}
	c, err := Start(t.Context(), NetPipe(a), RoleClient, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close(); waitDone(t, c) })
	raw, err := a.(*net.TCPConn).SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	held, resume := make(chan struct{}), make(chan struct{})
	hook := func(conn *Conn, _ uint64, n int) {
		if conn == c && n == 1 {
			close(held)
			<-resume
		}
	}
	testHookInputAnnounced.Store(&hook)
	defer testHookInputAnnounced.Store(nil)
	body := append(wire.AppendStreamHeader(nil, 1, 0, 1, true, false), 'x')
	if _, err = b.Write([]byte{byte(len(body))}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-held:
	case <-c.Done():
		t.Fatal(c.closedErr())
	}
	testHookInputAnnounced.Store(nil)
	done := make(chan struct{})
	started := false
	err = raw.Read(func(fd uintptr) bool {
		if !started {
			started = true
			close(resume)
			for !c.pipes.bootstrap.reading.Load() {
				runtime.Gosched()
			}
			if _, err = b.Write(body); err != nil {
				t.Fatal(err)
			}
		}
		var buf [16]byte
		n, _, e := syscall.Recvfrom(int(fd), buf[:], syscall.MSG_PEEK)
		if e == syscall.EAGAIN {
			return false
		}
		if e != nil || n < len(body) {
			t.Fatalf("peek: %d, %v", n, e)
		}
		// Stop at the first deadline. Advancing through another idle period
		// after the reply is applied would legitimately expire the session.
		go func() { clk.Advance(cfg.Timeouts.MaxIdleTimeout); close(done) }()
		for !lockedValue(c, func() bool { return c.timerOwed || c.s.Err() != nil }) {
			runtime.Gosched()
		}
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	<-done
	if c.closingNow() {
		t.Fatalf("timer overtook queued input: %v", c.closedErr())
	}
	if _, err := c.AcceptBi(context.Background()); err != nil {
		t.Fatal(err)
	}
	// Back in its read, the reader has run the verdict and rearmed the timer.
	for !lockedValue(c, func() bool {
		pd := c.pipes.bootstrap
		_, decoding := pd.wire.Position()
		return !c.timerOwed && pd.reading.Load() && !decoding
	}) {
		runtime.Gosched()
	}
	// This time the socket is empty. No extra tick or grace is needed.
	clk.Advance(cfg.Timeouts.MaxIdleTimeout)
	if !c.closingNow() || !errors.Is(c.closedErr(), ErrIdleTimeout) {
		t.Fatal("missing idle timeout on the silent socket")
	}
}

// A synchronous readability notification runs on the reader, outside
// the owner lock. No subsequent read can start until the hook returns.
func TestTimerDoesNotWaitForLocalCallback(t *testing.T) {
	clk := timeshim.NewFake(time.Now())
	cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(clk)}, Timeouts: Timeouts{MaxIdleTimeout: time.Minute}}
	cfg.Scheduling.Liveness.KeepAlivePeriod = -1
	a, b := tcpPair(t)
	defer func() { _ = b.Close() }()
	params := wire.AppendTransportParams(nil, nil)
	if _, err := b.Write(append([]byte{byte(len(params))}, params...)); err != nil {
		t.Fatal(err)
	}
	c, err := Start(t.Context(), NetPipe(a), RoleClient, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close(); waitDone(t, c) })
	paused, resume := make(chan struct{}), make(chan struct{})
	defer close(resume)
	sig := core.NewSignal()
	hook := func() {
		sig.Hook.Store(nil)
		close(paused)
		<-resume
	}
	sig.Hook.Store(&hook)
	c.locked(func() { c.s.WaitAccept(true, sig) })
	body := append(wire.AppendStreamHeader(nil, 1, 0, 1, true, false), 'x')
	if _, err := b.Write(append([]byte{byte(len(body))}, body...)); err != nil {
		t.Fatal(err)
	}
	<-paused
	if _, err := b.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	tcp := a.(*net.TCPConn)
	for tcpQueued(tcp) == 0 {
		runtime.Gosched()
	}
	clk.Advance(cfg.Timeouts.MaxIdleTimeout)
	if !c.closingNow() {
		t.Fatal("idle verdict waits for a reader blocked in a callback")
	}
}

type pausedTimerConn struct {
	net.Conn
	armed          atomic.Bool
	paused, resume chan struct{}
}

func (c *pausedTimerConn) NetConn() net.Conn { return c.Conn }

func (c *pausedTimerConn) Read(dst []byte) (int, error) {
	if c.armed.Swap(false) {
		close(c.paused)
		<-c.resume
	}
	return c.Conn.Read(dst)
}

type timerDecodePause struct {
	fragment       atomic.Bool
	armed          atomic.Bool
	paused, resume chan struct{}
}

func (p *timerDecodePause) stop() {
	if p.armed.Swap(false) {
		close(p.paused)
		<-p.resume
	}
}

func (p *timerDecodePause) OpenInPlace([]byte) error {
	p.stop()
	return nil
}

// Stop inside the TLS decoder, after the socket has delivered ciphertext.
type timerTLSWire struct {
	net.Conn
	pause *timerDecodePause
}

func (c *timerTLSWire) CarrierInput() *carrierio.Input { return carrierio.InputOf(c.Conn) }
func (c *timerTLSWire) Read(b []byte) (int, error) {
	if c.pause.fragment.Load() {
		b = b[:min(1, len(b))]
	}
	n, err := c.Conn.Read(b)
	if n > 0 {
		c.pause.stop()
	}
	return n, err
}

func TestTimerLayeredInput(t *testing.T) {
	for _, kind := range []string{"tcp", "tls", "seal"} {
		for _, stage := range []string{"wire", "decode", "partial", "queued", "callback"} {
			if kind == "tcp" && stage == "decode" {
				continue
			}
			t.Run(kind+"/"+stage, func(t *testing.T) { timerLayeredInput(t, kind, stage) })
		}
	}
	t.Run("tls/refill", func(t *testing.T) { timerLayeredInput(t, "tls", "refill") })
	t.Run("wrapper", func(t *testing.T) { timerLayeredInput(t, "wrapper", "local") })
}

// Wait for socket readiness without consuming bytes or waking the decoder.
func waitTimerWire(t *testing.T, raw syscall.RawConn, want int) {
	t.Helper()
	for {
		var b [2]byte
		var n int
		var readErr error
		err := raw.Read(func(fd uintptr) bool {
			n, _, readErr = syscall.Recvfrom(int(fd), b[:], syscall.MSG_PEEK)
			return readErr != syscall.EAGAIN
		})
		if err != nil || readErr != nil || n == 0 {
			t.Fatalf("peek: %d, %v, %v", n, err, readErr)
		}
		if n >= want {
			return
		}
	}
}

func timerLayeredInput(t *testing.T, kind, stage string) {
	t.Helper()
	pause := &timerDecodePause{paused: make(chan struct{}), resume: make(chan struct{})}
	defer close(pause.resume)
	a, b := tcpPair(t)
	wirePeer := b
	defer func() { _ = wirePeer.Close() }()
	tcp := a.(*net.TCPConn)
	raw, err := tcp.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	if kind == "tls" {
		srv, cli := selfSignedTLS(t)
		a, b = tls.Client(&timerTLSWire{carrierio.DecoderConn(a), pause}, cli), tls.Server(b, srv)
		result := make(chan error, 1)
		go func() { result <- b.(*tls.Conn).Handshake() }()
		if err := a.(*tls.Conn).Handshake(); err != nil {
			t.Fatal(err)
		}
		if err := <-result; err != nil {
			t.Fatal(err)
		}
	}
	var wrapper *pausedTimerConn
	if kind == "wrapper" {
		wrapper = &pausedTimerConn{Conn: a, paused: make(chan struct{}), resume: make(chan struct{})}
		defer close(wrapper.resume)
		a = wrapper
	}
	pipe := NetPipe(a)
	if kind == "seal" {
		pipe = SealRecords(pipe, tagSealer{}, pause, RecordSealed, nil)
	}
	sent := 0
	send := func(body []byte) {
		if kind == "seal" {
			body = append([]byte{0, byte(len(body) + sealTag)}, append(body, make([]byte, sealTag)...)...)
		} else {
			body = append([]byte{byte(len(body))}, body...)
		}
		if _, err := b.Write(body); err != nil {
			t.Fatal(err)
		}
		sent += len(body)
		if kind == "tls" {
			sent += 5 + 1 + 16 // header, content type, tag
		}
	}
	send(wire.AppendTransportParams(nil, nil))
	clk := timeshim.NewFake(time.Now())
	c, err := Start(t.Context(), pipe, RoleClient, &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(clk)}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Abort(0, ""); clk.Advance(time.Minute); waitDone(t, c) })
	held, resume := make(chan struct{}), make(chan struct{})
	hook := func(conn *Conn, _ uint64, _ int) {
		if conn == c {
			close(held)
			<-resume
		}
	}
	testHookInputAnnounced.Store(&hook)
	defer testHookInputAnnounced.Store(nil)
	send(wire.AppendPing(nil, false, 1))
	<-held
	testHookInputAnnounced.Store(nil)
	if wrapper != nil {
		wrapper.armed.Store(true)
		close(resume)
		<-wrapper.paused
		send(wire.AppendPing(nil, false, 2))
		waitTimerWire(t, raw, 1)
		judged := make(chan struct{})
		c.locked(func() {
			c.timerVerdictLocked(func() { close(judged) })
			if !c.pipes.bootstrap.readHeld {
				t.Error("opaque reader got no input turn")
			}
		})
		<-judged
		return
	}
	input := c.pipes.bootstrap.wire
	if input == nil {
		close(resume)
		t.Fatal("no wire observer")
	}
	pause.fragment.Store(stage == "refill")
	if stage == "decode" {
		pause.armed.Store(true)
	} else {
		before := func(uint64) { close(pause.paused); <-pause.resume }
		input.Next.Store(&before)
	}
	close(resume)
	if stage != "decode" {
		<-pause.paused
	}
	partial := stage == "partial" || stage == "refill"
	stream := append(wire.AppendStreamHeader(nil, 1, 0, 1, true, false), 'x')
	switch {
	case stage == "queued" || stage == "callback":
		// More than the reader takes at once: the stream comes with its
		// last read, or, to a callback that blocks, with its first.
		sent = 0
		if stage == "callback" {
			unblock := make(chan struct{})
			defer close(unblock)
			sig := core.NewSignal()
			hook := func() { sig.Hook.Store(nil); <-unblock }
			sig.Hook.Store(&hook)
			c.locked(func() { c.s.WaitAccept(true, sig) })
			send(stream)
		}
		for i := range 2 * core.RecvIdleSize / 4 {
			send(wire.AppendPing(nil, false, uint64(2+i)))
		}
		if stage == "queued" {
			send(stream)
		}
		for tcpQueued(tcp) < sent {
			runtime.Gosched()
		}
	case partial:
		if _, err := wirePeer.Write([]byte{0}); err != nil {
			t.Fatal(err)
		}
	default:
		send(stream)
	}
	if stage == "decode" {
		<-pause.paused
		if tcpQueued(tcp) != 0 {
			t.Fatal("decoder pause left wire data")
		}
	} else {
		waitTimerWire(t, raw, 1)
	}
	judged := make(chan bool, 1)
	var end uint64
	c.locked(func() {
		c.timerVerdictLocked(func() {
			_, accepted := c.s.TryAccept(true)
			if c.pipes.bootstrap.wireEnd > end {
				t.Error("a later send extended the cut")
			}
			judged <- accepted
		})
		end = c.pipes.bootstrap.wireEnd
	})
	if !lockedValue(c, func() bool { return c.timerOwed && c.pipes.bootstrap.readHeld }) {
		t.Fatal("verdict passed the stalled decoder")
	}
	if stage == "refill" {
		if _, err := wirePeer.Write([]byte{0}); err != nil {
			t.Fatal(err)
		}
		waitTimerWire(t, raw, 2)
	}
	pause.resume <- struct{}{}
	if accepted := <-judged; accepted != !partial {
		t.Fatalf("stream available at verdict: %v", accepted)
	}
}

func TestDecoderTCPViews(t *testing.T) {
	a, b := tcpPair(t)
	defer func() { _ = a.Close(); _ = b.Close() }()
	tcp := a.(*net.TCPConn)
	conn := carrierio.DecoderConn(tcp)
	if p := NetPipe(conn); p.R != tcp || p.W != tcp {
		t.Fatal("plaintext pipe lost the concrete socket")
	}
	type tcpPaths interface {
		syscall.Conn
		io.ReaderFrom
		io.WriterTo
		CloseWrite() error
	}
	if _, ok := conn.(tcpPaths); !ok || carrierstats.TCPConnOf(conn) != tcp {
		t.Fatal("lost TCP capabilities")
	}
	for _, lower := range []net.Conn{conn, PipeConn(NetPipe(tcp))} {
		layer := tls.Client(lower, &tls.Config{ServerName: "example.org"})
		input := carrierio.InputOf(layer)
		if input == nil || input.TCP != tcp {
			t.Fatal("lost TLS wire reader")
		}
		if lower == conn && (carrierstats.TCPConnOf(layer) != tcp || carrierstats.SocketSampler(layer) == nil || !tlsRecords(layer)) {
			t.Fatal("TLS hid TCP statistics or record framing")
		}
	}
	if err := conn.(tcpPaths).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("half-close: %v", err)
	}
}

// lockedReadConn holds a lock in Read that Close takes, as a carrier over a
// request body does.
type lockedReadConn struct {
	*net.TCPConn
	input carrierio.Input
	mu    sync.Mutex
}

func (c *lockedReadConn) CarrierInput() *carrierio.Input { return &c.input }

func (c *lockedReadConn) Read(b []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.input.Read(c.TCPConn, b)
}

func (c *lockedReadConn) Close() error {
	err := c.TCPConn.Close()
	c.mu.Lock()
	defer c.mu.Unlock()
	return err
}

// The read that ends the wait for a verdict may be what lets the session
// end, and its end closes the carrier of that read.
func TestTimerVerdictClosesReadingCarrier(t *testing.T) {
	clk := timeshim.NewFake(time.Now())
	cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(clk)}, Timeouts: Timeouts{MaxIdleTimeout: time.Minute}}
	cfg.Scheduling.Liveness.KeepAlivePeriod = -1
	a, b := tcpPair(t)
	defer func() { _ = b.Close() }()
	tcp := a.(*net.TCPConn)
	send := func(body []byte) {
		if _, err := b.Write(append([]byte{byte(len(body))}, body...)); err != nil {
			t.Fatal(err)
		}
	}
	send(wire.AppendTransportParams(nil, nil))
	c, err := Start(t.Context(), NetPipe(&lockedReadConn{TCPConn: tcp, input: carrierio.Input{TCP: tcp}}), RoleClient, cfg)
	if err != nil {
		t.Fatal(err)
	}
	held, resume := make(chan struct{}), make(chan struct{})
	var once sync.Once
	hook := func(conn *Conn, _ uint64, _ int) {
		if conn == c {
			once.Do(func() { close(held); <-resume })
		}
	}
	testHookInputAnnounced.Store(&hook)
	defer testHookInputAnnounced.Store(nil)
	send(append(wire.AppendStreamHeader(nil, 1, 0, 1, true, false), 'x'))
	<-held
	clk.Advance(cfg.Timeouts.MaxIdleTimeout)
	if !lockedValue(c, func() bool { return c.timerOwed && c.pipes.bootstrap.readHeld }) {
		t.Fatal("the verdict did not wait for the reader")
	}
	c.Abort(0, "")
	_ = tcp.Close()
	clk.Advance(time.Minute) // past the time to deliver the close
	close(resume)
	for !lockedValue(c, func() bool { return c.closing }) {
		runtime.Gosched()
	}
	clk.Advance(time.Minute) // and to release the carrier
	waitDone(t, c)
}
