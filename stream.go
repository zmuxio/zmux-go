package zmux

import (
	"context"
	"io"
	"net"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
)

// handle is the application's side of one core stream. rmu and wmu
// serialise reads and writes (lock level L0); close, cancel and deadline
// changes never take them, so they can interrupt a blocked call.
type handle struct {
	c       *Conn
	st      *core.Stream
	cleanup runtime.Cleanup // registered on the public stream wrapper
	// orphanNext links the handle into Conn.orphans once it was collected
	// unclosed; written before the push publishes it.
	orphanNext  *handle
	dl          atomic.Pointer[deadlines] // nil until a deadline is set
	rsig        core.Signal               // lazy: its channel is made by the first wait
	wsig        core.Signal
	dsig        *core.Signal // session lock, nil until a datagram wait or splice
	dmu         sync.Mutex   // serialises datagram reads (lock level L0, after rmu)
	rmu         sync.Mutex
	wmu         sync.Mutex
	spliceOwned bool // under spliceOwners
}

// newHandle makes the handle of st (under the lock).
func (c *Conn) newHandle(st *core.Stream) *handle {
	h := &handle{c: c, st: st}
	c.handles++
	st.SetSignals(&h.rsig, &h.wsig, nil)
	return h
}

// cleanupHandle runs on the runtime's cleanup goroutine when a handle is
// collected without being closed. That goroutine belongs to no session
// (nor to a synctest bubble the session runs in), so it only queues the
// handle with one atomic push: no channel, timer or lock of the session.
// The session releases it (reset(0) and stop(0)) in its next critical
// section, at the latest at its orphan sweep (Conn.orphanSweepLocked).
func cleanupHandle(h *handle) { h.c.orphans.push(h) }

// released ends the handle's share of the session once the core released
// its stream (Session.Release, ReleaseSend, ReleaseRecv, Reject report it),
// under the lock.
func (h *handle) released(now bool) {
	if now {
		// Stream methods and splices keep the wrapper alive through this
		// call. For an orphan the cleanup has already run and Stop is inert.
		h.cleanup.Stop()
		h.c.handles--
	}
	h.cancelReleasedDeadlines()
}

// ---- waiting ----

type streamWait uint8

const (
	waitRead streamWait = iota
	waitWrite
	waitDatagram
	waitPacket // bytes or datagrams
)

// Install the datagram slot under the same lock as the readiness check.
// Once published it stays with the handle, including after stream release.
func (h *handle) datagramSignalLocked() *core.Signal {
	if h.dsig == nil {
		h.dsig = new(core.Signal)
		h.st.SetSignals(&h.rsig, &h.wsig, h.dsig)
	}
	return h.dsig
}

func (h *handle) waitSignalsLocked(kind streamWait) (*core.Signal, *core.Signal) {
	switch kind {
	case waitWrite:
		return &h.wsig, nil
	case waitDatagram:
		return h.datagramSignalLocked(), nil
	case waitPacket:
		return &h.rsig, h.datagramSignalLocked()
	default:
		return &h.rsig, nil
	}
}

// waitOn runs try under the session lock until it reports done or fails,
// waiting between tries for the relevant slots, ctx or the deadline.
// A try that is not done is followed, under the same lock,
// by drain: it empties the slots of tokens fired for changes the try
// already saw, so a change after the unlock wakes them again, and a lazy
// slot gets its channel only once a wait needs it. When the critical
// section panics the session is closed (unlock) and its error returned.
// It returns the try's error as the API's, or (cut) the end of ctx or the deadline.
func (h *handle) waitOn(ctx context.Context, kind streamWait, try func() (bool, error), wait func() *core.BudgetWait) (cut bool, err error) {
	c := h.c
	done := ctx.Done()
	var released *core.BudgetWait
	var a, b *core.Signal
	expired := h.readDeadlinePassed
	if kind == waitWrite {
		expired = h.writeDeadlinePassed
	}
	for {
		var ok, ran bool
		c.locked(func() {
			released.Claim()
			ok, err = try()
			// Do not offer this same refund to another waiter until
			// this attempt spends it or finds it no longer useful.
			released.Recycle()
			released = nil
			if !ok && err == nil {
				if expired() {
					cut, err = true, os.ErrDeadlineExceeded
					ran = true
					return
				}
				a, b = h.waitSignalsLocked(kind)
				a.Arm()
				if b != nil {
					b.Arm()
				}
				if wait != nil {
					released = wait()
				}
			}
			ran = true
		})
		switch {
		case !ran:
			released.Recycle()
			return false, c.closedErr()
		case ok || err != nil:
			return cut, apiErr(err)
		}
		var bc <-chan struct{}
		if b != nil {
			bc = b.C
		}
		select {
		case <-a.C:
		case <-bc:
		case <-released.Done():
		case <-done:
			cut = true
		}
		a.Leave()
		if b != nil {
			b.Leave()
		}
		if cut {
			released.Recycle()
			return true, ctx.Err()
		}
	}
}

// awaitRead waits for bytes (or for waitPacket, bytes or datagrams).
func (h *handle) awaitRead(ctx context.Context, kind streamWait, try func() (bool, error)) error {
	_, err := h.waitOn(ctx, kind, try, nil)
	// Other readers may be waiting for the same arrival. Leave has
	// already withdrawn this read, so only another waiter gets a token.
	h.rsig.Fire()
	return err
}

// awaitWrite waits for the sending part as waitOn does, within the write
// deadline. With room, a try that is not done waits for send-buffer room:
// the stream counts as a waiting writer (core WaitWrite) until the core
// ends that wait (the write took its last byte, failed, found room or the
// part ended), or this does when ctx or the deadline cut it. Every write
// that waits goes through it; the caller holds wmu, so no other write
// shares the slot.
func (h *handle) awaitWrite(ctx context.Context, room bool, buf *core.Buf, try func() (bool, error)) error {
	c := h.c
	var wait func() *core.BudgetWait
	if room {
		wait = func() *core.BudgetWait { return c.s.WaitWriteRoom(h.st, buf) }
	}
	cut, err := h.waitOn(ctx, waitWrite, func() (bool, error) {
		c.s.SetNow(c.clk.now())
		return try()
	}, wait)
	if room && (cut || err != nil) {
		c.locked(func() { c.s.EndWaitWrite(h.st) })
	}
	return err
}

// ---- reading ----

func (h *handle) read(p []byte) (int, error) {
	h.rmu.Lock()
	defer h.rmu.Unlock()
	c := h.c
	n, eof := 0, false
	err := h.awaitRead(context.Background(), waitRead, func() (bool, error) {
		var fin bool
		var err error
		n, fin, err = c.s.Read(h.st, p)
		if fin || err != nil {
			h.released(c.s.ReleaseRecv(h.st))
		}
		eof = fin && n == 0
		return n > 0 || fin || len(p) == 0, err
	})
	switch {
	case n > 0:
		return n, nil
	case eof:
		return 0, io.EOF
	}
	return 0, err
}

// tryRead is read without waiting: what is readable now, io.EOF at the
// FIN once everything was read, the part's error, os.ErrDeadlineExceeded
// once the read deadline passed with nothing readable, and ErrWouldBlock
// when nothing is readable yet or another read is in progress.
func (h *handle) tryRead(p []byte) (int, error) {
	if !h.rmu.TryLock() {
		return 0, ErrWouldBlock
	}
	defer h.rmu.Unlock()
	c := h.c
	return lockedResult(c, func() (int, error) {
		n, fin, err := c.s.Read(h.st, p)
		if fin || err != nil {
			h.released(c.s.ReleaseRecv(h.st))
		}
		switch {
		case n > 0:
			return n, nil
		case fin:
			return 0, io.EOF
		case err != nil:
			return 0, apiErr(err)
		case len(p) == 0:
			return 0, nil
		case h.readDeadlinePassed():
			return 0, os.ErrDeadlineExceeded
		}
		return 0, ErrWouldBlock
	})
}

// The hook pointer is also the registration identity. Removing it wins
// the race between delivery and cancellation, and allows f to register
// the next notification before returning.
func (h *handle) notifyReadable(f func()) func() bool {
	slot := &h.rsig.Hook
	var hook func()
	stop := func() bool { return slot.CompareAndSwap(&hook, nil) }
	hook = func() {
		if h.readableNow() && stop() {
			f()
		}
	}
	if !slot.CompareAndSwap(nil, &hook) {
		panic("zmux: NotifyReadable while a call is pending")
	}
	// Publish before checking. A racing delivery rechecks readiness too.
	hook()
	return stop
}

// readableNow reports whether TryRead would return anything but
// ErrWouldBlock (a concurrent blocked Read aside).
func (h *handle) readableNow() bool {
	ready := false
	h.c.peek(func() {
		n, end := h.c.s.ReadReady(h.st)
		ready = n > 0 || end || h.readDeadlinePassed()
	})
	return ready
}

// awaitReadable waits as a read does, within the read deadline, for data
// or the part's end, without taking any.
func (h *handle) awaitReadable(ctx context.Context) error {
	c := h.c
	defer h.rsig.Fire() // hand the arrival on to any remaining readers
	cut, err := h.waitOn(ctx, waitRead, func() (bool, error) {
		n, end := c.s.ReadReady(h.st)
		return n > 0 || end, nil
	}, nil)
	if cut {
		return err
	}
	return nil // readable, or the end the next Read returns
}

func (h *handle) cancelRead(code StreamErrorCode) {
	c := h.c
	c.locked(func() {
		if code == StreamPacketError {
			c.s.StopInvalidPacket(h.st)
		} else {
			c.s.Stop(h.st, uint64(code))
		}
		h.released(c.s.ReleaseRecv(h.st))
	})
}

// ---- writing ----

// write writes all of p (copied), waiting for room until ctx
// ends or the write deadline passes.
func (h *handle) write(ctx context.Context, p []byte) (int, error) {
	h.wmu.Lock()
	defer h.wmu.Unlock()
	c := h.c
	total := 0
	err := h.awaitWrite(ctx, true, nil, func() (bool, error) {
		n, err := c.s.Write(h.st, p[total:], false)
		total += n
		return total == len(p), err
	})
	return total, err
}

// writeBatch writes a nested session's batch into the stream without
// copying its payload, waiting for send-buffer room like write.
func (h *handle) writeBatch(b *core.Batch) (int, error) {
	h.wmu.Lock()
	defer h.wmu.Unlock()
	c := h.c
	total := 0
	err := h.awaitWrite(context.Background(), true, nil, func() (bool, error) {
		n, err := c.s.WriteBatch(h.st, b, total)
		total += n
		return total == b.Len(), err
	})
	return total, err
}

func (h *handle) close() error {
	c := h.c
	return lockedError(c, func() error {
		err := c.s.Finish(h.st)
		h.released(c.s.ReleaseSend(h.st))
		return apiErr(err)
	})
}

func (h *handle) cancelWrite(code StreamErrorCode) {
	c := h.c
	c.locked(func() {
		c.s.SetNow(c.clk.now())
		c.s.Reset(h.st, uint64(code))
		h.released(c.s.ReleaseSend(h.st))
	})
}

func (h *handle) streamID() (StreamID, error) {
	c := h.c
	return lockedResult(c, func() (StreamID, error) {
		if !c.s.Established() {
			return 0, ErrNotEstablished
		}
		id, err := c.s.PinID(h.st)
		return StreamID(id), apiErr(err)
	})
}

// flush sends the opening frame and the buffered data, waiting until they
// left or the write deadline passed.
func (h *handle) flush() error {
	h.wmu.Lock()
	defer h.wmu.Unlock()
	c := h.c
	target, flushed := uint64(0), false
	return h.awaitWrite(context.Background(), false, nil, func() (bool, error) {
		if !flushed {
			t, err := c.s.Flush(h.st)
			if err != nil {
				return false, err
			}
			target, flushed = t, true
		}
		return c.s.FlushDone(h.st, target)
	})
}

// ---- public types ----

// ReceiveStream is the receiving part of a stream.
type ReceiveStream struct{ h *handle }

// SendStream is the sending part of a stream.
type SendStream struct{ h *handle }

// Stream is a bidirectional stream. Close finishes the sending part only
// (the quic-go convention); use CancelRead to stop reading.
type Stream struct{ h *handle }

// ok reports a stream the package made: neither nil nor the zero value.
func (s *Stream) ok() bool { return s != nil && s.h != nil }

// ok reports a sending part the package made.
func (s *SendStream) ok() bool { return s != nil && s.h != nil }

// ok reports a receiving part the package made.
func (s *ReceiveStream) ok() bool { return s != nil && s.h != nil }

// Urgency is the scheduling urgency of a stream's sending part (as in RFC
// 9218): lower is more urgent.
type Urgency uint8

const (
	// UrgencyHighest is the most urgent level.
	UrgencyHighest Urgency = 0
	// UrgencyDefault is the level of a new stream.
	UrgencyDefault Urgency = 3
	// UrgencyLowest is the least urgent level.
	UrgencyLowest Urgency = 7
)

func newStream(h *handle) *Stream {
	s := &Stream{h: h}
	h.cleanup = runtime.AddCleanup(s, cleanupHandle, h)
	return s
}

func newSendStream(h *handle) *SendStream {
	s := &SendStream{h: h}
	h.cleanup = runtime.AddCleanup(s, cleanupHandle, h)
	return s
}

func newReceiveStream(h *handle) *ReceiveStream {
	s := &ReceiveStream{h: h}
	h.cleanup = runtime.AddCleanup(s, cleanupHandle, h)
	return s
}

// StreamID returns the identifier, pinning it and scheduling the opening
// frame on first use. It returns ErrNotEstablished before the parameter
// exchange commits and *StreamLimitReachedError if a provisional stream
// still lacks peer credit. Zero is a valid identifier. Flush waits for the frame.
func (s *Stream) StreamID() (StreamID, error) {
	if !s.ok() {
		return 0, net.ErrClosed
	}
	defer runtime.KeepAlive(s)
	return s.h.streamID()
}

// Flush sends what was written now: the opening frame at once when the
// stream has none yet, with the preamble and the data written before it
// in that one frame, and the rest of the buffered data, as flow control
// allows. It waits until they were sent or the write deadline passed
// (os.ErrDeadlineExceeded), and fails as Write does on a reset or closed
// stream or session; after Close it flushes the FIN as well. Flush
// succeeds once the data was sent: a STOP_SENDING or reset that the peer
// sent afterwards (a peer that refuses at once) is reported by the next
// Write, Read or Flush, not by this one; a stop or reset that came before
// the data was sent fails it. Stream
// credit is reserved by OpenStream, so the opening frame never waits for
// it. Data written after Flush goes in later frames. Before
// establishment the opening frame goes as soon as the stream may open (in
// early data when that is in use); while the first flight is held
// (EarlyData.HoldFirstFlight) Flush returns at once and the frames leave
// with the flight. Flush counts as the first frame: preamble settings
// fail with ErrTooLate after it. It is the explicit way to open a stream
// on the wire whose peer speaks first; StreamID pins the same way but
// does not wait.
func (s *Stream) Flush() error {
	if !s.ok() {
		return net.ErrClosed
	}
	defer runtime.KeepAlive(s)
	return s.h.flush()
}

// Read reads stream data; io.EOF only after a FIN that was not reset.
func (s *Stream) Read(p []byte) (int, error) {
	if !s.ok() {
		return 0, net.ErrClosed
	}
	defer runtime.KeepAlive(s)
	return s.h.read(p)
}

// TryRead reads what is readable now, up to len(p) bytes, and never waits.
// It returns what a Read would return at once: n > 0 bytes, io.EOF once the
// part ended with a FIN and everything was read, the read's error for a
// reset, a stop by this endpoint or the session's end, and
// os.ErrDeadlineExceeded once the read deadline passed with nothing
// readable. When nothing is readable yet it returns (0, ErrWouldBlock), as
// it does while another read of the stream is in progress (a blocked Read
// holds the read turn). An empty p returns (0, nil) unless the part ended.
// It does not allocate. With WaitReadable or NotifyReadable it is a Read
// that consumes nothing while it waits.
func (s *Stream) TryRead(p []byte) (int, error) {
	if !s.ok() {
		return 0, net.ErrClosed
	}
	defer runtime.KeepAlive(s)
	return s.h.tryRead(p)
}

// NotifyReadable arranges for f to be called once a TryRead would return
// anything but ErrWouldBlock: data arrives, the part ends (FIN, reset,
// CancelRead, the session's end) or the read deadline passes. It returns
// stop, which cancels the call as the stop of context.AfterFunc does: true
// if it kept f from being called, false if f was called or started, or the
// call was stopped already; it does not wait for f, and calling it again is
// harmless.
//
// f is called at most once, and exactly once unless stop cancels it. When
// the stream is readable already, f is called on the calling goroutine
// before NotifyReadable returns. Otherwise it runs on the goroutine of the
// event, such as the one that reads the connection or the deadline's timer,
// without any lock of the session held: f must not block, and may call the
// stream's methods, NotifyReadable included. Moving the read deadline while
// a call is pending calls f when the new deadline passes. The stream's
// datagrams and Close (which finishes only the sending part) do not make it
// readable. One call may be pending at a time: NotifyReadable panics while
// another is. No goroutine waits for a pending call.
func (s *Stream) NotifyReadable(f func()) (stop func() bool) {
	if !s.ok() {
		return func() bool { return false }
	}
	defer runtime.KeepAlive(s)
	return s.h.notifyReadable(f)
}

// WaitReadable waits until a Read would not block: data is readable, or
// the receiving part ended (FIN, reset, CancelRead or the session's end),
// so that the next Read returns the data or that end, once, in its own
// form. It consumes nothing and returns nil in each of these cases; it
// fails only with its own bound: ctx's error when ctx ends first, and
// os.ErrDeadlineExceeded when the read deadline passes. Any number of
// goroutines may wait at once. A nil s returns net.ErrClosed.
func (s *Stream) WaitReadable(ctx context.Context) error {
	if !s.ok() {
		return net.ErrClosed
	}
	defer runtime.KeepAlive(s)
	return s.h.awaitReadable(ctx)
}

// Write writes p, waiting for send-buffer space.
func (s *Stream) Write(p []byte) (int, error) {
	if !s.ok() {
		return 0, net.ErrClosed
	}
	defer runtime.KeepAlive(s)
	return s.h.write(context.Background(), p)
}

// Close finishes the sending part (FIN after the buffered data); it never
// blocks and does not stop reading (CancelRead does).
func (s *Stream) Close() error {
	if !s.ok() {
		return net.ErrClosed
	}
	defer runtime.KeepAlive(s)
	return s.h.close()
}

// CancelWrite resets the sending part with code.
func (s *Stream) CancelWrite(code StreamErrorCode) {
	if !s.ok() {
		return
	}
	defer runtime.KeepAlive(s)
	s.h.cancelWrite(code)
}

// CancelRead stops reading with code (STOP_SENDING).
func (s *Stream) CancelRead(code StreamErrorCode) {
	if !s.ok() {
		return
	}
	defer runtime.KeepAlive(s)
	s.h.cancelRead(code)
}

// SetReadDeadline sets the read deadline.
func (s *Stream) SetReadDeadline(t time.Time) error {
	if !s.ok() {
		return net.ErrClosed
	}
	defer runtime.KeepAlive(s)
	s.h.setDeadline(true, false, t)
	return nil
}

// SetWriteDeadline sets the write deadline.
func (s *Stream) SetWriteDeadline(t time.Time) error {
	if !s.ok() {
		return net.ErrClosed
	}
	defer runtime.KeepAlive(s)
	s.h.setDeadline(false, true, t)
	return nil
}

// SetDeadline sets both deadlines.
func (s *Stream) SetDeadline(t time.Time) error {
	if !s.ok() {
		return net.ErrClosed
	}
	defer runtime.KeepAlive(s)
	s.h.setDeadline(true, true, t)
	return nil
}

// Context is the session's context: canceled when the session ends, not
// when the stream does (unlike a quic-go stream's).
func (s *Stream) Context() context.Context {
	if !s.ok() {
		return closedContext
	}
	defer runtime.KeepAlive(s)
	return s.h.c.ctx
}

// StreamID returns the identifier as documented on Stream.StreamID.
func (s *SendStream) StreamID() (StreamID, error) {
	if !s.ok() {
		return 0, net.ErrClosed
	}
	defer runtime.KeepAlive(s)
	return s.h.streamID()
}

// Flush sends what was written now (Stream.Flush).
func (s *SendStream) Flush() error {
	if !s.ok() {
		return net.ErrClosed
	}
	defer runtime.KeepAlive(s)
	return s.h.flush()
}

// Write writes p.
func (s *SendStream) Write(p []byte) (int, error) {
	if !s.ok() {
		return 0, net.ErrClosed
	}
	defer runtime.KeepAlive(s)
	return s.h.write(context.Background(), p)
}

// Close finishes the stream (FIN after the buffered data); it never
// blocks.
func (s *SendStream) Close() error {
	if !s.ok() {
		return net.ErrClosed
	}
	defer runtime.KeepAlive(s)
	return s.h.close()
}

// CancelWrite resets the stream.
func (s *SendStream) CancelWrite(code StreamErrorCode) {
	if !s.ok() {
		return
	}
	defer runtime.KeepAlive(s)
	s.h.cancelWrite(code)
}

// SetWriteDeadline sets the write deadline.
func (s *SendStream) SetWriteDeadline(t time.Time) error {
	if !s.ok() {
		return net.ErrClosed
	}
	defer runtime.KeepAlive(s)
	s.h.setDeadline(false, true, t)
	return nil
}

// StreamID returns the identifier as documented on Stream.StreamID.
func (s *ReceiveStream) StreamID() (StreamID, error) {
	if !s.ok() {
		return 0, net.ErrClosed
	}
	defer runtime.KeepAlive(s)
	return s.h.streamID()
}

// Read reads stream data.
func (s *ReceiveStream) Read(p []byte) (int, error) {
	if !s.ok() {
		return 0, net.ErrClosed
	}
	defer runtime.KeepAlive(s)
	return s.h.read(p)
}

// TryRead reads what is readable now without waiting, as Stream.TryRead.
func (s *ReceiveStream) TryRead(p []byte) (int, error) {
	if !s.ok() {
		return 0, net.ErrClosed
	}
	defer runtime.KeepAlive(s)
	return s.h.tryRead(p)
}

// NotifyReadable calls f once the stream is readable, as
// Stream.NotifyReadable.
func (s *ReceiveStream) NotifyReadable(f func()) (stop func() bool) {
	if !s.ok() {
		return func() bool { return false }
	}
	defer runtime.KeepAlive(s)
	return s.h.notifyReadable(f)
}

// CancelRead stops reading.
func (s *ReceiveStream) CancelRead(code StreamErrorCode) {
	if !s.ok() {
		return
	}
	defer runtime.KeepAlive(s)
	s.h.cancelRead(code)
}

// SetReadDeadline sets the read deadline.
func (s *ReceiveStream) SetReadDeadline(t time.Time) error {
	if !s.ok() {
		return net.ErrClosed
	}
	defer runtime.KeepAlive(s)
	s.h.setDeadline(true, false, t)
	return nil
}

// streamConn is the net.Conn view of a stream (StreamConn).
type streamConn struct {
	*Stream
	local, remote net.Addr
}

// StreamConn returns a net.Conn view of s. Unlike Stream.Close, its Close both
// finishes the stream and stops reading (CancelRead(StreamNoError)), as
// net.Conn users expect.
func StreamConn(s *Stream, local, remote net.Addr) net.Conn {
	return &streamConn{Stream: s, local: local, remote: remote}
}

func (c *streamConn) Close() error {
	err := c.Stream.Close()
	c.CancelRead(StreamNoError)
	return err
}

// CloseWrite finishes the stream's sending part and keeps reading, as
// net.TCPConn.CloseWrite does, so that a relay can pass an end on.
func (c *streamConn) CloseWrite() error { return c.Stream.Close() }

func (c *streamConn) LocalAddr() net.Addr  { return c.local }
func (c *streamConn) RemoteAddr() net.Addr { return c.remote }

// StreamStats is a snapshot of a stream's statistics in payload bytes, the
// preamble excluded; each field holds a value it had during
// the call, and PipeID with PipeBound are read at one point. Both
// parts of a bidirectional stream return the same snapshot; the fields of
// a direction the stream lacks stay 0. Once the session released the
// stream the snapshot keeps its final values for as long as the handle is
// held.
type StreamStats struct {
	// BytesWritten counts the payload the sending part accepted from the
	// application; BytesSent the payload put into STREAM frames, every
	// copy (reinjection, redundancy, opportunistic) again.
	BytesWritten, BytesSent uint64
	// BytesAcknowledged counts distinct payload offsets acknowledged:
	// passed to the carrier without multipath, covered by PIPE_ACK with
	// it.
	BytesAcknowledged uint64
	// BytesReceived counts distinct payload bytes received, read or not;
	// none before a peer stream's preamble, and after CancelRead every
	// byte below the highest offset received. BytesRead counts those
	// returned to the application.
	BytesReceived, BytesRead uint64
	// The stream's datagrams handed to a carrier, received and queued,
	// and dropped from its full queue, with their payload bytes.
	DatagramsSent, DatagramsReceived         uint64
	DatagramsDroppedRecv                     uint64
	DatagramBytesSent, DatagramBytesReceived uint64
	// SendBuffered counts unsent bytes. Retained counts distinct unacknowledged
	// bytes on multipath sessions.
	SendBuffered, Retained, RecvBuffered, RecvWindow uint64
	// PipeID is the pipe the sending direction is bound to under the
	// affinity scheduler while PipeBound is true; pipe 0 is a pipe, so an
	// unbound direction reports PipeBound false (and PipeID 0).
	PipeID    PipeID
	PipeBound bool
}

func (h *handle) stats() StreamStats {
	c := h.c
	return lockedValue(c, func() StreamStats {
		in := c.s.StreamInfo(h.st)
		return StreamStats{BytesWritten: in.BytesWritten, BytesSent: in.BytesSent,
			BytesAcknowledged: in.BytesAcknowledged, BytesReceived: in.BytesReceived, BytesRead: in.BytesRead,
			DatagramsSent: in.DatagramsSent, DatagramsReceived: in.DatagramsReceived,
			DatagramsDroppedRecv: in.DatagramsDroppedRecv, DatagramBytesSent: in.DatagramBytesSent,
			DatagramBytesReceived: in.DatagramBytesReceived, SendBuffered: in.SendBuffered, Retained: in.Retained,
			RecvBuffered: in.RecvBuffered, RecvWindow: in.RecvWindow, PipeID: PipeID(in.Pipe), PipeBound: in.PipeBound}
	})
}

// Stats returns a snapshot of the stream's statistics; a nil s returns
// the zero snapshot.
func (s *Stream) Stats() StreamStats {
	if !s.ok() {
		return StreamStats{}
	}
	defer runtime.KeepAlive(s)
	return s.h.stats()
}

// Stats returns a snapshot of the stream's statistics; a nil s returns
// the zero snapshot.
func (s *SendStream) Stats() StreamStats {
	if !s.ok() {
		return StreamStats{}
	}
	defer runtime.KeepAlive(s)
	return s.h.stats()
}

// Stats returns a snapshot of the stream's statistics; a nil s returns
// the zero snapshot.
func (s *ReceiveStream) Stats() StreamStats {
	if !s.ok() {
		return StreamStats{}
	}
	defer runtime.KeepAlive(s)
	return s.h.stats()
}
