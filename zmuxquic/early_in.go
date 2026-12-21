package zmuxquic

import (
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/zmuxio/zmux-go"
)

// earlyReadLimit bounds what a stream is read ahead before its
// connection's handshake completes: quic-go's default initial stream
// receive window, the most a client sends in 0-RTT before reading ahead
// grants it more credit. Bytes beyond it stay in the stream until the
// handshake completes.
const earlyReadLimit = 512 << 10

// earlyIn holds what a server stream received before its connection's
// handshake completed: exactly its 0-RTT bytes, since 1-RTT data cannot be
// read before. zmux reads the stream only once the handshake completed
// (adapter.EarlyServerCarrier); read then delivers these bytes first, and
// the stream itself after them.
type earlyIn struct {
	budget    *zmux.ListenerAdapter
	err       error // the stream's error while reading ahead
	dl        time.Time
	s         *quic.Stream
	done      chan struct{} // closed once reading ahead ended
	buf       []byte
	mu        sync.Mutex  // guards dl, ended and the stream's read deadline
	received  atomic.Bool // persists after the early bytes are replayed
	discarded bool
	// ended: reading ahead ended and restored the deadline (under mu).
	ended bool
}

// readEarlyIn starts reading s ahead while qc's handshake runs; nil once
// it completed.
func readEarlyIn(qc *quic.Conn, s *quic.Stream, budget *zmux.ListenerAdapter) *earlyIn {
	select {
	case <-qc.HandshakeComplete():
		return nil
	default:
	}
	e := &earlyIn{s: s, done: make(chan struct{})}
	if !e.reserve(budget) {
		return e
	}
	e.start(qc)
	return e
}

func (e *earlyIn) reserve(budget *zmux.ListenerAdapter) bool {
	if !budget.ChargeMemory(earlyReadLimit) {
		e.err = zmux.ErrMemoryBudget
		e.ended = true
		close(e.done)
		return false
	}
	e.budget = budget
	e.buf = make([]byte, 0, earlyReadLimit)
	return true
}

func (e *earlyIn) start(qc *quic.Conn) {
	s := e.s
	go func() {
		// The handshake's end interrupts a read that waits for data.
		select {
		case <-qc.HandshakeComplete():
		case <-qc.Context().Done():
		}
		e.mu.Lock()
		if !e.ended {
			_ = s.SetReadDeadline(time.Unix(1, 0))
		}
		e.mu.Unlock()
	}()
	go func() {
		defer close(e.done)
		e.readAhead(qc)
		e.mu.Lock()
		e.ended = true
		if e.discarded || len(e.buf) == 0 {
			e.release()
		}
		_ = s.SetReadDeadline(e.dl)
		e.mu.Unlock()
	}()
}

func (e *earlyIn) readAhead(qc *quic.Conn) {
	for len(e.buf) < earlyReadLimit {
		n, err := e.s.Read(e.buf[len(e.buf):cap(e.buf)])
		e.buf = e.buf[:len(e.buf)+n]
		if n > 0 {
			e.received.Store(true)
		}
		if errors.Is(err, os.ErrDeadlineExceeded) {
			return // the handshake ended: what follows is 1-RTT
		}
		if err != nil {
			e.err = err
			return
		}
	}
	// At the limit: the rest waits in the stream for the handshake.
	select {
	case <-qc.HandshakeComplete():
	case <-qc.Context().Done():
	}
}

// read returns the bytes read ahead, then the stream's error while reading
// ahead; ok reports bytes of the early part.
func (e *earlyIn) read(p []byte) (n int, ok bool, err error) {
	<-e.done
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.buf) > 0 {
		n = copy(p, e.buf)
		e.buf = e.buf[n:]
		if len(e.buf) == 0 {
			e.release()
		}
		return n, true, nil
	}
	return 0, false, e.err
}

// discard never waits for the handshake. The last reader returns the
// reservation once the producer has stopped touching the backing.
func (e *earlyIn) discard() {
	if e == nil {
		return
	}
	e.mu.Lock()
	e.discarded = true
	if e.ended {
		e.release()
	}
	e.mu.Unlock()
}
func (e *earlyIn) release() {
	if e.budget != nil {
		e.buf = nil
		e.budget.ChargeMemory(-earlyReadLimit)
		e.budget = nil
	}
}

// setDeadline sets the stream's read deadline, which reading ahead keeps
// and restores when it ends.
func (e *earlyIn) setDeadline(t time.Time) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.dl = t
	if e.ended {
		return e.s.SetReadDeadline(t)
	}
	return nil
}
