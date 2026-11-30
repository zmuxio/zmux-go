package zmuxquic

import (
	"errors"
	"os"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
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
// (zmux.EarlyServerCarrier); read then delivers these bytes first, and
// the stream itself after them.
type earlyIn struct {
	err  error // the stream's error while reading ahead
	dl   time.Time
	s    *quic.Stream
	done chan struct{} // closed once reading ahead ended
	buf  []byte
	mu   sync.Mutex // guards dl, ended and the stream's read deadline
	// ended: reading ahead ended and restored the deadline (under mu).
	ended bool
}

// readEarlyIn starts reading s ahead while qc's handshake runs; nil once
// it completed.
func readEarlyIn(qc *quic.Conn, s *quic.Stream) *earlyIn {
	select {
	case <-qc.HandshakeComplete():
		return nil
	default:
	}
	e := &earlyIn{s: s, done: make(chan struct{})}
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
		_ = s.SetReadDeadline(e.dl)
		e.mu.Unlock()
	}()
	return e
}

func (e *earlyIn) readAhead(qc *quic.Conn) {
	var chunk [16 << 10]byte
	for len(e.buf) < earlyReadLimit {
		n, err := e.s.Read(chunk[:min(len(chunk), earlyReadLimit-len(e.buf))])
		e.buf = append(e.buf, chunk[:n]...)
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
	if len(e.buf) > 0 {
		n = copy(p, e.buf)
		e.buf = e.buf[n:]
		if len(e.buf) == 0 {
			e.buf = nil
		}
		return n, true, nil
	}
	return 0, false, e.err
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
