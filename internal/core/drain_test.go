package core

import (
	"errors"
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// drainSession is a session whose only pipe neither carries
// CONNECTION_CLOSE nor reads, with peer bidirectional streams 1 (accepted)
// and 5 (offered, not accepted) holding data.
func drainSession(t *testing.T, accept bool) (*Session, *Stream) {
	t.Helper()
	s := capacitySession()
	for _, id := range []uint64{1, 5} {
		data := []byte("unread")
		if err := onStreamTest(s, &wire.Frame{Kind: wire.KindStream, StreamID: id, Data: data}); err != nil {
			t.Fatal(err)
		}
	}
	var st *Stream
	if accept {
		var ok bool
		if st, ok = s.TryAccept(true); !ok {
			t.Fatal("no stream to accept")
		}
	}
	p := s.pipes[0]
	p.in, p.out = nil, nil
	return s, st
}

// An outstanding accept can take the next stream even when the peer's
// close was processed before the waiter ran.
func TestReadDrainAfterPeerClose(t *testing.T) {
	s := capacitySession()
	sig := NewSignal()
	s.WaitAccept(true, sig)
	for _, id := range []uint64{1, 5} {
		if e := onStreamTest(s, &wire.Frame{Kind: wire.KindStream, StreamID: id, Data: []byte{byte(id)}, Fin: true}); e != nil {
			t.Fatal(e)
		}
	}
	if _, e := s.onReset(&wire.Frame{Kind: wire.KindResetStream, StreamID: 9, Code: 7}, false); e != nil {
		t.Fatal(e)
	}
	s.pipes[0].in, s.pipes[0].out = nil, nil
	s.onClose(&wire.Frame{App: true, Code: 42})
	if s.drain.left != 3 || !s.HasWakes() {
		t.Fatalf("drain = %d", s.drain.left)
	}
	s.CancelAcceptWait(true, sig)
	for _, id := range []uint64{1, 5, 9} {
		st, ok := s.TryAccept(true)
		if !ok || st.id != id {
			t.Fatalf("missing stream %d", id)
		}
		if _, err := s.Write(st, []byte("x"), false); !errors.Is(err, s.Err()) {
			t.Fatalf("write: %v", err)
		}
		var buf [1]byte
		n, fin, err := s.Read(st, buf[:])
		if id == 9 {
			var se *StreamError
			if !errors.As(err, &se) || se.Kind != StreamReset || se.Code != 7 {
				t.Fatalf("reset: %v", err)
			}
		} else if n != 1 || !fin || err != nil || buf[0] != byte(id) {
			t.Fatalf("read %d %v %v", n, fin, err)
		}
	}
	if _, ok := s.TryAccept(true); ok || s.Err().Code != 42 || s.state != StateClosed || s.drain.left != 0 {
		t.Fatal("queue did not end with peer error")
	}
}

// The wait ends at the read drain deadline without a read.
func TestReadDrainLinger(t *testing.T) {
	s, _ := drainSession(t, true)
	s.onClose(&wire.Frame{App: true, Code: 0x2a})
	s.HandleTimeout(s.now.Add(2 * Second))
	if s.state != StateClosed {
		t.Fatalf("state %v after the read drain deadline", s.state)
	}
}

func TestReadDrainQueued(t *testing.T) {
	for _, mode := range []string{"idle", "progress", "local"} {
		t.Run(mode, func(t *testing.T) {
			s, _ := drainSession(t, false)
			s.cfg.IdleTimeout = 3 * Second
			s.onClose(&wire.Frame{App: true, Code: 42})
			if s.drain.left != 2 || s.conn.buffered != 12 || s.Gauges().StreamsActive != 2 {
				t.Fatalf("held %d streams, %d bytes", s.drain.left, s.conn.buffered)
			}
			start := s.now
			switch mode {
			case "idle":
				s.HandleTimeout(start.Add(2*Second) - 1)
				if s.state != StateClosing || s.drain.left != 2 {
					t.Fatal("Go queued drain pipe=0 inbound idle expired early")
				}
				s.HandleTimeout(start.Add(2 * Second))
			case "progress":
				s.HandleTimeout(start.Add(1500 * Millisecond))
				if _, ok := s.TryAccept(true); !ok {
					t.Fatal("no stream")
				}
				s.HandleTimeout(start.Add(3*Second) - 1)
				if s.state != StateClosing || s.drain.left != 2 {
					t.Fatal("accept did not advance drain")
				}
				s.HandleTimeout(start.Add(3 * Second))
			case "local":
				s.Close(0, nil)
			}
			if _, ok := s.TryAccept(true); ok || s.state != StateClosed || s.drain.left != 0 || s.conn.buffered != 0 || s.Gauges().StreamsActive != 0 {
				t.Fatalf("state %v, %d held, %d bytes", s.state, s.drain.left, s.conn.buffered)
			}
		})
	}
}

// The peer's idle close without CONNECTION_CLOSE does not wait for reads.
func TestReadDrainNotOnIdleClose(t *testing.T) {
	s, _ := drainSession(t, true)
	s.closeSilently(&SessionError{Kind: CloseIdle, Remote: true}, true)
	s.checkLingerDone()
	if s.state != StateClosed {
		t.Fatalf("state %v after the peer's idle close", s.state)
	}
}

// drainEnded is a session whose accepted peer stream 1 received only its
// end, a FIN or a reset, and no byte; the pipe carries nothing.
func drainEnded(t *testing.T, reset bool) (*Session, *Stream) {
	t.Helper()
	s := capacitySession()
	if reset {
		if err := onStreamTest(s, &wire.Frame{Kind: wire.KindStream, StreamID: 1, Data: []byte("x")}); err != nil {
			t.Fatal(err)
		}
	} else if err := onStreamTest(s, &wire.Frame{Kind: wire.KindStream, StreamID: 1, Fin: true}); err != nil {
		t.Fatal(err)
	}
	st, ok := s.TryAccept(true)
	if !ok {
		t.Fatal("no stream to accept")
	}
	if reset {
		buf := make([]byte, 1)
		if n, _, _ := s.Read(st, buf); n != 1 {
			t.Fatalf("read %d bytes", n)
		}
		if _, e := s.onReset(&wire.Frame{Kind: wire.KindResetStream, StreamID: 1, Code: 9, FinalSize: 1}, false); e != nil {
			t.Fatal(e)
		}
	}
	p := s.pipes[0]
	p.in, p.out = nil, nil
	return s, st
}

// The read drain keeps a stream's end, not only its bytes (SPEC.md Section
// 6.5): a FIN or a reset received before the peer's close holds CLOSED
// until the application reads it, and the read reports it, not the
// session's error; the read drain deadline still bounds the wait.
func TestReadDrainKeepsReceivedEnd(t *testing.T) {
	for _, reset := range []bool{false, true} {
		s, st := drainEnded(t, reset)
		s.onClose(&wire.Frame{App: true, Code: 0x2a})
		if s.state != StateClosing || s.drain.left != 1 {
			t.Fatalf("reset=%v: state %v, %d streams to read", reset, s.state, s.drain.left)
		}
		n, fin, err := s.Read(st, make([]byte, 16))
		var se *StreamError
		switch {
		case reset && (n != 0 || fin || !errors.As(err, &se) || se.Kind != StreamReset || se.Code != 9):
			t.Fatalf("reset: read = %d, %v, %v", n, fin, err)
		case !reset && (n != 0 || !fin || err != nil):
			t.Fatalf("fin: read = %d, %v, %v", n, fin, err)
		}
		if s.state != StateClosed {
			t.Fatalf("reset=%v: state %v after the end was read", reset, s.state)
		}
	}
}

// An unread end waits no longer than the read drain deadline.
func TestReadDrainEndLinger(t *testing.T) {
	for _, reset := range []bool{false, true} {
		s, _ := drainEnded(t, reset)
		s.onClose(&wire.Frame{App: true, Code: 0x2a})
		s.HandleTimeout(s.now.Add(2 * Second))
		if s.state != StateClosed {
			t.Fatalf("reset=%v: state %v after the read drain deadline", reset, s.state)
		}
	}
}

func TestLocalCloseDropsOnlyUnacceptedDuringDrain(t *testing.T) {
	s, st := drainSession(t, true)
	s.onClose(&wire.Frame{App: true, Code: 42})
	s.Close(0, nil)
	if _, ok := s.TryAccept(true); ok || s.drain.left != 1 || s.conn.buffered != 6 {
		t.Fatalf("held %d streams, %d bytes", s.drain.left, s.conn.buffered)
	}
	if n, _, _ := s.Read(st, make([]byte, 6)); n != 6 || s.state != StateClosed {
		t.Fatalf("read %d, state %v", n, s.state)
	}
}

func TestQueuedStopKeepsOfferUntilAcceptedOrDiscarded(t *testing.T) {
	for _, local := range []bool{false, true} {
		s, _ := drainSession(t, false)
		s.onClose(&wire.Frame{App: true, Code: 42})
		for _, id := range []uint64{1, 5} {
			st := s.StreamByID(id)
			s.Stop(st, 0)
			s.Stop(st, 0)
		}
		if s.drain.left != 2 || s.state != StateClosing || s.conn.buffered != 0 {
			t.Fatalf("after stop: %d holds, %v, %d bytes", s.drain.left, s.state, s.conn.buffered)
		}
		if local {
			s.Close(0, nil)
		} else {
			for _, id := range []uint64{1, 5} {
				if st, ok := s.TryAccept(true); !ok || st.id != id {
					t.Fatalf("missing %d", id)
				}
			}
		}
		if s.state != StateClosed || s.drain.left != 0 {
			t.Fatalf("end: %d holds, %v", s.drain.left, s.state)
		}
	}
}
