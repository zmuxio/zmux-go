package zmux

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go/internal/leakcheck"
)

type identifiedStream interface {
	StreamID() (StreamID, error)
}

func testStreamID(t testing.TB, s identifiedStream) StreamID {
	t.Helper()
	id, err := s.StreamID()
	if err != nil {
		t.Errorf("StreamID: %v", err)
	}
	return id
}

// Streams open lazily: the peer cannot accept a stream opened but not yet
// written. After a ping round trip, which the peer answers after every
// frame sent before it, the stream is still not there; one byte, a Flush
// of an empty stream, or StreamID makes it acceptable.
func TestStreamOpensWithItsFirstFrame(t *testing.T) {
	leakcheck.Check(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	a, b := net.Pipe()
	c, s := pair(t, a, b, nil, nil)
	// AcceptStream takes a queued stream before it looks at its context:
	// with an ended one it is a poll.
	ended, stop := context.WithCancel(ctx)
	stop()
	poll := func() *Stream {
		t.Helper()
		if _, err := c.Ping(ctx); err != nil {
			t.Fatal(err)
		}
		st, err := s.AcceptStream(ended)
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		return st
	}
	for _, open := range []func(*Stream) error{
		func(st *Stream) error { _, err := st.Write([]byte{1}); return err },
		func(st *Stream) error { return st.Flush() },
		func(st *Stream) error { _, err := st.StreamID(); return err },
	} {
		st, err := c.OpenStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if got := poll(); got != nil {
			t.Fatal("the peer accepted a stream opened but never written")
		}
		if err := open(st); err != nil {
			t.Fatal(err)
		}
		if got := poll(); got == nil {
			t.Fatal("the peer cannot accept the stream after its first frame")
		}
	}
	_ = c.Close()
	_ = s.Close()
	waitDone(t, c)
	waitDone(t, s)
}
