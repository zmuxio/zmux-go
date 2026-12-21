package zmux

import (
	"context"
	"errors"
	"net"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go/internal/leakcheck"
)

type identifiedStream interface {
	PinID() (StreamID, error)
}

func testPinID(t testing.TB, s identifiedStream) StreamID {
	t.Helper()
	id, err := s.PinID()
	if err != nil {
		t.Errorf("PinID: %v", err)
	}
	return id
}

// Streams open lazily: the peer cannot accept a stream opened but not yet
// written. After a ping round trip, which the peer answers after every
// frame sent before it, the stream is still not there; one byte, a Flush
// of an empty stream, or PinID makes it acceptable.
func TestStreamOpensWithItsFirstFrame(t *testing.T) {
	leakcheck.Check(t)
	synctest.Test(t, checkLazyOpen)
}

func checkLazyOpen(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	a, b := net.Pipe()
	cfg := bubbleConfig()
	c, s := pair(t, a, b, cfg, cfg)
	// AcceptBi takes a queued stream before it looks at its context:
	// with an ended one it is a poll.
	ended, stop := context.WithCancel(ctx)
	stop()
	poll := func() *Stream {
		t.Helper()
		if _, err := c.Observation().Ping(ctx); err != nil {
			t.Fatal(err)
		}
		st, err := s.AcceptBi(ended)
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		return st
	}
	var streams []*Stream
	for _, open := range []func(*Stream) error{
		func(st *Stream) error { _, err := st.Write([]byte{1}); return err },
		func(st *Stream) error { return st.Flush() },
		func(st *Stream) error { _, err := st.PinID(); return err },
	} {
		st, err := c.OpenBi(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if got := poll(); got != nil {
			t.Fatal("the peer accepted a stream opened but never written")
		}
		if err := open(st); err != nil {
			t.Fatal(err)
		}
		got := poll()
		if got == nil {
			t.Fatal("the peer cannot accept the stream after its first frame")
		}
		streams = append(streams, st, got)
	}
	_ = c.Close()
	synctest.Wait() // Let the peer process the close with the first byte still unread.
	_ = s.Close()
	waitDone(t, c)
	waitDone(t, s)
	runtime.KeepAlive(streams) // Orphan cleanup must not discard the unread byte.
}
