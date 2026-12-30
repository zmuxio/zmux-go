package zmux

import (
	"io"
	"testing"
)

// unsentHalf is a sending half that reports a count and is no TCP connection.
type unsentHalf struct{ io.WriteCloser }

func (unsentHalf) Unsent() (uint64, bool) { return 0, true }

type boundedQueue struct{ unsentHalf }

func (boundedQueue) BoundsUnsent() bool { return true }

func TestPreparedQueuePreservesBounds(t *testing.T) {
	c := &Conn{cfg: &defaultDriverConfig}
	w := boundedQueue{unsentHalf{nopWriter{}}}
	for _, writer := range []io.WriteCloser{w, &sealedWriter{lower: carrierHalves{W: w}}} {
		a, err := c.preparePipe(0, PipeIO{W: writer}, PipeIO{W: w}, multiLowWater)
		if err != nil {
			t.Fatal(err)
		}
		if !a.info.LowWater {
			t.Fatalf("%T: the queue lost its bound", writer)
		}
	}
}

func TestPairedQueueUsesWriter(t *testing.T) {
	c := &Conn{cfg: &defaultDriverConfig}
	bounded := boundedQueue{unsentHalf{nopWriter{}}}
	plain := unsentHalf{nopWriter{}}
	for _, tc := range []struct {
		send, other io.WriteCloser
		bound       bool
	}{
		{bounded, plain, true}, {plain, bounded, false},
	} {
		w := &ownedWriter{sendCaps{halfCaps: viewOf(tc.send)}}
		if w.BoundsUnsent() != tc.bound {
			t.Fatal("view changed the writer's queue bound")
		}
		p := PairedPipe(PipeIO{W: w}, PipeIO{R: io.NopCloser(nil), W: tc.other})
		a, err := c.preparePipe(0, p, p, multiLowWater)
		if err != nil {
			t.Fatal(err)
		}
		if a.info.LowWater != tc.bound {
			t.Fatalf("wrong bound for %T: %+v", tc.send, a.info)
		}
	}
}
