package zmux

import (
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/djylb/timeshim"
)

type panicTimerClock struct {
	timeshim.Clock
	fail atomic.Bool
}

func (c *panicTimerClock) AfterFunc(d time.Duration, f func()) timeshim.Timer {
	if c.fail.Swap(false) {
		panic("session timer arm")
	}
	return c.Clock.AfterFunc(d, f)
}

func TestSessionDrivePanicDuringCompletion(t *testing.T) {
	clk := &panicTimerClock{Clock: timeshim.NewFake(time.Unix(0, 0))}
	a, b := tcpPair(t)
	c, peer := pair(t, a, b, &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(clk)}}, nil)
	pipe, ok := c.Pipe(0)
	if !ok {
		t.Fatal("missing bootstrap")
	}
	view, err := c.Membership().Capacity()
	if err != nil {
		t.Fatal(err)
	}
	fault := c.drive(func() bool {
		if c.timer != nil {
			c.timer.Stop()
		}
		c.timer = nil
		c.timerAt = -1
		clk.fail.Store(true)
		return true
	})
	var te *TransportError
	if !errors.As(fault, &te) || te.ErrorCode != TransportInternalError {
		t.Fatalf("drive returned %v", fault)
	}
	waitDone(t, c)
	waitDone(t, peer)
	for _, done := range []<-chan struct{}{pipe.Done(), view.Changed, c.Context().Done()} {
		select {
		case <-done:
		default:
			t.Fatal("waiter was left blocked")
		}
	}
}

type panicCloseConn struct{ net.Conn }

func (p panicCloseConn) Close() error { _ = p.Conn.Close(); panic("carrier close") }

// TestCarrierPanicStillEnds: a carrier whose Close panics while the session
// ends does not keep done from being published.
func TestCarrierPanicStillEnds(t *testing.T) {
	a, b := tcpPair(t)
	c, _ := pair(t, panicCloseConn{a}, b, nil, nil)
	c.Abort(1, "x")
	waitDone(t, c)
}
