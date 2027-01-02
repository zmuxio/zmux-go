package zmux

import (
	"context"
	"fmt"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/netx"
	"github.com/zmuxio/zmux-go/internal/israce"
)

// leftEnv is a session with one pipe over a path with the given round trip.
// Every connection of the client has a network of its own.
func leftEnv(t *testing.T, rtt time.Duration) (*mpEnv, *[]*network) {
	t.Helper()
	cc, sc := bubbleMPConfig(), bubbleMPConfig()
	for _, c := range []*Config{cc, sc} {
		c.Multipath.SteadyAttachments, c.Multipath.JoinHeadroom = 1, new(1)
		c.Multipath.ResumeTimeout = 30 * time.Second
	}
	shape := link{d: rtt / 2, rate: 12.5e6, cap: 256 << 10}
	ln, nets := netx.NewChanListener(nil, 0), new([]*network)
	e := startMPEnv(t, cc, listenerFor(sc), &linkListener{Listener: ln, links: []link{shape}},
		func(ctx context.Context) (net.Conn, error) {
			time.Sleep(rtt) // the connection's own handshake
			nc, err := ln.Dial(ctx, nil)
			if err != nil {
				return nil, err
			}
			n := new(network)
			*nets = append(*nets, n)
			return newDelayConn(n.conn(nc), shape.d, shape.rate, shape.cap), nil
		})
	return e, nets
}

// upload sends requests of 1000 bytes now and then, or all the time without a
// pause in bulk, and returns when each part arrived.
func (e *mpEnv) upload(t *testing.T, bulk bool, stop time.Time) <-chan []time.Time {
	t.Helper()
	out := make(chan []time.Time, 1)
	st, err := e.client.OpenUni(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	size, pause := 1000, 50*time.Millisecond
	if bulk {
		size, pause = 64<<10, 0
	}
	go func() {
		b := make([]byte, size)
		for time.Now().Before(stop) {
			if _, err := st.Write(b); err != nil {
				t.Errorf("write: %v", err)
				break
			}
			time.Sleep(pause)
		}
		_ = st.Close()
	}()
	go func() {
		var at []time.Time
		defer func() { out <- at }()
		in, err := e.server.AcceptUni(t.Context())
		if err != nil {
			t.Errorf("accept: %v", err)
			return
		}
		for b := make([]byte, size); ; {
			if _, err := io.ReadFull(in, b); err != nil {
				if err != io.EOF {
					t.Errorf("read: %v", err)
				}
				return
			}
			at = append(at, time.Now())
		}
	}()
	return out
}

// What was under way when the host reports another network is sent again after
// a wait in proportion to the round trip of the former one.
func TestNetworkChangedResendsInTime(t *testing.T) {
	for _, rtt := range []time.Duration{20 * time.Millisecond, 80 * time.Millisecond, 300 * time.Millisecond} {
		for _, bulk := range []bool{false, true} {
			t.Run(fmt.Sprintf("%v/bulk=%t", rtt, bulk), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					e, nets := leftEnv(t, rtt)
					arrived := e.upload(t, bulk, time.Now().Add(20*time.Second))
					time.Sleep(10 * time.Second)
					lost := time.Now()
					(*nets)[0].cut()
					defer (*nets)[0].restore()
					time.Sleep(50 * time.Millisecond)
					e.client.NetworkChanged()
					time.Sleep(20 * time.Millisecond)
					e.client.NetworkChanged() // a system reports one change in parts
					e.addPipe(t, PipeOptions{})
					joined := time.Since(lost)
					at := <-arrived
					var wait time.Duration
					for i := 1; i < len(at); i++ {
						wait = max(wait, at[i].Sub(at[i-1]))
					}
					t.Logf("new pipe after %v, nothing arrived for %v", joined, wait)
					// The least suspicion, or two waits for an answer that the
					// peer may hold back, and the way there. In bulk the carrier's
					// own queue, 21 ms, is part of the round trip.
					full := rtt
					if bulk {
						full += 21 * time.Millisecond
					}
					if most := 300*time.Millisecond + 4*full; wait > most {
						t.Errorf("nothing arrived for %v, want %v at most", wait, most)
					}
				})
			})
		}
	}
}

// A former network that still carries keeps its pipe, and the report has
// little sent again that a new pipe alone has not.
func TestNetworkChangedKeepsWorkingPipe(t *testing.T) {
	if israce.On {
		t.Skip("a long simulation: runs without the race detector")
	}
	for _, rtt := range []time.Duration{20 * time.Millisecond, 80 * time.Millisecond, 300 * time.Millisecond} {
		for _, bulk := range []bool{false, true} {
			t.Run(fmt.Sprintf("%v/bulk=%t", rtt, bulk), func(t *testing.T) {
				var again [2]uint64
				var sent uint64
				for reports := range again {
					synctest.Test(t, func(t *testing.T) {
						e, _ := leftEnv(t, rtt)
						arrived := e.upload(t, bulk, time.Now().Add(20*time.Second))
						time.Sleep(10 * time.Second)
						for range 3 * reports {
							e.client.NetworkChanged()
							time.Sleep(20 * time.Millisecond)
						}
						e.addPipe(t, PipeOptions{})
						at := <-arrived
						sent = e.client.Stats().Send.BytesWritten
						p, ok := e.client.Pipe(0)
						if !ok || !p.Stats().EndedAt.IsZero() {
							t.Error("the former pipe was given up")
						}
						again[reports] = e.client.Diagnostics().BytesReinjected
						t.Logf("%d reports: %d parts, %d of %d bytes sent again", 3*reports, len(at), again[reports], sent)
					})
				}
				if again[1] > again[0]+sent/50 {
					t.Errorf("%d bytes sent again, %d without the report", again[1], again[0])
				}
			})
		}
	}
}
