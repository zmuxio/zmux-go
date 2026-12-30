package zmux

import (
	"context"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/netx"
	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go/shaping"
)

// reportingConn is a delayed carrier with an unsent count, which it may be
// unable to tell.
type reportingConn struct {
	*delayConn
	tells bool
}

func (c reportingConn) Unsent() (uint64, bool) { return 0, c.tells }

// flushShaper ends the carrier write with every record of 16000 bytes.
type flushShaper struct{}

func (flushShaper) Capabilities() shaping.Caps { return shaping.CapPlan }
func (flushShaper) BeginRecords() shaping.RecordCursor {
	return shaping.RecordFunc(func(shaping.RecordView) shaping.RecordPlan {
		return shaping.RecordPlan{MaxLen: 16000, Flush: true}
	})
}
func (flushShaper) OnEvent(*shaping.Event, *shaping.Effects) {}

type wrapListener struct {
	net.Listener
	wrap func(net.Conn) net.Conn
}

func (l wrapListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return l.wrap(c), nil
}

// TestBacklogBoundKeepsWriting: one direction on a carrier with an unsent
// count fills the round trip by itself. A turn that used up the bound once
// left the writer asleep until the next acknowledgement, also when a shaper
// splits the turn into several writes.
func TestBacklogBoundKeepsWriting(t *testing.T) {
	for _, tc := range []struct{ tells, flush bool }{{true, false}, {false, false}, {true, true}} {
		synctest.Test(t, func(t *testing.T) {
			const rtt = 200 * time.Millisecond
			const size = 4 << 20
			carrier := func(c net.Conn) net.Conn {
				return reportingConn{newDelayConn(c, rtt/2, 125e6, 64<<20), tc.tells}
			}
			cfg := func() *Config {
				c := mpConfig()
				c.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
				if tc.flush {
					c.Shaping.Shaper = &ShapingPolicy{
						Factory: func(ShapedPipe) shaping.Shaper { return flushShaper{} },
						Budget:  shaping.Lightweight,
					}
				}
				return c
			}
			ln := netx.NewChanListener(nil, 0)
			e := startMPEnv(t, cfg(), listenerFor(cfg()), wrapListener{ln, carrier},
				func(ctx context.Context) (net.Conn, error) {
					c, err := ln.Dial(ctx, nil)
					if err != nil {
						return nil, err
					}
					return carrier(c), nil
				})
			time.Sleep(2 * rtt) // the setup's own traffic is over
			got := make(chan time.Time, 1)
			go func() {
				defer close(got)
				st, err := e.server.AcceptBi(t.Context())
				if err != nil {
					t.Error(err)
					return
				}
				if n, err := io.Copy(io.Discard, st); n != size || err != nil {
					t.Errorf("read %d, %v", n, err)
				}
				got <- time.Now()
			}()
			start := time.Now()
			st, err := e.client.OpenBi(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := st.Write(make([]byte, size)); err != nil {
				t.Fatal(err)
			}
			_ = st.Close()
			d := (<-got).Sub(start)
			t.Logf("%+v: 4 MiB in %v", tc, d)
			if d > 8*rtt {
				t.Errorf("%+v: 4 MiB took %v, over 8 round trips", tc, d)
			}
		})
	}
}
