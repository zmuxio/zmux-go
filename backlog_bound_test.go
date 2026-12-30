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
)

// reportingConn is a delayed carrier with an unsent count, which it may be
// unable to tell.
type reportingConn struct {
	*delayConn
	tells bool
}

func (c reportingConn) Unsent() (uint64, bool) { return 0, c.tells }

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
// left the writer asleep until the next acknowledgement.
func TestBacklogBoundKeepsWriting(t *testing.T) {
	for _, tells := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			const rtt = 200 * time.Millisecond
			const size = 4 << 20
			carrier := func(c net.Conn) net.Conn {
				return reportingConn{newDelayConn(c, rtt/2, 125e6, 64<<20), tells}
			}
			cfg := func() *Config {
				c := mpConfig()
				c.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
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
			t.Logf("count %v: 4 MiB in %v", tells, d)
			if d > 15*rtt {
				t.Errorf("count %v: 4 MiB took %v, over 15 round trips", tells, d)
			}
		})
	}
}
