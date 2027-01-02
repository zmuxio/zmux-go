package zmux

import (
	"context"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/netx"
	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go/internal/carrierstats"
)

type movingHalf struct {
	nativeHalf
	host atomic.Uint32 // last byte of the peer's address
}

func (h *movingHalf) CarrierSampler() *carrierstats.Sampler {
	return carrierstats.ForQUIC(h, func(h *movingHalf) (uint64, uint64) { return h.Sent, h.Lost },
		func(h *movingHalf) carrierstats.Route {
			remote := &net.UDPAddr{IP: net.IPv4(192, 0, 2, byte(h.host.Load()))}
			return carrierstats.RouteOf(nil, remote, time.Millisecond)
		})
}

// Each pipe on a shared connection applies a move once, whichever of its
// carriers moved and however many lanes ask.
func TestCarrierWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		move := func(h *movingHalf, host uint32) {
			h.host.Store(host)
			time.Sleep(2 * time.Millisecond)
		}
		x, y := new(movingHalf), new(movingHalf)
		move(x, 1)
		move(y, 1)
		c := &Conn{cfg: &defaultDriverConfig}
		prepare := func(p PipeIO) *pipeDrv {
			a, err := c.preparePipe(0, p, p, 0)
			if err != nil {
				t.Fatal(err)
			}
			return a.pd
		}
		both, split := prepare(PipeIO{R: x, W: x}), prepare(PipeIO{R: y, W: x})
		if both.receiveWatch.sampler.Load() != nil || split.receiveWatch.sampler.Load() == nil {
			t.Fatal("wrong carriers followed")
		}
		looks := func(pd *pipeDrv) (send, receive bool) {
			pd.checkPath()
			send, _ = pd.sendWatch.look(pd.sampler)
			receive, _ = pd.receiveWatch.look(pd.receiveSampler)
			return send, receive
		}
		want := func(name string, pd *pipeDrv, send, receive bool) {
			t.Helper()
			if s, r := looks(pd); s != send || r != receive {
				t.Errorf("%s: send %t receive %t", name, s, r)
			}
			if s, r := looks(pd); s || r {
				t.Errorf("%s: a move applied twice", name)
			}
		}
		want("attached", split, false, false)
		move(y, 2)
		want("receive", split, false, true)
		want("other connection", both, false, false)
		move(x, 2)
		want("first pipe", both, true, false)
		want("second pipe", split, true, false)
		if late := prepare(PipeIO{R: x, W: x}); late.sendWatch.paths != late.sampler.PathVersion() {
			t.Error("a pipe attached after the move applied it")
		}
	})
}

type movingCarrier struct {
	*delayConn
	half movingHalf
}

func (c *movingCarrier) CarrierSampler() *carrierstats.Sampler { return c.half.CarrierSampler() }

// A buffered transfer goes on over a move: the writer has data left but gets
// neither another Write nor a timer.
func TestCarrierMoveKeepsWriting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const rtt = 200 * time.Millisecond
		const size = 4 << 20
		cfg := func() *Config {
			c := mpConfig()
			c.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
			c.Windows.SendBuffer = 2 * size
			return c
		}
		delay := func(c net.Conn) net.Conn { return newDelayConn(c, rtt/2, 125e6, 64<<20) }
		client := new(movingCarrier)
		client.half.host.Store(1)
		ln := netx.NewChanListener(nil, 0)
		e := startMPEnv(t, cfg(), listenerFor(cfg()), wrapListener{ln, delay},
			func(ctx context.Context) (net.Conn, error) {
				c, err := ln.Dial(ctx, nil)
				if err != nil {
					return nil, err
				}
				client.delayConn = delay(c).(*delayConn)
				return client, nil
			})
		time.Sleep(2 * rtt)
		st, err := e.client.OpenBi(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.Write(make([]byte, size)); err != nil {
			t.Fatal(err)
		}
		_ = st.Close()
		in, err := e.server.AcceptBi(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.CopyN(io.Discard, in, size/8); err != nil {
			t.Fatal(err)
		}
		client.half.host.Store(2)
		start := time.Now()
		if n, err := io.Copy(io.Discard, in); n != size-size/8 || err != nil {
			t.Fatalf("read %d, %v", n, err)
		}
		// From the initial flight the rest doubles out in eight round trips.
		t.Logf("the rest took %v", time.Since(start))
		if d := time.Since(start); d > 12*rtt {
			t.Errorf("the rest took %v, over 12 round trips", d)
		}
	})
}
