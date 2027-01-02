package zmux

import (
	"net"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/varint"
)

type nativeHalf struct{ carrierstats.Readout }

func (*nativeHalf) Read([]byte) (int, error)    { panic("unexpected read") }
func (*nativeHalf) Write(p []byte) (int, error) { return len(p), nil }
func (*nativeHalf) Close() error                { return nil }
func (h *nativeHalf) CarrierSampler() *carrierstats.Sampler {
	return carrierstats.For(h, carrierstats.SourceQUICGo, func(h *nativeHalf) carrierstats.Readout { return h.Readout })
}

func TestNativeHalfIdentity(t *testing.T) {
	c := &Conn{cfg: &defaultDriverConfig}
	x, y := new(nativeHalf), new(nativeHalf)
	xid, yid := CarrierID(carrierstats.Cached(x.CarrierSampler()).ID), CarrierID(carrierstats.Cached(y.CarrierSampler()).ID)
	if xid == yid || xid == (CarrierID{}) || yid == (CarrierID{}) {
		t.Fatal("invalid identities")
	}
	for i, tc := range []struct {
		p          PipeIO
		send, recv CarrierID
	}{
		{PipeIO{R: x, W: x, LanesShareSource: true}, xid, xid},
		{PipeIO{R: y, W: x}, xid, yid},
		{PipeIO{R: y, W: y, SendSource: CarrierHalfSource{CarrierID: xid}}, xid, xid},
	} {
		a, err := c.preparePipe(uint64(i), tc.p, tc.p, 0)
		if err != nil {
			t.Fatal(err)
		}
		if a.pd.sendCarrier != tc.send || a.info.CarrierIdentity != tc.send || a.pd.recvCarrier != tc.recv || CarrierID(a.info.ReceiveCarrier) != tc.recv {
			t.Errorf("member %d: send=%v receive=%v identity=%T", i, a.pd.sendCarrier, a.pd.recvCarrier, a.info.CarrierIdentity)
		}
	}
}

func TestSharedNativeClockDomains(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &nativeHalf{carrierstats.Readout{Known: true, Sent: 10}}
		defer runtime.KeepAlive(h)
		p := PipeIO{R: h, W: h}
		s := h.CarrierSampler()
		carrierstats.Prime(s)
		time.Sleep(time.Second)
		h.Sent, h.Lost = 20, 1
		carrierstats.Sample(s)
		synctest.Wait()
		time.Sleep(time.Second)
		for _, offset := range []time.Duration{-time.Hour, time.Hour} {
			fake := timeshim.NewFake(time.Now().Add(offset))
			c := &Conn{cfg: &defaultDriverConfig, clk: newClock(NewClockDomain(fake)), directionLog: &directionObservationLog{ring: make([]DirectionObservation, 2)}}
			a, err := c.preparePipe(0, p, p, 0)
			if err != nil {
				t.Fatal(err)
			}
			other, err := c.preparePipe(1, p, p, 0)
			if err != nil {
				t.Fatal(err)
			}
			if other.info.CounterSampler != a.info.CounterSampler || other.pd.sendCarrier != a.pd.sendCarrier {
				t.Fatal("sibling did not share the sampler")
			}
			record := func(now core.Time) {
				v := pipeView{c: c, now: now, window: time.Minute}
				c.recordCachedCarrierLossLocked(&v, a.pd, pipeEvidence{})
			}
			a.pd.lossCursor = new(time.Time)
			record(0)
			loss := c.directionLog.ring[0].Loss
			if !loss.has || loss.Until().Sub(fake.Now()) != time.Second || loss.At().After(fake.Now()) {
				t.Errorf("offset %v: %+v", offset, loss)
			}
			if got := carrierstats.Cached(a.info.CounterSampler); !got.At.Equal(fake.Now().Add(-time.Second)) {
				t.Errorf("core time %v, want %v", got.At, fake.Now().Add(-time.Second))
			}
			fake.Advance(time.Second)
			a.pd.lossCursor = new(time.Time)
			before := c.directionLog.next
			record(c.clk.now())
			if c.directionLog.next != before {
				t.Error("loss retained at expiry")
			}
		}
		if !carrierstats.Cached(s).At.Equal(time.Now().Add(-time.Second)) {
			t.Error("native timestamp changed")
		}
	})
}

func TestNativeSamplePending(t *testing.T) {
	h := new(nativeHalf)
	defer runtime.KeepAlive(h)
	if got, ok := carrierSampleOf(CarrierID{}, carrierstats.Cached(h.CarrierSampler())); ok {
		t.Errorf("before first sample: %+v", got)
	}
}

type sharedNativeHalf struct{ *nativeHalf }

func (sharedNativeHalf) CarrierSocketShared() bool { return true }
func TestSealedSharedSocket(t *testing.T) {
	w := &sealedWriter{lower: carrierHalves{W: sharedNativeHalf{new(nativeHalf)}}}
	if !socketShared(w) {
		t.Fatal("seal hid shared socket")
	}
}

func TestNativeThreeLaneIdentity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cc, sc := mpConfig(), mpConfig()
		cc.Multipath.MaxLanes, sc.Multipath.MaxLanes = 3, 3
		e := newMemMPEnv(t, cc, sc)
		c := e.server
		key := new(int)
		var laneKey [16]byte
		var id CarrierID
		c.locked(func() {
			c.s.SetCarrierConn(0, key)
			laneKey, _ = c.s.LaneKey()
			pd := c.pipes.get(0)
			pd.hc.io.LanesShareSource = true
			id = CarrierID(carrierstats.Cached(pd.sampler).ID)
		})
		distinct := NewCarrierID()
		for lane := uint64(1); lane <= 2; lane++ {
			a, b := net.Pipe()
			t.Cleanup(func() { _ = a.Close() })
			p := PipeIO{R: keyedReader{b, key}}
			if lane == 2 {
				p.ReceiveSource.CarrierID = distinct
			}
			result := make(chan error, 1)
			go func() { result <- e.lst.HandlePipe(t.Context(), p, PipeHint{}) }()
			body := wire.AppendPipeLane(nil, laneKey[:], 0, lane)
			if _, err := a.Write(append(varint.AppendVarint(nil, uint64(len(body))), body...)); err != nil {
				t.Fatal(err)
			}
			if err := <-result; err != nil {
				t.Fatal(err)
			}
		}
		c.peek(func() {
			for lane, want := range []CarrierID{id, id, distinct} {
				if got := CarrierID(c.s.LaneCarrier(0, uint64(lane))); got != want || got == (CarrierID{}) {
					t.Errorf("lane %d got %v want %v", lane, got, want)
				}
			}
		})
	})
}

func TestNativeCursorWithPausedClock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &nativeHalf{carrierstats.Readout{Known: true, Sent: 10}}
		defer runtime.KeepAlive(h)
		domain := NewClockDomain(timeshim.NewFake(time.Now().Add(time.Hour)))
		var sessions []*Conn
		for range 2 {
			c := &Conn{cfg: &defaultDriverConfig, clk: newClock(domain), directionLog: &directionObservationLog{ring: make([]DirectionObservation, 2)}}
			for id := range uint64(2) {
				p := PipeIO{W: h}
				a, err := c.preparePipe(id, p, p, 0)
				if err != nil {
					t.Fatal(err)
				}
				c.pipes.set(id, a.pd)
				c.seedCarrierLossLocked(a.pd)
			}
			sessions = append(sessions, c)
		}
		time.Sleep(time.Second)
		h.Sent, h.Lost = 20, 1
		carrierstats.Sample(h.CarrierSampler())
		synctest.Wait()
		for _, c := range sessions {
			for _, pd := range c.pipes.all {
				c.recordCachedCarrierLossLocked(&pipeView{c: c, now: c.clk.now(), window: time.Minute}, pd, pipeEvidence{})
			}
			if c.directionLog.next != 1 {
				t.Errorf("loss events = %d, want one per session", c.directionLog.next)
			}
		}
	})
}
