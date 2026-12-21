//go:build zmux_interop

package zmux

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
)

func TestDirectionObservationsSendOverrun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, cfg, server := fakeConfigs(func(c *Config) { c.Timeouts.MaxIdleTimeout = -1 })
		h := newFirstRTTHost(t, cfg, server)
		c := h.conn
		defer c.locked(func() { c.s.EndInternal("fixture complete") })
		p := h.join(t)
		publish := func(bytes uint64) {
			clk.Advance(time.Millisecond)
			c.locked(func() {
				now := c.clk.now()
				c.s.SetNow(now)
				c.s.PublishDeliveryForTest(uint64(p.ID()), core.MeasureDelivery(now.Add(-core.Millisecond), now, bytes), now.Add(core.Second))
			})
		}
		publish(1)
		start, err := c.Observation().EnableDirectionObservations(2)
		if err != nil {
			t.Fatal(err)
		}
		publish(2)
		publish(3)
		publish(4)
		gap, err := c.Observation().ReadDirectionObservations(start.Cursor, nil)
		if err != nil || gap.Count != 0 || gap.Skipped != 1 {
			t.Fatalf("empty overrun = %+v, %v", gap, err)
		}
		var dst [2]DirectionObservation
		resumed, err := c.Observation().ReadDirectionObservations(gap.Cursor, dst[:])
		if err != nil || resumed.Count != 2 || resumed.Skipped != 0 {
			t.Fatalf("resumed read = %+v, %v", resumed, err)
		}
		for i, o := range dst {
			if o.Source != QualityLocal || o.Direction != Send || o.PipeID != p.ID() ||
				o.DeliveredBytes != uint64(i+3) || o.Delivery == nil || o.Load == nil || o.Load.Value != LoadUnknown ||
				o.PhysicalLoss != nil || o.RTT != nil {
				t.Fatalf("ACK publication = %+v", o)
			}
		}
		select {
		case <-resumed.Changed:
			t.Fatal("tail watch closed before another publication")
		default:
		}
		c.locked(func() { c.s.EndInternal("fixture complete") })
		select {
		case <-resumed.Changed:
		default:
			t.Fatal("terminal connection did not wake the reader")
		}
	})
}
