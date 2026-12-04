package zmux

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/wire"
)

func TestDirectionObservationsPeerPublications(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, cfg, server := fakeConfigs(func(c *Config) {
			c.PeerQuality = true
			c.MaxIdleTimeout = -1
			c.Liveness = Liveness{ProbeInterval: -1, KeepAlivePeriod: -1}
		})
		h := newFirstRTTHost(t, cfg, server)
		c := h.conn
		defer c.locked(func() { c.s.EndInternal("fixture complete") })
		p, sibling := h.join(t), h.join(t)
		h.scope = CarrierID{}
		unidentified := h.join(t)

		h.writeBootstrapPing(t)
		boot, _ := c.Pipe(0)
		stats, _ := boot.Stats()
		clk.Advance(100 * time.Millisecond)
		h.receive(t, 0, wire.AppendAckEntry(wire.AppendPipeAckHeader(nil, true, 50_000, 1),
			wire.AckEntry{Position: stats.BytesSent}))
		report := func(seq uint64, ids ...PipeID) {
			t.Helper()
			clk.Advance(time.Second)
			msg := wire.AppendPipeQualityHeader(nil, seq, len(ids))
			for _, id := range ids {
				msg = wire.AppendQualityEntry(msg, wire.QualityEntry{PipeID: uint64(id),
					Interval: 250_000, Delay: 50_000, Delivered: seq, Load: uint64(LoadBacklogged),
					HasLoss: true, Sent: 100, Lost: 2})
			}
			h.receive(t, 0, msg)
		}
		report(1, p.ID())
		start, err := c.EnableDirectionObservations(12)
		if err != nil {
			t.Fatal(err)
		}
		var dst [12]DirectionObservation
		empty, err := c.ReadDirectionObservations(start.Cursor, dst[:])
		if err != nil || empty.Count != 0 || empty.Skipped != 0 || empty.Changed != start.Changed {
			t.Fatalf("initial read = %+v, %v", empty, err)
		}
		c.locked(c.s.CarrierEarlyIn)
		report(99, p.ID()) // carrier early data cannot become evidence or advance the report sequence
		c.locked(c.s.CarrierHandshakeDone)
		report(3, p.ID(), sibling.ID())
		report(3, p.ID()) // duplicate on this pipe
		report(2, p.ID()) // stale on this pipe
		report(9, unidentified.ID())
		select {
		case <-start.Changed:
		default:
			t.Fatal("first publication did not wake the reader")
		}
		read, err := c.ReadDirectionObservations(start.Cursor, dst[:])
		if err != nil || read.Count != 4 || read.Skipped != 0 {
			t.Fatalf("read = %+v, %v (%+v)", read, err, dst)
		}
		published := dst[:read.Count]
		if published[0].PipeID != p.ID() || published[0].Delivery == nil ||
			published[1].PhysicalLoss == nil || published[1].PhysicalLoss.Lost != 2 ||
			published[2].PipeID != sibling.ID() || published[2].PhysicalLoss != nil ||
			published[3].PipeID != unidentified.ID() || published[3].CarrierID != (CarrierID{}) {
			t.Fatalf("peer observations = %+v", published)
		}
		for _, i := range []int{0, 2, 3} {
			o := published[i]
			if o.Source != QualityPeer || o.Direction != Receive || o.Load == nil || o.Load.Value != LoadBacklogged ||
				o.Delivery == nil || o.DeliveredBytes != o.PeerSequence || o.Delivery.Interval != 250*time.Millisecond {
				t.Fatalf("delivery/load = %+v", o)
			}
		}
		published[0].Delivery.Value = 0
		again, err := c.ReadDirectionObservations(start.Cursor, dst[:1])
		if err != nil || again.Count != 1 || dst[0].Delivery.Value != 12 {
			t.Fatalf("independent reader = %+v, %v (%+v)", again, err, dst[0])
		}

		report(10, p.ID())
		if err := p.Abort(); err != nil {
			t.Fatal(err)
		}
		h.receive(t, 0, wire.AppendPipeAbandon(nil, uint64(p.ID()), wire.PipeFailed))
		h.poll(t, 0)
		stats, _ = boot.Stats()
		h.receive(t, 0, wire.AppendAckEntry(wire.AppendPipeAckHeader(nil, true, 50_001, 1),
			wire.AckEntry{Position: stats.BytesSent}))
		if _, ok := c.Pipe(p.ID()); ok {
			t.Fatal("original publishing pipe did not retire")
		}
		tail, err := c.EnableDirectionObservations(12)
		if err != nil {
			t.Fatal(err)
		}
		report(10, sibling.ID()) // valid per-pipe delivery, already published carrier counters
		after, err := c.ReadDirectionObservations(tail.Cursor, dst[:])
		if err != nil || after.Count != 1 || dst[0].Delivery == nil || dst[0].PhysicalLoss != nil {
			t.Fatalf("read after retirement = %+v, %v (%+v)", after, err, dst[0])
		}
	})
}

func TestDirectionObservationsSendOverrun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, cfg, server := fakeConfigs(func(c *Config) { c.MaxIdleTimeout = -1 })
		h := newFirstRTTHost(t, cfg, server)
		c := h.conn
		defer c.locked(func() { c.s.EndInternal("fixture complete") })
		p := h.join(t)
		publish := func(bytes uint64) {
			clk.Advance(time.Millisecond)
			c.locked(func() {
				now := c.clk.now()
				c.s.SetNow(now)
				c.s.RecordDelivery(uint64(p.ID()), now.Add(-core.Millisecond), now, bytes, now.Add(core.Second), false)
			})
		}
		publish(1)
		start, err := c.EnableDirectionObservations(2)
		if err != nil {
			t.Fatal(err)
		}
		publish(2)
		publish(3)
		publish(4)
		gap, err := c.ReadDirectionObservations(start.Cursor, nil)
		if err != nil || gap.Count != 0 || gap.Skipped != 1 {
			t.Fatalf("empty overrun = %+v, %v", gap, err)
		}
		var dst [2]DirectionObservation
		resumed, err := c.ReadDirectionObservations(gap.Cursor, dst[:])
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
