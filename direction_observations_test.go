package zmux

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go/internal/wire"
)

func TestDirectionObservationsPeerPublications(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, cfg, server := fakeConfigs(func(c *Config) {
			c.Scheduling.PeerQuality = true
			c.Timeouts.MaxIdleTimeout = -1
			c.Scheduling.Liveness = Liveness{ProbeInterval: -1, KeepAlivePeriod: -1}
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
			var entries, losses []byte
			for _, id := range ids {
				entries = wire.AppendQualityEntry(entries, wire.QualityEntry{PipeID: uint64(id),
					Interval: 250_000, Delay: 50_000, Delivered: seq, Load: uint64(LoadBacklogged)})
				losses = wire.AppendQualityLoss(losses, wire.QualityLoss{PipeID: uint64(id),
					Interval: 2_000_000, Delay: 300_000, Sent: 100, Lost: 2})
			}
			h.receive(t, 0, wire.AppendPipeQuality(nil, seq, len(ids), entries, len(ids), losses))
		}
		report(1, p.ID())
		start, err := c.Observation().EnableDirectionObservations(12)
		if err != nil {
			t.Fatal(err)
		}
		var dst [12]DirectionObservation
		empty, err := c.Observation().ReadDirectionObservations(start.Cursor, dst[:])
		if err != nil || empty.Count != 0 || empty.Skipped != 0 || empty.Changed != start.Changed {
			t.Fatalf("initial read = %+v, %v", empty, err)
		}
		report(3, p.ID(), sibling.ID())
		report(3, p.ID()) // duplicate on this pipe
		report(2, p.ID()) // stale on this pipe
		report(9, unidentified.ID())
		select {
		case <-start.Changed:
		default:
			t.Fatal("first publication did not wake the reader")
		}
		read, err := c.Observation().ReadDirectionObservations(start.Cursor, dst[:])
		if err != nil || read.Count != 5 || read.Skipped != 0 {
			t.Fatalf("read = %+v, %v (%+v)", read, err, dst)
		}
		published := dst[:read.Count]
		if published[0].PipeID != p.ID() || published[0].Delivery == nil ||
			published[1].PipeID != sibling.ID() || published[1].PhysicalLoss != nil ||
			published[2].PhysicalLoss == nil || published[2].PhysicalLoss.Lost != 2 ||
			published[2].PhysicalLoss.Interval != 2*time.Second ||
			published[0].Delivery.At.Sub(published[2].PhysicalLoss.SampledAt) != 250*time.Millisecond ||
			published[3].PipeID != unidentified.ID() || published[3].CarrierID != (CarrierID{}) ||
			published[4].PipeID != unidentified.ID() || published[4].CarrierID != (CarrierID{}) || published[4].PhysicalLoss == nil {
			t.Fatalf("peer observations = %+v", published)
		}
		snapshot, err := c.Membership().Capacity()
		if err != nil {
			t.Fatal(err)
		}
		matched := false
		for _, m := range snapshot.Members {
			for _, a := range m.Paths {
				if a.Pipe != unidentified.ID() {
					continue
				}
				matched = true
				if got := a.Receive.PhysicalLoss; got == nil || *got != *published[4].PhysicalLoss || got.CarrierID != (CarrierID{}) {
					t.Fatalf("snapshot loss = %+v, published %+v", got, published[4].PhysicalLoss)
				}
			}
		}
		if !matched {
			t.Fatal("snapshot misses the unidentified pipe")
		}
		for _, i := range []int{0, 1, 3} {
			o := published[i]
			if o.Source != QualityPeer || o.Direction != Receive || o.Load == nil || o.Load.Value != LoadBacklogged ||
				o.Delivery == nil || o.DeliveredBytes != o.PeerSequence || o.Delivery.Interval != 250*time.Millisecond {
				t.Fatalf("delivery/load = %+v", o)
			}
		}
		published[0].Delivery.Value = 0
		again, err := c.Observation().ReadDirectionObservations(start.Cursor, dst[:1])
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
		tail, err := c.Observation().EnableDirectionObservations(12)
		if err != nil {
			t.Fatal(err)
		}
		report(10, sibling.ID()) // valid per-pipe delivery, already published carrier counters
		after, err := c.Observation().ReadDirectionObservations(tail.Cursor, dst[:])
		if err != nil || after.Count != 1 || dst[0].Delivery == nil || dst[0].PhysicalLoss != nil {
			t.Fatalf("read after retirement = %+v, %v (%+v)", after, err, dst[0])
		}
	})
}
