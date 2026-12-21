package zmux

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go/internal/wire"
)

func (h firstRTTHost) writeBootstrapPing(t *testing.T) {
	t.Helper()
	_, err := lockedResult(h.conn, func() (uint64, error) { return h.conn.s.Ping(nil) })
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range h.poll(t, 0) {
		if f.Kind == wire.KindPing && !f.Response {
			return
		}
	}
	t.Fatal("bootstrap did not write the queued PING")
}

func TestPeerReceiveQualityProjectionsAndReplaceReferences(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, cfg, server := fakeConfigs(func(c *Config) {
			c.Scheduling.PeerQuality = true
			c.Timeouts.MaxIdleTimeout = -1
			c.Scheduling.Liveness.ProbeInterval, c.Scheduling.Liveness.KeepAlivePeriod = -1, -1
		})
		base := clk.Now()
		h := newFirstRTTHost(t, cfg, server)
		c := h.conn
		defer c.locked(func() { c.s.EndInternal("fixture complete") })
		p := h.join(t)
		q := h.join(t)
		advance := func(d time.Duration) { clk.AdvanceTo(base.Add(d)) }
		ack := func(pipe PipeID, stamp, pos uint64) []byte {
			return wire.AppendAckEntry(wire.AppendPipeAckHeader(nil, true, stamp, 1), wire.AckEntry{PipeID: uint64(pipe), Position: pos})
		}
		bootstrap, _ := c.Pipe(0)
		h.writeBootstrapPing(t)
		p0, _ := bootstrap.Stats()
		advance(100 * time.Millisecond)
		h.receive(t, 0, ack(0, 50_000, p0.BytesSent))
		h.poll(t, p.ID())
		ps, _ := p.Stats()
		h.receive(t, p.ID(), ack(p.ID(), 55_000, ps.BytesSent))
		advance(time.Second)
		h.receive(t, 0, ack(0, 950_000, 0))

		view := func(id PipeID) AttachmentQuality {
			t.Helper()
			v, err := c.Membership().Capacity()
			if err != nil {
				t.Fatal(err)
			}
			for _, m := range v.Members {
				for _, v := range m.Paths {
					if v.Pipe == id {
						return v
					}
				}
			}
			t.Fatalf("missing path %v", id)
			return AttachmentQuality{}
		}

		write := func(on PipeID, seq, stamp, delivered uint64, loss bool) {
			entry := wire.AppendQualityEntry(nil, wire.QualityEntry{PipeID: uint64(p.ID()), Interval: 250_000,
				Delay: 50_000, Delivered: delivered, Load: 4})
			var losses []byte
			count := 0
			if loss {
				count = 1
				losses = wire.AppendQualityLoss(nil, wire.QualityLoss{PipeID: uint64(p.ID()), Interval: 1_000_000, Delay: 20_000, Sent: 100})
			}
			h.receive(t, on, wire.AppendPipeQuality(ack(0, stamp, 0), seq, 1, entry, count, losses))
		}
		advance(2 * time.Second)
		write(0, 2, 1_950_000, 30_000, true)
		got := view(p.ID()).Receive
		shared := view(q.ID()).Receive
		if d := got.Delivery; d == nil || d.Source != QualityPeer || got.DeliveredBytes != 30_000 ||
			d.Value != 120_000 || d.Interval != 250*time.Millisecond || !d.At.Equal(base.Add(1900*time.Millisecond)) {
			t.Fatalf("receive delivery = %+v", got)
		}
		if got.LoadMeasurement == nil || got.LoadMeasurement.Source != QualityPeer || got.Load != LoadBacklogged {
			t.Fatalf("receive load = %+v", got)
		}
		if got.PhysicalLoss == nil || shared.PhysicalLoss == nil || got.PhysicalLoss.EvidenceSource != QualityPeer ||
			got.PhysicalLoss.CarrierID != shared.PhysicalLoss.CarrierID {
			t.Fatalf("physical loss scope = %+v, %+v", got.PhysicalLoss, shared.PhysicalLoss)
		}
		if rtt := view(0).Receive.RTT; rtt == nil || rtt.Source != QualityLocal || rtt.Value != 100*time.Millisecond {
			t.Fatalf("receive RTT = %+v", rtt)
		}
		timing := view(0).Receive.QueueDelay
		if timing == nil || timing.Source != QualityLocal || timing.Value != 0 {
			t.Fatalf("receive queue delay = %+v", timing)
		}
		sc := &SessionControl{c: c}
		replace := func(ref QualityReference, accept bool) error {
			return lockedError(c, func() error {
				return sc.checkQualityLocked(SessionTarget{Replace: []ReplaceIntent{{
					Members: []MemberID{ref.member}, Observations: []QualityReference{ref},
				}}}, accept)
			})
		}
		advance(3 * time.Second)
		h.receive(t, q.ID(), ack(0, 2_900_000, 0))
		write(q.ID(), 1, 2_950_000, 1, false)
		if d := view(p.ID()).Receive; d.DeliveredBytes != 30_000 {
			t.Fatalf("stale report changed delivery: %+v", d)
		}
		advance(4 * time.Second)
		write(0, 3, 1_000_000, 29_000, false) // ACK Time jumps backward on the carrier.
		if err := replace(timing.Reference, true); !errors.Is(err, ErrStaleDecision) {
			t.Fatalf("timing reference survived reset: %v", err)
		}
		if err := replace(got.Delivery.Reference, true); err != nil {
			t.Fatalf("new report invalidated earlier delivery reference: %v", err)
		}
		if err := p.Abort(); err != nil {
			t.Fatal(err)
		}
		h.receive(t, 0, wire.AppendPipeAbandon(nil, uint64(p.ID()), wire.PipeFailed))
		h.poll(t, 0)
		p0, _ = bootstrap.Stats()
		h.receive(t, 0, ack(0, 1_000_001, p0.BytesSent))
		if _, ok := c.Pipe(p.ID()); ok {
			t.Fatal("old attachment still indexed")
		}
		newPipe := h.join(t)
		// A new target may not cite the retired attachment; an installed
		// intent whose member is gone is settled (abandoned) and its
		// evidence no longer checked.
		if err := replace(got.Delivery.Reference, true); !errors.Is(err, ErrStaleDecision) {
			t.Fatalf("retired attachment reference accepted for a new target: %v", err)
		}
		if err := replace(got.Delivery.Reference, false); err != nil {
			t.Fatalf("a settled intent's evidence was checked: %v", err)
		}
		if d := view(newPipe.ID()).Receive.Delivery; d != nil {
			t.Fatalf("replacement inherited delivery: %+v", d)
		}
	})
}

// A report needs no PIPE_ACK in its record (MULTIPATH.md Section 6.7): one that
// rides a record without one is accepted and projected, its time mapped
// with the SRTT/2 fallback when no ACK Time estimate exists.
func TestPeerReceiveQualityWithoutACKIsProjected(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, cfg, server := fakeConfigs(func(c *Config) {
			c.Scheduling.PeerQuality = true
			c.Timeouts.MaxIdleTimeout = -1
			c.Scheduling.Liveness.ProbeInterval, c.Scheduling.Liveness.KeepAlivePeriod = -1, -1
		})
		base := clk.Now()
		h := newFirstRTTHost(t, cfg, server)
		c := h.conn
		defer c.locked(func() { c.s.EndInternal("fixture complete") })
		p := h.join(t)
		bootstrap, _ := c.Pipe(0)
		h.writeBootstrapPing(t)
		p0, _ := bootstrap.Stats()
		clk.AdvanceTo(base.Add(100 * time.Millisecond))
		h.receive(t, 0, wire.AppendAckEntry(wire.AppendPipeAckHeader(nil, true, 50_000, 1),
			wire.AckEntry{Position: p0.BytesSent}))
		clk.AdvanceTo(base.Add(2 * time.Second))
		msg := wire.AppendPipeQuality(nil, 1, 1, wire.AppendQualityEntry(nil, wire.QualityEntry{PipeID: uint64(p.ID()),
			Interval: 250_000, Delay: 50_000, Delivered: 30_000, Load: 4}), 0, nil)
		msg = wire.AppendMaxData(msg, 1<<40)
		h.receive(t, 0, msg)
		v, err := c.Membership().Capacity()
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range v.Members {
			for _, path := range m.Paths {
				if path.Pipe != p.ID() {
					continue
				}
				got := path.Receive
				if d := got.Delivery; d == nil || d.Source != QualityPeer || got.DeliveredBytes != 30_000 ||
					d.Value != 120_000 || got.Load != LoadBacklogged {
					t.Fatalf("receive quality = %+v", got)
				}
				return
			}
		}
		t.Fatal("missing path")
	})
}
