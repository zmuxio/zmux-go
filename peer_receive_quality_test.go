package zmux

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go/internal/wire"
)

func (h scriptedHost) writeBootstrapPing(t *testing.T) {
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
		h := newScriptedHost(t, cfg, server)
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
		p0 := bootstrap.Stats()
		advance(100 * time.Millisecond)
		h.receive(t, 0, ack(0, 50_000, p0.Send.BytesSent))
		h.poll(t, p.ID())
		ps := p.Stats()
		h.receive(t, p.ID(), ack(p.ID(), 55_000, ps.Send.BytesSent))
		advance(time.Second)
		h.receive(t, 0, ack(0, 950_000, 0))

		// Readings are evidence only under a controller. This one decides
		// nothing, so the session must not run it.
		sc := &SessionControl{c: c, ctl: &SessionController{cache: testCarrierCache(t, CarrierCacheOptions{ClockDomain: cfg.Runtime.ClockDomain})}}
		controlled := func() func() {
			c.peek(func() { c.control = sc })
			return func() { c.peek(func() { c.control = nil }) }
		}
		view := func(id PipeID) PipeStats { t.Helper(); defer controlled()(); return pipeStatsOf(t, c, id) }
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
		delivery := func(id PipeID) Reading[uint64] {
			t.Helper()
			defer controlled()()
			return pipeStatsOf(t, c, id).Receive.PeerThroughput
		}
		got, shared := view(p.ID()).Receive, view(q.ID()).Receive
		rate := delivery(p.ID())
		if v, ok := rate.Get(); !ok || v != 120_000 ||
			rate.Interval() != 250*time.Millisecond || !rate.At().Equal(base.Add(1900*time.Millisecond)) {
			t.Fatalf("peer delivery = %+v", rate)
		}
		if limit, ok := got.PeerLimit.Get(); !ok || limit != SendLimitNone {
			t.Fatalf("peer limit = %+v", got.PeerLimit)
		}
		if !got.Loss.has || got.Loss.value.CarrierID != shared.Loss.value.CarrierID {
			t.Fatalf("physical loss scope = %+v, %+v", got.Loss, shared.Loss)
		}
		timing := view(0).Receive.ExtraDelay
		if d, ok := timing.Get(); !ok || d != 0 {
			t.Fatalf("receive queue delay = %+v", timing)
		}
		timed, ok := timing.Reference()
		reported, found := rate.Reference()
		if !ok || !found {
			t.Fatal("readings without references")
		}
		replace := func(ref QualityReference, accept bool) error {
			return lockedError(c, func() error {
				return sc.checkQualityLocked(SessionTarget{Replace: []ReplaceIntent{{
					Members: []MemberID{ref.binding.member}, Observations: []QualityReference{ref},
				}}}, accept)
			})
		}
		advance(3 * time.Second)
		h.receive(t, q.ID(), ack(0, 2_900_000, 0))
		write(q.ID(), 1, 2_950_000, 1, false)
		if d := delivery(p.ID()); d.value != 120_000 {
			t.Fatalf("stale report changed delivery: %+v", d)
		}
		advance(4 * time.Second)
		write(0, 3, 1_000_000, 29_000, false) // ACK Time jumps backward on the carrier.
		if err := replace(timed, true); !errors.Is(err, ErrStaleDecision) {
			t.Fatalf("timing reference survived reset: %v", err)
		}
		if err := replace(reported, true); err != nil {
			t.Fatalf("new report invalidated earlier delivery reference: %v", err)
		}
		if err := p.Abort(); err != nil {
			t.Fatal(err)
		}
		h.receive(t, 0, wire.AppendPipeAbandon(nil, uint64(p.ID()), wire.PipeFailed))
		h.poll(t, 0)
		p0 = bootstrap.Stats()
		h.receive(t, 0, ack(0, 1_000_001, p0.Send.BytesSent))
		if _, ok := c.Pipe(p.ID()); ok {
			t.Fatal("old attachment still indexed")
		}
		newPipe := h.join(t)
		// A new target may not cite the retired attachment; an installed
		// intent whose member is gone is settled (abandoned) and its
		// evidence no longer checked.
		if err := replace(reported, true); !errors.Is(err, ErrStaleDecision) {
			t.Fatalf("retired attachment reference accepted for a new target: %v", err)
		}
		if err := replace(reported, false); err != nil {
			t.Fatalf("a settled intent's evidence was checked: %v", err)
		}
		if d := delivery(newPipe.ID()); d.has {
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
		h := newScriptedHost(t, cfg, server)
		c := h.conn
		defer c.locked(func() { c.s.EndInternal("fixture complete") })
		p := h.join(t)
		bootstrap, _ := c.Pipe(0)
		h.writeBootstrapPing(t)
		p0 := bootstrap.Stats()
		clk.AdvanceTo(base.Add(100 * time.Millisecond))
		h.receive(t, 0, wire.AppendAckEntry(wire.AppendPipeAckHeader(nil, true, 50_000, 1),
			wire.AckEntry{Position: p0.Send.BytesSent}))
		clk.AdvanceTo(base.Add(2 * time.Second))
		msg := wire.AppendPipeQuality(nil, 1, 1, wire.AppendQualityEntry(nil, wire.QualityEntry{PipeID: uint64(p.ID()),
			Interval: 250_000, Delay: 50_000, Delivered: 30_000, Load: 4}), 0, nil)
		msg = wire.AppendMaxData(msg, 1<<40)
		h.receive(t, 0, msg)
		if got := pipeStatsOf(t, c, p.ID()).Receive.PeerThroughput; got.value != 120_000 {
			t.Fatalf("peer delivery = %+v", got)
		}
		if limit, _ := pipeStatsOf(t, c, p.ID()).Receive.PeerLimit.Get(); limit != SendLimitNone {
			t.Fatalf("peer limit = %v", limit)
		}
	})
}
