package zmux

import (
	"context"

	"github.com/zmuxio/zmux-go/internal/core"
)

func (d *spliceRelay) prepareDatagramCapsules(g *spliceGroup) error {
	if !g.egress.Guarded() {
		return d.prepareCapsules(g)
	}
	_, _, err := spliceCapsuleCost(g, d.limits)
	if err == nil {
		for i := range g.parts {
			m := &g.parts[i]
			m.wire = spliceCapsuleHeaderLen(g, m.n) + m.n
		}
	}
	return err
}

// Only the current reliable group may stage converted capsules. The next
// reliable group cannot start until these evictable entries settle. The
// session reports handoffs, and the splice owner reports progress and
// advances the complete prefix after each whole-capsule buffer commit.
func (d *spliceRelay) writeGuardedCapsules(ctx context.Context, g *spliceGroup) bool {
	if g.converted == nil {
		if err := d.stageGuardedCapsules(ctx, g); err != nil {
			if d.waitBudget != nil {
				return false
			}
			d.dropFallback(spliceDropFor(err))
			return true
		}
	}
	return d.settleGuardedCapsules(g, false)
}

func (d *spliceRelay) stageGuardedCapsules(ctx context.Context, g *spliceGroup) error {
	h := d.target
	members := make([]core.SpliceCapsuleMember, len(g.parts))
	var err error
	h.c.locked(func() {
		defer claimFunding(&d.waitBudget).Recycle()
		if err = ctx.Err(); err != nil {
			return
		}
		s := h.c.s
		now := h.c.clk.now()
		s.SetNow(now)
		deadline := g.hopDeadline
		if g.expiry != core.Never {
			deadline = min(deadline, now.Add(g.expiry.Sub(d.clock.now())))
		}
		if !s.SpliceResetAt() && d.prefix == nil {
			d.prefix = &splicePrefixWatch{wake: h.wsig.Fire}
		}
		for i, m := range g.parts {
			if len(m.parts) != 0 {
				members[i].Payload = m.parts[0].Data
			}
			members[i].Report, members[i].Commit = d.capsuleHandoff(d.limit != nil || g.measured, m.wire)
		}
		o := h.c.clk.datagramOptions(d.options)
		o.DeadlineMode = core.DatagramDeadlineNever
		if deadline != core.Never {
			o.DeadlineMode, o.Deadline = core.DatagramDeadlineAt, deadline
		}
		r := core.DatagramRequest{Stream: h.st, Context: g.meta.ContextID, Options: o, At: g.targetAt,
			Representation: d.packetPolicy.representation(), PacketMax: d.sizes.packet}
		r.Funding = &d.waitBudget
		err = s.StageSpliceCapsules(r, g.egress, deadline, members)
	})
	if err == nil {
		g.converted = members
		d.writer.started = true
		for i, m := range g.parts {
			members[i].Payload = nil
			d.result.EncodeBytes += uint64(m.wire - m.n)
			d.result.PayloadCopyBytes += uint64(m.n)
		}
	}
	return apiErr(err)
}

func (d *spliceRelay) capsuleHandoff(measured bool, n int) (report func(int, int), commit func(uint64)) {
	tally, prefix := d.result.Handoffs, d.prefix
	if measured {
		report = d.handoffReport
	}
	var part *splicePrefixPart
	if prefix != nil {
		part = new(splicePrefixPart)
		measure := report
		report = func(sent, unsent int) {
			prefix.complete(part, sent+unsent)
			if measure != nil {
				measure(sent, unsent)
			}
		}
	}
	if report != nil {
		commit = func(end uint64) {
			if measured {
				tally.accept(n)
			}
			if part != nil {
				part.offset = end - uint64(n)
				prefix.accept(part, n)
			}
		}
	}
	return report, commit
}

func (d *spliceRelay) stopGuardedCapsules() {
	if g := d.current; g != nil && g.converted != nil {
		d.settleGuardedCapsules(g, true)
	}
}

func (d *spliceRelay) settleGuardedCapsules(g *spliceGroup, stop bool) bool {
	h := d.target
	first := d.writer.member
	last := first
	// Wait states are immutable after settlement. Inspect the completed
	// prefix under lock, then invoke observers on the direction owner.
	collect := func() {
		for last < len(g.converted) {
			if done, _ := g.converted[last].Wait.Done(); !done {
				break
			}
			last++
		}
		if stop {
			for i := last; i < len(g.converted); i++ {
				h.c.s.CancelCapsule(h.st, &g.converted[i].Wait)
			}
		}
	}
	if !stop && g.expiry <= d.clock.now() {
		h.c.locked(func() {
			h.c.s.SetNow(h.c.clk.now())
			h.c.s.ExpireSpliceCapsules(h.st)
			collect()
		})
	} else {
		h.c.peek(collect)
	}
	for d.writer.member < last {
		i := d.writer.member
		_, err := g.converted[i].Wait.Done()
		if err != nil {
			g.conversionDrop = spliceDropFor(apiErr(err))
			d.writer.member++
			continue
		}
		m := &g.parts[i]
		if d.limit != nil {
			g.reserved -= int64(m.wire)
		}
		d.output += uint64(m.wire)
		d.complete = d.output
		g.disposition.Bytes += uint64(m.wire)
		d.result.OutputUnits++
		g.disposition.Outputs++
		d.result.DatagramsAsCapsules++
		d.progress.addDatagram(uint64(m.n))
		d.publish(g.meta, SpliceMirrorOutput, i, *m)
		d.writer.member++
	}
	if !stop && last == len(g.converted) {
		if g.conversionDrop != "" {
			d.dropFallback(g.conversionDrop)
		} else {
			d.completeGroup(g)
		}
		d.acknowledgePause()
	}
	return last != first
}
