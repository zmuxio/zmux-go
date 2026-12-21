package zmux

import (
	"fmt"
	"net"

	"github.com/zmuxio/zmux-go/shaping"
)

// ShapedPipe is the outbound pipe a ShaperFactory makes a Shaper for.
type ShapedPipe struct {
	// Variant is the pipe's PipeIO.Variant, so that a factory can choose a
	// policy per transform.
	Variant string
	// PipeID is the pipe ID.
	PipeID PipeID
	// WriteOverhead is the pipe's PipeIO.WriteOverhead: the fixed number
	// of bytes each carrier write adds below the pipe.
	WriteOverhead int
	// Carrier is the pipe's carrier kind (PipeIO.Carrier); 0 for a carrier
	// of no listed kind, such as raw TCP or TLS.
	Carrier CarrierKind
}

// ShaperFactory returns the Shaper of an outbound pipe. Nil leaves the pipe
// unshaped. SetShaper prepares instances for existing pipes during installation.
// New pipes get their instance on first use. The factory runs under the
// session lock and can run concurrently for different sessions.
type ShaperFactory func(ShapedPipe) shaping.Shaper

// coreFactory adapts f to the core, which keeps a pipe's kind opaque; the
// core calls it under the session lock.
func (c *Conn) coreFactory(f ShaperFactory) func(uint64, uint8, int) shaping.Shaper {
	if f == nil {
		return nil
	}
	return func(id uint64, kind uint8, overhead int) shaping.Shaper {
		return f(ShapedPipe{PipeID: PipeID(id), Carrier: CarrierKind(kind), WriteOverhead: overhead, Variant: c.variantLocked(id)})
	}
}

// variantLocked is the PipeIO.Variant of pipe id's carrier ("" for none
// or a reservation without its carrier).
func (c *Conn) variantLocked(id uint64) string {
	if pd := c.pipes.get(id); pd != nil {
		return pd.hc.io.Variant
	}
	return ""
}

// ShapingPolicy selects all shaping behavior for one outbound direction.
// Factory can select machines by carrier or pipe. Budget is drawn once per
// installation outside the session lock. A carrier that never becomes a
// session draws no budget: an inbound carrier refused after its Reply
// sends that Reply and its close under the offer's shaping without
// calling Budget or DirectionBudget.
type ShapingPolicy struct {
	Factory   ShaperFactory
	Handshake shaping.HandshakeShaper
	Budget    func() shaping.Budget
	// DirectionBudget, used when Budget is nil, gives the budget of the
	// direction a session's role sends: up for a client, down for a server
	// (a bundle's session_budget, bundle.Bundle.Policy). It is not asked
	// for a session in the auto role, whose direction is not known yet;
	// nil there, or from it, is no budget.
	DirectionBudget func(Role) func() shaping.Budget
}

// SetShaper replaces the entire direction policy. Nil disables it.
func (view Shaping) SetShaper(policy *ShapingPolicy) error {
	c := view.c
	if !c.ok() {
		return net.ErrClosed
	}
	var b *shaping.Budget
	var next ShapingPolicy
	if policy != nil {
		r, err := policy.resolve(c.cfg.Logger, c.s.Config().TransportRole)
		if err != nil {
			return err
		}
		b, next = &r, *policy
	}
	return lockedError(c, func() error {
		c.s.SetNow(c.clk.now())
		if !c.s.ConfigureShaper(c.coreFactory(next.Factory), b) {
			return fmt.Errorf("%w: invalid shaping policy", ErrInvalidConfig)
		}
		c.handshakeShaper = next.Handshake
		c.invalidateHandshakePlans()
		return nil
	})
}

func (c *Conn) invalidateHandshakePlans() {
	if c.handshakeChange != nil {
		close(c.handshakeChange)
		c.handshakeChange = nil
	}
}

// SetLimits replaces the session's Config.Shaping.Limits, tighter or
// looser; they are never sent. The accounts carry over. An invalid l fails
// with ErrInvalidConfig and changes nothing.
func (view Shaping) SetLimits(l shaping.Limits) error {
	c := view.c
	if !c.ok() {
		return net.ErrClosed
	}
	if err := checkLimits(&l); err != nil {
		return err
	}
	return lockedError(c, func() error {
		c.s.SetNow(c.clk.now())
		if !c.s.SetShapeLimits(l) {
			return fmt.Errorf("%w: invalid shaping limits", ErrInvalidConfig)
		}
		c.invalidateHandshakePlans()
		return nil
	})
}

// Limits returns the session's shaping limits.
func (view Shaping) Limits() shaping.Limits {
	c := view.c
	if !c.ok() {
		return shaping.Limits{}
	}
	return lockedValue(c, func() shaping.Limits {
		return c.s.ShapeLimits()
	})
}

// Readings returns the readings of the session's shaping accounts:
// a pipe account as the sum over the session's attachments, retired ones
// included (PipeStats.Shaping has those of one pipe).
func (view Shaping) Readings() shaping.Readings {
	c := view.c
	if !c.ok() {
		return shaping.Readings{}
	}
	return lockedValue(c, func() shaping.Readings {
		c.s.SetNow(c.clk.now())
		return c.s.ShapeReadings()
	})
}

// Meters returns the session's shaping readings that are not
// accounts (ShapingReadings has those).
func (view Shaping) Meters() shaping.Meters {
	c := view.c
	if !c.ok() {
		return shaping.Meters{}
	}
	return lockedValue(c, func() shaping.Meters {
		c.s.SetNow(c.clk.now())
		return c.s.ShapeMeters()
	})
}

// Stats returns the shaping counters.
func (view Shaping) Stats() shaping.Stats {
	c := view.c
	if !c.ok() {
		return shaping.Stats{}
	}
	return lockedValue(c, func() shaping.Stats {
		c.s.SetNow(c.clk.now())
		return c.s.ShapingStats()
	})
}
