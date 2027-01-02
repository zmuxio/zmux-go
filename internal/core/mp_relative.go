package core

import (
	"cmp"
	"slices"
	"sort"
)

const relativePTOs = 3

func (s *Session) ackStall(p *Pipe) bool {
	a := p.mp
	return p.out != nil && a.unacked && !a.topologyOut && !a.retired && s.mp.clock.inbound != 0
}

func (s *Session) ackStallDeadline(p *Pipe) Time {
	if !s.ackStall(p) {
		return Never
	}
	a := p.mp
	at := a.tref().Add(s.tSuspect(p))
	if a.relativeDue != 0 {
		at = minT(at, a.relativeDue)
	}
	return at
}

func (s *Session) writeStallDeadline(p *Pipe) Time {
	if start, n, waiting := s.writeStall(p); waiting {
		return start.Add(max(s.tSuspect(p), 2*s.confirmCost(p, s.pto(p.mp), n, s.shownService(p, &p.mp.writeTerm, start))))
	}
	return Never
}

func (s *Session) activeStallDeadline(p *Pipe) Time {
	p.mp.writeDue = s.writeStallDeadline(p)
	return minT(s.ackStallDeadline(p), p.mp.writeDue)
}

// deliveryUntil is the half-open window of current cumulative ACK evidence.
// A path waiting for local carrier capacity can still prove delivery.
func (s *Session) deliveryUntil(p *Pipe) Time {
	a := p.mp
	if a == nil || s.mp.clock.inbound == 0 || !s.pipeUsable(p, false) || !a.peerAttached(p.id) ||
		!a.health.snapshot.Send.Settled || !a.rtt.has ||
		a.deliveryGen != a.health.send.generation || a.measuredGen != a.deliveryGen || a.deliveryCost <= 0 {
		return 0
	}
	cost := s.provenCost(p)
	until := a.deliveryAt.Add(MulD(minD(a.deliveryCost, cost), 2))
	if s.ackStall(p) {
		until = minT(until, a.tref().Add(cost))
	}
	if a.writeDue != 0 {
		until = minT(until, a.writeDue)
	}
	return until
}

// ownRound is how long the round trip of p takes its acknowledgement. The
// round trips since the least one was last seen count as well: the path may
// have become longer.
func (s *Session) ownRound(p *Pipe) (Duration, bool) {
	if l := p.leftBehind(); l != nil {
		return l.round, true
	}
	x := p.path()
	own, ok := x.transitOf(s.now)
	if !ok {
		return 0, false
	}
	return x.reportTerm(max(own, x.rtt.candidate)), true
}

func (s *Session) hasDelivery(p *Pipe, anchor Time) bool {
	return s.deliveryUntil(p) > s.now && p.mp.deliveryAt > anchor && s.ackStallDeadline(p) > s.now
}

func (s *Session) relativeStallChanged() {
	s.mp.clock.relativeDirty = true
}

func (c *pathClock) relativeCheck() Time {
	if c.relativeAt == 0 {
		return Never
	}
	return c.relativeAt
}

// refreshRelativeStalls derives the active ACK arms for the current cut.
// Process cheaper paths first so a due path cannot pass its evidence on to
// a more expensive one. The reference frontier keeps just the ACK proofs
// that improve on all cheaper paths' progress, in increasing cost order.
func (s *Session) refreshRelativeStalls(now Time) {
	c := &s.mp.clock
	if !c.relativeDirty && c.relativeCheck() > now {
		return
	}
	c.relativeDirty = false
	c.relativeAt = 0
	clear(c.references)
	c.references = c.references[:0]
	for _, p := range c.stallOrder {
		if p.mp.relativeDue != 0 {
			p.mp.relativeDue = 0
			if t := p.mp.deadlines[pathStall]; t != nil && t.index != 0 {
				s.indexPathDeadline(p, pathStall)
			}
		}
	}
	clear(c.stallOrder)
	c.stallOrder = c.stallOrder[:0]
	if c.ackWork == 0 || c.activeOut < 2 {
		return
	}
	for _, p := range s.pipes {
		if p.mp != nil && !p.mp.retired && p.out != nil && p.mp.out == OutActive {
			c.stallOrder = append(c.stallOrder, p)
		}
	}
	slices.SortFunc(c.stallOrder, func(a, b *Pipe) int {
		if order := cmp.Compare(s.provenCost(a), s.provenCost(b)); order != 0 {
			return order
		}
		return cmp.Compare(a.id, b.id)
	})
	for _, p := range c.stallOrder {
		a := p.mp
		a.writeDue = s.writeStallDeadline(p)
		if s.ackStall(p) {
			anchor := a.tref()
			i := sort.Search(len(c.references), func(i int) bool {
				return c.references[i].mp.deliveryAt > anchor
			})
			if i < len(c.references) {
				ref := c.references[i]
				floor, _ := s.deadParams(a)
				// However fast the reference is, p's round trip and bytes
				// take their time. Its PTO can hold a queue that grows.
				sent := s.provenTime(p)
				delay := max(floor, MulD(s.provenCost(ref), relativePTOs), 2*sent)
				if own, ok := s.ownRound(p); ok {
					delay = max(delay, own+sent)
				}
				if delay < s.tSuspect(p) {
					a.relativeDue = anchor.Add(delay)
					c.relativeAt = minT(c.relativeCheck(), minT(a.relativeDue, s.deliveryUntil(ref)))
				}
			}
		}
		s.indexPathDeadline(p, pathStall)
		if s.deliveryUntil(p) > now && s.ackStallDeadline(p) > now &&
			(len(c.references) == 0 || c.references[len(c.references)-1].mp.deliveryAt < a.deliveryAt) {
			c.references = append(c.references, p)
		}
	}
}
