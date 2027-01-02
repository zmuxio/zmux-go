package core

// Freeze the last eliciting position at the first repair of an episode.
func (s *Session) penalize(p *Pipe) {
	a := p.mp
	if a.penalized || p.out.snd.cum >= p.out.snd.elicitEnd {
		return
	}
	s.dropPipeTrial(p)
	a.penalized = true
	s.relativeStallChanged()
	s.pathStats().Penalties++
	a.penaltyEnd = p.out.snd.elicitEnd
	// The repair freezes eligibility. It supplies no service sample.
	p.path().last, p.path().previous = deliveryPoint{}, deliveryPoint{}
	s.syncPipeHealth(p)
	s.capacityChanged()
	s.checkTakeover()
	s.checkLeaving()
}

// An ACK-only tail needs no acknowledgement.
func (s *Session) penaltyAcked(p *Pipe) {
	if a := p.mp; a.penalized && p.out.snd.cum >= a.penaltyEnd {
		a.penalized, a.penaltyEnd = false, 0
		s.resetTrialPipe(p)
		s.relativeStallChanged()
		s.wakePrefix()
		s.syncPipeHealth(p)
		s.capacityChanged()
		s.checkTakeover()
		s.wakeAllWriters()
	}
}
