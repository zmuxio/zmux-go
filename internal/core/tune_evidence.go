package core

// A crossing qualifies at most one proposal. Delivery measurements are
// disjoint and independent of the sliding maximum used for BDP sizing.
type deliveryEvidence struct {
	at                     Time
	bytes, window, cut     uint64
	reference, best, trial float64
	validating, plateau    bool
}

func (d *deliveryEvidence) data(now Time, off, n, w uint64) {
	if w == 0 || off <= d.cut {
		return
	}
	n = min(n, off-d.cut)
	if d.window != w {
		d.at, d.bytes, d.window = now, 0, w
	}
	d.bytes += n
	if d.bytes < w {
		return
	}
	el := now.Sub(d.at)
	count := d.bytes
	d.bytes = 0
	d.at = now
	if el <= 0 {
		return
	}
	rate := float64(count) * 1e9 / float64(el)
	if d.validating || d.plateau {
		d.validating = false
		d.plateau = rate <= max(d.trial, d.best)
		if !d.plateau {
			d.best = rate
		}
	}
	d.reference = rate
}

func (t *tuner) grew(w uint64, trial bool, now Time) {
	d := &t.delivery
	if trial {
		d.trial, d.validating = d.reference, true
	}
	d.at = now
	d.reference, d.window, d.bytes, d.cut = 0, w, 0, t.advertised
	t.fresh = false
	t.exhaustions = 0
	t.barrier = t.generation
}

func (t *tuner) proposal(base Duration, r float64, w uint64) float64 {
	if !t.fresh || t.n-t.crossed >= len(t.rates) {
		return 0
	}
	t.fresh = false
	d := &t.delivery
	if d.validating || d.plateau || d.reference == 0 {
		return 0
	}
	loop := t.duration
	for i, sample := range t.loopSeen {
		if t.loopSeenMask&(1<<i) != 0 {
			loop = min(loop, sample)
		}
	}
	if loop <= base {
		return 0
	}
	inFlight := r * float64(loop) / 1e9
	step := updateThreshold(w)
	if inFlight >= float64(w-step) {
		return tuneK * inFlight
	}
	if t.exhaustions >= 2 && t.n-t.firstInterval < len(t.rates) && t.delivered-t.firstBytes >= w-step {
		return float64(w + step)
	}
	return 0
}

func (s *Session) releaseTuner(t **tuner) {
	if *t != nil {
		releaseObservations(s, &(*t).pend)
		*t = nil
	}
}

func (t *tuner) invalidate() {
	t.fresh = false
	t.exhaustions = 0
	t.barrier = t.generation
	t.loopSeenMask = 0
}

func (s *Session) cancelProposal() {
	s.tn.proposal = 0
	if s.tn.asking {
		s.tn.obsolete = true
	}
}

func (s *Session) pathChange() {
	s.tn.path++
	s.cancelProposal()
}

// Invalidate idle scopes lazily. Even a pressure transition that ended
// between two owner turns invalidates the old credit generation.
func (s *Session) refreshEvidence(t *tuner) {
	var seq uint64
	if b := s.cfg.Budget; b != nil {
		seq = b.sequence.Load()
	}
	if t.path == s.tn.path && t.pressure == seq {
		return
	}
	if t == s.conn.tune {
		s.cancelProposal()
	}
	t.invalidate()
	releaseObservations(s, &t.pend)
	t.trial = false
	t.pressure = seq
	if t.path != s.tn.path {
		t.path = s.tn.path
		t.delivery = deliveryEvidence{}
		t.rates = [4]float64{}
		t.started = false
		t.rttSeenMask = 0
	}
}
