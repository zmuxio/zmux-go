package core

// demandEpisode only exists for a queue-limited direction. A retry is
// evidence of demand, never of service. Each handoff can finance just
// one refill, even if the writer replaces it in many small calls.
type demandEpisode struct {
	start, last      Time
	handed, refilled uint64
	handoffs, filled uint64
	prediction       uint64
}

func (sp *sendPart) forgetDemand() {
	if sp.mps != nil {
		sp.mps.demand = nil
	}
}

func (s *Session) noteWrite(st *Stream, taken int) {
	if s.mp == nil {
		return
	}
	sp := &st.snd
	limited := sp.pending > 0 && s.queueRoom(st) == 0
	if sp.finWr {
		sp.forgetDemand()
		return
	}
	if sp.mps == nil && !limited {
		return
	}
	m := sp.mpState()
	d := m.demand
	if d != nil && !sp.wwait && s.now.Sub(d.last) > Millisecond {
		m.demand, d = nil, nil
	}
	if d == nil {
		if limited {
			m.demandState = demandEpisode{start: s.now, last: s.now}
			m.demand = &m.demandState
		}
		return
	}
	d.last = s.now
	add := min(uint64(taken), d.handed-d.refilled)
	if add > 0 {
		d.refilled += add
		if d.refilled == d.handed {
			d.filled = d.handoffs
		}
	}
	d.prediction = 0
	if !limited || d.filled < 2 {
		return
	}
	el := s.now.Sub(d.start)
	if el <= 0 {
		return
	}
	class, ok := s.usableClass()
	if !ok {
		return
	}
	var horizon float64
	base := s.owdBase()
	for _, p := range s.pipes {
		if s.classUsable(class, p) {
			rate := s.serviceOf(p, s.now).rate
			if rate > 0 {
				horizon = max(horizon, float64(owdFrom(p.mp, base))+1e9*float64(s.cfg.SpreadChunk)/rate)
			}
		}
	}
	d.prediction = uint64(float64(d.refilled) * (min(float64(el), horizon) / float64(el)))
}

// EndTryWrite discards the caller's remainder. Measured service can
// carry over to an immediately following attempt.
func (s *Session) EndTryWrite(st *Stream) {
	st.snd.pending = 0
}
