package core

// Quality events: a pipe's smoothed RTT or delivery rate
// leaving a band around the last reported values, and the session's
// outbound capacity crossing a floor. Off until set, evaluated in O(1)
// where the estimates change, at most one event per pipe per MinInterval
// (the latest values winning).

// QualityBand is the band of PipeQualityChanged.
type QualityBand struct {
	RTT         Duration // +- this around the last reported smoothed RTT; 0: off
	RateRatio   float64  // [last / r, last x r]; 0: off
	MinInterval Duration // at most one event per pipe per interval (default 1 s; <0: none)
}

// CapacityFloor is the floor of CapacityBelow / CapacityRestored.
type CapacityFloor struct {
	Rate      float64 // bytes/s
	RateRatio float64 // restored at Rate x RateRatio (default 1.25)
}

// pipeQuality is a pipe's band state.
type pipeQuality struct {
	band   *QualityBand // nil: the session's default
	timer  Deadline[*Pipe]
	rtt    Duration
	rate   float64
	lastAt Time
	has    bool // a first report exists
}

type sessQuality struct {
	band     *QualityBand
	floor    *CapacityFloor
	below    bool
	floorSet bool
}

// SetQualityBand sets the band of one pipe, or (pipe < 0) the default of
// the session's pipes; a nil band returns the pipe to the session's
// default, or the session's to none.
func (s *Session) SetQualityBand(pipe int64, b *QualityBand) error {
	if b != nil {
		c := *b // kept as set: the default MinInterval applies where it is read
		b = &c
	}
	if pipe < 0 {
		s.q.band = b
		return nil
	}
	p := s.pipe(uint64(pipe))
	if p == nil || p.out == nil {
		return ErrInvalid
	}
	if p.out.q == nil {
		if b == nil {
			return nil
		}
		p.out.q = new(pipeQuality)
	}
	p.out.q.band = b
	return nil
}

// DefaultQualityBand returns the default band of the session's pipes, nil
// when none is set.
func (s *Session) DefaultQualityBand() *QualityBand { return s.q.band }

// SetCapacityFloor sets the capacity floor; it reports at once when the
// capacity is below it.
func (s *Session) SetCapacityFloor(f CapacityFloor) {
	if f.Rate == 0 {
		s.q.floor, s.q.below, s.q.floorSet = nil, false, false
		return
	}
	s.q.floor, s.q.below, s.q.floorSet = &f, false, true
	s.checkCapacityFloor()
}

// recovery is the ratio the capacity must regain, the default when unset.
func (f *CapacityFloor) recovery() float64 {
	if f.RateRatio <= 0 {
		return DefaultRecoveryRatio
	}
	return f.RateRatio
}

// CapacityFloor returns the floor set, nil when none is.
func (s *Session) CapacityFloor() *CapacityFloor { return s.q.floor }

// qualitySample judges p's estimates after they changed.
func (s *Session) qualitySample(p *Pipe) {
	if p.out == nil {
		return
	}
	q := p.out.q
	b := s.q.band
	if q != nil && q.band != nil {
		b = q.band
	}
	if b != nil {
		rtt, rate, ok := s.pipeEstimates(p)
		if ok {
			if q == nil {
				q = new(pipeQuality)
				p.out.q = q
			}
			switch {
			case !q.has:
				q.has, q.rtt, q.rate, q.lastAt = true, rtt, rate, s.now
			case outOfBand(b, q, rtt, rate):
				mi := b.MinInterval // zero: the default; negative: none
				if mi == 0 {
					mi = DefaultMinInterval
				}
				if mi > 0 && s.now < q.lastAt.Add(mi) {
					q.timer.Value = p
					s.qualityTimers.Set(&q.timer, q.lastAt.Add(mi))
				} else {
					s.reportQuality(p, rtt, rate)
				}
			}
		}
	}
	if s.q.floorSet {
		s.checkCapacityFloor()
	}
}

func outOfBand(b *QualityBand, q *pipeQuality, rtt Duration, rate float64) bool {
	if b.RTT > 0 && (rtt > q.rtt+b.RTT || rtt+b.RTT < q.rtt) {
		return true
	}
	return b.RateRatio > 0 && q.rate > 0 && (rate > q.rate*b.RateRatio || rate*b.RateRatio < q.rate)
}

func (s *Session) pipeEstimates(p *Pipe) (Duration, float64, bool) {
	r := p.rtt()
	if !r.has {
		return 0, 0, false
	}
	return r.smoothed, p.out.snd.re.value(), true
}

func (s *Session) reportQuality(p *Pipe, rtt Duration, rate float64) {
	q := p.out.q
	q.rtt, q.rate, q.lastAt = rtt, rate, s.now
	s.qualityTimers.Cancel(&q.timer)
	s.emit(Event{Kind: EvPipeQuality, Pipe: p.id, RTT: rtt, Rate: rate})
}

// expireQuality emits the reports held back by MinInterval.
func (s *Session) expireQuality(now Time) {
	for d := s.qualityTimers.PopDue(now); d != nil; d = s.qualityTimers.PopDue(now) {
		if p := d.Value; p.out != nil && !p.out.failed {
			if rtt, rate, ok := s.pipeEstimates(p); ok {
				s.reportQuality(p, rtt, rate)
			}
		}
	}
}

// checkCapacityFloor compares the measured rates of the usable,
// non-standby outbound pipes with the floor.
func (s *Session) checkCapacityFloor() {
	f := s.q.floor
	if f == nil {
		return
	}
	var sum float64
	c, _ := s.usableClass()
	for _, p := range s.pipes {
		if p.out == nil || !p.out.snd.re.hasSample {
			continue
		}
		if p.mp != nil {
			if _, sb := p.mp.effPrio(); sb || !s.pipeUsable(p, c.probOK) {
				continue
			}
		}
		sum += p.out.snd.re.value()
	}
	switch {
	case !s.q.below && sum < f.Rate:
		s.q.below = true
		s.emit(Event{Kind: EvCapacityBelow, Rate: sum})
	case s.q.below && sum >= f.Rate*f.recovery():
		s.q.below = false
		s.emit(Event{Kind: EvCapacityRestored, Rate: sum})
	}
}

// capacityChanged rechecks the original aggregation after a usable-set change.
func (s *Session) capacityChanged() {
	if s.q.floorSet {
		s.checkCapacityFloor()
	}
}

// PipeHasOut reports whether pipe id has an outbound direction; ok is false
// for a pipe that is gone.
func (s *Session) PipeHasOut(id uint64) (hasOut, ok bool) {
	p := s.pipe(id)
	if p == nil || p.mp != nil && p.mp.retired {
		return false, false
	}
	return p.out != nil, true
}
