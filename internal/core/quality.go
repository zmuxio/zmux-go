package core

import "slices"

// Quality events: a pipe has new measurements or lost them, and the session's
// outbound capacity crossed a floor. Both are evaluated in O(1) where the readings
// change, the first only while the host consumes events (EnablePathAdvice),
// with at most one event per pipe per MinInterval.

// QualityBand narrows PipeQualityChanged to changes beyond it. The zero band
// takes every new measurement.
type QualityBand struct {
	RTT         Duration // +- this around the last reported smoothed RTT; 0: not compared
	RateRatio   float64  // [last / r, last x r]; 0: not compared
	MinInterval Duration // at most one event per pipe per interval (default 1 s; <0: none)
}

// CapacityFloor is the floor of CapacityBelow / CapacityRestored.
type CapacityFloor struct {
	Rate      float64 // bytes/s
	RateRatio float64 // restored at Rate x RateRatio (default 1.25)
}

// pipeQuality is a pipe's notification state.
type pipeQuality struct {
	band   *QualityBand // nil: the session's default
	timer  Deadline[*Pipe]
	rtt    Duration // the values of the last report, 0: it had none
	rate   float64
	lastAt Time
	has    bool // a first report exists
}

type sessQuality struct {
	band       *QualityBand // of the pipes without one of their own; nil: the zero band
	floor      *CapacityFloor
	below      bool
	floorSet   bool
	subscribed bool    // noticeMeasurements last ran for a host that consumes events
	measured   []*Pipe // with new measurements since
}

// SetQualityBand sets the band of one pipe; nil returns it to the default of
// the session's pipes.
func (s *Session) SetQualityBand(pipe uint64, b *QualityBand) error {
	p := s.pipe(pipe)
	if p == nil {
		return ErrInvalid
	}
	q := p.notice()
	if *q == nil {
		if b == nil {
			return nil
		}
		*q = new(pipeQuality)
	}
	if b != nil {
		c := *b // kept as set: the default MinInterval applies where it is read
		b = &c
	}
	(*q).band = b
	return nil
}

// SetDefaultQualityBand sets the band of the pipes without one of their own.
func (s *Session) SetDefaultQualityBand(b QualityBand) { s.q.band = &b }

// DefaultQualityBand returns the default band of the session's pipes.
func (s *Session) DefaultQualityBand() QualityBand {
	if s.q.band == nil {
		return QualityBand{}
	}
	return *s.q.band
}

// notice is where the pipe keeps its notification state.
func (p *Pipe) notice() **pipeQuality {
	if p.out != nil {
		return &p.out.q
	}
	return &p.in.q
}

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

// qualitySample follows an acknowledgement on p.
func (s *Session) qualitySample(*Pipe) {
	if s.q.floorSet {
		s.checkCapacityFloor()
	}
}

// measured marks p as having a new measurement. Whatever measures a pipe calls
// it, so that nobody has to look for changes.
func (s *Session) measured(p *Pipe) {
	if s.q.subscribed && !p.noted {
		p.noted = true
		s.q.measured = append(s.q.measured, p)
	}
}

// dropNoticed asks for a report if the host was told of measurements of p that
// are gone now.
func (s *Session) dropNoticed(p *Pipe) {
	if q := *p.notice(); q != nil && q.has {
		p.cleared = true
		s.measured(p)
	}
}

// noticeMeasurements reports the pipes measured since it last ran and returns
// whether there are events to read. It runs once the host has read the events
// of a critical section, so what measures a pipe need not know about it. An
// unsubscribed host costs nothing.
func (s *Session) noticeMeasurements() bool {
	if subscribed := s.cfg.PathAdvice && !s.isClosing(); subscribed != s.q.subscribed {
		s.subscribeQuality(subscribed)
	}
	if len(s.q.measured) == 0 {
		return false
	}
	for i, p := range s.q.measured {
		s.q.measured[i], p.noted = nil, false
		if p.retired() {
			continue
		}
		q := *p.notice()
		if q == nil {
			q = new(pipeQuality)
			*p.notice() = q
		}
		s.measurementUpdated(p, q)
	}
	s.q.measured = s.q.measured[:0]
	return len(s.events) != 0
}

// subscribeQuality starts or ends the reports. A new subscriber has missed
// what there is, so it gets one report of every pipe with a measurement.
func (s *Session) subscribeQuality(on bool) {
	s.q.subscribed = on
	for _, p := range s.pipes {
		p.noted, p.cleared = false, false
		if q := *p.notice(); q != nil {
			s.qualityTimers.Cancel(&q.timer)
			q.has = false
		}
		if on && !p.retired() && s.hasMeasurement(p) {
			s.measured(p)
		}
	}
	if !on {
		s.q.measured = nil
	}
}

func (s *Session) hasMeasurement(p *Pipe) bool {
	if p.rtt().has || p.lossKnown || s.pingCounts(p) {
		return true
	}
	if p.out != nil && p.out.delivered.Interval > 0 {
		return true
	}
	if p.in == nil {
		return false
	}
	return p.in.arrival.interval > 0 || p.in.quality != nil && p.in.quality.known || s.peerLoss(p).Sequence != 0 ||
		slices.ContainsFunc(p.in.lanes, func(il *inLane) bool { return il.timing != nil && il.timing.compared })
}

// LossMeasured notes that the host's driver has a new loss reading of pipe id.
func (s *Session) LossMeasured(id uint64) {
	if p := s.pipe(id); p != nil {
		p.lossKnown = true
		s.measured(p)
	}
}

// measurementUpdated reports new measurements of p, now or once MinInterval
// allows, if the band in force lets them through.
func (s *Session) measurementUpdated(p *Pipe, q *pipeQuality) {
	if p.cleared {
		// What was reported is gone. That is told at once, and the next
		// measurement is a first one again.
		p.cleared, q.has = false, false
		s.qualityTimers.Cancel(&q.timer)
		s.emit(Event{Kind: EvPipeQuality, Pipe: p.id})
		return
	}
	if q.timer.index != 0 { // one is due
		return
	}
	b := q.band
	if b == nil {
		b = s.q.band
	}
	if b == nil {
		b = new(QualityBand)
	}
	if q.has && !s.beyondBand(b, p, q) {
		return
	}
	mi := b.MinInterval // zero: the default; negative: none
	if mi == 0 {
		mi = DefaultMinInterval
	}
	if q.has && mi > 0 && s.now < q.lastAt.Add(mi) {
		q.timer.Value = p
		s.qualityTimers.Set(&q.timer, q.lastAt.Add(mi))
		return
	}
	s.reportQuality(p, q)
}

func (s *Session) beyondBand(b *QualityBand, p *Pipe, q *pipeQuality) bool {
	if b.RTT == 0 && b.RateRatio == 0 {
		return true
	}
	rtt, rate := s.noticedValues(p)
	if b.RTT > 0 && rtt != 0 && (q.rtt == 0 || rtt > q.rtt+b.RTT || rtt+b.RTT < q.rtt) {
		return true
	}
	return b.RateRatio > 0 && rate > 0 && (q.rate == 0 || rate > q.rate*b.RateRatio || rate*b.RateRatio < q.rate)
}

// noticedValues are the values a band compares, 0 for one without.
func (s *Session) noticedValues(p *Pipe) (rtt Duration, rate float64) {
	if p.out != nil {
		if r := s.smoothedRTT(p); r.Current(s.now) {
			rtt = r.Value
		}
		if r := p.path().capacity(); r.Current(s.now) {
			rate = r.Value
		}
	}
	return rtt, rate
}

func (s *Session) reportQuality(p *Pipe, q *pipeQuality) {
	q.rtt, q.rate = s.noticedValues(p)
	q.lastAt, q.has = s.now, true
	s.emit(Event{Kind: EvPipeQuality, Pipe: p.id})
}

// expireQuality emits the reports held back by MinInterval.
func (s *Session) expireQuality(now Time) {
	for d := s.qualityTimers.PopDue(now); d != nil; d = s.qualityTimers.PopDue(now) {
		if p := d.Value; s.cfg.PathAdvice && !p.retired() {
			s.reportQuality(p, *p.notice())
		}
	}
}

// checkCapacityFloor compares the measured rates of the usable,
// non-standby outbound pipes with the floor. Only data being sent shows a
// shortage: an idle pipe without a current rate does not count, and while data
// shows no more than a lower bound of a pipe, the sum can only meet the floor.
// The rate of a pipe is the measured capacity of its path, or what the path
// delivered while nothing else held the data back.
func (s *Session) checkCapacityFloor() {
	f := s.q.floor
	if f == nil {
		return
	}
	var sum float64
	usable, measured, unknown := false, false, false
	c, _ := s.usableClass()
	for _, p := range s.pipes {
		if p.out == nil {
			continue
		}
		if p.mp != nil {
			if _, sb := p.mp.effPrio(); sb || !s.classUsable(c, p) {
				continue
			}
		}
		usable = true
		r := s.serviceOf(p, s.now)
		switch {
		case r.known:
			measured = true
			sum += r.rate
		case p.out.delivered.Load == LoadBacklogged && s.now < p.out.deliveredUntil:
			// A carrier that tells its backlog need not be probed for a slope.
			measured = true
			sum += p.out.delivered.BytesPerSecond
		case p.sendsData(s.now) || r.low > 0 && r.at <= p.out.carriedAt:
			unknown = true
			sum += r.low
		}
	}
	switch {
	case !s.q.below && sum < f.Rate:
		// An established session without a usable pipe has no capacity, which
		// nothing has to measure.
		if short := usable && measured && !unknown && s.sendsData() || !usable && s.Established() && (s.unsent > 0 || s.sendsData()); !short {
			return
		}
		s.q.below = true
		s.emit(Event{Kind: EvCapacityBelow, Rate: sum})
	case s.q.below && sum >= f.Rate*f.recovery():
		s.q.below = false
		s.emit(Event{Kind: EvCapacityRestored, Rate: sum})
	}
}

// sendsData reports whether a pipe has stream data under way.
func (s *Session) sendsData() bool {
	return slices.ContainsFunc(s.pipes, func(p *Pipe) bool { return p.out != nil && p.sendsData(s.now) })
}

// sendsData reports whether p has stream data under way, the data whose
// acknowledgement is being handled included.
func (p *Pipe) sendsData(now Time) bool {
	if p.out.carriedAt > 0 && p.out.carriedAt == now {
		return true
	}
	ps := &p.out.snd
	for i := range ps.samples.n {
		if ps.samples.at(i).stream {
			return true
		}
	}
	return false
}

// capacityChanged rechecks the original aggregation after a usable-set change.
func (s *Session) capacityChanged() {
	s.pickChanged()
	if s.q.floorSet {
		s.checkCapacityFloor()
	}
}
