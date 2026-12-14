package core

// LoadEvidence describes the constraints observed during an ACK delivery interval.
type LoadEvidence uint8

const (
	LoadUnknown LoadEvidence = iota
	LoadApplicationLimited
	LoadCreditLimited
	LoadLocallyLimited
	LoadBacklogged
)

// MeasuredDelivery is an ACK interval, independent of any scheduler estimate.
type MeasuredDelivery struct {
	Start, End     Time
	Bytes          uint64
	BytesPerSecond float64
	Load           LoadEvidence
}

type QualityObservation struct {
	Member   MemberID
	RTT      Duration
	HasRTT   bool
	At       Time
	Rate     float64
	ValidFor Duration
}

type MeasuredQuality struct {
	Generation                                  uint64
	RTTVersion, MinimumVersion, DeliveryVersion uint64
	RTT, Minimum                                Duration
	RTTAt, MinimumAt, RTTExpiry, MinimumExpiry  Time
	Delivery                                    MeasuredDelivery
	DeliveryExpiry                              Time
	Advisory                                    PathQualityReason
	HasRTT, HasMinimum                          bool
}

// A byte already queued and within credit at the start, and still unsent
// at the end, proves continuous backlog. Keep offsets, never a stream lease.
type backlogWitness struct {
	at                                Time
	stream, end, connCredit, topology uint64
	eligible                          bool
}

// A fixed affinity binding gives the stream unrestricted share on its
// attachment. Moving bindings and explicit scheduling shares are unproven.
func (s *Session) unrestrictedDeliveryStream(p *Pipe, st *Stream) bool {
	policy := s.policyOf(st)
	if len(s.pipes) == 1 {
		return policy != PolicyCustom
	}
	if p == nil || p.mp == nil || !p.mp.peerAttached(p.id) || policy != PolicyAffinity || st.snd.mps == nil {
		return false
	}
	b := st.snd.mps.bind
	return b.set && !b.moving && b.pipe == p.id
}

func (s *Session) deliveryUnrestricted(p *Pipe) bool {
	return p.sh == nil && p.out.snd.re.lo == 0 && !s.paced(p) &&
		(p.mp == nil || p.mp.peerAttached(p.id) && maySend(p, false))
}

func (s *Session) deliveryShareAvailable(p *Pipe) bool {
	if len(s.pipes) == 1 {
		return true
	}
	class, ok := s.usableClass()
	return ok && s.classUsable(class, p)
}

func (s *Session) deliveryTopology() uint64 {
	if s.mp != nil {
		return s.mp.stateGen
	}
	return 0
}

func (s *Session) rememberBacklog(p *Pipe) {
	w := backlogWitness{at: s.now, topology: s.deliveryTopology(), connCredit: s.conn.sendMax}
	if s.deliveryUnrestricted(p) && s.deliveryShareAvailable(p) && s.conn.sent < w.connCredit {
		for it := s.sched.iter(); ; {
			st := it.next()
			if st == nil {
				break
			}
			end := min(st.snd.sendEnd(), st.snd.maxData)
			if st.idSet && !st.snd.reset && end > st.snd.sent && s.unrestrictedDeliveryStream(p, st) {
				w.stream, w.end, w.eligible = st.id, end, true
				break
			}
		}
	}
	ps := &p.out.snd
	if ps.witness == nil {
		if !w.eligible {
			return
		}
		ps.witness = new(backlogWitness)
	}
	*ps.witness = w
}

func (s *Session) invalidateDeliveryBinding(id uint64) {
	if p := s.pipe(id); p != nil && p.out != nil {
		if w := p.out.snd.witness; w != nil {
			*w = backlogWitness{}
		}
	}
}

func (s *Session) deliveryLoad(p *Pipe, start Time, bytes uint64, bubble bool) LoadEvidence {
	if s.conn.sent >= s.conn.sendMax && s.unsent != 0 {
		return LoadCreditLimited
	}
	if p.sh != nil || p.out.snd.re.lo > 0 || s.paced(p) {
		return LoadLocallyLimited
	}
	ps := &p.out.snd
	unrestricted := ps.cum-min(ps.cum, bytes) >= ps.deliveryRestrictedThrough
	w := ps.witness
	if unrestricted && w != nil && w.eligible && w.at <= start && w.topology == s.deliveryTopology() && s.deliveryUnrestricted(p) && s.deliveryShareAvailable(p) && s.conn.sent < w.connCredit {
		if st := s.streams[w.stream]; st != nil && !st.snd.reset && max(st.snd.sent, st.snd.q.base) < w.end && st.snd.sendEnd() >= w.end && s.unrestrictedDeliveryStream(p, st) {
			return LoadBacklogged
		}
	}
	if bubble && s.unsent == 0 {
		return LoadApplicationLimited
	}
	return LoadUnknown
}

func (s *Session) DirectionQuality(id uint64) MeasuredQuality {
	var m MeasuredQuality
	p := s.pipe(id)
	if p == nil || p.out == nil || p.pathQuality() == nil {
		return m
	}
	q := p.mp.quality
	m = q.measured
	m.Generation, m.Advisory = q.generation, q.advice
	return m
}

// MeasurementField distinguishes the evidence used to authorize a change.
type MeasurementField uint8

const (
	DirectionEvidence MeasurementField = iota
	CurrentRTTEvidence
	MinimumRTTEvidence
	DeliveryEvidence
	LoadEvidenceField
	PhysicalLossEvidence
	QueueDelayEvidence
)

// SetDirectionObserver installs the host driver's internal publication hook.
// It runs synchronously under the session owner and does no I/O.
func (s *Session) SetDirectionObserver(observe func(pipe uint64, dir Directions, field MeasurementField, lane uint64, measured *MeasuredQuality)) {
	s.directionObserver = observe
	clear(s.observedPeerLoss)
	if observe != nil {
		for _, p := range s.pipes {
			if p.in != nil && p.in.quality != nil {
				s.rememberPeerLoss(p.in.quality.loss)
			}
		}
	}
}

func (s *Session) publishDirection(p *Pipe, dir Directions, field MeasurementField, lane uint64) {
	if s.canPublishDirection() {
		s.directionObserver(p.id, dir, field, lane, nil)
	}
}

func (s *Session) canPublishDirection() bool {
	return s.directionObserver != nil && !s.carrierEarlyIn && s.state >= StateActive && s.state < StateClosing
}

// Plain sessions and single-pipe sessions without path advice still have an
// ACK estimator. Project its samples without enabling placement estimation.
func (s *Session) publishUntrackedRTT(p *Pipe, r *rttEst, now Time, newMinimum bool) {
	if !s.canPublishDirection() {
		return
	}
	m := MeasuredQuality{RTT: r.smoothed, HasRTT: true, HasMinimum: true, RTTAt: now, RTTExpiry: now.Add(s.cfg.RTTEvidenceValidity),
		Minimum: r.min, MinimumAt: r.minAt, MinimumExpiry: r.minAt.Add(s.cfg.MinRTTEvidenceValidity)}
	s.directionObserver(p.id, DirectionSend, CurrentRTTEvidence, 0, &m)
	if newMinimum {
		s.directionObserver(p.id, DirectionSend, MinimumRTTEvidence, 0, &m)
	}
}

// WithdrawMeasurement invalidates all outstanding observations of the field.
// A skipped or empty sample does not withdraw earlier observations.
func (s *Session) WithdrawMeasurement(id uint64, field MeasurementField) {
	p := s.pipe(id)
	if p == nil || p.pathQuality() == nil {
		return
	}
	m := &p.mp.quality.measured
	switch field {
	case CurrentRTTEvidence:
		if !m.HasRTT {
			return
		}
		m.HasRTT = false
		m.RTTVersion++
	case MinimumRTTEvidence:
		if !m.HasMinimum {
			return
		}
		m.HasMinimum = false
		m.MinimumVersion++
	case DeliveryEvidence:
		if m.Delivery.End <= m.Delivery.Start {
			return
		}
		m.Delivery = MeasuredDelivery{}
		m.DeliveryVersion++
	default:
		return
	}
	s.NotifyCapacity()
}

// RecordProtocolRTT publishes a same-direction protocol estimate at its source time.
func (s *Session) RecordProtocolRTT(id uint64, rtt Duration, at, expires Time) {
	p := s.pipe(id)
	if p == nil || p.pathQuality() == nil {
		return
	}
	m := &p.mp.quality.measured
	if rtt < 0 {
		return
	}
	m.RTT, m.RTTAt, m.RTTExpiry, m.HasRTT = rtt, at, expires, true
	s.publishDirection(p, DirectionSend, CurrentRTTEvidence, 0)
	var valid Duration
	if expires != 0 {
		valid = expires.Sub(at)
	}
	s.observedQuality(p, QualityObservation{RTT: rtt, HasRTT: true, At: at, ValidFor: valid})
}

func (s *Session) RecordMinimumRTT(id uint64, rtt Duration, at, expires Time) {
	p := s.pipe(id)
	if p == nil || p.pathQuality() == nil {
		return
	}
	m := &p.mp.quality.measured
	if rtt < 0 {
		return
	}
	changed := !m.HasMinimum || m.Minimum != rtt || m.MinimumAt != at
	m.Minimum, m.MinimumAt, m.MinimumExpiry, m.HasMinimum = rtt, at, expires, true
	if changed {
		s.publishDirection(p, DirectionSend, MinimumRTTEvidence, 0)
	}
	s.NotifyCapacity()
}

// RecordDelivery records the raw ACK interval. Only proven unrestricted demand
// supplies a rate estimate to the candidate cache.
func (s *Session) RecordDelivery(id uint64, start, end Time, bytes uint64, expires Time, bubble bool) {
	p := s.pipe(id)
	if p == nil || p.out == nil || end <= start {
		return
	}
	rate := float64(bytes) * 1e9 / float64(end.Sub(start))
	load := s.deliveryLoad(p, start, bytes, bubble)
	observation := MeasuredDelivery{Start: start, End: end, Bytes: bytes, BytesPerSecond: rate, Load: load}
	if s.feat.PeerQuality {
		s.queueQuality(p, observation, s.qualityCounters(p, observation))
	}
	s.rememberBacklog(p)
	q := p.pathQuality()
	if q == nil {
		if s.canPublishDirection() {
			s.directionObserver(p.id, DirectionSend, DeliveryEvidence, 0, &MeasuredQuality{Delivery: observation, DeliveryExpiry: expires})
		}
		return
	}
	q.measured.Delivery = observation
	q.measured.DeliveryExpiry = expires
	s.publishDirection(p, DirectionSend, DeliveryEvidence, 0)
	capacity := 0.0
	if load == LoadBacklogged {
		capacity = rate
	}
	var valid Duration
	if expires != 0 {
		valid = expires.Sub(end)
	}
	s.observedQuality(p, QualityObservation{At: end, Rate: capacity, ValidFor: valid})
}

func (s *Session) observedQuality(p *Pipe, ob QualityObservation) {
	if s.feedbackQueues == nil || p.member == nil {
		return
	}
	s.NotifyCapacity()
	if ob.HasRTT || ob.Rate > 0 {
		ob.Member = p.member.ID
		s.qualityUpdates = append(s.qualityUpdates, ob)
	}
}

func (s *Session) TakeQualityUpdates() []QualityObservation {
	if s.feedbackQueues == nil {
		return nil
	}
	updates := s.qualityUpdates
	s.qualityUpdates = nil
	return updates
}
