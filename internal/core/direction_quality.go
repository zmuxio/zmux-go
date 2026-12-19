package core

import "github.com/zmuxio/zmux-go/internal/wire"

// LoadEvidence describes the constraints observed during a delivery window.
type LoadEvidence uint8

const (
	LoadUnknown LoadEvidence = iota
	LoadApplicationLimited
	LoadCreditLimited
	LoadLocallyLimited
	LoadBacklogged
)

// MeasuredDelivery is one delivery window, independent of any scheduler
// estimate: Bytes is the increase of the pipe's cumulative acknowledgement
// point between two acknowledgements. Start and End place the window on the
// local clock at the peer's receipt of the acknowledged bytes, the ACK Delay
// removed; Interval is its duration, on the peer's clock when both
// acknowledgements carry ACK Time, and BytesPerSecond is Bytes over
// Interval. A window spans at least one whole round trip and the peer's
// maximum ACK delay, at most 1 s, and never an idle gap or a stall of a
// multipath send direction. A single pipe has no stall signal: a pause of
// its carrier, such as the carrier's own loss recovery, stays within the
// window and lowers its rate.
type MeasuredDelivery struct {
	Start, End     Time
	Interval       Duration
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

func (s *Session) deliveryTopology() uint64 {
	if s.mp != nil {
		return s.mp.stateGen
	}
	return 0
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
		if p.out != nil {
			p.out.snd.delivery.discard()
		}
		if m.Delivery.Interval <= 0 {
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

// deliveryWindow accumulates the cumulative acknowledgement point of an
// outbound pipe into delivery windows. A window opens at one advance of the
// point and closes at a later one, after a whole round trip of R_p's count
// and at least the peer's maximum ACK delay, or at the first advance near
// the 1 s bound when the round trip is longer. The closing advance opens
// the next window, so consecutive windows share their boundary. An idle
// pipe, a change of topology or direction generation, a multipath pipe
// that is not active, a withdrawal and a window past the bound discard the
// open window: a window never spans a gap or a multipath stall.
type deliveryWindow struct {
	// due: the first advance at or after it is examined; R_p's round end
	// is examined as well. 0 while no window is open.
	due    Time
	start  Time   // receipt of the opening advance, local clock
	opened Time   // arrival of the opening advance
	peer   uint64 // receipt of the opening advance in the peer's clock (µs), when timed
	cum    uint64 // the cumulative point at the opening advance
	// round: R_p's round count the window must pass, the round of a
	// window opened at a round end and the next one otherwise, so that a
	// whole round trip lies within it.
	round uint64
	// The direction's state at the opening advance.
	topology, generation uint64
	// limits gathers the limits of the batches acknowledged since the
	// opening advance.
	limits  deliveryLimits
	carried bool // one of them carried stream data
	open    bool
	timed   bool
	chained bool // opened at the close of the previous window
}

// deliveryLimits are what keeps a batch's bytes from proving a backlog: an
// application-limited moment or a block by peer credit in flight when it was
// sent, or stream data whose share of the pipe is not proven.
type deliveryLimits uint8

const (
	limitBubble deliveryLimits = 1 << iota
	limitRestricted
	limitCredit
)

func (w *deliveryWindow) discard() { *w = deliveryWindow{} }

// deliveryWindowMax is the longest delivery window: the longest interval
// a PIPE_QUALITY entry carries.
const deliveryWindowMax = wire.MaxQualityIntervalUS * Microsecond

// sendGeneration is the generation of p's send direction health.
func (p *Pipe) sendGeneration() uint64 {
	if p.mp != nil {
		return p.mp.health.send.generation
	}
	return 0
}

// deliveryAdvance examines an advance of p's cumulative acknowledgement
// point for its delivery window; roundEnd: the advance ended a round trip
// of R_p. The hot path calls it only at R_p's round end and when the
// window's due time has passed.
func (a *ackState) deliveryAdvance(p *Pipe, e wire.AckEntry, now Time, roundEnd bool) {
	s := a.s
	ps := &p.out.snd
	w := &ps.delivery
	// A window neither opens nor closes outside ACTIVE: one open when the
	// pipe turned suspect spans the stall, and the advance that recovers the
	// pipe is examined before the recovery.
	if p.mp != nil && p.mp.out != OutActive {
		w.discard()
		return
	}
	// The receipt of the acknowledged bytes: the arrival less the entry's
	// ACK Delay (at most the peer's maximum), and with ACK Time the peer's
	// own clock, free of the acknowledgement's return trip.
	at := now.Add(-minD(MulD(int64(e.Delay), Microsecond), a.peerDelay))
	peer, timed := a.ackTime-e.Delay, a.timed && a.ackTime >= e.Delay
	// The floor keeps a window clear of the peer's acknowledgement
	// batching; it leaves room for a delayed acknowledgement within the
	// bound. A window whose round trip outlasts the bound closes at the
	// first advance past the room the floor leaves.
	floor := minD(a.peerDelay, deliveryWindowMax/2)
	limit := deliveryWindowMax - floor
	if !w.open {
		s.openDelivery(p, at, now, limit, peer, timed, roundEnd, false)
		return
	}
	// The duration is measured on the peer's clock when both advances carry
	// it; the local receipt times only place the window, so consecutive
	// windows stay contiguous on the local clock.
	d := at.Sub(w.start)
	if timed && w.timed && peer > w.peer {
		d = MulD(int64(peer-w.peer), Microsecond)
	}
	if d > deliveryWindowMax || w.topology != s.deliveryTopology() || w.generation != p.sendGeneration() {
		s.openDelivery(p, at, now, limit, peer, timed, roundEnd, false)
		return
	}
	round := ps.re.round > w.round
	if d >= max(floor, Microsecond) && (round || d >= limit) {
		bytes := ps.cum - w.cum
		s.publishDelivery(p, MeasuredDelivery{Start: w.start, End: at, Interval: d, Bytes: bytes,
			BytesPerSecond: float64(bytes) * 1e9 / float64(d), Load: s.deliveryLoad(p, w.limits, w.carried)}, now.Add(rateWindow), w.chained)
		s.openDelivery(p, at, now, limit, peer, timed, roundEnd, true)
		return
	}
	if round {
		w.due = now.Add(max(floor-d, 0))
	} else {
		w.due = w.opened.Add(limit)
	}
}

// openDelivery opens p's window at an advance received at, arriving now;
// limit is when, without a round trip, the window closes.
func (s *Session) openDelivery(p *Pipe, at, now Time, limit Duration, peer uint64, timed, roundEnd, chained bool) {
	ps := &p.out.snd
	round := ps.re.round
	if !roundEnd {
		round++
	}
	ps.delivery = deliveryWindow{due: now.Add(limit), start: at, opened: now, peer: peer, cum: ps.cum, round: round,
		topology: s.deliveryTopology(), generation: p.sendGeneration(), open: true, timed: timed, chained: chained}
}

// deliveryLoad classifies a closing window: peer credit and local limits
// blocking at its end, else Backlogged when it acknowledges stream data
// (carried) and no batch it acknowledges was limited, CreditLimited when one
// was sent behind a credit block, and ApplicationLimited when one was sent
// in a bubble and nothing waits now.
func (s *Session) deliveryLoad(p *Pipe, limits deliveryLimits, carried bool) LoadEvidence {
	switch {
	case s.connCreditHolds():
		return LoadCreditLimited
	case p.sh != nil || p.out.snd.re.lo > 0 || s.paced(p):
		return LoadLocallyLimited
	case limits == 0 && carried:
		return LoadBacklogged
	case limits&limitCredit != 0:
		return LoadCreditLimited
	case limits&limitBubble != 0 && s.unsent == 0:
		return LoadApplicationLimited
	default:
		return LoadUnknown
	}
}

// publishDelivery publishes a closed window to the peer report, the
// direction's measurement and the candidate cache; chained: it starts where
// the previous published window of p ended.
func (s *Session) publishDelivery(p *Pipe, observation MeasuredDelivery, expires Time, chained bool) {
	if s.feat.PeerQuality {
		s.queueQuality(p, observation, s.qualityCounters(p, observation), chained)
	}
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
	if observation.Load == LoadBacklogged {
		capacity = observation.BytesPerSecond
	}
	var valid Duration
	if expires != 0 {
		valid = expires.Sub(observation.End)
	}
	s.observedQuality(p, QualityObservation{At: observation.End, Rate: capacity, ValidFor: valid})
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
