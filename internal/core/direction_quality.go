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
// Interval. A window spans at least the peer's maximum ACK delay and one
// whole round trip or 1 s, longer where acknowledgements are rare, and
// never an idle gap or a stall of a multipath send direction. A single pipe has no stall signal: a pause of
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

// SendQuality is what the send direction of a pipe offers as evidence.
type SendQuality struct {
	MeasuredQuality
	Delivery       MeasuredDelivery
	DeliveryExpiry Time
	Generation     uint64
	Advisory       PathQualityReason
}

// MeasuredQuality holds the protocol RTT readings. The versions change when
// the readings they count are withdrawn, which ends every reference to them.
type MeasuredQuality struct {
	RTTVersion, MinimumVersion, DeliveryVersion uint64
	RTT, Minimum                                Duration
	RTTAt, MinimumAt, RTTExpiry, MinimumExpiry  Time
	HasRTT, HasMinimum                          bool
}

// A fixed affinity binding gives the stream unrestricted share on its
// attachment. Explicit scheduling shares are unproven.
func (s *Session) unrestrictedDeliveryStream(p *Pipe, st *Stream) bool {
	policy := s.policyOf(st)
	if len(s.pipes) == 1 {
		return policy != PolicyCustom
	}
	if p == nil || p.mp == nil || !p.mp.peerAttached(p.id) || policy != PolicyAffinity || st.snd.mps == nil {
		return false
	}
	b := st.snd.mps.bind
	return b.set && b.pipe == p.id
}

func (s *Session) deliveryUnrestricted(p *Pipe) bool {
	return p.mp == nil || p.mp.peerAttached(p.id) && maySend(p, false)
}

func (s *Session) deliveryTopology() uint64 {
	if s.mp != nil {
		return s.mp.stateGen
	}
	return 0
}

func (s *Session) DirectionQuality(id uint64) SendQuality {
	p := s.pipe(id)
	if p == nil || p.out == nil || p.pathQuality() == nil {
		return SendQuality{}
	}
	q := p.mp.quality
	return SendQuality{MeasuredQuality: q.measured, Delivery: p.out.delivered, DeliveryExpiry: p.out.deliveredUntil,
		Generation: q.generation, Advisory: q.advice}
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
func (s *Session) SetDirectionObserver(observe func(pipe uint64, dir Directions, field MeasurementField, lane uint64)) {
	s.directionObserver, s.observing = observe, true
}

func (s *Session) publishDirection(p *Pipe, dir Directions, field MeasurementField, lane uint64) {
	if s.canPublishDirection() {
		s.directionObserver(p.id, dir, field, lane)
	}
}

func (s *Session) canPublishDirection() bool {
	return s.observing && !s.carrierEarlyIn && s.state >= StateActive && s.state < StateClosing
}

// Plain sessions and single-pipe sessions without path advice still have an
// ACK estimator. Project its samples without enabling placement estimation.
func (s *Session) publishUntrackedRTT(p *Pipe, _ *rttEst, _ Time, _ bool) {
	s.publishDirection(p, DirectionSend, CurrentRTTEvidence, 0)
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
		if p.out == nil {
			return
		}
		p.out.snd.delivery.discard()
		if p.out.delivered.Interval <= 0 {
			return
		}
		p.out.delivered = MeasuredDelivery{}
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

// RecordMinimumRTT notes that there is a minimum to refer to. Its value is the
// estimator's; baseRTT has the one the host sees.
func (s *Session) RecordMinimumRTT(id uint64, rtt Duration, at, expires Time) {
	p := s.pipe(id)
	if p == nil || p.pathQuality() == nil {
		return
	}
	m := &p.mp.quality.measured
	if rtt < 0 {
		return
	}
	m.Minimum, m.MinimumAt, m.MinimumExpiry, m.HasMinimum = rtt, at, expires, true
	s.NotifyCapacity()
}

// deliveryWindow accumulates the cumulative acknowledgement point of an
// outbound pipe into delivery windows. A window opens at one advance of the
// point and closes at a later one, after a whole round trip of R_p's count
// and at least the peer's maximum ACK delay, or at the first advance
// past 1 s when the round trip is longer. The closing advance opens the
// next window, so consecutive windows share their boundary. A pipe that ran
// empty without data to send, a change of topology or direction generation, a
// multipath pipe that is not active and a withdrawal discard the open window:
// a window never spans a gap or a multipath stall.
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
// sent, or stream data whose share of the pipe is not proven. limitLocal is a
// hold of this endpoint that data waited for while the window was open, or
// whose gap lies within it.
type deliveryLimits uint8

const (
	limitBubble deliveryLimits = 1 << iota
	limitRestricted
	limitCredit
	limitLocal
)

func (w *deliveryWindow) discard() { *w = deliveryWindow{} }

// deliveryWindowTarget is when a window closes without waiting for a whole
// round trip, and the longest span a report merges from several windows. It
// is no bound: where the cumulative point advances more rarely, the next
// advance closes the window and a report carries it whole.
const deliveryWindowTarget = Second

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
	// The floor keeps a window clear of the peer's acknowledgement batching.
	floor := max(a.peerDelay, Microsecond)
	if !w.open {
		s.openDelivery(p, at, now, peer, timed, roundEnd, false)
		return
	}
	// The duration is measured on the peer's clock when both advances carry
	// it; the local receipt times only place the window, so consecutive
	// windows stay contiguous on the local clock.
	d := at.Sub(w.start)
	if timed && w.timed && peer > w.peer {
		d = MulD(int64(peer-w.peer), Microsecond)
	}
	if w.topology != s.deliveryTopology() || w.generation != p.sendGeneration() {
		s.openDelivery(p, at, now, peer, timed, roundEnd, false)
		return
	}
	round := p.path().re.round > w.round
	if d >= floor && (round || d >= deliveryWindowTarget) {
		bytes := ps.cum - w.cum
		sample := measuredDelivery(w.start, at, d, bytes)
		sample.Load = s.deliveryLoad(w.limits, w.carried)
		// A handoff from now on closes the next window, behind what is in
		// flight.
		next := max(bytes, ps.so-ps.cum+uint64(s.cfg.SpreadChunk))
		s.publishDelivery(p, sample, now.Add(p.path().term(now, next, perSecond(bytes, d))), w.chained)
		s.openDelivery(p, at, now, peer, timed, roundEnd, true)
		return
	}
	if round {
		w.due = now.Add(max(floor-d, 0))
	} else {
		w.due = w.opened.Add(max(deliveryWindowTarget, floor))
	}
}

// openDelivery opens p's window at an advance received at, arriving now.
func (s *Session) openDelivery(p *Pipe, at, now Time, peer uint64, timed, roundEnd, chained bool) {
	ps := &p.out.snd
	round := p.path().re.round
	if !roundEnd {
		round++
	}
	ps.delivery = deliveryWindow{due: now.Add(deliveryWindowTarget), start: at, opened: now, peer: peer, cum: ps.cum, round: round,
		topology: s.deliveryTopology(), generation: p.sendGeneration(), open: true, timed: timed, chained: chained}
	if ps.cum < ps.heldUntil {
		ps.delivery.limits = limitLocal
	}
}

// deliveryLoad classifies a closing window: CreditLimited when peer credit
// blocks at its end or one of its batches was sent behind such a block,
// ApplicationLimited when one was sent in a bubble and nothing waits now,
// LocallyLimited when this endpoint held the pipe back while data waited, and
// Backlogged when it acknowledges stream data (carried) without any limit.
func (s *Session) deliveryLoad(limits deliveryLimits, carried bool) LoadEvidence {
	switch {
	case s.connCreditHolds() || limits&limitCredit != 0:
		return LoadCreditLimited
	case limits&limitBubble != 0:
		if s.unsent == 0 {
			return LoadApplicationLimited
		}
		return LoadUnknown // data waited for a part of the window
	case limits&limitLocal != 0:
		return LoadLocallyLimited
	case limits == 0 && carried:
		return LoadBacklogged
	default:
		return LoadUnknown
	}
}

// heldLocally reports whether this endpoint's limiter or shaper holds p back.
// A full carrier (pipeSend.gated) is the path's limit.
func (s *Session) heldLocally(p *Pipe, now Time) bool {
	return p.out != nil && p.out.snd.lim != nil && p.out.snd.lim.held || p.sh.holding(now)
}

// heldWithData notes that data for p waits for this endpoint's limiter or
// shaper: no window shows a rate until bytes sent after the hold arrive. A
// probe of the limiter must not end the last rate shown, which lives on until a
// window can confirm it: through the probe, the round trip that brings the gap
// back with the window it falls in, and the next window.
func (s *Session) heldWithData(p *Pipe) {
	o := p.out
	if l := o.snd.lim; l != nil && !p.sh.holding(s.now) {
		if pp := s.limParams(p); l.fills(&pp) {
			return
		}
	}
	o.snd.heldUntil = o.snd.so + 1
	o.snd.delivery.limits |= limitLocal
	last := o.delivered
	if l := o.snd.lim; l == nil || !l.probing() || last.Load != LoadBacklogged || s.now >= o.deliveredUntil {
		return
	}
	until := o.snd.lim.pr.since.Add(o.snd.lim.pr.length).Add(last.Interval).Add(p.path().term(s.now, last.Bytes, last.BytesPerSecond))
	if until <= o.deliveredUntil {
		return
	}
	o.deliveredUntil = until
	if p.pathQuality() != nil {
		s.observedQuality(p, QualityObservation{At: last.End, Rate: last.BytesPerSecond, ValidFor: until.Sub(last.End)})
	}
}

// MeasureDelivery computes delivery rate over a positive interval.
func MeasureDelivery(start, end Time, bytes uint64) MeasuredDelivery {
	return measuredDelivery(start, end, end.Sub(start), bytes)
}

func measuredDelivery(start, end Time, d Duration, bytes uint64) MeasuredDelivery {
	return MeasuredDelivery{Start: start, End: end, Interval: d, Bytes: bytes, BytesPerSecond: float64(bytes) * 1e9 / float64(d)}
}

// publishDelivery keeps a closed window as the direction's measurement and
// publishes it to the peer report; chained: it starts where the previous
// published window of p ended. The candidate cache gets what the path can
// carry: the rate of a backlogged window, or the measured capacity when this
// endpoint held data back.
func (s *Session) publishDelivery(p *Pipe, observation MeasuredDelivery, expires Time, chained bool) {
	if s.feat.PeerQuality {
		s.queueQuality(p, observation, chained)
	}
	p.out.delivered, p.out.deliveredUntil = observation, expires
	s.measured(p)
	s.publishDirection(p, DirectionSend, DeliveryEvidence, 0)
	if p.pathQuality() == nil {
		return
	}
	ob := QualityObservation{At: observation.End}
	if expires != 0 {
		ob.ValidFor = expires.Sub(observation.End)
	}
	switch observation.Load {
	case LoadBacklogged:
		ob.Rate = observation.BytesPerSecond
	case LoadLocallyLimited:
		// The window shows what this endpoint sent, not what the path takes. The
		// limiter keeps testing a capacity as long as it has held. The cache
		// cannot, and keeps it only as long as the rate of a window, or as the
		// rate that it replaces.
		if c := p.path().capacity(); c.Current(s.now) && c.At > p.out.ratedAt {
			until := min(c.Until, max(c.At.Add(ob.ValidFor), p.out.ratedUntil))
			ob = QualityObservation{At: c.At, Rate: c.Value, ValidFor: until.Sub(c.At)}
		}
	case LoadUnknown, LoadApplicationLimited, LoadCreditLimited:
	}
	s.observedQuality(p, ob)
}

func (s *Session) observedQuality(p *Pipe, ob QualityObservation) {
	if s.feedbackQueues == nil || p.member == nil {
		return
	}
	s.NotifyCapacity()
	if ob.Rate > 0 {
		p.out.ratedAt, p.out.ratedUntil = ob.At, ob.At.Add(ob.ValidFor)
	}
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
