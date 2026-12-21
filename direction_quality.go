package zmux

import (
	"errors"
	"slices"
	"time"

	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/core"
)

// ErrStaleDecision indicates that a quality observation can no longer authorize retirement.
var ErrStaleDecision = errors.New("zmux: stale_decision")

// LoadEvidence identifies an interval-wide constraint on delivery.
type LoadEvidence core.LoadEvidence

// Load classifications for a delivery window.
const (
	LoadUnknown            = LoadEvidence(core.LoadUnknown)
	LoadApplicationLimited = LoadEvidence(core.LoadApplicationLimited)
	LoadCreditLimited      = LoadEvidence(core.LoadCreditLimited)
	LoadLocallyLimited     = LoadEvidence(core.LoadLocallyLimited)
	LoadBacklogged         = LoadEvidence(core.LoadBacklogged)
)

// QualityReference identifies the binding, direction, generation and validity
// of an observation. It can support a ReplaceIntent or CandidateQualification.
type QualityReference struct {
	version                                                    uint64
	carrier                                                    CarrierID
	counterGeneration                                          uint64
	bindingID                                                  *byte
	member                                                     MemberID
	pipe                                                       PipeID
	binding, target, policy, authorization, generation, health uint64
	observed, until                                            time.Time
	lane, lossPipe                                             uint64
	source                                                     QualitySource
	field                                                      core.MeasurementField
	direction                                                  Directions
}

// A field version changes on explicit withdrawal. New samples retain the
// version so each earlier observation keeps its own validity interval.
func (r QualityReference) withField(f core.MeasurementField, v uint64) QualityReference {
	r.field, r.version = f, v
	return r
}

// QualitySource identifies who observed the evidence.
type QualitySource uint8

// Local and peer origins for directional quality evidence.
const (
	QualityLocal QualitySource = iota
	QualityPeer
)

// Source reports the origin of the referenced evidence.
func (r QualityReference) Source() QualitySource { return r.source }

// QualityMeasurement contains an observed value over its original interval
// and validity. At is the end of the interval on the local clock. Interval
// is its duration, which for delivery evidence may be timed on the peer's
// clock: At less Interval need not be where the interval began on the local
// clock, nor the previous observation's At.
type QualityMeasurement[T any] struct {
	Value          T
	At, ValidUntil time.Time
	Interval       time.Duration
	Reference      QualityReference
	Source         QualitySource
}

// DirectionQuality contains only evidence attributable to this local direction.
type DirectionQuality struct {
	Health          DirectionHealth
	Generation      uint64
	RTT, MinimumRTT *QualityMeasurement[time.Duration]
	QueueDelay      *QualityMeasurement[time.Duration]
	// Delivery is ACK-delivered bytes per second over Interval: one
	// delivery window for Send, the windows a peer report merged for Receive.
	// With ACK Time the sender times Interval on the peer's clock, which
	// leaves out the acknowledgements' return trip; consecutive Send windows
	// adjoin on the local clock, so At less Interval may differ from the
	// previous window's At by the return trip's variation.
	Delivery        *QualityMeasurement[float64]
	DeliveredBytes  uint64
	LoadMeasurement *QualityMeasurement[LoadEvidence]
	// PhysicalLoss has its own interval and expiry, independent of Delivery.
	PhysicalLoss  *CarrierLoss
	LossReference QualityReference
	Reference     QualityReference
	Advisory      PipePathQualityReason
	Load          LoadEvidence
}

// AttachmentQuality projects the present directions of one member attachment.
type AttachmentQuality struct {
	Pipe          PipeID
	Send, Receive *DirectionQuality
}

func qualityMeasurement[T any](ref QualityReference, value T, at, until time.Time, interval time.Duration) *QualityMeasurement[T] {
	ref.observed, ref.until = at, until
	return &QualityMeasurement[T]{Value: value, At: at, ValidUntil: until, Interval: interval, Reference: ref, Source: ref.source}
}

type directionLossView struct {
	local  map[CarrierID]*CarrierLoss
	peer   map[core.LossScope]core.PeerPhysicalLoss
	shared map[core.LossScope]*CarrierLoss
}

func (c *Conn) attachmentQualityLocked(member MemberID, pipe PipeID, physical *directionLossView) AttachmentQuality {
	out := AttachmentQuality{Pipe: pipe}
	h, ok := c.s.PipeHealth(uint64(pipe))
	if !ok {
		return out
	}
	ref := c.qualityReferenceLocked(member, pipe)
	now, window := c.s.Now(), c.qualityWindowLocked()
	if h.Receive.State != core.HealthAbsent {
		receive := ref
		receive.direction, receive.health = Receive, h.Receive.Generation
		out.Receive = c.receiveQualityLocked(receive, h.Receive, now, window, physical)
	}
	if h.Send.State == core.HealthAbsent {
		return out
	}
	m := c.s.DirectionQuality(uint64(pipe))
	ref.direction, ref.generation, ref.health = Send, m.Generation, h.Send.Generation
	d := &DirectionQuality{Health: c.clk.directionHealth(h.Send), Generation: m.Generation, Reference: ref, Advisory: PipePathQualityReason(m.Advisory)}
	c.projectSendQuality(d, ref, m, now, window, core.DirectionEvidence)
	if pd := c.pipes.get(uint64(pipe)); pd != nil && pd.sampler != nil {
		obs := carrierstats.Cached(pd.sampler)
		loss, seen := physical.local[CarrierID(obs.ID)]
		if !seen {
			loss = physicalLoss(obs, window, c.clk.wall(now))
			physical.local[CarrierID(obs.ID)] = loss
		}
		d.PhysicalLoss = loss
		if loss != nil {
			d.LossReference = localLossReference(ref, loss)
		}
	}
	out.Send = d
	return out
}

func (c *Conn) receiveQualityLocked(ref QualityReference, health core.DirectionHealth, now core.Time, window time.Duration, physical *directionLossView) *DirectionQuality {
	d := &DirectionQuality{Health: c.clk.directionHealth(health), Generation: health.Generation, Reference: ref}
	q := c.s.ReceiveDirectionQuality(uint64(ref.pipe))
	c.projectReceiveQuality(d, ref, q, now, window, core.DirectionEvidence)
	if loss := physical.peer[q.LossScope]; loss.Sequence != 0 && now < loss.End.Add(core.Duration(window)) {
		if physical.shared == nil {
			physical.shared = make(map[core.LossScope]*CarrierLoss)
		}
		d.PhysicalLoss = physical.shared[q.LossScope]
		if d.PhysicalLoss == nil {
			d.PhysicalLoss = c.peerCarrierLoss(loss, window)
			physical.shared[q.LossScope] = d.PhysicalLoss
		}
		d.LossReference = peerLossReference(ref, loss, d.PhysicalLoss)
	}
	return d
}

func (c *Conn) qualityReferenceLocked(member MemberID, pipe PipeID) QualityReference {
	policy := c.s.SessionPolicy()
	ref := QualityReference{member: member, pipe: pipe, policy: policy.Revision, authorization: c.s.AuthGeneration()}
	if sc := c.control; sc != nil {
		ref.bindingID = sc.identity
		ref.binding, ref.target = sc.view.BindingGeneration, sc.target.Revision
	}
	return ref
}

func (c *Conn) qualityWindowLocked() time.Duration {
	if c.control != nil {
		return c.control.ctl.cache.config().performanceWindow
	}
	return time.Minute
}

// DirectionEvidence selects the full snapshot. Other fields select the
// measurement that was published, so unrelated evidence stays in the snapshot.
func projectsField(selected, field core.MeasurementField) bool {
	return selected == core.DirectionEvidence || selected == field
}

func (c *Conn) projectSendQuality(d *DirectionQuality, ref QualityReference, m core.MeasuredQuality, now core.Time, window time.Duration, field core.MeasurementField) {
	expiry := func(at, end core.Time) core.Time {
		if end == 0 {
			return at.Add(core.Duration(window))
		}
		return end
	}
	m.RTTExpiry = expiry(m.RTTAt, m.RTTExpiry)
	m.MinimumExpiry = expiry(m.MinimumAt, m.MinimumExpiry)
	m.DeliveryExpiry = expiry(m.Delivery.End, m.DeliveryExpiry)
	if projectsField(field, core.CurrentRTTEvidence) && m.HasRTT && now < m.RTTExpiry {
		d.RTT = qualityMeasurement(ref.withField(core.CurrentRTTEvidence, m.RTTVersion), time.Duration(m.RTT), c.clk.wall(m.RTTAt), c.clk.wall(m.RTTExpiry), 0)
	}
	if projectsField(field, core.MinimumRTTEvidence) && m.HasMinimum && now < m.MinimumExpiry {
		d.MinimumRTT = qualityMeasurement(ref.withField(core.MinimumRTTEvidence, m.MinimumVersion), time.Duration(m.Minimum), c.clk.wall(m.MinimumAt), c.clk.wall(m.MinimumExpiry), 0)
	}
	if projectsField(field, core.DeliveryEvidence) && m.Delivery.Interval > 0 && now < m.DeliveryExpiry {
		d.Load, d.DeliveredBytes = LoadEvidence(m.Delivery.Load), m.Delivery.Bytes
		d.Delivery = qualityMeasurement(ref.withField(core.DeliveryEvidence, m.DeliveryVersion), m.Delivery.BytesPerSecond, c.clk.wall(m.Delivery.End), c.clk.wall(m.DeliveryExpiry), time.Duration(m.Delivery.Interval))
		d.LoadMeasurement = qualityMeasurement(ref.withField(core.DeliveryEvidence, m.DeliveryVersion), d.Load, d.Delivery.At, d.Delivery.ValidUntil, d.Delivery.Interval)
	}
}

func (c *Conn) projectReceiveQuality(d *DirectionQuality, ref QualityReference, q core.ReceiveQuality, now core.Time, window time.Duration, field core.MeasurementField) {
	if expiry := q.RTTAt.Add(c.s.Config().RTTEvidenceValidity); projectsField(field, core.CurrentRTTEvidence) && q.HasRTT && now < expiry {
		d.RTT = qualityMeasurement(ref.withField(core.CurrentRTTEvidence, 0), time.Duration(q.RTT), c.clk.wall(q.RTTAt), c.clk.wall(expiry), 0)
	}
	if projectsField(field, core.QueueDelayEvidence) && q.HasQueue {
		timing := ref.withField(core.QueueDelayEvidence, q.QueueVersion)
		timing.lane = q.QueueLane
		d.QueueDelay = qualityMeasurement(timing, time.Duration(q.QueueDelay), c.clk.wall(q.QueueAt), c.clk.wall(q.QueueExpiry), 0)
	}
	peer := ref
	peer.source = QualityPeer
	if sample := q.Delivery; projectsField(field, core.DeliveryEvidence) && q.HasDelivery && now < sample.End.Add(core.Duration(window)) {
		at, until := c.clk.wall(sample.End), c.clk.wall(sample.End.Add(core.Duration(window)))
		interval := time.Duration(sample.Interval)
		d.Load, d.DeliveredBytes = LoadEvidence(sample.Load), sample.Bytes
		d.Delivery = qualityMeasurement(peer.withField(core.DeliveryEvidence, q.Sequence), sample.BytesPerSecond, at, until, interval)
		d.LoadMeasurement = qualityMeasurement(peer.withField(core.LoadEvidenceField, q.Sequence), LoadEvidence(sample.Load), at, until, interval)
	}
}

func localLossReference(ref QualityReference, loss *CarrierLoss) QualityReference {
	ref.carrier, ref.counterGeneration = loss.CarrierID, loss.Generation
	ref.version = loss.version
	ref.observed, ref.until = loss.SampledAt, loss.ValidUntil
	return ref
}

func (c *Conn) peerCarrierLoss(loss core.PeerPhysicalLoss, window time.Duration) *CarrierLoss {
	return &CarrierLoss{CarrierID: CarrierID(loss.Carrier),
		Source: CarrierSourceUnknown, EvidenceSource: QualityPeer,
		SampledAt: c.clk.wall(loss.End), ValidUntil: c.clk.wall(loss.End.Add(core.Duration(window))),
		Interval: time.Duration(loss.End.Sub(loss.Start)), Sent: loss.Sent, Lost: loss.Lost}
}

func peerLossReference(ref QualityReference, loss core.PeerPhysicalLoss, observation *CarrierLoss) QualityReference {
	ref.source = QualityPeer
	ref = ref.withField(core.PhysicalLossEvidence, loss.Sequence)
	ref.observed, ref.until = observation.SampledAt, observation.ValidUntil
	ref.lossPipe = loss.Pipe
	return ref
}

func (sc *SessionControl) checkQualityLocked(t SessionTarget, accept bool) error {
	c := sc.c
	now := c.clk.source().Now()
	var v CapacitySnapshot
	if !accept && len(t.Replace) != 0 {
		v = c.capacityLocked()
	}
	for _, intent := range t.Replace {
		if !accept && sc.intentSatisfiedLocked(intent, v) {
			continue // its outcome is settled: its evidence no longer matters
		}
		for _, ref := range intent.Observations {
			if accept && ref.target != sc.target.Revision || !slices.Contains(intent.Members, ref.member) ||
				!sc.validQualityReferenceLocked(ref, now) {
				return ErrStaleDecision
			}
		}
	}
	return nil
}

// validQualityReferenceLocked is shared by retirement and candidate qualification.
func (sc *SessionControl) validQualityReferenceLocked(ref QualityReference, now time.Time) bool {
	c := sc.c
	if ref.bindingID != sc.identity || ref.binding != sc.view.BindingGeneration ||
		MemberID(c.s.MemberOf(uint64(ref.pipe))) != ref.member || !ref.until.IsZero() && !now.Before(ref.until) {
		return false
	}
	if c.s.SessionPolicy().Revision != ref.policy || c.s.AuthGeneration() != ref.authorization {
		return false
	}
	h, ok := c.s.PipeHealth(uint64(ref.pipe))
	if !ok {
		return false
	}
	if ref.carrier != (CarrierID{}) {
		pd := c.pipes.get(uint64(ref.pipe))
		if pd == nil || pd.sampler == nil || !ref.matchesLoss(carrierstats.Cached(pd.sampler)) {
			return false
		}
	}
	switch ref.direction {
	case Send:
		m := c.s.DirectionQuality(uint64(ref.pipe))
		return h.Send.Generation == ref.health && m.Generation == ref.generation && ref.available(m)
	case Receive:
		if h.Receive.Generation != ref.health {
			return false
		}
		switch ref.field {
		case core.PhysicalLossEvidence:
			_, ok := c.s.PipeHealth(ref.lossPipe)
			return ok
		case core.QueueDelayEvidence:
			generation, ok := c.s.ReceiveTimingGeneration(uint64(ref.pipe), ref.lane)
			return ok && generation == ref.version
		default:
			return true
		}
	default:
		return false
	}
}

func (r QualityReference) matchesLoss(obs carrierstats.Observation) bool {
	return CarrierID(obs.ID) == r.carrier && obs.Generation == r.counterGeneration &&
		obs.Known && obs.Interval > 0 && obs.LossVersion == r.version
}

func (r QualityReference) available(m core.MeasuredQuality) bool {
	switch r.field {
	case core.DirectionEvidence:
		return true
	case core.CurrentRTTEvidence:
		return m.HasRTT && m.RTTVersion == r.version
	case core.MinimumRTTEvidence:
		return m.HasMinimum && m.MinimumVersion == r.version
	case core.DeliveryEvidence:
		return m.Delivery.Interval > 0 && m.DeliveryVersion == r.version
	default:
		return false
	}
}

type bindingObservation struct {
	cache       *CarrierCache
	key         CarrierCacheKey
	observation CarrierObservation
}

func (sc *SessionControl) observeMemberLocked(o core.QualityObservation) *bindingObservation {
	if f := sc.feedback[MemberID(o.Member)]; f != nil {
		return &bindingObservation{cache: sc.ctl.cache, key: f.key, observation: CarrierObservation{At: sc.c.clk.wall(o.At), RTT: time.Duration(o.RTT), HasRTT: o.HasRTT, Rate: o.Rate, ValidFor: time.Duration(o.ValidFor)}}
	}
	return nil
}

func (o *bindingObservation) record() {
	if o != nil {
		_ = o.cache.update(o.key, CachePerformance, o.observation)
	}
}

func (sc *SessionControl) observeQualityLocked() {
	for _, o := range sc.c.s.TakeQualityUpdates() {
		sc.observeMemberLocked(o).record()
	}
}

func (x LoadEvidence) String() string { return core.LoadEvidence(x).String() }
