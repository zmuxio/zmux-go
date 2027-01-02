package zmux

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/core"
)

// ErrStaleDecision indicates that a quality observation can no longer authorize retirement.
var ErrStaleDecision = errors.New("zmux: stale_decision")

// StaleReferenceError tells which reference of a target or an eligibility
// update no longer supports it. The others may be valid: drop or renew this
// one and try again. It matches ErrStaleDecision with errors.Is.
type StaleReferenceError struct {
	// The reference, equal to the one given.
	Reference QualityReference
	// Where it was given, such as "Replace[0].Observations[2]".
	Field string
}

func (e *StaleReferenceError) Error() string { return ErrStaleDecision.Error() + ": " + e.Field }

// Unwrap returns ErrStaleDecision.
func (e *StaleReferenceError) Unwrap() error { return ErrStaleDecision }

func staleObservation(intent, i int, ref QualityReference) error {
	return &StaleReferenceError{ref, fmt.Sprintf("Replace[%d].Observations[%d]", intent, i)}
}

// QualityReference identifies the measurement behind a Reading. It can support
// a ReplaceIntent or CandidateQualification. Reading.Reference returns it.
//
// It stays valid until Until, and newer measurements or a new SessionTarget or
// SessionPolicy do not change that. It ends earlier if the facts it stands for
// are gone:
//   - the measurement was withdrawn, or its connection started counting anew;
//   - the network under the pipe changed (Conn.NetworkChanged, a migration);
//   - the pipe ended, or its direction stopped working and came back;
//   - for the sending direction, zmux's own advice about the path changed
//     (PipeDiagnostics.PathAdvice), for example because the trouble is over;
//   - another SessionControl took the session over.
//
// A change of authorization leaves it valid: a reference is evidence of quality
// and admits no pipe. Whether the new path may be used is checked separately
// when a pipe is replaced.
type QualityReference struct {
	binding *evidenceBinding
	// version and detail identify the measurement within its field: the
	// withdrawal count, and the lane, the reporting pipe or the generation of
	// the counters.
	version, detail uint64
	until           time.Time
	field           core.MeasurementField
}

// Until returns when the reference expires at the latest, which can be after
// Reading.Until. It is the zero Time for the zero reference.
func (r QualityReference) Until() time.Time { return r.until }

// evidenceBinding is what the readings of one direction of a pipe have in
// common as evidence. It never changes: a pipe driver replaces its binding
// when the content does, so snapshots share it.
type evidenceBinding struct {
	control                  *byte
	binding                  uint64 // of the session controller
	generation, health, path uint64 // of the advice, the direction and the network path
	member                   MemberID
	pipe                     PipeID
	carrier                  CarrierID
	direction                Directions
}

// pipeEvidence are the bindings of a pipe's readings, nil without a controller
// or a member to decide about.
type pipeEvidence struct {
	send, receive *evidenceBinding
	quality       core.SendQuality
}

func (c *Conn) pipeEvidenceLocked(pd *pipeDrv, x *core.PipeSnapshot) (e pipeEvidence) {
	sc := c.control
	if sc == nil || pd == nil || x.Member == 0 {
		return e
	}
	h, ok := c.s.PipeHealth(x.ID)
	if !ok {
		return e
	}
	b := evidenceBinding{control: sc.identity, binding: sc.view.BindingGeneration, path: x.Changes,
		member: MemberID(x.Member), pipe: PipeID(x.ID)}
	if x.HasIn {
		b.direction, b.health = Receive, h.Receive.Generation
		e.receive = pd.receiveEvidence.share(&b)
	}
	if x.HasOut && x.Evidence {
		e.quality = c.s.DirectionQuality(x.ID)
		b.direction, b.health, b.generation = Send, h.Send.Generation, e.quality.Generation
		if pd.sampler != nil {
			b.carrier = CarrierID(carrierstats.Cached(pd.sampler).ID)
		}
		e.send = pd.sendEvidence.share(&b)
	}
	return e
}

// sharedBinding is the latest binding of a direction.
type sharedBinding struct{ b *evidenceBinding }

func (s *sharedBinding) share(b *evidenceBinding) *evidenceBinding {
	if s.b == nil || *s.b != *b {
		s.b = new(*b)
	}
	return s.b
}

// qualityWindowLocked is how long loss and peer reports stay valid.
func (c *Conn) qualityWindowLocked() time.Duration {
	if c.control != nil {
		return c.control.ctl.cache.config().performanceWindow
	}
	return time.Minute
}

func (sc *SessionControl) checkQualityLocked(t SessionTarget, accept bool) error {
	c := sc.c
	now := c.clk.source().Now()
	var v CapacitySnapshot
	if !accept && len(t.Replace) != 0 {
		v = c.capacityLocked()
	}
	for n, intent := range t.Replace {
		if !accept && sc.intentSatisfiedLocked(intent, v) {
			continue // its outcome is settled: its evidence no longer matters
		}
		for i, ref := range intent.Observations {
			if ref.binding == nil || !slices.Contains(intent.Members, ref.binding.member) ||
				!sc.validQualityReferenceLocked(ref, now) {
				return staleObservation(n, i, ref)
			}
		}
	}
	return nil
}

// validQualityReferenceLocked is shared by retirement and candidate qualification.
func (sc *SessionControl) validQualityReferenceLocked(ref QualityReference, now time.Time) bool {
	c, b := sc.c, ref.binding
	if b == nil || b.control != sc.identity || b.binding != sc.view.BindingGeneration ||
		MemberID(c.s.MemberOf(uint64(b.pipe))) != b.member || !now.Before(ref.until) {
		return false
	}
	h, ok := c.s.PipeHealth(uint64(b.pipe))
	if !ok || c.s.PathChanges(uint64(b.pipe)) != b.path {
		return false
	}
	if b.direction == Send {
		m := c.s.DirectionQuality(uint64(b.pipe))
		if h.Send.Generation != b.health || m.Generation != b.generation {
			return false
		}
		if ref.field == core.PhysicalLossEvidence {
			pd := c.pipes.get(uint64(b.pipe))
			return pd != nil && pd.sampler != nil && ref.matchesLoss(carrierstats.Cached(pd.sampler))
		}
		return ref.available(m)
	}
	if h.Receive.Generation != b.health {
		return false
	}
	switch ref.field {
	case core.PhysicalLossEvidence:
		_, ok := c.s.PipeHealth(ref.detail)
		return ok
	case core.QueueDelayEvidence:
		generation, ok := c.s.ReceiveTimingGeneration(uint64(b.pipe), ref.detail)
		return ok && generation == ref.version
	default:
		return true
	}
}

func (r QualityReference) matchesLoss(obs carrierstats.Observation) bool {
	return CarrierID(obs.ID) == r.binding.carrier && obs.Generation == r.detail &&
		obs.Known && obs.Interval > 0 && obs.LossVersion == r.version
}

func (r QualityReference) available(m core.SendQuality) bool {
	switch r.field {
	case core.CurrentRTTEvidence:
		return m.HasRTT && m.RTTVersion == r.version
	case core.MinimumRTTEvidence:
		return m.HasMinimum && m.MinimumVersion == r.version
	case core.DeliveryEvidence, core.LoadEvidenceField:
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
