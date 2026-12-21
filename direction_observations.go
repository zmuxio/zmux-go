package zmux

import (
	"errors"
	"math"
	"net"
	"time"

	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/core"
)

// ErrDirectionCursor indicates a cursor that does not belong to this connection's observation log.
var ErrDirectionCursor = errors.New("zmux: invalid direction observation cursor")

// DirectionCursor is a position between observations in one connection's log.
// Copy it to read the log independently. Obtain the initial cursor by enabling the log.
type DirectionCursor struct {
	log *byte
	pos uint64
}

// DirectionObservation is one publication of directional evidence. Delivery
// and Load describe the same delivery window: for Send, the bytes the peer
// acknowledged between two acknowledgements that enclose a whole round trip
// or lie at least 1 s apart, never closer than the peer's maximum ACK delay,
// timed by the peer's receipt (the ACK Delay removed); for a peer report, the windows the peer
// merged since its previous report. Timing and physical loss
// are independent publications. Source is relative to this connection, and
// Direction is always the local data direction. CarrierID identifies the
// attachment's carrier, or the measured lane's carrier for QueueDelay.
// It is zero when the physical identity is unavailable. Lane is the inbound
// lane number for QueueDelay, where zero is the attachment's primary lane.
// Peer publications use admitted
// reports after negotiation and exclude carrier early data.
//
// PeerSequence identifies a peer report within the session. Send and locally
// measured Receive observations leave it zero. Peer reports can skip sequence
// numbers for a pipe. PhysicalLoss covers one physical sender, potentially
// shared by several pipes, and must not be added to a snapshot of the same
// counters or treated as loss attributable to the publishing pipe. Its
// SampledAt and Interval are its own, independent of any delivery window. For
// local loss they are the carrier sampler's: a send ACK publication may
// discover a new cached native delta, whose CarrierLoss identifies its counter
// source and generation. For a peer report they span the peer's samples since
// its previous loss report for the carrier.
type DirectionObservation struct {
	RTT, MinimumRTT, QueueDelay *QualityMeasurement[time.Duration]
	Delivery                    *QualityMeasurement[float64]
	Load                        *QualityMeasurement[LoadEvidence]
	PhysicalLoss                *CarrierLoss
	LossReference               QualityReference
	CarrierID                   CarrierID
	MemberID                    MemberID
	PipeID                      PipeID
	Lane                        uint64
	PeerSequence                uint64
	DeliveredBytes              uint64
	Direction                   Directions
	Source                      QualitySource
}

// DirectionObservationRead describes a read into the supplied destination.
// Count is the number written. Skipped counts overwritten publications before
// the returned records. Cursor resumes immediately after the records, or at
// the first retained publication if none fit and Skipped is nonzero.
// Changed closes when more data is available or the connection ends.
type DirectionObservationRead struct {
	Cursor  DirectionCursor
	Changed <-chan struct{}
	Skipped uint64
	Count   int
}

type directionObservationLog struct {
	id     *byte
	ring   []DirectionObservation
	watch  chan struct{}
	next   uint64
	length uint64
	opened core.Time
}

func (l *directionObservationLog) notify() {
	if l.watch != nil {
		close(l.watch)
		l.watch = nil
	}
}

func (l *directionObservationLog) append(o DirectionObservation) {
	if l.next == math.MaxUint64 {
		return // Keep cursor positions monotonic even at exhaustion.
	}
	size := uint64(len(l.ring))
	l.ring[l.next%size] = o
	l.next++
	l.length = min(l.length+1, size)
	l.notify()
}

func (l *directionObservationLog) read(cursor DirectionCursor, dst []DirectionObservation, closed bool) DirectionObservationRead {
	first := max(cursor.pos, l.next-l.length)
	n := min(uint64(len(dst)), l.next-first)
	for i := range n {
		dst[i] = l.ring[(first+i)%uint64(len(l.ring))].copy()
	}
	result := DirectionObservationRead{Count: int(n), Skipped: first - cursor.pos, Cursor: DirectionCursor{l.id, first + n}}
	if first+n < l.next || closed || l.next == math.MaxUint64 {
		result.Changed = closedChan
	} else {
		if l.watch == nil {
			l.watch = make(chan struct{})
		}
		result.Changed = l.watch
	}
	return result
}

func (o DirectionObservation) copy() DirectionObservation {
	o.RTT = copyMeasurement(o.RTT)
	o.MinimumRTT = copyMeasurement(o.MinimumRTT)
	o.QueueDelay = copyMeasurement(o.QueueDelay)
	o.Delivery = copyMeasurement(o.Delivery)
	o.Load = copyMeasurement(o.Load)
	o.PhysicalLoss = copyMeasurement(o.PhysicalLoss)
	return o
}

func copyMeasurement[T any](p *T) *T {
	if p == nil {
		return nil
	}
	return new(*p)
}

// EnableDirectionObservations starts retaining at most capacity publications.
// It returns a cursor at the tail and a watch, with no replay of pre-enable
// evidence. Repeated calls with the same capacity return another tail cursor.
// A different capacity returns ErrInvalidConfig. The caller chooses the
// retention bound, which is fixed for the connection's lifetime.
func (view Observation) EnableDirectionObservations(capacity int) (out DirectionObservationRead, err error) {
	c := view.c
	if !c.ok() {
		return out, net.ErrClosed
	}
	if capacity <= 0 {
		return out, ErrInvalidConfig
	}
	fault := c.drive(func() bool {
		if c.directionLog == nil {
			if c.s.State() >= core.StateClosing {
				err = net.ErrClosed
				return false
			}
			c.directionLog = &directionObservationLog{id: new(byte), ring: make([]DirectionObservation, capacity), opened: c.clk.now()}
			for _, pd := range c.pipes.all {
				c.seedCarrierLossLocked(pd)
			}
			c.s.SetDirectionObserver(c.recordDirectionObservationLocked)
		}
		l := c.directionLog
		if len(l.ring) != capacity {
			err = ErrInvalidConfig
			return false
		}
		out = l.read(DirectionCursor{l.id, l.next}, nil, c.closing)
		return false
	})
	if fault != nil {
		err = fault
	}
	return out, err
}

// ReadDirectionObservations writes up to len(dst) publications in owner order.
// It accepts an empty destination, including for acquiring a watch. A cursor
// can be read repeatedly and by independent readers. Retained observations
// can be read after connection closure, including expired evidence.
func (view Observation) ReadDirectionObservations(cursor DirectionCursor, dst []DirectionObservation) (out DirectionObservationRead, err error) {
	c := view.c
	if !c.ok() {
		return out, net.ErrClosed
	}
	c.peek(func() {
		l := c.directionLog
		if l == nil || cursor.log != l.id || cursor.pos > l.next {
			err = ErrDirectionCursor
			return
		}
		out = l.read(cursor, dst, c.closing)
	})
	return out, err
}

func (c *Conn) recordDirectionObservationLocked(id uint64, dir core.Directions, field core.MeasurementField, lane uint64, measured *core.MeasuredQuality) {
	direction := Directions(dir)
	h, ok := c.s.PipeHealth(id)
	if !ok {
		return
	}
	pd := c.pipes.get(id)
	member, pipe := c.s.MemberOf(id), PipeID(id)
	ref := c.qualityReferenceLocked(MemberID(member), pipe)
	ref.direction = direction
	now, window := c.s.Now(), c.qualityWindowLocked()
	var d DirectionQuality
	o := DirectionObservation{Direction: direction, MemberID: MemberID(member), PipeID: pipe, Source: QualityLocal}
	switch direction {
	case Send:
		if h.Send.State == core.HealthAbsent {
			return
		}
		if pd != nil {
			o.CarrierID = pd.sendCarrier
		}
		m := c.s.DirectionQuality(id)
		if measured != nil {
			m = *measured
		}
		if field == core.MinimumRTTEvidence && m.MinimumAt < c.directionLog.opened {
			return
		}
		ref.generation, ref.health = m.Generation, h.Send.Generation
		c.projectSendQuality(&d, ref, m, now, window, field)
	case Receive:
		if h.Receive.State == core.HealthAbsent {
			return
		}
		ref.health = h.Receive.Generation
		if pd != nil {
			o.CarrierID = pd.recvCarrier
		}
		switch field {
		case core.QueueDelayEvidence:
			q := c.s.ReceiveQueueQuality(id, lane)
			o.Lane, o.CarrierID = lane, CarrierID(q.Carrier)
			c.projectReceiveQuality(&d, ref, q, now, window, field)
		case core.PhysicalLossEvidence:
			loss := c.s.ReportedCarrierLoss(id)
			if loss.Sequence != 0 && now < loss.End.Add(core.Duration(window)) {
				o.Source, o.PeerSequence, o.CarrierID = QualityPeer, loss.Sequence, CarrierID(loss.Carrier)
				d.PhysicalLoss = c.peerCarrierLoss(loss, window)
				d.LossReference = peerLossReference(ref, loss, d.PhysicalLoss)
			}
		default:
			q := c.s.ReceiveDirectionQuality(id)
			if CarrierID(q.Carrier) != (CarrierID{}) {
				o.CarrierID = CarrierID(q.Carrier)
			}
			if field == core.DeliveryEvidence {
				o.Source, o.PeerSequence = QualityPeer, q.Sequence
			}
			c.projectReceiveQuality(&d, ref, q, now, window, field)
		}
	default:
		return
	}
	if d.RTT != nil || d.MinimumRTT != nil || d.QueueDelay != nil || d.Delivery != nil || d.PhysicalLoss != nil {
		o.RTT, o.MinimumRTT, o.QueueDelay = d.RTT, d.MinimumRTT, d.QueueDelay
		o.Delivery, o.DeliveredBytes, o.Load = d.Delivery, d.DeliveredBytes, d.LoadMeasurement
		o.PhysicalLoss, o.LossReference = d.PhysicalLoss, d.LossReference
		c.directionLog.append(o)
	}
	if direction == Send && field == core.DeliveryEvidence && pd != nil && pd.lossCursor != nil {
		c.recordCachedCarrierLossLocked(pd, ref, o.CarrierID, now, window)
	}
}

// Initialize a live carrier's cursor at the current cached publication. An
// attachment sharing the sampler inherits the cursor across sibling pipes.
func (c *Conn) seedCarrierLossLocked(pd *pipeDrv) {
	if pd.sampler == nil || pd.lossCursor != nil {
		return
	}
	for _, other := range c.pipes.all {
		if other.sampler == pd.sampler && other.lossCursor != nil {
			pd.lossCursor = other.lossCursor
			return
		}
	}
	pd.lossCursor = new(carrierstats.Cached(pd.sampler).At)
}

// Native counters are snapshots sampled by the existing carrier statistics
// path. An ACK publication can discover a newer snapshot, but the delta
// documents the sampler's interval, independently of the delivery window.
func (c *Conn) recordCachedCarrierLossLocked(pd *pipeDrv, ref QualityReference, carrier CarrierID, now core.Time, window time.Duration) {
	sample := carrierstats.Cached(pd.sampler)
	if !sample.At.After(*pd.lossCursor) {
		return
	}
	*pd.lossCursor = sample.At
	if loss := physicalLoss(sample, window, c.clk.wall(now)); loss != nil {
		if carrier == (CarrierID{}) {
			carrier = loss.CarrierID
		}
		c.directionLog.append(DirectionObservation{
			Direction: Send, Source: QualityLocal, MemberID: ref.member, PipeID: ref.pipe, CarrierID: carrier,
			PhysicalLoss: loss, LossReference: localLossReference(ref, loss),
		})
	}
}
