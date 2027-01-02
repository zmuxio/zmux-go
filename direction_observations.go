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

// DirectionObservation is one entry of the log of measurements. An entry has
// the readings of one publication; the others are empty.
type DirectionObservation struct {
	// PipeRTT.Smoothed, PipeRTT.Base and PipeReceive.ExtraDelay.
	RTT, BaseRTT, ExtraDelay Reading[time.Duration]
	// PipeSend.Throughput, or for Receive what the peer measured
	// (PipeReceive.PeerThroughput).
	Throughput Reading[uint64]
	// The exact count behind Throughput.
	DeliveredBytes uint64
	// PipeSend.Limit or PipeReceive.PeerLimit, of the time of Throughput.
	Limit Reading[SendLimit]
	// PipeSend.Loss or PipeReceive.Loss. Pipes that share a connection log
	// its loss once.
	Loss Reading[Loss]
	// The connection, for ExtraDelay that of the lane. The zero value if it is
	// not known.
	CarrierID CarrierID
	// The member the pipe belongs to. 0 if it belongs to none.
	MemberID MemberID
	// The pipe.
	PipeID PipeID
	// PipeStats.Generation at the time of the entry.
	Generation uint64
	// The lane ExtraDelay was measured on.
	Lane uint64
	// The number of the peer's report, 0 for a local entry. Numbers can be
	// missing.
	PeerSequence uint64
	// The direction of the data, seen from this endpoint.
	Direction Directions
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
		dst[i] = l.ring[(first+i)%uint64(len(l.ring))]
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
		return out, configError("capacity=%d: use at least 1", capacity)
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

func (c *Conn) recordDirectionObservationLocked(id uint64, dir core.Directions, field core.MeasurementField, lane uint64) {
	v := pipeView{c: c, now: c.clk.now(), window: c.qualityWindowLocked()}
	x := &v.x
	if !c.s.PipeReadings(id, v.now, x) {
		return
	}
	pd := c.pipes.get(id)
	e := c.pipeEvidenceLocked(pd, x)
	o := DirectionObservation{Direction: Directions(dir), MemberID: MemberID(x.Member), PipeID: PipeID(id), Generation: x.Changes}
	switch {
	case o.Direction == Send && x.HasOut:
		if pd != nil {
			o.CarrierID = pd.sendCarrierLocked()
		}
		switch field {
		case core.CurrentRTTEvidence:
			o.RTT = v.rtt(e).Smoothed
		case core.MinimumRTTEvidence:
			if x.BaseRTT.At >= c.directionLog.opened {
				o.BaseRTT = v.rtt(e).Base
			}
		case core.DeliveryEvidence:
			o.Throughput, o.Limit, o.DeliveredBytes = v.sendThroughput(e), v.sendLimit(e), x.DeliveredBytes
		case core.DirectionEvidence, core.LoadEvidenceField, core.PhysicalLossEvidence, core.QueueDelayEvidence:
		}
	case o.Direction == Receive && x.HasIn:
		if pd != nil {
			o.CarrierID = pd.recvCarrier
		}
		switch field {
		case core.DeliveryEvidence:
			o.Throughput, o.Limit = v.peerThroughput(e), v.peerLimit(e)
			o.DeliveredBytes, o.PeerSequence = x.PeerDelivery.Bytes, x.PeerSequence
		case core.PhysicalLossEvidence:
			o.Loss = v.peerLoss(e)
			o.PeerSequence, o.CarrierID = x.PeerLoss.Sequence, CarrierID(x.PeerLoss.Carrier)
		case core.QueueDelayEvidence:
			o.Lane, o.ExtraDelay = lane, v.arrivalQueue(c.s.LaneQueue(id, lane, v.now), e)
			if carrier := CarrierID(c.s.LaneCarrier(id, lane)); carrier != (CarrierID{}) {
				o.CarrierID = carrier
			}
		case core.DirectionEvidence, core.CurrentRTTEvidence, core.MinimumRTTEvidence, core.LoadEvidenceField:
		}
	default:
		return
	}
	if o.RTT.current || o.BaseRTT.current || o.ExtraDelay.current || o.Throughput.current || o.Loss.current {
		c.directionLog.append(o)
	}
	if o.Direction == Send && field == core.DeliveryEvidence && pd != nil && pd.lossCursor != nil {
		c.recordCachedCarrierLossLocked(&v, pd, e)
	}
}

// Siblings share a cursor on native time. A session clock can stand still
// across distinct samples.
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
	pd.lossCursor = new(carrierstats.Cached(pd.sampler.Native()).At)
}

// The sampler reads the native counters in its own time. The loss documents the
// sampler's interval, independently of the delivery window.
func (c *Conn) recordCachedCarrierLossLocked(v *pipeView, pd *pipeDrv, e pipeEvidence) {
	sample := carrierstats.Cached(pd.sampler.Native())
	if !sample.At.After(*pd.lossCursor) {
		return
	}
	*pd.lossCursor = sample.At
	carrier := pd.sendCarrierLocked()
	if loss := v.carrierLoss(carrier, pd.sampler.Project(sample), e); loss.current {
		c.directionLog.append(DirectionObservation{Direction: Send, MemberID: MemberID(v.x.Member), PipeID: PipeID(v.x.ID), Generation: v.x.Changes,
			CarrierID: carrier, Loss: loss})
	}
}
