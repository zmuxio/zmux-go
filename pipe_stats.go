package zmux

import (
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/core"
)

// PipeStats is a snapshot of one pipe: one connection that carries the session.
// Counts start at 0 and only grow. For an average rate, take two snapshots with
// the same Generation and divide the difference of a count by the difference of
// At.
type PipeStats struct {
	// When the snapshot was taken.
	At time.Time
	// The pipe.
	PipeID PipeID
	// The member the pipe belongs to. 0 if it belongs to none.
	MemberID MemberID
	// The name given in PipeOptions.
	Label string
	// The kind of its carrier. 0 if the carrier names none.
	Carrier CarrierKind
	// The carrier's variant, if it names one.
	Variant string
	// Who protects the data on the pipe.
	RecordMode RecordMode
	// Grows by one when the connection under the pipe is replaced, when a QUIC
	// connection moves to another network, and at every NetworkChanged. Do not
	// compare counts or readings across it.
	Generation uint64
	// When the pipe was added.
	StartedAt time.Time
	// When the pipe was removed or the session ended. Zero before. From then
	// on every snapshot has the final values, and At is the same moment. A
	// failed pipe is removed once the peer knows, which can be after Pipe.Done.
	EndedAt time.Time
	// When stream or datagram traffic last passed in either direction. Zero
	// before the first. Probes and acknowledgements do not count.
	LastTrafficAt time.Time
	// This endpoint added the pipe, not the peer.
	JoinedLocally bool
	// The peer has confirmed the pipe. It stays true from then on.
	PeerAttached bool
	// Which ends put the pipe on hold. 0 when it is not on hold.
	HeldBy HoldSource
	// zmux is checking whether the pipe still works.
	Revalidating bool
	// Why the pipe failed. Nil if it did not.
	Failure error
	// Round-trip times.
	RTT PipeRTT
	// The sending direction. Its State is OutboundNone and the rest empty on a
	// pipe that only receives.
	Send PipeSend
	// The receiving direction. Its State is InboundNone and the rest empty on a
	// pipe that only sends.
	Receive PipeReceive
	// What zmux concludes about both directions from all this.
	Health PipeHealth
}

// PipeRTT is the round-trip time of a pipe: to the peer and back. It has no
// values on a pipe that only receives. A session with several pipes also
// measures the idle ones from time to time, so that they can be compared by
// Smoothed.Get. If that has no value, use Smoothed.Last with its At, or call
// Pipe.Revalidate to measure now.
type PipeRTT struct {
	// The usual round trip at present, averaged over recent ones. It contains
	// only round trips since Generation last changed.
	Smoothed Reading[time.Duration]
	// The most recent single round trip. To see whether anything was measured
	// after some moment, compare it with Latest.At.
	Latest Reading[time.Duration]
	// The round trip of the present path without queueing. Smoothed well above
	// it means that data waits somewhere on the way. It has no value if a pipe
	// has been too busy for too long to tell the path from the queue.
	Base Reading[time.Duration]
	// How much round trips differ from Smoothed.
	Variation Reading[time.Duration]
}

// PipeSend is the sending direction of a pipe.
type PipeSend struct {
	// Where the direction is in its life.
	State OutboundState
	// Both ends have set the direction up and it has not ended.
	Ready bool
	// Data already given to the pipe can still get through. It stays true while
	// a closing pipe finishes what it holds and while zmux only suspects that
	// the pipe has failed. DirectionHealth.CanCarry is stricter.
	Live bool
	// zmux may choose the pipe for more stream data. It is false, for example,
	// while the pipe is closing, on hold, or in reserve with a better pipe in
	// use.
	AcceptsNewData bool
	// The carrier takes bytes at this moment.
	Writable bool
	// zmux itself is holding data back at this moment, to keep to a rate or to
	// keep queues short. Short holds are normal.
	RateLimited bool
	// The pipe is kept in reserve.
	Standby bool
	// The pipe is new or has recovered and must prove itself before it is used
	// normally.
	OnProbation bool
	// Lower is preferred.
	Priority uint64
	// Share among pipes of equal Priority.
	Weight uint64
	// The connection the pipe sends on. Pipes with the same CarrierID share it.
	// The zero value if it is not known.
	CarrierID CarrierID
	// How many bytes per second the pipe can carry. It can only be measured
	// while there is enough data to fill the pipe, and has no value otherwise.
	Capacity Reading[uint64]
	// How many bytes per second reached the peer lately. It is low when little
	// was sent, whatever the pipe could carry: Limit tells.
	Throughput Reading[uint64]
	// What held sending back while Throughput was measured. SendLimitNoData
	// means that the application had less to send than the pipe could carry, so
	// that Throughput says nothing about Capacity. Any other value means that
	// data was waiting. It has no value if it cannot be told.
	Limit Reading[SendLimit]
	// How long newly sent data waits in the local carrier before it leaves:
	// BytesQueued at the rate of Capacity, and 0 if nothing is queued.
	QueueDelay Reading[time.Duration]
	// What the connection under the pipe lost lately.
	Loss Reading[Loss]
	// Bytes the carrier has taken and not sent yet. It has no value if the
	// carrier does not report it for every lane.
	BytesQueued Reading[uint64]
	// Bytes sent that the peer has not acknowledged. On an idle pipe a few
	// bytes can stay that need no acknowledgement. It describes the moment of
	// the snapshot only, and has no value if the peer does not acknowledge.
	BytesInFlight Reading[uint64]
	// Bytes the peer has acknowledged. It describes the moment of the snapshot
	// only, and has no value if the peer does not acknowledge.
	BytesAcked Reading[uint64]
	// When BytesAcked last grew. Zero before the first acknowledgement.
	LastAckAt time.Time
	// Everything sent on the pipe: data, framing, control and copies.
	BytesSent uint64
	// Datagram payload sent on this pipe, every copy counted. The sum over
	// pipes can exceed SessionDatagrams.BytesSent.
	DatagramBytesSent uint64
}

// PipeReceive is the receiving direction of a pipe. Loss and PeerLimit are
// known only to the sender. They have no value unless both ends turn on peer
// quality reports in the scheduling configuration.
type PipeReceive struct {
	// Where the direction is in its life.
	State InboundState
	// Both ends have set the direction up and it has not ended.
	Ready bool
	// Data already on its way can still arrive. It stays true while a closing
	// pipe finishes what it holds.
	Live bool
	// This endpoint asked the peer to keep the pipe in reserve. The peer
	// decides.
	StandbyRequested bool
	// The connection the pipe receives on. The zero value if it is not known.
	CarrierID CarrierID
	// How many bytes per second arrived lately, measured here over about one
	// second of continuous arrival. It is low when the peer sent little,
	// whatever the pipe could carry.
	Throughput Reading[uint64]
	// How much longer data now takes to arrive than at the fastest in the
	// recent past. It rises when a queue builds up on the way here.
	ExtraDelay Reading[time.Duration]
	// What the peer's connection lost lately, as the peer reported it.
	Loss Reading[Loss]
	// What held the peer's sending back, as the peer reported it.
	PeerLimit Reading[SendLimit]
	// How many bytes per second the peer says got through to here, over the
	// interval of PeerLimit. Needs peer quality reports, as Loss and PeerLimit
	// do.
	PeerThroughput Reading[uint64]
	// Everything received on the pipe.
	BytesReceived uint64
	// Datagram payload that arrived on this pipe, every copy counted, whether
	// or not the application got it.
	DatagramBytesReceived uint64
	// When the last record arrived. Zero before the first.
	LastReceivedAt time.Time
}

// Loss is what one network connection sent and lost over the interval of its
// reading. It belongs to the connection, not to the pipe: pipes that share a
// connection report the same loss with the same CarrierID, so count it once.
// Do not add up readings: they can overlap or leave gaps. For the loss over a
// longer time compare the counters of two CarrierSamples.
type Loss struct {
	// Units sent, never 0.
	Sent uint64
	// Units lost or sent again.
	Lost uint64
	// What is counted. The zero value if the peer did not say. Rates in
	// different units are not directly comparable.
	Unit LossUnit
	// The connection. The zero value if it is not known.
	CarrierID CarrierID
}

// LossUnit tells what a carrier counts.
type LossUnit uint8

const (
	// LossUnitUnknown means that the peer did not say.
	LossUnitUnknown LossUnit = iota
	// LossUnitTCPSegments counts TCP data segments; lost are those sent again.
	LossUnitTCPSegments
	// LossUnitTCPPackets counts TCP packets; lost are those sent again.
	LossUnitTCPPackets
	// LossUnitQUICPackets counts QUIC packets; lost are those declared lost.
	LossUnitQUICPackets
)

// SendLimit tells what held a sender back during a measurement.
type SendLimit uint8

const (
	// SendLimitUnknown never appears in a current reading: a sender that
	// cannot tell leaves the reading empty.
	SendLimitUnknown SendLimit = iota
	// SendLimitNoData means that its application had no more data to send.
	SendLimitNoData
	// SendLimitWindow means that it waited for the receiver to open a window.
	SendLimitWindow
	// SendLimitLocal means a limit of its own: a configured rate, or how much
	// it lets be on the way to the peer at once. It had data to send all the
	// time. A busy pipe shows this for long, so whoever looks for a slow path
	// takes it like SendLimitNone, unless a configured rate explains the speed.
	SendLimitLocal
	// SendLimitNone means none of these: it had data to send all the time.
	SendLimitNone
)

// PipeLanes lists the lanes of a pipe, in order of their numbers. A lane is one
// ordered connection or stream inside a pipe. Every pipe has lane 0 in each
// direction it has, and most have no other. Lanes that were refused or have
// closed are not listed. Round-trip time, rate and loss belong to the whole
// pipe and are in PipeStats.
type PipeLanes struct {
	// When the snapshot was taken.
	At time.Time
	// When the pipe was removed or the session ended. Zero before.
	EndedAt time.Time
	// The lanes this endpoint sends on.
	Send []SendLane
	// The lanes this endpoint receives on.
	Receive []ReceiveLane
	// Lanes of this endpoint the peer refused so far.
	Refused uint64
}

// SendLane is a lane this endpoint sends on.
type SendLane struct {
	// Its number.
	Lane uint64
	// Where it is in its life.
	State LaneState
	// It takes bytes at this moment. A lane that stays not writable while data
	// waits is stuck.
	Writable bool
	// Bytes sent on it.
	BytesSent uint64
	// Bytes the peer has acknowledged on it. It describes the moment of the
	// snapshot only, and has no value if the peer does not acknowledge.
	BytesAcked Reading[uint64]
	// Bytes the carrier has taken on it and not sent yet. It has no value if
	// the carrier does not report it.
	BytesQueued Reading[uint64]
	// Streams with data on it that the peer has not acknowledged. It has no
	// value if zmux does not track it, which it does only on pipes with more
	// than one lane.
	StreamsUnacked Reading[uint64]
}

// ReceiveLane is a lane this endpoint receives on.
type ReceiveLane struct {
	// Its number.
	Lane uint64
	// Where it is in its life.
	State LaneState
	// Bytes received on it.
	BytesReceived uint64
}

// LaneState tells where a lane is in its life.
type LaneState uint8

const (
	// LaneOpening means that it is not confirmed yet.
	LaneOpening LaneState = iota + 1
	// LaneOpen means that it is in use.
	LaneOpen
	// LaneClosing means that it is finishing what it holds.
	LaneClosing
)

// Stats returns a snapshot of the pipe. It only reads: it sends nothing and
// wakes nothing. Once the pipe has ended it returns the last values, with
// EndedAt set.
func (p *Pipe) Stats() (out PipeStats) {
	if !p.ok() {
		return out
	}
	c := p.c
	c.peek(func() {
		v := c.pipeViewLocked()
		if v.core.Pipe(p.id, &v.x) {
			v.project(&out)
		} else if f := p.end.final; f != nil {
			out = f.stats
		} else {
			at := c.forgottenAt()
			out.PipeID, out.At, out.EndedAt = PipeID(p.id), at, at
		}
	})
	return out
}

// MarshalJSON writes Failure as its message. The readings are written as
// Reading.MarshalJSON tells.
func (s PipeStats) MarshalJSON() ([]byte, error) {
	type fields PipeStats
	out := struct {
		fields
		Failure *string
	}{fields: fields(s)}
	if s.Failure != nil {
		out.Failure = new(s.Failure.Error())
	}
	return json.Marshal(out) //nolint:musttag // The keys are the field names, as in the other snapshots.
}

// pipeView projects the pipes of one moment.
type pipeView struct {
	c      *Conn
	core   core.SnapshotView
	now    core.Time
	window time.Duration
	x      core.PipeSnapshot
	// What the connections under the sending and the receiving half of the
	// pipe of x last showed.
	sent, received carrierstats.Observation
	// Set for a view of all pipes: what each connection showed, so that pipes
	// that share one agree.
	seen map[*carrierstats.Sampler]carrierstats.Observation
}

// observe reads a connection once.
func (v *pipeView) observe(s *carrierstats.Sampler) carrierstats.Observation {
	if s == nil {
		return carrierstats.Observation{}
	}
	native := s.Native()
	o, known := v.seen[native]
	if !known {
		o = carrierstats.Cached(native)
		if v.seen != nil {
			v.seen[native] = o
		}
	}
	return s.Project(o)
}

// snapshotTimeLocked is now, and the end of the session once that has come.
func (c *Conn) snapshotTimeLocked() core.Time {
	if end := c.s.EndedAt(); end != 0 {
		return end
	}
	return c.clk.now()
}

func (c *Conn) pipeViewLocked() pipeView {
	now := c.snapshotTimeLocked()
	return pipeView{c: c, core: c.s.View(now), now: now, window: c.qualityWindowLocked()}
}

func (v *pipeView) project(out *PipeStats) {
	c, x, clk, now := v.c, &v.x, v.c.clk, v.now
	pd := c.pipes.get(x.ID)
	e := c.pipeEvidenceLocked(pd, x)
	*out = PipeStats{
		At: clk.wall(now), PipeID: PipeID(x.ID), MemberID: MemberID(x.Member), Carrier: CarrierKind(x.Carrier),
		RecordMode: c.pipeModeLocked(x.ID), Generation: x.Changes, StartedAt: clk.wall(x.StartedAt), EndedAt: clk.since(x.EndedAt),
		LastTrafficAt: clk.since(x.LastTrafficAt), JoinedLocally: x.Local, PeerAttached: x.PeerAttached,
		HeldBy: HoldSource(x.HeldBy), Revalidating: x.Revalidating, Failure: x.Failure, Health: c.pipeHealth(x.Health),
	}
	var send, receive CarrierID
	v.sent, v.received = carrierstats.Observation{}, carrierstats.Observation{}
	if pd != nil {
		v.sent, v.received = v.observe(pd.sampler), v.observe(pd.receiveSampler)
		send, receive = pd.sendCarrierOf(v.sent), pd.recvCarrier
		out.Variant = pd.hc.io.Variant
		if o := pd.end.opts; o != nil {
			out.Label = o.Label
		}
	}
	if x.HasOut {
		out.RTT = v.rtt(e)
		out.Send = PipeSend{
			State: OutboundState(x.OutState), Ready: x.SendReady, Live: x.SendLive, AcceptsNewData: x.Accepts,
			Writable: x.Writable, RateLimited: x.Limited, Standby: x.Standby, OnProbation: x.Probation,
			Priority: x.Priority, Weight: x.Weight, CarrierID: send,
			Capacity:      rateReading(clk, now, x.Capacity),
			Throughput:    v.sendThroughput(e),
			Limit:         v.sendLimit(e),
			QueueDelay:    durationReading(clk, now, x.QueueDelay),
			Loss:          v.carrierLoss(send, v.sent, e),
			BytesQueued:   bytesReading(clk, now, x.Queued),
			BytesInFlight: bytesReading(clk, now, x.InFlight),
			BytesAcked:    bytesReading(clk, now, x.Acked),
			LastAckAt:     clk.since(x.AckedAt), BytesSent: x.BytesSent, DatagramBytesSent: x.DatagramsSent,
		}
	}
	if x.HasIn {
		out.Receive = PipeReceive{
			State: InboundState(x.InState), Ready: x.ReceiveReady, Live: x.ReceiveLive, StandbyRequested: x.ReceiveStandby,
			CarrierID:      receive,
			Throughput:     rateReading(clk, now, x.Arrival).evidenceOf(e.receive, core.DeliveryEvidence, 0, 0),
			ExtraDelay:     v.arrivalQueue(x.ArrivalQueue, e),
			Loss:           v.peerLoss(e),
			PeerLimit:      v.peerLimit(e),
			PeerThroughput: v.peerThroughput(e),
			BytesReceived:  x.BytesReceived, DatagramBytesReceived: x.DatagramsReceived, LastReceivedAt: clk.since(x.ReceivedAt),
		}
	}
}

func (v *pipeView) rtt(e pipeEvidence) PipeRTT {
	clk, now, x, m := v.c.clk, v.now, &v.x, &e.quality
	r := PipeRTT{
		Smoothed:  durationReading(clk, now, x.RTT),
		Latest:    durationReading(clk, now, x.LatestRTT),
		Base:      durationReading(clk, now, x.BaseRTT),
		Variation: durationReading(clk, now, x.RTTVariation),
	}
	if m.HasRTT {
		r.Smoothed = r.Smoothed.evidenceOf(e.send, core.CurrentRTTEvidence, m.RTTVersion, 0)
		r.Latest = r.Latest.evidenceOf(e.send, core.CurrentRTTEvidence, m.RTTVersion, 0)
	}
	if m.HasMinimum {
		r.Base = r.Base.evidenceOf(e.send, core.MinimumRTTEvidence, m.MinimumVersion, 0)
	}
	return r
}

func (v *pipeView) sendThroughput(e pipeEvidence) Reading[uint64] {
	return rateReading(v.c.clk, v.now, v.x.Throughput).evidenceOf(e.send, core.DeliveryEvidence, e.quality.DeliveryVersion, 0)
}

func (v *pipeView) sendLimit(e pipeEvidence) Reading[SendLimit] {
	r := readingOf(v.c.clk, v.now, v.x.Load, sendLimitOf(v.x.Load.Value))
	if !v.x.Load.Has {
		return r
	}
	return r.evidenceOf(e.send, core.LoadEvidenceField, e.quality.DeliveryVersion, 0)
}

func (v *pipeView) arrivalQueue(q core.QueueReading, e pipeEvidence) Reading[time.Duration] {
	return durationReading(v.c.clk, v.now, q.Reading).evidenceOf(e.receive, core.QueueDelayEvidence, q.Version, q.Lane)
}

// carrierLoss is what the carrier's own counters show. An interval that began
// on a path the pipe has left says nothing about the present one.
func (v *pipeView) carrierLoss(carrier CarrierID, o carrierstats.Observation, e pipeEvidence) Reading[Loss] {
	if !o.Known || o.Interval <= 0 || o.DeltaSent == 0 ||
		v.x.Changes != 0 && o.At.Add(-o.Interval).Before(v.c.clk.wall(v.x.ChangedAt)) {
		return Reading[Loss]{}
	}
	until := o.At.Add(time.Duration(core.FlowLife(core.Duration(o.Interval))))
	r := Reading[Loss]{
		value: Loss{Sent: o.DeltaSent, Lost: o.DeltaLost, Unit: lossUnitOf(o.Source), CarrierID: carrier},
		at:    o.At, until: until, proof: o.At.Add(v.window), interval: o.Interval, has: true, current: v.c.clk.wall(v.now).Before(until),
	}
	return r.evidenceOf(e.send, core.PhysicalLossEvidence, o.LossVersion, o.Generation)
}

// peerReading is a report received at the given time of a measurement up to
// end. Reports come once a second, so the next one can take that much longer
// than a measurement made here.
func (v *pipeView) peerReading(received, end core.Time, interval core.Duration) core.Reading[struct{}] {
	return core.Reading[struct{}]{At: end, Until: received.Add(core.Second + core.FlowLife(interval)),
		Proof: end.Add(core.Duration(v.window)), Interval: interval, Has: true}
}

func (v *pipeView) peerLoss(e pipeEvidence) Reading[Loss] {
	loss := &v.x.PeerLoss
	if loss.Sequence == 0 || loss.Sent == 0 {
		return Reading[Loss]{}
	}
	r := readingOf(v.c.clk, v.now, v.peerReading(loss.At, loss.End, loss.End.Sub(loss.Start)),
		Loss{Sent: loss.Sent, Lost: loss.Lost, CarrierID: CarrierID(loss.Carrier)})
	return r.evidenceOf(e.receive, core.PhysicalLossEvidence, loss.Sequence, loss.Pipe)
}

func (v *pipeView) peerLimit(e pipeEvidence) Reading[SendLimit] {
	limit := sendLimitOf(v.x.PeerDelivery.Load)
	if !v.x.PeerDeliveryKnown || limit == SendLimitUnknown {
		return Reading[SendLimit]{}
	}
	r := readingOf(v.c.clk, v.now, v.peerReading(v.x.PeerDeliveryAt, v.x.PeerDelivery.End, v.x.PeerDelivery.Interval), limit)
	return r.evidenceOf(e.receive, core.LoadEvidenceField, v.x.PeerSequence, 0)
}

func (v *pipeView) peerThroughput(e pipeEvidence) Reading[uint64] {
	if !v.x.PeerDeliveryKnown {
		return Reading[uint64]{}
	}
	r := readingOf(v.c.clk, v.now, v.peerReading(v.x.PeerDeliveryAt, v.x.PeerDelivery.End, v.x.PeerDelivery.Interval), rateBytes(v.x.PeerDelivery.BytesPerSecond))
	r.unit = unitRate
	return r.evidenceOf(e.receive, core.DeliveryEvidence, v.x.PeerSequence, 0)
}

func lossUnitOf(s carrierstats.Source) LossUnit {
	switch s {
	case carrierstats.SourceLinuxTCPInfo:
		return LossUnitTCPSegments
	case carrierstats.SourceDarwinTCPConnectionInfo:
		return LossUnitTCPPackets
	case carrierstats.SourceQUICGo:
		return LossUnitQUICPackets
	case carrierstats.SourceUnknown, carrierstats.SourceWindowsSIOTCPInfo:
		// These sources count nothing.
	}
	return LossUnitUnknown
}

func sendLimitOf(x core.LoadEvidence) SendLimit {
	switch x {
	case core.LoadApplicationLimited:
		return SendLimitNoData
	case core.LoadCreditLimited:
		return SendLimitWindow
	case core.LoadLocallyLimited:
		return SendLimitLocal
	case core.LoadBacklogged:
		return SendLimitNone
	case core.LoadUnknown:
	}
	return SendLimitUnknown
}

// Lanes returns the lanes of the pipe. Once the pipe has ended it returns the
// last ones, with EndedAt set.
func (p *Pipe) Lanes() (out PipeLanes) {
	if !p.ok() {
		return out
	}
	c := p.c
	c.peek(func() {
		var ok bool
		if out, ok = c.lanesLocked(p.id); ok {
			return
		}
		if f := p.end.final; f != nil {
			out = f.lanes.clone()
		} else {
			out.At = c.forgottenAt()
			out.EndedAt = out.At
		}
	})
	return out
}

func (c *Conn) lanesLocked(id uint64) (out PipeLanes, ok bool) {
	now := c.snapshotTimeLocked()
	send, receive, refused, ok := c.s.Lanes(id, now)
	if !ok {
		return out, false
	}
	out = PipeLanes{At: c.clk.wall(now), EndedAt: c.clk.since(c.s.EndedAt()), Refused: refused, Send: make([]SendLane, 0, len(send)), Receive: make([]ReceiveLane, 0, len(receive))}
	for _, l := range send {
		out.Send = append(out.Send, SendLane{Lane: l.Lane, State: LaneState(l.State), Writable: l.Writable, BytesSent: l.BytesSent,
			BytesAcked: bytesReading(c.clk, now, l.Acked), BytesQueued: bytesReading(c.clk, now, l.Queued),
			StreamsUnacked: countReading(c.clk, now, l.StreamsInFlight)})
	}
	for _, l := range receive {
		out.Receive = append(out.Receive, ReceiveLane{Lane: l.Lane, State: LaneState(l.State), BytesReceived: l.BytesReceived})
	}
	return out, true
}

// Rate returns Lost as a fraction of Sent: 0.01 is one percent.
func (l Loss) Rate() float64 {
	if l.Sent == 0 {
		return 0
	}
	return float64(l.Lost) / float64(l.Sent)
}

// String formats the rate in percent.
func (l Loss) String() string {
	percent := l.Rate() * 100
	if percent > 0 && percent < 0.05 {
		return "<0.1%"
	}
	return strings.TrimSuffix(strconv.FormatFloat(percent, 'f', 1, 64), ".0") + "%"
}

// String formats the pipe in one line for people to read. The format can
// change.
func (s PipeStats) String() string {
	b := make([]byte, 0, 192)
	b = append(b, "pipe "...)
	b = strconv.AppendUint(b, uint64(s.PipeID), 10)
	word := func(w string) { b = append(append(b, ' '), w...) }
	if s.Carrier == 0 {
		word("-")
	} else {
		word(s.Carrier.String())
	}
	sends, receives := s.Send.State != OutboundNone, s.Receive.State != InboundNone
	switch {
	case !sends:
		word("receive-only")
		word(s.Receive.State.String())
	case !receives:
		word("send-only")
		word(s.Send.State.String())
	default:
		word(s.Send.State.String())
		if s.Receive.State == InboundEnded {
			word("receive=ended")
		}
	}
	for _, flag := range [...]struct {
		on   bool
		name string
	}{{s.HeldBy != 0, "held"}, {s.Send.Standby, "standby"}, {s.Send.OnProbation, "probation"}, {s.Revalidating, "revalidating"}, {s.Send.RateLimited, "limited"}} {
		if flag.on {
			word(flag.name)
		}
	}
	if sends {
		word("rtt=" + s.RTT.Smoothed.String())
		word("base=" + s.RTT.Base.String())
		word("cap=" + s.Send.Capacity.String())
		word("tx=" + s.Send.Throughput.String())
	}
	if receives {
		word("rx=" + s.Receive.Throughput.String())
	}
	if !sends {
		word("loss=" + s.Receive.Loss.String())
		return string(b)
	}
	word("loss=" + s.Send.Loss.String())
	word("inflight=" + s.Send.BytesInFlight.String())
	word("queue=" + s.Send.QueueDelay.String())
	return string(b)
}

// String returns the name in lower case, for example "tcp segments".
func (x LossUnit) String() string {
	switch x {
	case LossUnitUnknown:
		return "unknown"
	case LossUnitTCPSegments:
		return "tcp segments"
	case LossUnitTCPPackets:
		return "tcp packets"
	case LossUnitQUICPackets:
		return "quic packets"
	}
	return "LossUnit(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name in lower case, for example "no data".
func (x SendLimit) String() string {
	switch x {
	case SendLimitUnknown:
		return "unknown"
	case SendLimitNoData:
		return "no data"
	case SendLimitWindow:
		return "window"
	case SendLimitLocal:
		return "local"
	case SendLimitNone:
		return "none"
	}
	return "SendLimit(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name in lower case, for example "opening".
func (x LaneState) String() string {
	switch x {
	case LaneOpening:
		return "opening"
	case LaneOpen:
		return "open"
	case LaneClosing:
		return "closing"
	}
	return "LaneState(" + strconv.FormatUint(uint64(x), 10) + ")"
}
