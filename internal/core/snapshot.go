package core

import (
	"slices"

	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/shaping"
)

// Snapshots of the session for the host. They only read: nothing here moves
// the session clock, sends, wakes or schedules, and the time of the snapshot
// is an argument. What a path measured comes from pathState, the same readings
// the sender uses.

// Reading is one measurement: it was made at At, over Interval, and counts as
// current before Until. Has distinguishes a measured zero from none at all.
type Reading[T any] struct {
	Value     T
	At, Until Time
	Proof     Time // until when it is evidence for a decision; 0: Until
	Interval  Duration
	Has       bool
}

// FlowLife is how long a measurement of moving data counts as current, from
// its end on. While data moves the next one replaces it by then: it takes as
// long as this one, or up to deliveryWindowTarget where this one was short.
func FlowLife(interval Duration) Duration { return interval + max(interval, deliveryWindowTarget) }

// Current reports whether the reading holds at now.
func (r Reading[T]) Current(now Time) bool { return r.Has && now < r.Until }

// momentary is a count that holds at the moment of the snapshot only.
func momentary(n uint64, now Time) Reading[uint64] {
	return Reading[uint64]{Value: n, At: now, Until: now.Add(1), Has: true}
}

// RTTSource is where a pipe's round-trip times come from.
type RTTSource uint8

const (
	RTTFromNone RTTSource = iota
	RTTFromAcks
	RTTFromPings
)

// rttReadingLife is how long the statistics call a round trip current. An idle
// pipe is probed more often than that, so it keeps a value. Decisions use the
// validity of the path's own reading, which can be much shorter.
const rttReadingLife = 30 * Second

// rttReading is a value of p's estimator, or of its answered pings in a
// session without acknowledgements.
func (s *Session) rttReading(p *Pipe, value func(*rttEst) Duration) (Reading[Duration], RTTSource) {
	if r := p.rtt(); r.has {
		return Reading[Duration]{Value: value(r), At: r.latestAt, Until: r.latestAt.Add(rttReadingLife), Has: true}, RTTFromAcks
	}
	if !s.pingCounts(p) {
		return Reading[Duration]{}, RTTFromNone
	}
	at := s.ping.lastRTTAt
	return Reading[Duration]{Value: s.ping.lastRTT, At: at, Until: at.Add(rttReadingLife), Has: true}, RTTFromPings
}

// pingCounts reports whether an answered ping timed p's present path.
func (s *Session) pingCounts(p *Pipe) bool {
	return p.mp == nil && p.id == s.ping.pipe && s.ping.completed != 0 && (p.changes == 0 || s.ping.lastRTTAt > p.changedAt)
}

func (s *Session) smoothedRTT(p *Pipe) Reading[Duration] {
	r, _ := s.rttReading(p, func(r *rttEst) Duration { return r.smoothed })
	return r
}

func (s *Session) rttVariation(p *Pipe) Reading[Duration] {
	if !p.rtt().has {
		return Reading[Duration]{} // a single ping shows no variation
	}
	r, _ := s.rttReading(p, func(r *rttEst) Duration { return r.rttvar })
	return r
}

func (x *pathState) capacity() Reading[float64] {
	e := &x.re
	return Reading[float64]{Value: e.value(), At: e.slope.at, Until: e.slope.expires, Has: e.measured && e.r > 0}
}

// queued is what the carrier holds unsent over all lanes, when it tells for
// each of them.
func (p *Pipe) queued(now Time) Reading[uint64] {
	r := momentary(0, now)
	q := p.pathQuality()
	for _, l := range p.out.lanes {
		if l.refused {
			continue
		}
		x := l.queued(q, now)
		if !x.Has {
			return Reading[uint64]{}
		}
		r.Value += x.Value
		r.At, r.Until = min(r.At, x.At), min(r.Until, x.Until)
	}
	return r
}

func (ol *outLane) queued(q *pathQuality, now Time) Reading[uint64] {
	if !ol.unsentKnown {
		return Reading[uint64]{}
	}
	r := momentary(ol.unsent, now)
	if q != nil {
		at, ok := q.unsentAt[ol.lane]
		if !ok {
			return Reading[uint64]{}
		}
		r.At, r.Until = at, ol.unsentUntil(q, now)
	}
	return r
}

// deliveryReading is a closed window as a reading, evidence until proof.
func deliveryReading(d MeasuredDelivery, proof Time) Reading[float64] {
	return Reading[float64]{Value: d.BytesPerSecond, At: d.End, Until: d.End.Add(FlowLife(d.Interval)), Proof: proof, Interval: d.Interval, Has: d.Interval > 0}
}

// QueueReading is how much longer data takes to arrive than at the fastest.
type QueueReading struct {
	Reading[Duration]
	Lane, Version uint64
}

func (s *Session) laneQueue(il *inLane, now Time) QueueReading {
	obs := s.queueOnLane(il, now)
	if !obs.valid {
		return QueueReading{}
	}
	return QueueReading{Value: obs.delay, At: obs.at, Until: obs.until, Has: true,
		Lane: il.lane, Version: il.timing.generation}
}

// LaneQueue is the queue reading of one inbound lane.
func (s *Session) LaneQueue(id, lane uint64, now Time) (q QueueReading) {
	if p := s.pipe(id); p != nil && p.in != nil {
		if il := p.in.lane(lane); il != nil {
			q = s.laneQueue(il, now)
		}
	}
	return q
}

// LaneCarrier is the identity of the carrier an inbound lane arrives on, zero
// when it is not known.
func (s *Session) LaneCarrier(id, lane uint64) (carrier carrierstats.CarrierID) {
	if p := s.pipe(id); p != nil && p.in != nil {
		if il := p.in.lane(lane); il != nil {
			carrier = il.info.ReceiveCarrier
		}
	}
	return carrier
}

// PipeSnapshot is the state of a pipe: what PipeStats reports of it.
type PipeSnapshot struct {
	ID, Member    uint64
	Changes       uint64 // of the path (pathChanged)
	ChangedAt     Time
	StartedAt     Time
	EndedAt       Time // of the session; 0: it has not ended
	LastTrafficAt Time // 0: none yet
	Failure       error

	RTT, LatestRTT, BaseRTT, RTTVariation Reading[Duration]

	Capacity                 Reading[float64]
	Throughput               Reading[float64]
	QueueDelay               Reading[Duration]
	Queued, InFlight, Acked  Reading[uint64]
	AckedAt                  Time
	Load                     Reading[LoadEvidence] // while Throughput was measured
	DeliveredBytes           uint64                // behind Throughput
	BytesSent, DatagramsSent uint64                // both bytes
	Priority, Weight         uint64

	Arrival                          Reading[float64]
	ArrivalQueue                     QueueReading
	PeerLoss                         PeerPhysicalLoss
	PeerDelivery                     MeasuredDelivery
	PeerDeliveryAt                   Time // when it was received
	PeerSequence                     uint64
	BytesReceived, DatagramsReceived uint64 // both bytes
	ReceivedAt                       Time

	Health     PipeHealth
	CarrierRTT Reading[Duration] // the smallest the carrier measured to its own end

	OutState OutState
	InState  InState
	HeldBy   HoldSource
	Carrier  uint8 // SetPipeKind

	HasOut, HasIn                             bool
	Local, PeerAttached, Revalidating         bool
	SendReady, SendLive, Accepts              bool
	Writable, Limited, Standby, Probation     bool
	ReceiveReady, ReceiveLive, ReceiveStandby bool
	PeerDeliveryKnown, Evidence               bool
}

// SnapshotView is a moment of the session. Its snapshots agree with each other
// while the host keeps the session lock.
type SnapshotView struct {
	s    *Session
	gate *gate
	now  Time
}

// View fixes the moment of the following snapshots.
func (s *Session) View(now Time) SnapshotView {
	v := SnapshotView{s: s, now: now}
	if s.multipathActive() {
		v.gate = s.buildGate(&s.mp.gateBuf)
	}
	return v
}

// Len is the number of pipes At indexes.
func (v SnapshotView) Len() int { return len(v.s.pipes) }

// At reads the i-th pipe; false for one the host does not see.
func (v SnapshotView) At(i int, out *PipeSnapshot) bool {
	return v.s.pipes[i].known() && v.read(v.s.pipes[i], out)
}

// Pipe reads pipe id, also one that the host no longer lists because its join
// was given up: a handle of it can remain.
func (v SnapshotView) Pipe(id uint64, out *PipeSnapshot) bool {
	p := v.s.pipe(id)
	return p != nil && v.read(p, out)
}

// SetRetireObserver installs what runs while a pipe the session gives up can
// still be read.
func (s *Session) SetRetireObserver(f func(pipe uint64)) { s.retireObserver = f }

// PipeReadings reads pipe id without the state that takes the other pipes to
// judge (Accepts).
func (s *Session) PipeReadings(id uint64, now Time, out *PipeSnapshot) bool {
	return s.HasPipe(id) && SnapshotView{s: s, now: now}.Pipe(id, out)
}

func (v SnapshotView) read(p *Pipe, out *PipeSnapshot) bool {
	s := v.s
	*out = PipeSnapshot{ID: p.id, Changes: p.changes, ChangedAt: p.changedAt, StartedAt: s.start, EndedAt: s.EndedAt(), Health: s.pipeHealth(p), LastTrafficAt: p.lastTraffic(),
		Carrier: p.carrier, HasOut: p.out != nil, HasIn: p.in != nil, Weight: 1}
	if p.member != nil {
		out.Member = uint64(p.member.ID)
	}
	if s.Established() {
		out.StartedAt = s.establishedAt
		out.Local, out.PeerAttached = s.role == RoleInitiator, true
	}
	out.OutState, out.InState = s.directionStates(p)
	if a := p.mp; a != nil && s.Established() {
		out.Local, out.PeerAttached = a.joinerLocal, a.peerAttached(p.id)
		out.StartedAt, out.Failure = a.attachedAt, a.failCause
		out.Revalidating, out.HeldBy = a.reval, a.heldBy()
		out.Priority, out.Standby = a.effPrio()
		out.Weight, out.Probation, out.ReceiveStandby = a.weight, a.prob.on, a.recvStandby
		out.Evidence = a.quality != nil && p.member != nil
	}
	if c := &p.path().carrier; c.has {
		out.CarrierRTT = Reading[Duration]{Value: c.v, At: c.at, Until: c.expires, Has: true}
	}
	if p.out != nil {
		v.readOut(p, out)
	}
	if p.in != nil {
		v.readIn(p, out)
	}
	return true
}

// EndedAt is when the session ended, 0 before.
func (s *Session) EndedAt() Time {
	if s.state != StateClosed {
		return 0
	}
	return max(s.endedAt, 1) // 0 means that it has not
}

// directionStates are the states of both directions, none for an absent one. A
// session without multipath keeps only whether they ended. The end of the
// attachment or of the session ends what had not ended by itself.
func (s *Session) directionStates(p *Pipe) (out OutState, in InState) {
	out, in = s.pipeState(p)
	if p.mp == nil && p.out != nil && p.out.failed && s.Established() {
		out = OutFailed
	}
	if p.mp == nil && p.in != nil && p.in.ended && s.Established() {
		in = InEnded
	}
	if s.state == StateClosed || out == OutRetired {
		if out != OutFailed && (p.mp == nil || p.mp.out != OutFailed) {
			out = OutClosed
		} else {
			out = OutFailed
		}
		in = InEnded
	}
	if p.out == nil {
		out = OutNone
	}
	if p.in == nil {
		in = InNone
	}
	return out, in
}

func (v SnapshotView) readOut(p *Pipe, out *PipeSnapshot) {
	s, now, d, x := v.s, v.now, p.out, p.path()
	out.SendLive = (out.OutState == OutJoining || out.OutState == OutActive || out.OutState == OutSuspect || out.OutState == OutDraining) &&
		!d.failed && s.state != StateClosed
	out.SendReady = out.PeerAttached && out.SendLive && out.OutState != OutJoining
	switch {
	case p.mp == nil:
		out.Accepts = s.Established() && !d.failed && !s.isClosing()
	case v.gate != nil:
		out.Accepts = !s.isClosing() && v.gate.admits(s, p)
	}
	out.Writable = s.Established() && s.open(p)
	out.Limited = s.limHeld(p) || s.heldLocally(p, now)
	out.RTT, _ = s.rttReading(p, func(r *rttEst) Duration { return r.smoothed })
	out.LatestRTT, _ = s.rttReading(p, func(r *rttEst) Duration { return r.latest })
	out.RTTVariation = s.rttVariation(p)
	out.BaseRTT = s.baseRTT(p, now)
	out.Capacity = x.capacity()
	out.Throughput = deliveryReading(d.delivered, d.deliveredUntil)
	out.DeliveredBytes = d.delivered.Bytes
	out.Load = Reading[LoadEvidence]{Value: d.delivered.Load, At: out.Throughput.At, Until: out.Throughput.Until,
		Proof: d.deliveredUntil, Interval: out.Throughput.Interval, Has: out.Throughput.Has && d.delivered.Load != LoadUnknown}
	out.Queued = p.queued(now)
	switch c, q := out.Capacity, out.Queued; {
	case !q.Current(now):
	case q.Value == 0: // whatever the capacity is
		out.QueueDelay = Reading[Duration]{At: q.At, Until: q.Until, Has: true}
	case c.Current(now) && c.Value > 0:
		out.QueueDelay = Reading[Duration]{Value: timeAt(q.Value, c.Value), At: min(c.At, q.At), Until: min(c.Until, q.Until), Has: true}
	}
	for _, l := range d.lanes {
		out.BytesSent += s.sentPosition(p, l)
	}
	out.DatagramsSent = p.datagramBytesSent
	if s.feat.Acked() {
		out.Acked = momentary(min64(d.snd.cum, out.BytesSent), now)
		out.InFlight = momentary(d.snd.so-min64(d.snd.so, d.snd.cum), now)
		if out.AckedAt = d.ackedAt; p.mp != nil && d.snd.cum != 0 {
			out.AckedAt = p.mp.lastAdvance
		}
	}
}

// ackDueAt is when the acknowledgement of the oldest data p waits for is due
// at the latest, Never while nothing waits or the service of p is not known.
func (s *Session) ackDueAt(p *Pipe) Time {
	a := p.mp
	if !s.ackStall(p) || a.hold.silent() || !a.liveOut() || s.state == StateClosed {
		return Never
	}
	if rtt, _ := s.rttReading(p, func(r *rttEst) Duration { return r.smoothed }); !rtt.Has {
		return Never
	}
	if nextAckBytes(p) > packetBytes && s.ackService(p).rate <= 0 {
		return Never // confirmCost has only the initial estimate
	}
	return a.tref().Add(s.stallCost(p))
}

// settleStall counts the time p has waited beyond ackDueAt until now. Every
// change that ends or moves that time calls it first, as does every reading.
// Called more often it counts nothing twice.
func (s *Session) settleStall(p *Pipe, now Time) {
	a := p.mp
	if a == nil {
		return
	}
	if due := s.ackDueAt(p); due < now {
		if start := a.tref(); start != a.stallOf {
			a.stallOf = start
			a.stallCount++
		}
		a.stallTime += max(0, now.Sub(max(due, a.stallTo)))
	}
	a.stallTo = max(a.stallTo, now)
}

// stallFailsAt is when the stall clock fails p if nothing moves until then,
// Never while nothing waits or the clock is off.
func (s *Session) stallFailsAt(p *Pipe) Time {
	a := p.mp
	switch {
	case a.out == OutSuspect:
		return s.pathDeadlineAt(p, pathStall)
	case a.out != OutActive || a.retired || a.topologyOut || a.hold.silent() || s.stallDeathOff(a):
		return Never
	}
	start, waits := a.tref(), s.ackStall(p)
	if ws, _, writing := s.writeStall(p); writing && (!waits || ws < start) {
		start, waits = ws, true
	}
	if !waits {
		return Never
	}
	return max(start, a.dataAt).Add(s.tDead(p))
}

func (v SnapshotView) readIn(p *Pipe, out *PipeSnapshot) {
	s, now, d := v.s, v.now, p.in
	out.ReceiveLive = (out.InState == InJoining || out.InState == InOpen) && !d.ended && s.state != StateClosed
	out.ReceiveReady = out.PeerAttached && out.ReceiveLive && out.InState != InJoining
	if w := &d.arrival; w.interval > 0 {
		out.Arrival = Reading[float64]{Value: float64(w.closed) * 1e9 / float64(w.interval), At: w.at, Until: w.at.Add(FlowLife(w.interval)),
			Interval: w.interval, Has: true}
	}
	for _, il := range d.lanes {
		out.BytesReceived += il.pos
		out.ReceivedAt = max(out.ReceivedAt, il.posAt)
		if q := s.laneQueue(il, now); q.Has && (!out.ArrivalQueue.Has || q.At >= out.ArrivalQueue.At) {
			out.ArrivalQueue = q
		}
	}
	out.DatagramsReceived = p.datagramBytesReceived
	out.PeerLoss = s.peerLoss(p)
	if q := d.quality; q != nil && q.known {
		out.PeerDelivery, out.PeerDeliveryAt, out.PeerSequence, out.PeerDeliveryKnown = q.delivery, q.at, q.sequence, true
	}
}

// holding reports whether the shaper defers data at now.
func (ps *pipeShape) holding(now Time) bool {
	if ps == nil {
		return false
	}
	for _, l := range ps.lanes() {
		if l.gate.counting && now < l.gate.until {
			return true
		}
	}
	return now < ps.hold && now < ps.opens(now) || ps.delayActive && now < ps.delayUntil
}

// LastTraffic is when a record with stream or datagram frames last passed on
// pipe id, 0 before the first. Probes and acknowledgements do not count.
func (s *Session) LastTraffic(id uint64) Time {
	if p := s.pipe(id); p != nil {
		return p.lastTraffic()
	}
	return 0
}

// Unfinished reports whether a write on pipe id has not returned or sent data
// is not acknowledged.
func (s *Session) Unfinished(id uint64) bool {
	p := s.pipe(id)
	if p == nil || p.out == nil || p.out.failed {
		return false
	}
	return s.feat.Acked() && p.out.snd.cum < p.out.snd.elicitEnd ||
		slices.ContainsFunc(p.out.lanes, func(l *outLane) bool { return l.writing })
}

// PickReadings are the measurements a custom scheduler sees of a pipe.
func (s *Session) PickReadings(id uint64) (rtt, variation Reading[Duration], capacity Reading[float64]) {
	if p := s.pipe(id); p != nil && p.out != nil {
		rtt, variation, capacity = s.smoothedRTT(p), s.rttVariation(p), p.path().capacity()
	}
	return rtt, variation, capacity
}

// LaneState is where a lane is in its life.
type LaneState uint8

const (
	LaneOpening LaneState = iota + 1
	LaneOpen
	LaneClosing
)

// OutLaneSnapshot is an outbound lane.
type OutLaneSnapshot struct {
	Lane, BytesSent                uint64
	Acked, Queued, StreamsInFlight Reading[uint64]
	State                          LaneState
	Writable                       bool
}

// InLaneSnapshot is an inbound lane.
type InLaneSnapshot struct {
	Lane, BytesReceived uint64
	State               LaneState
}

// Lanes reads the lanes of pipe id; refused counts the outbound ones the peer
// refused.
func (s *Session) Lanes(id uint64, now Time) (out []OutLaneSnapshot, in []InLaneSnapshot, refused uint64, ok bool) {
	p := s.pipe(id)
	if p == nil {
		return nil, nil, 0, false
	}
	outState, inState := s.directionStates(p)
	if d := p.out; d != nil {
		for _, l := range d.lanes {
			if l.refused {
				refused++
				continue
			}
			if l.shut && l.lane != 0 && l.acked >= l.pos {
				continue
			}
			x := OutLaneSnapshot{Lane: l.lane, BytesSent: s.sentPosition(p, l), State: LaneOpen, Queued: l.queued(p.pathQuality(), now)}
			switch {
			case l.lane != 0 && !l.confirmed, l.lane == 0 && (outState == OutNone || outState == OutJoining):
				x.State = LaneOpening
			case l.shut || l.closeSent || d.failed || outState != OutActive && outState != OutSuspect:
				x.State = LaneClosing
			}
			x.Writable = s.Established() && !d.failed && !l.shut && x.State != LaneOpening && s.laneOpen(p, l)
			if s.feat.Acked() {
				x.Acked = momentary(min64(l.acked, x.BytesSent), now)
			}
			if d.lo != nil && len(d.lanes) > 1 {
				x.StreamsInFlight = momentary(uint64(len(l.boundSt)), now)
			}
			out = append(out, x)
		}
	}
	if p.in != nil {
		for _, l := range p.in.lanes {
			if l.ended && l.lane != 0 {
				continue
			}
			x := InLaneSnapshot{Lane: l.lane, BytesReceived: l.pos, State: LaneOpen}
			switch {
			case l.expectLane || l.expectTP || inState == InJoining:
				x.State = LaneOpening
			case l.ended || p.in.ended || inState != InOpen:
				x.State = LaneClosing
			}
			in = append(in, x)
		}
	}
	return out, in, refused, true
}

// PipeDetails are the history and the settings behind a PipeSnapshot.
type PipeDetails struct {
	FateGroup                           uint64
	Epoch                               uint64
	ReplaceBy, ProbationUntil           Time   // Never: none
	ReplacedBy                          uint64 // 0: none, as pipe 0 replaces nothing
	AckDueAt, FailsAt                   Time   // Never: none
	SuspectAt                           Time   // 0: never suspect
	PrioritySource, StandbySource       string
	PeerPriority                        uint64
	RequestedPriority, RequestSeq       uint64
	OneWayDelay                         Reading[Duration]
	RTTSource                           RTTSource
	Advice                              PathQualityReason
	Stalls                              uint64
	StallTime                           Duration
	Suspects, PingsSent, PingsAnswered  uint64
	RecordsSent, RecordsReceived        uint64
	Reinjected, Opportunistic           uint64
	Redundant, Duplicate                uint64
	UnackedAtFailure, RecordsLost       Reading[uint64]
	ProbeInterval                       Duration // the idle probes in force
	ProbeJitter                         float64
	EpochKnown, HoldSettled             bool
	PeerRequest, PeerStandby, Saturated bool
}

// Details reads pipe id.
func (v SnapshotView) Details(id uint64) (d PipeDetails, ok bool) {
	s := v.s
	p := s.pipe(id)
	if p == nil {
		return d, false
	}
	d.ReplaceBy, d.ProbationUntil = Never, Never
	d.AckDueAt, d.FailsAt = Never, Never
	d.PrioritySource, d.StandbySource = SourceDefault, SourceDefault
	if p.out != nil {
		d.RecordsSent = p.out.records
		_, d.RTTSource = s.rttReading(p, func(r *rttEst) Duration { return r.smoothed })
	}
	if p.in != nil {
		for _, l := range p.in.lanes {
			d.RecordsReceived += l.recs
		}
	}
	a := p.mp
	if a == nil || !s.Established() {
		return d, true
	}
	d.Epoch, d.EpochKnown = a.joinEpoch, a.joinEpochKnown
	if period := s.epochPeriod(); a.joinEpochKnown && period > 0 {
		d.ReplaceBy = a.attachedAt.Add(period).Add(period)
	}
	d.FateGroup, d.HoldSettled, d.ReplacedBy = a.fate, a.keepaliveSettled, a.replacedBy
	if p.in != nil {
		d.Duplicate = a.dupBytes
		d.RequestedPriority, d.RequestSeq = a.recvPrio, a.statusSeq
	}
	if p.out == nil {
		return d, true
	}
	s.settleStall(p, v.now)
	d.Stalls, d.StallTime = a.stallCount, a.stallTime
	if s.state != StateClosed {
		d.AckDueAt, d.FailsAt = s.ackDueAt(p), s.stallFailsAt(p)
	}
	d.SuspectAt = a.suspectAt
	d.PrioritySource, d.StandbySource = a.prioSource(), a.standbySource()
	d.PeerRequest, d.PeerStandby, d.PeerPriority = a.peerSeq > 0, a.peerStandby, a.peerPrio
	if end, ok := s.probationEnd(p); ok && a.prob.on {
		d.ProbationUntil = end
	}
	if q := a.quality; q != nil {
		d.Advice = q.advice
	}
	if r := s.smoothedRTT(p); r.Has {
		r.Value = s.owd(p)
		d.OneWayDelay = r
	}
	if g := v.gate; g != nil {
		if i := g.tierOf(p); i >= 0 && i <= g.last {
			d.Saturated = g.tiers[i].sat
		}
	}
	d.Suspects, d.PingsSent, d.PingsAnswered = a.suspects, a.pingsSent, a.pingsAnswered
	d.Reinjected, d.Opportunistic, d.Redundant = a.reinjectedBytes, a.oppBytes, a.redundantBytes
	if a.failures != 0 && s.feat.Acked() {
		var sent uint64
		for _, l := range p.out.lanes {
			sent += s.sentPosition(p, l)
		}
		d.UnackedAtFailure = momentary(a.bytesLost, v.now)
		d.RecordsLost = momentary(0, v.now)
		if sent > 0 {
			d.RecordsLost.Value = mulDivCeil(a.bytesLost, d.RecordsSent, sent)
		}
	}
	d.ProbeInterval, d.ProbeJitter = s.probeInterval(p), s.probeJitter(a)
	return d, true
}

// PipeShapingSnapshot is what shaping did on a pipe.
type PipeShapingSnapshot struct {
	Injections   shaping.InjectionStats
	RecordSplits shaping.RecordSplitStats
	Accounts     shaping.Readings // of the outbound attachment, or the last one
}

// PipeShaping reads the shaping of pipe id.
func (s *Session) PipeShaping(id uint64) (x PipeShapingSnapshot, ok bool) {
	p := s.pipe(id)
	if p == nil {
		return x, false
	}
	if p.pipeShapeCounters != nil {
		x.Injections, x.RecordSplits = p.injections, p.recordSplits
	}
	if p.acct != nil {
		x.Accounts = s.book().Readings(p.acct)
	}
	return x, true
}

// SessionGauges are the amounts of the session that go up and down.
type SessionGauges struct {
	StreamsActive, PipesActive uint64
	BytesUnsent                uint64 // written stream payload not sent yet
	// Of it: beyond the window of its stream; beyond the session window;
	// of streams the peer does not let us open. They do not overlap.
	BlockedByStreams, BlockedBySession, BlockedByLimit uint64
	WindowRemaining                                    uint64
	BytesUnread, Window                                uint64
	BytesRetained                                      uint64 // sent, not yet acknowledged (multipath)
}

// Gauges returns the session's gauges.
func (s *Session) Gauges() SessionGauges {
	var g SessionGauges
	c := &s.conn
	g.BytesUnread, g.Window = c.buffered, c.win
	if s.state == StateClosed {
		g.Window = 0
		return g
	}
	g.StreamsActive = uint64(len(s.streams))
	g.BytesUnsent = c.payload
	if s.Established() {
		g.WindowRemaining = c.sendMax - min64(c.sendMax, c.sent)
		g.BlockedByStreams = c.streamBlocked
		for i, n := range c.unopened {
			if s.loc[i].next >= s.loc[i].limit {
				g.BlockedByLimit += n
			}
		}
		// The preambles queued ahead of the payload use the window as well.
		free := g.WindowRemaining - min64(g.WindowRemaining, c.preQueued)
		rest := c.payload - g.BlockedByStreams - g.BlockedByLimit
		g.BlockedBySession = rest - min64(rest, free)
	}
	if s.mp != nil {
		g.BytesRetained = s.mp.retained - min(s.mp.retained, s.mp.preFlight)
		for _, p := range s.pipes {
			if p.mp != nil && p.out != nil && p.mp.out == OutActive {
				g.PipesActive++
			}
		}
	} else if p := s.pipe(0); s.Established() && p != nil && p.out != nil && !p.out.failed {
		g.PipesActive = 1
	}
	return g
}

// StreamInfo is the snapshot of one stream that StreamStats reports, in
// payload bytes. A released stream keeps its final values.
type StreamInfo struct {
	BytesUnsent, WindowRemaining, BytesRetained uint64
	BytesWritten, BytesSent, BytesAcked         uint64
	DatagramsSent, DatagramBytesSent            uint64
	BytesUnread, Window                         uint64
	BytesRead, BytesReceived                    uint64
	DatagramsReceived, DatagramBytesRead        uint64
	DatagramsDropped                            uint64
	Pipe                                        uint64 // the sending direction's pipe under affinity
	PipeBound                                   bool   // Pipe is set: the sending direction is bound
}

// StreamInfo returns st's snapshot.
func (s *Session) StreamInfo(st *Stream) StreamInfo {
	c := &st.cnt
	in := StreamInfo{BytesSent: c.bytesSent, BytesRead: c.appRead}
	if x := st.ext; x != nil {
		in.DatagramsSent, in.DatagramsReceived, in.DatagramsDropped = x.dgSent, x.dgReceived, x.dgDropped
		in.DatagramBytesSent, in.DatagramBytesRead = x.dgBytesSent, x.dgBytesReceived
	}
	if st.hasS {
		sp := &st.snd
		in.BytesWritten = sp.appWritten
		if m := sp.mps; s.feat.Multipath {
			if m != nil {
				in.BytesAcked = c.acknowledged + m.acked.total() - m.acked.covered(0, sp.preLen)
				if m.bind.set {
					in.Pipe, in.PipeBound = m.bind.pipe, true
				}
			}
		} else {
			// Outside multipath what reached the carrier is delivered;
			// after a reset, up to the final size.
			in.BytesAcked = sp.sent - min64(sp.sent, sp.preLen)
		}
		if term := sp.state == sendDataRecvd || sp.state == sendResetRecvd; !term {
			in.BytesUnsent = st.unsentPayload()
			if s.feat.Multipath && s.state != StateClosed {
				in.BytesRetained = st.retained() - st.preFlight()
			}
			in.WindowRemaining = s.windowRemaining(st)
		}
	}
	if st.hasR {
		r := &st.rcv
		in.BytesUnread, in.Window = r.buf.buffered(), r.window
		switch {
		case !st.local && s.feat.Preamble && !r.preDone:
			// Nothing counts before a peer stream's preamble.
		case r.stopped:
			in.BytesReceived = r.highest - min64(r.highest, r.preSize)
		case st.discarded:
			in.BytesReceived = c.received
		default:
			in.BytesReceived = st.receivedBytes()
		}
	}
	return in
}

// windowRemaining is the payload the peer still accepts on st, 0 when nothing
// can follow: the peer's parameters are missing, or the sending part ended.
func (s *Session) windowRemaining(st *Stream) uint64 {
	sp := &st.snd
	switch {
	case !s.hasPeer() && !s.earlyActive(), s.isClosing(), sp.reset, sp.finSent, st.discarded, st.cancelled:
		return 0
	case !st.idSet:
		return s.openingCredit(st)
	}
	return sp.maxData - min64(sp.maxData, max64(sp.sent, sp.preLen))
}

// PipeTraits are the parts of a pipe fixed when it was added, with its lanes.
type PipeTraits struct {
	FateGroup, KeyGroup uint64 // KeyGroup: of the pipe's Join; 0 for the bootstrap pipe
	LanesOut            int
	OutState            OutState
	HasOut, HasIn       bool
}

// PipeTraits reads pipe id.
func (s *Session) PipeTraits(id uint64) (t PipeTraits, ok bool) {
	p := s.pipe(id)
	if p == nil || !p.known() {
		return t, false
	}
	t.HasOut, t.HasIn = p.out != nil, p.in != nil
	t.OutState, _ = s.directionStates(p)
	if t.HasOut {
		t.LanesOut = len(p.out.lanes)
	}
	if a := p.mp; a != nil && s.Established() {
		t.FateGroup = a.fate
		if a.group != nil {
			t.KeyGroup = a.group.ID
		}
	}
	return t, true
}
