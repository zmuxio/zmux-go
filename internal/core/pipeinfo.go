package core

import (
	"cmp"
	"math"
	"math/bits"
	"slices"

	"github.com/zmuxio/zmux-go/shaping"
)

// PipeInfo is the snapshot of one attachment that PipeStats and Stats
// report: exact counts and settings, and the sender's RTT, one-way delay
// and delivery-rate estimates.
type PipeInfo struct {
	Injections   shaping.InjectionStats
	RecordSplits shaping.RecordSplitStats
	// Shaping are the account readings of the pipe's outbound attachment,
	// or of the last one it had.
	Shaping        shaping.Readings
	Failure        error  // why the attachment failed, once it did
	PrioritySource string // local, peer, default
	StandbySource  string // local, peer, default
	RTTSource      string // ack, kernel, ping
	// Lanes are the positions of each lane, for a pipe with lanes (nil
	// without: lane 0 is then the pipe).
	Lanes           []LaneInfo
	ReplaceBy       Time // Never when no replacement is scheduled
	Epoch           uint64
	ID              uint64
	AttachedFor     Duration
	SuspectCount    uint64
	FailureCount    uint64
	SendPriority    uint64
	ReceivePriority uint64
	StatusSeq       uint64
	PeerPriority    uint64
	Weight          uint64
	ProbationUntil  Time
	SmoothedRTT     Duration
	MinRTT          Duration
	RTTVar          Duration
	LatestRTT       Duration
	// SinceLastRTT is the age of LatestRTT on the session clock, from
	// the source that gave it; 0 before the first sample.
	SinceLastRTT    Duration
	OWD             Duration
	DeliveryRate    float64 // bytes/s
	QueuedBytes     uint64
	BytesInFlight   uint64
	BytesSent       uint64
	BytesReceived   uint64
	BytesAcked      uint64
	RecordsSent     uint64
	RecordsReceived uint64
	BytesReinjected uint64
	// BytesLost is the outbound bytes sent and not acknowledged when the
	// pipe failed. RecordsLost is its estimate in records.
	BytesLost          uint64
	RecordsLost        uint64
	BytesOpportunistic uint64
	PingsSent          uint64
	PingsAnswered      uint64
	BytesRedundant     uint64
	BytesDuplicateRecv uint64
	// ProbeInterval and ProbeJitter are the effective k and j of the
	// outbound direction's idle probes.
	ProbeInterval    Duration
	ProbeJitter      float64
	SinceLastAck     Duration
	SinceLastReceive Duration
	SinceLastTraffic Duration
	LanesOut         uint64
	LanesIn          uint64
	LanesRefused     uint64
	FateGroup        uint64
	KeyGroup         uint64 // the key exchange group of the pipe's Join; 0 for the bootstrap pipe
	HeldBy           HoldSource
	Held             bool
	HoldSettled      bool // the local hold settled (Session.HoldSettled)
	EpochKnown       bool
	Carrier          uint8 // SetPipeKind
	OutState         OutState
	InState          InState
	Local            bool // this endpoint joined the attachment
	PeerAttached     bool // the peer holds the attachment too
	HasOut           bool
	HasIn            bool
	Revalidating     bool
	Standby          bool
	ReceiveStandby   bool
	PeerRequest      bool // a peer request exists
	PeerStandby      bool
	InProbation      bool
	Eligible         bool
	HasRTT           bool
	Writable         bool
	Saturated        bool
}

// LaneInfo is the positions of one lane of a pipe; a direction the lane
// does not have reports 0.
type LaneInfo struct {
	Lane                        uint64
	PositionSent, PositionAcked uint64
	PositionReceived            uint64
	HasOut, HasIn, HasAck       bool
}

// PipeIDs returns the IDs of the session's attachments.
func (s *Session) PipeIDs(dst []uint64) []uint64 {
	for _, p := range s.pipes {
		if p.mp == nil || p.mp.peer != peerDiscarded {
			dst = append(dst, p.id)
		}
	}
	return dst
}

// PipeInfo returns the snapshot of an attachment.
func (s *Session) PipeInfo(id uint64) (PipeInfo, bool) {
	p := s.pipe(id)
	if p == nil || p.mp != nil && p.mp.peer == peerDiscarded {
		return PipeInfo{}, false
	}
	var pi PipeInfo
	pi.ID = id
	if p.pipeShapeCounters != nil {
		pi.Injections, pi.RecordSplits = p.injections, p.recordSplits
	}
	if p.acct != nil {
		pi.Shaping = s.book().Readings(p.acct)
	}
	pi.ReplaceBy = Never
	pi.Carrier = p.carrier
	pi.HasOut, pi.HasIn = p.out != nil, p.in != nil
	pi.SinceLastTraffic = s.sinceTraffic(p)
	pi.OutState, pi.InState, _ = s.PipeState(id)
	pi.PrioritySource, pi.StandbySource = SourceDefault, SourceDefault
	pi.Weight = 1
	if p.out != nil {
		d := p.out
		for _, l := range d.lanes {
			pi.BytesSent += s.sentPosition(p, l)
		}
		pi.LanesOut = uint64(len(d.lanes))
		for _, l := range d.lanes {
			if l.refused {
				pi.LanesRefused++
			}
		}
		pi.BytesAcked = min64(d.snd.cum, pi.BytesSent)
		pi.RecordsSent = d.records
		pi.BytesInFlight = d.snd.so - min64(d.snd.so, d.snd.cum)
		pi.DeliveryRate = d.snd.re.value()
		pi.QueuedBytes, _ = s.carrierUnsent(p)
		pi.Writable = s.Established() && !d.lanes[0].notWritable && !d.lanes[0].writing && !s.limHeld(p)
		if _, ok := p.srtt(); ok {
			r := p.rtt()
			pi.SmoothedRTT, pi.MinRTT, pi.RTTVar, pi.LatestRTT, pi.HasRTT = r.smoothed, r.min, r.rttvar, r.latest, r.has
			pi.RTTSource = "ack"
			if r.has {
				pi.SinceLastRTT = s.now.Sub(r.latestAt)
			}
		}
		if s.tn.hasCarrierMin && p.mp == nil {
			pi.MinRTT, pi.RTTSource = s.tn.carrierMin, "kernel"
		}
		if !pi.HasRTT && p.mp == nil && s.ping.completed != 0 {
			pi.SmoothedRTT, pi.MinRTT, pi.LatestRTT, pi.HasRTT, pi.RTTSource = s.ping.lastRTT, s.ping.lastRTT, s.ping.lastRTT, true, "ping"
			pi.SinceLastRTT = s.now.Sub(s.ping.lastRTTAt)
		}
	}
	if p.in != nil {
		pi.LanesIn = uint64(len(p.in.lanes))
		for _, l := range p.in.lanes {
			pi.BytesReceived += l.pos
			pi.RecordsReceived += l.recs
		}
	}
	pi.Lanes = s.laneInfos(p)
	if !s.Established() {
		return pi, true
	}
	a := p.mp
	if a == nil {
		pi.Local, pi.PeerAttached = s.role == RoleInitiator, true
		pi.AttachedFor = s.now.Sub(s.establishedAt)
		return pi, true
	}
	pi.Epoch, pi.EpochKnown = a.joinEpoch, a.joinEpochKnown
	if period := s.epochPeriod(); a.joinEpochKnown && period > 0 {
		pi.ReplaceBy = a.attachedAt.Add(period).Add(period)
	}
	pi.Local, pi.FateGroup, pi.Failure = a.joinerLocal, a.fate, a.failCause
	if a.group != nil {
		pi.KeyGroup = a.group.ID
	}
	pi.PeerAttached = a.peerAttached(id)
	pi.BytesRedundant, pi.BytesDuplicateRecv, pi.PingsAnswered = a.redundantBytes, a.dupBytes, a.pingsAnswered
	pi.AttachedFor = s.now.Sub(a.attachedAt)
	pi.Revalidating = a.reval
	pi.SuspectCount, pi.FailureCount = a.suspects, a.failures
	pi.SendPriority, pi.Standby = a.effPrio()
	pi.PrioritySource = a.prioSource()
	pi.StandbySource = a.standbySource()
	pi.Held, pi.HeldBy, pi.HoldSettled = a.keepaliveOnly(), a.heldBy(), a.keepaliveSettled
	pi.ReceivePriority, pi.ReceiveStandby, pi.StatusSeq = a.recvPrio, a.recvStandby, a.statusSeq
	pi.PeerRequest, pi.PeerStandby, pi.PeerPriority = a.peerSeq > 0, a.peerStandby, a.peerPrio
	pi.Weight = a.weight
	pi.InProbation = a.prob.on
	if end, ok := s.probationEnd(p); ok {
		pi.ProbationUntil = end
	}
	if p.out != nil {
		pi.OWD = s.owd(p)
		pi.SinceLastAck = s.now.Sub(a.lastAdvance)
		if g := s.buildGate(&s.mp.gateBuf); g != nil {
			pi.Eligible = g.admits(s, p)
			if ti := g.tierOf(p); ti >= 0 && ti <= g.last {
				pi.Saturated = g.tiers[ti].sat
			}
		}
		pi.BytesReinjected, pi.BytesOpportunistic, pi.PingsSent = a.reinjectedBytes, a.oppBytes, a.pingsSent
		pi.BytesLost = a.bytesLost
		if pi.BytesSent > 0 {
			pi.RecordsLost = mulDivCeil(a.bytesLost, pi.RecordsSent, pi.BytesSent)
		}
		pi.ProbeInterval, pi.ProbeJitter = s.probeInterval(p), s.probeJitter(a)
	}
	if p.in != nil {
		pi.SinceLastReceive = s.now.Sub(a.lastRecord)
	}
	return pi, true
}

// sentPosition excludes the standalone record's ordering reservation.
// An ACK can race the writer's return, but cannot prove a write result.
func (s *Session) sentPosition(p *Pipe, l *outLane) uint64 {
	if p.id == 0 && l.lane == 0 && s.pendingParams != nil {
		return 0
	}
	return l.pos
}

// laneInfos returns the positions of p's lanes, nil for a pipe without
// lanes (lane 0 alone and none offered).
func (s *Session) laneInfos(p *Pipe) []LaneInfo {
	offered := p.out != nil && (p.out.lo != nil || len(p.out.lanes) > 1) || p.in != nil && len(p.in.lanes) > 1
	if !offered {
		return nil
	}
	var ls []LaneInfo
	at := func(lane uint64) *LaneInfo {
		for i := range ls {
			if ls[i].Lane == lane {
				return &ls[i]
			}
		}
		ls = append(ls, LaneInfo{Lane: lane})
		return &ls[len(ls)-1]
	}
	if p.out != nil {
		for _, l := range p.out.lanes {
			li := at(l.lane)
			li.HasOut, li.PositionSent = true, s.sentPosition(p, l)
			if s.feat.Acked() {
				li.HasAck, li.PositionAcked = true, min64(l.acked, li.PositionSent)
			}
		}
	}
	if p.in != nil {
		for _, l := range p.in.lanes {
			li := at(l.lane)
			li.HasIn, li.PositionReceived = true, l.pos
		}
	}
	slices.SortFunc(ls, func(a, b LaneInfo) int { return cmp.Compare(a.Lane, b.Lane) })
	return ls
}

// SessionGauges are the current values of SessionStats that are not
// counts, taken in one pass under the lock.
type SessionGauges struct {
	StreamsActive uint64
	SendBuffered  uint64 // written stream bytes not yet sent
	RecvBuffered  uint64 // received stream bytes not yet read
	Retained      uint64 // sent stream bytes not yet acknowledged (multipath)
	PipesActive   uint64 // ACTIVE outbound pipes
	// The RTT of pipe 0 outside multipath, of the primary pipe in a
	// multipath session; HasRTT is false before the first sample.
	SmoothedRTT, MinRTT, LatestRTT, MeanDeviation Duration
	HasRTT                                        bool
}

// Gauges returns the session's gauges.
func (s *Session) Gauges() SessionGauges {
	var g SessionGauges
	g.StreamsActive = uint64(len(s.streams))
	g.SendBuffered, g.RecvBuffered = s.unsent-min(s.unsent, s.conn.leased), s.conn.buffered
	if s.holdSends() {
		g.SendBuffered = s.SendBufferedSum()
	}
	src := s.pipe(0)
	if s.mp != nil {
		g.Retained = s.mp.retained - min(s.mp.retained, s.mp.preFlight)
		src, _ = s.primary()
		for _, p := range s.pipes {
			if p.mp != nil && p.out != nil && p.mp.out == OutActive {
				g.PipesActive++
			}
		}
	} else if p := s.pipe(0); s.Established() && p != nil && p.out != nil && !p.out.failed && s.state < StateClosed {
		g.PipesActive = 1
	}
	if src != nil {
		if pi, ok := s.PipeInfo(src.id); ok && pi.HasRTT {
			g.HasRTT = true
			g.SmoothedRTT, g.MinRTT, g.LatestRTT, g.MeanDeviation = pi.SmoothedRTT, pi.MinRTT, pi.LatestRTT, pi.RTTVar
		}
	}
	return g
}

// syncUnsent brings st's share of the session's unsent bytes up to date;
// it follows every change of what unsentPayload reads (the queue's end,
// the sent offset, the preamble, a reset) and the stream's end.
func (s *Session) syncUnsent(st *Stream) {
	s.syncCredit(st)
	sp := &st.snd
	cl := classOf(st)
	pre := st.unsent() - st.unsentPayload()
	if st.discarded || st.cancelled || s.state == StateClosed {
		cl = heldClass{}
		pre = 0
	}
	s.conn.preQueued += pre - uint64(sp.preQueued)
	sp.preQueued = uint16(pre)
	waiting := s.streamQueues != nil && len(s.roomWaiters) != 0
	if waiting && cl.held > max(sp.unsentC, uint64(smallHeld)) {
		if head, _ := s.roomOrder(); head != nil && head.st != st {
			head.bypassed = true
		}
	}
	if sp.big {
		s.conn.bigCount--
	} else {
		s.conn.smallHeld -= sp.unsentC
	}
	if cl.big {
		s.conn.bigCount++
	} else {
		s.conn.smallHeld += cl.held
	}
	recheck := cl.held < sp.unsentC
	endTurn := waiting && (!sp.wwait || cl.held > sp.unsentC)
	s.unsent = s.unsent - sp.unsentC + cl.held
	sp.unsentC, sp.big = cl.held, cl.big
	if endTurn {
		s.endRoomTurn(st)
	}
	if recheck && s.streamQueues != nil && (len(s.roomWaiters) != 0 || len(s.roomWatch) != 0) {
		s.wakeRoomWaiters()
	}
	if st.optional().pkt != nil {
		s.releaseWrittenCapsules(st.optional().pkt)
		s.packetDue(st.optional().pkt)
	}
}

// SendBufferedSum recomputes SessionGauges.SendBuffered from every stream,
// for tests that check the running sum.
func (s *Session) SendBufferedSum() uint64 {
	if s.state >= StateClosed {
		return 0 // the buffers were released: nothing is left to send
	}
	var n uint64
	for _, st := range s.streams {
		n += st.unsentPayload()
	}
	for _, st := range s.provisionalStreams() {
		n += st.unsentPayload()
	}
	return n
}

// RecvBufferedSum recomputes SessionGauges.RecvBuffered from every
// stream, for tests that check the running sum.
func (s *Session) RecvBufferedSum() uint64 {
	var n uint64
	for _, st := range s.streams {
		n += st.rcv.buf.buffered()
	}
	return n
}

// unsentPayload is the written payload of st's sending part not yet sent.
func (st *Stream) unsentPayload() uint64 {
	if !st.hasS {
		return 0
	}
	sp := &st.snd
	from := max(sp.sent, sp.preLen, sp.q.base)
	if end := sp.sendEnd(); end > from {
		return end - from
	}
	return 0
}

// CountCreditWait counts an open that waits for stream-count credit.
func (s *Session) CountCreditWait() { s.stats.StreamCreditWaits++ }

// StreamInfo is the snapshot of one stream that StreamStats reports, in
// payload bytes. A released stream keeps its final values.
type StreamInfo struct {
	BytesWritten, BytesSent, BytesAcknowledged       uint64
	BytesReceived, BytesRead                         uint64
	DatagramsSent, DatagramsReceived                 uint64
	DatagramsDroppedRecv                             uint64
	DatagramBytesSent, DatagramBytesReceived         uint64
	SendBuffered, Retained, RecvBuffered, RecvWindow uint64
	Pipe                                             uint64 // the sending direction's pipe under affinity
	PipeBound                                        bool   // Pipe is set: the sending direction is bound
}

// StreamInfo returns st's snapshot.
func (s *Session) StreamInfo(st *Stream) StreamInfo {
	c := &st.cnt
	in := StreamInfo{BytesSent: c.bytesSent, BytesRead: c.appRead}
	if x := st.ext; x != nil {
		in.DatagramsSent, in.DatagramsReceived, in.DatagramsDroppedRecv = x.dgSent, x.dgReceived, x.dgDropped
		in.DatagramBytesSent, in.DatagramBytesReceived = x.dgBytesSent, x.dgBytesReceived
	}
	if st.hasS {
		sp := &st.snd
		in.BytesWritten = sp.appWritten
		if m := sp.mps; s.feat.Multipath {
			if m != nil {
				in.BytesAcknowledged = c.acknowledged + m.acked.total() - m.acked.covered(0, sp.preLen)
				if m.bind.set {
					in.Pipe, in.PipeBound = m.bind.pipe, true
				}
			}
		} else {
			// Outside multipath what reached the carrier is delivered;
			// after a reset, up to the final size.
			in.BytesAcknowledged = sp.sent - min64(sp.sent, sp.preLen)
		}
		if term := sp.state == sendDataRecvd || sp.state == sendResetRecvd; !term {
			in.SendBuffered = st.unsentPayload()
			if s.feat.Multipath && s.state != StateClosed {
				in.Retained = st.retained() - st.preFlight()
			}
		}
	}
	if st.hasR {
		r := &st.rcv
		in.RecvBuffered, in.RecvWindow = r.buf.buffered(), r.window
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

func (st *Stream) receivedBytes() uint64 {
	r := &st.rcv
	return r.arrived.total() - r.arrived.covered(0, r.preSize)
}

// mulDivCeil is ceil(a x b / d) for d > 0 without overflowing the product;
// math.MaxUint64 when the quotient does not fit.
func mulDivCeil(a, b, d uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	lo, c := bits.Add64(lo, d-1, 0)
	hi += c
	if hi >= d {
		return math.MaxUint64
	}
	q, _ := bits.Div64(hi, lo, d)
	return q
}
