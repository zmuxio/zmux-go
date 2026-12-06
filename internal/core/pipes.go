package core

import (
	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
)

// PhysicalFault identifies a connection-wide event observed by an adapter.
type PhysicalFault struct {
	CarrierID  carrierstats.CarrierID
	Generation uint64
}

// Framing is a carrier's record framing.
type Framing uint8

const (
	FramingBytes Framing = iota
	FramingRecords
)

// CarrierInfo describes a carrier half to the core.
type CarrierInfo struct {
	ReceiveCarrier  carrierstats.CarrierID
	CounterSampler  *carrierstats.Sampler
	CarrierIdentity any    // comparable actual outbound connection identity
	FateDomain      string // host-attested independent outbound domain
	Liveness        PipeLiveness
	// MaxRecord bounds the record size locally; 0: no bound.
	MaxRecord int
	// WriteOverhead is the fixed number of bytes each carrier write adds
	// below the pipe (PipeIO.WriteOverhead), handed to the shaper factory.
	WriteOverhead int
	// SealPrefix and SealSuffix are encoded zmux bytes at the record handoff.
	SealPrefix, SealSuffix int
	Framing                Framing
	// Channel reports that the carrier has a datagram channel for the
	// pipe; what it takes comes with PollChannel (ChannelUse).
	Channel bool
	// TLS: build records of at most 16382 bytes of frames.
	TLS bool
	// MinRTT reports whether the carrier provides a minimum RTT; without it
	// the first record carries a QX_PING request.
	MinRTT bool
	// Lanes: the carrier offers lanes.
	Lanes bool
	// LowWater: the carrier bounds its own unsent bytes with a low-water
	// mark (TCP_NOTSENT_LOWAT); otherwise the carrier queue limiter paces
	// it. A backlog count alone (Backlog) is an estimation input, not a
	// bound.
	LowWater bool
	// Backlog: the carrier reports its unsent bytes (SetCarrierUnsent).
	Backlog bool
	// HalfClose: ending the write side makes the peer's read end (a
	// half-close, or a separate write half that is closed). Without it the
	// peer's end may never arrive on a carrier whose close is whole, and the
	// peer's CONNECTION_CLOSE ends the linger (SPEC.md Section 6.5 step 3).
	HalfClose bool
	// OwnFailure: the carrier reports its own failure, as an error or an
	// unexpected end of its reads or writes (a stream of an outer session,
	// which its own liveness ends). A stall then never fails the pipe,
	// unless its own PipeLiveness.DeadTimeout says otherwise.
	OwnFailure bool
}

// ChannelUse is what a pipe's datagram channel takes now, as the driver
// read it from the channel outside the lock (PollChannel): the core never
// calls the host's channel, and decides where a DATAGRAM frame goes from
// the last reading.
type ChannelUse struct {
	Limit int    // structural limit including the Pipe Stream ID; 0: absent, negative: pending
	Room  int    // the largest channel datagram, Pipe Stream ID included; 0: none now
	ID    uint64 // the Pipe Stream ID that starts the pipe's channel datagrams
	HasID bool   // false where the channel names the pipe itself (HTTP/3)
}

// Pipe is one attachment.
type Pipe struct {
	injections         shaping.InjectionStats // outcomes of cover requests on the pipe
	recordSplits       shaping.RecordSplitStats
	grants             shaping.GrantStats
	handshakeOut       uint64 // proved handshake bytes before the first shaping instance
	member             *Member
	datagramFeedback   *datagramFeedback
	datagramCopies     []datagramCopy
	datagramCopyExpiry Deadline[datagramExpiry]
	datagramRecords    int     // flow heads registered on this record writer
	conn               any     // carrier connection of lane 0 (lanes)
	mp                 *attach // multipath side storage; nil outside multipath
	in                 *inDir
	out                *outDir
	sh                 *pipeShape // nil: not shaped
	// chSig wakes the sender of the carrier's datagram channel.
	chSig     *Signal
	chUse     ChannelUse // the channel's last reading (PollChannel)
	chBinding datagramChannelBinding
	id        uint64
	// lastTraffic is when a record with a traffic frame
	// was last produced or completely received on the pipe.
	lastTraffic Time
	// carrier is the carrier's kind, opaque to the core: what the shaper
	// factory, pipe events and statistics report (SetPipeKind).
	carrier uint8
}

// sinceTraffic is the time since a record with a traffic frame was sent
// or completely received on p, or since p became live.
func (s *Session) sinceTraffic(p *Pipe) Duration {
	t := maxT(p.lastTraffic, s.start)
	if p.mp != nil {
		t = maxT(t, p.mp.liveAt)
	}
	return s.now.Sub(t)
}

// ID returns the pipe ID.
func (p *Pipe) ID() uint64 { return p.id }

// The multipath distinctions of a pipe's estimates and states, in one
// place: outside multipath (p.mp == nil) the outbound direction owns the
// RTT estimate and every pipe is live and never retired.

// rtt is p's RTT estimator: the attachment's under multipath (seeded with
// the initial RTT), otherwise the outbound direction's (p.out set).
func (p *Pipe) rtt() *rttEst {
	if p.mp != nil {
		return &p.mp.rtt
	}
	return &p.out.snd.rtt
}

// srtt is p's smoothed RTT and whether it is known: always under
// multipath (seeded), after a sample otherwise.
func (p *Pipe) srtt() (Duration, bool) {
	r := p.rtt()
	return r.smoothed, r.has || p.mp != nil
}

// sampleOK reports whether the acknowledgement of bytes sent at t gives
// estimate samples.
func (p *Pipe) sampleOK(t Time) bool { return p.mp == nil || p.mp.sampleOK(t) }

// liveOut reports whether p's outbound state lets it carry frames.
func (p *Pipe) liveOut() bool { return p.mp == nil || p.mp.liveOut() }

// retired reports whether p was retired (multipath only).
func (p *Pipe) retired() bool { return p.mp != nil && p.mp.retired }

type inDir struct {
	lanes []*inLane
	// The last PIPE_ACK sent (acked: one was), for the
	// immediate acknowledgement of an ack-eliciting record after
	// zmux_max_ack_delay without one.
	quality *peerQualityReceive
	elicit  uint64 // ack-eliciting record bytes since the last snapshot
	ackedAt Time
	acked   bool
	ended   bool
	// ccRead: the peer's CONNECTION_CLOSE was read on lane 0 (the peer sends
	// nothing after it); closed: the pipe's carrier was closed on that
	// account (SPEC.md Section 6.5 step 3).
	ccRead bool
	closed bool
}

type inLane struct {
	info CarrierInfo
	lane uint64
	pos  uint64
	recs uint64
	// Acknowledgement generation.
	timing     *ackTiming
	reported   uint64 // position last reported
	posAt      Time   // when pos last advanced
	expectLane bool   // the first record must start with PIPE_LANE
	expectTP   bool   // the first record must start with QX_TRANSPORT_PARAMETERS
	ended      bool
	noScan     bool // lingering: the framing is unusable, nothing is looked for
}

type outDir struct {
	wireOut     uint64 // proved outbound wire bytes of the attachment (shaping observation)
	sig         *WriteSignal
	lo          laneOut
	lanes       []*outLane
	laneOf      map[*Stream]uint64 // the lane each bound stream direction is on
	asm         *Batch             // the batch being assembled for asmLane (nil: none)
	asmLane     *outLane
	tierWaiters []*outLane
	q           pipeQuality
	snd         pipeSend
	records     uint64 // records written
	failed      bool
}

type outLane struct {
	frozen           *frozenWrites
	confirmTimer     Deadline[*Pipe]
	lane             uint64
	pos              uint64 // bytes produced for the carrier (sender's position)
	acked            uint64
	elicitPos        uint64 // pos after the last ack-eliciting record: what a peer acknowledges
	info             CarrierInfo
	handed           uint64 // bytes of the batch being written: produced, not yet taken by the carrier
	unsent           uint64 // the carrier's own unsent count, as the adapter last reported it
	stallAt          Time
	tpSent           bool
	closeSent        bool
	closeDone        bool // the batch with CONNECTION_CLOSE was written (CloseHandedOff)
	shut             bool
	writing          bool // a write call is in progress (since stallAt)
	placementWaiting bool // a different writer placed work here while this batch was in flight
	tierWaitOwner    *Pipe
	tierWaitOn       *Pipe
	tierWaitIndex    int
	unsentKnown      bool            // the adapter reports an unsent count for the lane
	notWritable      bool            // SetWritable reported the carrier accepts no bytes (since stallAt)
	waiting          bool            // was refused data for its turn
	log              []retained      // multipath retention
	segs             []sendSeg       // unacknowledged bytes in send order
	activity         []uint64        // end positions of records with activity frames
	answers          []epochAck      // records carrying a SESSION_EPOCH answer
	boundSt          []laneBind      // stream directions bound to the lane, with their ends
	bindIdx          map[*Stream]int // each bound direction's index in boundSt
	sig              *WriteSignal    // wakes the lane's writer (lanes above 0; lane 0 uses the pipe's)
	openedAt         Time
	laneFirst        bool // the PIPE_LANE record is still to be written
	confirmed        bool
	refused          bool
	served           bool   // took a data batch this round
	prefixCount      uint32 // retained originals eligible for prefix repair
}

// AttachBootstrap attaches pipe 0 (both directions) and returns it. The
// driver then polls it for the first record (QX_TRANSPORT_PARAMETERS).
func (s *Session) AttachBootstrap(in, out CarrierInfo, writer *WriteSignal) *Pipe {
	p := &Pipe{id: 0}
	s.stats.PipesAdded++
	p.in = &inDir{lanes: []*inLane{{info: in, expectTP: true}}}
	p.out = &outDir{lanes: []*outLane{{info: out, confirmed: true}}, sig: writer}
	p.out.lo.offered = out.Lanes
	s.pipes = append(s.pipes, p)
	s.addMemberPipe(nil, p, DirectionBoth)
	s.updateDatagramReportLimit()
	if !s.paramsPresented {
		s.addCarrierDatagramParams(out.Channel)
	}
	s.requestPoll(p.id, 0, writer)
	return p
}

// addCarrierDatagramParams offers carrier datagrams when a pipe carrier can
// have a datagram channel: the bootstrap's (channel), or one a multipath
// session joins.
func (s *Session) addCarrierDatagramParams(channel bool) {
	if l := &s.cfg.Local; l.Has&wire.HasDatagram != 0 && (channel || l.Has&wire.HasMultipath != 0) {
		l.Has |= wire.HasCarrierDatagrams | wire.HasCarrierDatagramPadding
	}
}

// PresentParams fixes the transport parameters before the bootstrap pipe
// is attached, for a layer that carries the first record ahead of it
// (PipeHint.FirstBytes), and returns them: the record the layer carries is
// then the one the session takes as written. The bootstrap carrier's own
// channel is not known yet, so only a multipath session offers carrier
// datagrams; AttachBootstrap changes nothing after it.
func (s *Session) PresentParams() *wire.Params {
	if !s.paramsPresented {
		s.addCarrierDatagramParams(false)
		s.paramsPresented = true
	}
	return &s.cfg.Local
}

// pipe returns the attachment with id.
func (s *Session) pipe(id uint64) *Pipe {
	for _, p := range s.pipes {
		if p.id == id {
			return p
		}
	}
	return nil
}

func (d *outDir) lane(l uint64) *outLane {
	// Outbound lane IDs are issued locally in order. Keep the ID check
	// so a sparse list can still be searched without changing its meaning.
	if l < uint64(len(d.lanes)) && d.lanes[l].lane == l {
		return d.lanes[l]
	}
	for _, x := range d.lanes {
		if x.lane == l {
			return x
		}
	}
	return nil
}

func (d *inDir) lane(l uint64) *inLane {
	for _, x := range d.lanes {
		if x.lane == l {
			return x
		}
	}
	return nil
}

// SetWritable records whether a carrier half accepts bytes now; a carrier
// that accepts none for T_suspect makes the pipe suspect. It is the input of a
// carrier that reports writability before a write: the package's drivers
// write with blocking calls and report a full carrier through the write in
// progress (PollTransmit to WriteDone), which the scheduler treats the same
// way, so only the conformance runner calls it.
func (s *Session) SetWritable(pipe, lane uint64, writable bool, now Time) {
	s.SetNow(now)
	p := s.pipe(pipe)
	if p == nil || p.out == nil {
		return
	}
	ol := p.out.lane(lane)
	if ol == nil || ol.notWritable == !writable {
		return
	}
	ol.notWritable = !writable
	if ps := p.sh; ps != nil {
		if writable {
			ps.resumeRecordWait(ol)
		} else {
			ps.laneBlocked(ol)
		}
		if lane == 0 && ps.delayActive {
			ps.refreshRecordCopyDelay()
		}
	}
	if !writable {
		if sig := p.writeSignal(ol); sig != nil {
			sig.Ready.Store(false)
		}
		if lane == 0 {
			s.releaseTierWaiters(p)
		}
	}
	s.wakePrefix()
	if !writable && !ol.writing {
		ol.stallAt = now
	}
	if s.ack != nil {
		e := &p.out.snd.re
		e.blockedNow = !writable
		if !writable && s.dataPendingOn(p, ol) {
			e.blocked()
		}
	}
	if p.mp != nil {
		s.armPathDeadline(p, pathStall)
	}
	if s.mp != nil && s.sched.mask != 0 {
		// Writability of this path changes which other tiers can send.
		s.wakeAllWriters()
	} else if writable {
		s.wakePipe(p)
	}
	s.routeDatagrams()
}

func (p *Pipe) writeSignal(lane *outLane) *WriteSignal {
	if lane.lane == 0 {
		return p.out.sig
	}
	return lane.sig
}

// stalled reports a lane that has bytes to hand over but whose carrier
// takes none.
func (ol *outLane) stalled() bool { return ol.writing || ol.notWritable }

// epochAck is the end position of a record carrying the answer of epoch n.
type epochAck struct{ pos, n uint64 }

// ownFailure reports whether p's carrier reports its own failure, as its
// first lane says (CarrierInfo.OwnFailure).
func (p *Pipe) ownFailure() bool {
	if p.out != nil && len(p.out.lanes) > 0 {
		return p.out.lanes[0].info.OwnFailure
	}
	if p.in != nil && len(p.in.lanes) > 0 {
		return p.in.lanes[0].info.OwnFailure
	}
	return false
}
