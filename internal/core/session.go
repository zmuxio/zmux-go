package core

import (
	"crypto/rand"
	"encoding/binary"
	mrand "math/rand/v2"
	"slices"
	"time"

	"github.com/zmuxio/zmux-go/internal/carrierio"
	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/wire"
)

// State is the session state.
type State uint8

const (
	StateEstablishing State = iota
	StateActive
	StateDraining
	StateSuspended
	StateClosing
	StateClosed
)

var stateNames = [...]string{"ESTABLISHING", "ACTIVE", "DRAINING", "SUSPENDED", "CLOSING", "CLOSED"}

func (s State) String() string { return stateNames[s] }

// Features are the features in use.
type Features struct {
	Role, GoAway, Preamble, Priority, DatagramFamily, Multipath, PipeAck, Resume bool
	// Hold: zmux_pipe_hold negotiated (MULTIPATH.md Section 9.1).
	Hold bool
	// LegacyDatagrams: the peer is an earlier endpoint of the family
	// (wire.Params.LegacyDatagrams); its datagrams are dropped and none
	// is sent to it.
	LegacyDatagrams bool
	// AckTime: PIPE_ACK carries ACK Time (both sent zmux_ack_time and
	// PIPE_ACK is in use, MULTIPATH.md Section 6.2).
	AckTime     bool
	PeerQuality bool
	// LanesOut: lanes available toward the peer (we may open them).
	LanesOut bool
	// LanesIn: lanes available toward us (the peer may open them).
	LanesIn bool
	// JoinSecurityUnavailable: both offered multipath and the peer has no
	// secret source (a local one is required by configuration).
	JoinSecurityUnavailable bool
	// CarrierDatagrams: DATAGRAM frames may go on the datagram channels of
	// pipe carriers.
	CarrierDatagrams       bool
	CarrierDatagramPadding bool
}

// Acked reports whether the session is a session with acknowledgement.
func (f *Features) Acked() bool { return f.Multipath || f.PipeAck }

// workProbe is used by deterministic core work traces.
type workProbe struct {
	gates, pathScans int
}

// Session is the sans-IO state of one zmux session.
type Session struct {
	directionObserver func(uint64, Directions, MeasurementField, uint64, *MeasuredQuality)
	observedPeerLoss  map[carrierstats.CarrierID]uint64

	writeLostErr     error // the write failure that armed timers.writeLost
	carriers         map[any]int
	capacityWatch    chan struct{}
	workProbe        *workProbe
	streams          map[uint64]*Stream
	ctlHead          *Stream
	ctlTail          *Stream
	copyHead         *Stream // streams with copyMSD set
	noEffect         *noEffectWindow
	rng              *mrand.Rand // rand
	dg               *dgramState
	early            *earlyState
	earlyHold        *earlyHold // provisional sends held after the early flight (holdSends)
	mp               *multiPath // nil unless multipath is in use
	ack              *ackState
	err              *SessionError
	bcast            *Signal // session-level broadcast for waits that watch state
	rxPipe           *Pipe   // the pipe of the record being processed
	sendMemory       *budgetAllowance
	pkts             []*packetQueue // packet streams with an open capsule queue
	pktDue           []*packetQueue // queues to dispatch at the end of the turn
	flightMemory     *budgetAllowance
	datagramMemory   *budgetAllowance
	shp              *shapeSess // nil until a Shaper is set
	sched            scheduler
	q                sessQuality
	acceptW          [2][]*Signal
	openW            [2][]*Signal
	handoffEvents    []HandoffEvent
	pendingPeers     []*PeerJoin
	members          []*Member
	memberChanges    []MemberHealthChange
	qualityUpdates   []QualityObservation
	provisional      []*Stream // locally opened, not yet given an ID
	pipes            []*Pipe   // pipe 0 first
	laneTimers       DeadlineQueue[*Pipe]
	qualityTimers    DeadlineQueue[*Pipe]
	paceTimers       DeadlineQueue[*Pipe]
	events           []Event
	pollRequests     []PollRequest
	wakes            []*Signal
	actions          []Action
	estW             []*Signal
	keyW             []*Signal // joins held until the deferred PSK derives the join keys
	retiredPipes     []uint64
	capWaiters       []*Stream
	acceptQ          [2]streamFIFO
	closeFr          closeFrame
	policy           SessionPolicy
	authGeneration   uint64
	ga               goawayState
	ping             pingState
	peer             wire.Params
	conn             connFlow
	cfg              Config
	stats            sessionCounters
	rem              [2]remoteCount
	loc              [2]localCount // [bidi, uni]
	timers           timers
	tn               tuneState
	gates            wire.Gates
	budget           budget
	drain            readDrainState
	healthSeq        uint64
	authorizingPeers int
	memberID         MemberID
	openers          int
	capacitySeq      uint64
	now              Time
	start            Time
	// Peer limits for sending.
	peerMaxRecord     uint64
	peerMaxDgram      uint64
	dgPath, dgNative  int    // previous outgoing payload sizing snapshot
	creditStreams     int    // queued MAX_STREAM_DATA controls
	unsent            uint64 // sum of the streams' unsentPayload (syncUnsent): SessionGauges.SendBuffered
	evHead            int
	earnBytes         uint64 // own bytes confirmed by the carrier
	shapeLedger       shapeLedger
	earlyEarn         uint64 // confirmed provisional bytes awaiting the carrier verdict
	openLocalBidiRecv uint64
	initConnWin       uint64 // the initial session window
	suspendedAt       Time   // when the current suspension began
	feat              Features
	pend              pendingCtl
	memberFeedback    bool
	state             State
	role              Role // resolved role (initiator/responder)
	roleKnown         bool
	// Flags of the session, kept together.
	dgNativeAvailable bool
	secretSet         bool // SetJoinSecret supplied the deferred PSK
	declared          bool // pipe 0 is known end to end
	greaseFirst       bool
	paramsPresented   bool // PresentParams fixed the parameters
	closedEmitted     bool
	preSuspend        State     // the state before the suspension, restored at its end
	firstHeld         bool      // pipe 0 writes nothing until ReleaseFirstFlight
	hsHeld            bool      // the handshake timeout waits for StartHandshakeClock
	bootSetup         bool      // the record with pipe 0's parameters was written
	bootPhase         holdState // the bootstrap activation hold (active_hold.go)
	earlyAccepted     bool
	carrierEarlyIn    bool // the bootstrap carrier delivers early data not yet confirmed by its handshake
	copyMaxData       bool
	peerSeen          bool
	peerZmux          bool
}

// Stats are exact counters of the session.
type Stats struct {
	sessionCounters
	StreamGapsStarted, StreamGapsFilled uint64   // with stream tracing enabled
	StreamGapWait                       Duration // sum over filled gaps
}

// sessionCounters are the counters kept inline on every session.
type sessionCounters struct {
	QualityDeliveryDiscarded                           uint64
	BytesSent, BytesReceived                           uint64
	RecordsSent, RecordsReceived                       uint64
	StreamsOpenedLocal                                 uint64
	StreamsOpenedRemote                                uint64
	DatagramsSent                                      uint64
	DatagramsReceived                                  uint64
	DatagramsDroppedSend                               uint64
	CapsulesSent, CapsuleBytesSent                     uint64
	CapsulesDroppedSend                                CapsuleDrops
	DatagramsDroppedRecv                               uint64
	DatagramDuplicatesDropped                          uint64
	DatagramStaleDropped                               uint64
	DatagramSendDrops                                  DatagramDrops
	DatagramCopiesSent, DatagramCopyBytes              uint64
	DatagramCopyBudgetDropped, DatagramCopyPathDropped uint64
	DatagramCopyIndependenceDropped                    uint64
	AppBytesWritten                                    uint64
	AppBytesRead                                       uint64
	BytesRedundant                                     uint64
	BytesOpportunistic                                 uint64
	DatagramsDroppedLimit                              uint64
	// Datagrams sent and received on carrier datagram channels, also
	// counted in DatagramsSent and DatagramsReceived.
	DatagramsSentChannel     uint64
	DatagramsReceivedChannel uint64
	// Payload bytes of the datagrams counted in DatagramsSent and of
	// those the application received.
	DatagramBytesSent     uint64
	DatagramBytesReceived uint64
	// StreamCreditWaits counts opens that waited for stream-count credit.
	StreamCreditWaits uint64
	// BytesReinjected counts stream bytes sent again after a pipe failed
	// or became suspect, or opportunistically (BytesOpportunistic).
	BytesReinjected uint64
	Penalties       uint64 // pipes penalized
	Reinjections    uint64 // reinjection episodes
	// BytesDuplicateReceived counts stream bytes received again (multipath).
	BytesDuplicateReceived uint64
	PipesAdded             uint64 // attachments, the bootstrap pair included
	PipeFailures           uint64
	JoinAuthFailures       uint64
	JoinReplays            uint64
	HeldArrivals           uint64 // frames other than a held direction's that arrived on a held attachment
	JoinPending            uint64 // peer joins held for the join keys
	JoinBatchDropped       uint64 // first batch frames dropped
	JoinRefusals           uint64 // own joins refused with ZMUX_PIPE_RESOURCE_LIMIT
	Suspensions            uint64
	SuspendedTime          Duration // the current suspension excluded (SessionStats adds it)
	SchedulerAnswers       uint64   // custom scheduler answers that named a pipe and were applied; Wait is not counted
	SchedulerFallbacks     uint64   // answers replaced by the affinity choice
}

type localCount struct {
	next            uint64 // next stream index to allocate
	reserved        uint64 // provisional streams: opened by the application, no identifier yet
	limit           uint64 // peer's MAX_STREAMS
	blocked         uint64 // limit at which STREAMS_BLOCKED was queued (+1)
	blockedReported uint64
}

type remoteCount struct {
	opened      uint64 // highest opened index + 1
	limit       uint64 // advertised MAX_STREAMS
	initial     uint64 // concurrency: the initial stream limit, which credit never lowers
	discarded   uint64
	staged      bool // uni credit not yet raised past the initial limit
	blockedSeen uint64
	reported    uint64 // last MAX_STREAMS encoded, plus one
}

type pendingCtl struct {
	maxData        bool
	maxStreams     [2]bool
	streamsBlocked [2]bool
	dataBlocked    bool
	goaway         bool
	forceMaxData   bool
}

// readDrain: the peer's CONNECTION_CLOSE was processed, and CLOSED, which
// releases the receive buffers, waits within the linger timeout until the
// application has read what its opened and accepted streams received;
// drainLeft counts those streams (recvPart.drainWait).
type readDrainState struct {
	on   bool
	left int
}

type closeFrame struct {
	reason    []byte
	code      uint64
	frameType uint64
	pending   bool
	app       bool
	sentAll   bool
	waitLanes bool // wait until lanes are covered
	// lingering: timers.linger is the linger timeout of step 3, armed once
	// every carrier took CONNECTION_CLOSE; before that it bounds step 1's
	// wait for a carrier that does not take it.
	lingering bool
}

// New creates a session. The bootstrap pipe is attached with AttachBootstrap.
func New(cfg Config, now Time) *Session {
	if cfg.DatagramCopyLimit < 1 {
		panic("zmux: core requires a positive DatagramCopyLimit")
	}
	s := &Session{cfg: cfg, policy: cfg.SessionPolicy, now: now, start: now, streams: make(map[uint64]*Stream), declared: cfg.Declared}
	if cfg.ShapeLimits.Wire != nil || cfg.ShapeBudget.Wire != nil || cfg.ShapeLimits.Profile != nil || cfg.ShapeBudget.Profile != nil {
		s.shapeSess()
	}
	if s.cfg.Local.MaxRecordSize == 0 {
		s.cfg.Local.MaxRecordSize = wire.DefaultMaxRecordSize
	}
	s.peerMaxRecord = wire.DefaultMaxRecordSize
	l := &s.cfg.Local
	s.rem[0] = remoteCount{limit: l.MaxStreamsBidi, initial: l.MaxStreamsBidi}
	s.rem[1] = remoteCount{limit: l.MaxStreamsUni, initial: l.MaxStreamsUni, staged: cfg.StagedUni}
	s.conn.initRecv(l.InitialMaxData)
	loanCap := cfg.ReceiveLoanBudget
	if loanCap == 0 {
		loanCap = defaultLoanCap
	}
	s.conn.rx.account = &recvAccount{loanCap: loanCap}
	if cfg.receiveHold != 0 {
		s.conn.rx.account.memory = newBudgetAllowance(cfg.Budget, int64(cfg.receiveHold-cfg.joinHold-sendWorkingSpace), 0)
		sendCache := min(cfg.SendBuffer, cfg.Local.InitialMaxData*4)
		s.sendMemory = newBudgetAllowance(cfg.Budget, sendWorkingSpace, int64(sendCache))
		s.flightMemory = newBudgetAllowance(cfg.Budget, int64(cfg.joinHold), 0)
		s.datagramMemory = newBudgetAllowance(cfg.Budget, 0, 0)
	}
	s.initConnWin = l.InitialMaxData
	if cfg.Role != RoleAuto {
		s.role, s.roleKnown = cfg.Role, true
	} else if l.Has&wire.HasRole == 0 {
		s.role, s.roleKnown = cfg.TransportRole, true
	}
	s.gates.ResetStreamAt = l.Has&wire.HasResetAt != 0
	if l.Has&wire.HasDatagram != 0 {
		s.gates.MaxDatagram = l.MaxDatagramFrameSize
	}
	s.ping.next = cfg.Test.PingSeqStart
	if cfg.Test.Enabled {
		s.greaseFirst = cfg.Test.GreaseTLV != nil
	} else {
		s.greaseFirst = true
	}
	s.budget.tokens = budgetCap
	s.budget.last = now
	s.timers = timers{handshake: now.Add(cfg.HandshakeTimeout), linger: Never, grace: Never, writeLost: Never}
	if cfg.EarlyCarrier && cfg.EarlyPlainQMux && cfg.EarlyRemembered != nil &&
		!cfg.EarlyRemembered.IsZmux() && s.earlyAllowed() {
		s.startEarly(*cfg.EarlyRemembered)
	}

	if s.firstHeld = cfg.HoldFirstFlight; s.firstHeld {
		s.timers.handshake = Never // it runs from the release
	}
	return s
}

// rand returns the session's random source of non-secret draws, seeded
// from Test.Seed or at random on first use.
func (s *Session) rand() *mrand.Rand {
	if s.rng == nil {
		seed := s.cfg.Test.Seed
		if seed == 0 {
			seed = randUint64()
		}
		s.rng = mrand.New(mrand.NewPCG(seed, seed^0x9e3779b97f4a7c15)) //nolint:gosec // G404: scheduling randomness, seedable for tests
	}
	return s.rng
}

// randUint64 returns a random value (nonces, GREASE).
func randUint64() uint64 {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return binary.BigEndian.Uint64(b[:])
}

// SetNow advances the session clock for API calls; the driver calls it
// with the current time before every API operation.
func (s *Session) SetNow(now Time) {
	if now > s.now {
		s.now = now
	}
}

// Now returns the session's clock.
func (s *Session) Now() Time { return s.now }

// State returns the session state.
func (s *Session) State() State { return s.state }

// Err returns the terminal error, nil while open.
func (s *Session) Err() *SessionError { return s.err }

// Features returns the features in use (valid once established).
func (s *Session) Features() Features { return s.feat }

// Role returns the resolved role and whether it is known.
func (s *Session) Role() (Role, bool) { return s.role, s.roleKnown }

// PeerParams returns the peer's parameters once established.
func (s *Session) PeerParams() (*wire.Params, bool) { return &s.peer, s.peerSeen }

// LocalParams returns what the endpoint sends.
func (s *Session) LocalParams() *wire.Params { return &s.cfg.Local }

// Config returns the configuration.
func (s *Session) Config() *Config { return &s.cfg }

// SessionStats returns a copy of the counters, SuspendedTime including the
// current suspension.
func (s *Session) SessionStats() Stats {
	st := Stats{sessionCounters: s.stats}
	if s.mp != nil && s.mp.gapTrace != nil {
		trace := s.mp.gapTrace
		st.StreamGapsStarted, st.StreamGapsFilled, st.StreamGapWait = trace.started, trace.filled, trace.wait
	}
	if s.state == StateSuspended {
		st.SuspendedTime = Duration(Time(st.SuspendedTime).Add(s.now.Sub(s.suspendedAt)))
	}
	return st
}

// endSuspension adds the suspension that ends now to SuspendedTime; it is
// called before the state leaves SUSPENDED.
func (s *Session) endSuspension() {
	if s.state == StateSuspended {
		s.stats.SuspendedTime = Duration(Time(s.stats.SuspendedTime).Add(s.now.Sub(s.suspendedAt)))
	}
}

// Established reports whether the peer's parameters were processed.
func (s *Session) Established() bool { return s.peerSeen }

// paramsOut reports that pipe 0's record with the local parameters was
// written, or that pipe 0 has no outbound half to write it on.
func (s *Session) paramsOut() bool {
	if s.bootSetup {
		return true
	}
	p := s.pipe(0)
	return p == nil || p.out == nil
}

// handshakeDone reports establishment in the sense of SPEC.md Section 6.1
// step 3, which ends the handshake timeout: the local parameters were
// written and the peer's processed.
func (s *Session) handshakeDone() bool { return s.peerSeen && s.paramsOut() }

func (s *Session) isClosing() bool { return s.state >= StateClosing }

// transportLive reports whether the session still does transport work:
// before CLOSING, and while a graceful close's CONNECTION_CLOSE waits for
// the PIPE_ACK coverage of what was handed to the carriers (SPEC.md
// Section 6.5 step 1). Then records still go (acknowledgements, path
// frames, credit, reinjected and queued data), received ones are counted
// and acknowledged, the path layer's timers run and a failed pipe's
// records are reinjected; only the application's new writes and opens are
// refused, as in every CLOSING session.
func (s *Session) transportLive() bool { return s.state < StateClosing || s.closeFr.waitLanes }

// processPeerParams runs when the first frame of the inbound bootstrap pipe
// decoded.
func (s *Session) processPeerParams(p *wire.Params) *wire.Error {
	s.peer = *p
	s.peerSeen = true
	s.wakeCapacityWaiters() // an unopened stream's credit is the peer's initial window
	s.peerZmux = p.IsZmux()
	l := &s.cfg.Local
	s.feat = Features{}
	f := &s.feat
	// Role negotiation.
	if l.Has&wire.HasRole != 0 && p.Has&wire.HasRole != 0 {
		f.Role = true
		lr, pr := l.Role, p.Role
		switch {
		case lr == wire.RoleAuto && pr == wire.RoleAuto:
			switch {
			case l.RoleNonce > p.RoleNonce:
				s.role = RoleInitiator
			case l.RoleNonce < p.RoleNonce:
				s.role = RoleResponder
			default:
				return &wire.Error{Code: wire.RoleConflict, Reason: "equal role nonces"}
			}
		case lr == wire.RoleAuto:
			switch pr {
			case wire.RoleInitiator:
				s.role = RoleResponder
			case wire.RoleResponder:
				s.role = RoleInitiator
			}
		case pr == wire.RoleAuto || lr != pr:
			s.role = Role(lr)
		default:
			return &wire.Error{Code: wire.RoleConflict, Reason: "both endpoints claim the same role"}
		}
	} else {
		tr := s.cfg.TransportRole
		if tr == RoleAuto || (s.cfg.Role != RoleAuto && s.cfg.Role != tr) {
			return &wire.Error{Code: wire.RoleConflict, Reason: "no transport role"}
		}
		s.role = tr
	}
	s.roleKnown = true
	both := func(bit uint32) bool { return l.Has&bit != 0 && p.Has&bit != 0 }
	f.GoAway = both(wire.HasGoAway)
	f.Preamble = both(wire.HasPreamble)
	f.Priority = both(wire.HasPriority)
	f.LegacyDatagrams = p.LegacyDatagrams
	f.DatagramFamily = both(wire.HasDatagramFamily) && !f.LegacyDatagrams
	f.CarrierDatagrams = both(wire.HasCarrierDatagrams) && l.Has&wire.HasDatagram != 0 && !f.LegacyDatagrams
	f.CarrierDatagramPadding = f.CarrierDatagrams && both(wire.HasCarrierDatagramPadding)
	if both(wire.HasMultipath) {
		const sources = wire.SecretExporter | wire.SecretPSK
		lf, pf := l.SecretFlags&sources, p.SecretFlags&sources
		switch {
		case lf == 0 || pf == 0:
			if s.cfg.SecureFirstPipe {
				return wire.ErrParam("secret flags of a secure first pipe")
			}
			f.JoinSecurityUnavailable = true
		case lf != pf:
			// Never the intersection: a party on the path could clear a flag.
			return wire.ErrParam("differing secret flags")
		default:
			f.Multipath = true
		}
	}
	f.PipeAck = both(wire.HasPipeAck) && !f.Multipath
	f.Hold = f.Multipath && both(wire.HasPipeHold)
	f.AckTime = both(wire.HasAckTime) && f.Acked()
	f.PeerQuality = both(wire.HasPeerQuality) && f.Acked()
	f.Resume = f.Multipath && both(wire.HasResume) && (len(l.Locator) > 0 || len(p.Locator) > 0)
	f.LanesOut = p.Has&wire.HasLanes != 0 && p.MaxLanes > 1 && f.Acked()
	f.LanesIn = l.Has&wire.HasLanes != 0 && l.MaxLanes > 1 && f.Acked()
	s.gates.GoAway = f.GoAway
	s.gates.Priority = f.Priority
	s.gates.Multipath = f.Multipath
	s.gates.PipeAck = f.PipeAck
	s.gates.PeerQuality = f.PeerQuality
	s.gates.Hold = f.Hold
	s.gates.Lanes = f.LanesIn
	s.peerMaxRecord = p.MaxRecordSize
	if p.Has&wire.HasDatagram != 0 {
		s.peerMaxDgram = p.MaxDatagramFrameSize
	}
	s.gates.DatagramAck = f.DatagramFamily && s.peerMaxDgram > 0
	// Flow control from the peer.
	s.conn.sendMax = p.InitialMaxData
	s.sched.releaseConnectionCredit()
	s.loc[0].limit = p.MaxStreamsBidi
	s.loc[1].limit = p.MaxStreamsUni
	if err := s.earlyOutcome(); err != nil {
		return err
	}
	for _, st := range s.streams {
		st.applyPeerParams()
	}
	if f.Acked() {
		s.ack = newAckState(s)
	}
	if f.Multipath {
		if err := s.startMultipath(); err != nil {
			return err
		}
	} else if s.cfg.PSK != nil {
		// No secret will be derived: a deferred PSK this session holds is dropped.
		if s.secretSet {
			clear(s.cfg.PSK)
		}
		s.cfg.PSK, s.secretSet = nil, false
	}
	if s.state == StateEstablishing {
		s.state = StateActive
	}
	if s.paramsOut() {
		s.timers.handshake = Never
	}
	s.noteActivity(s.now)
	s.timers.lastKeepRef = -1
	s.emit(Event{Kind: EvEstablished, Features: *f, Role: s.role})
	s.noteDatagramPath()
	for _, w := range s.estW {
		s.wake(w)
	}
	s.estW = nil
	s.wakeAllWriters()
	s.wakeOpeners()
	return nil
}

// WaitEstablished registers sig until establishment or close.
func (s *Session) WaitEstablished(sig *Signal) bool {
	if s.peerSeen || s.isClosing() {
		return true
	}
	s.estW = append(s.estW, sig)
	return false
}

// idleTimeout is the effective idle timeout.
func (s *Session) idleTimeout() Duration {
	a := s.cfg.IdleTimeout
	if a == 0 {
		a = MulD(int64(s.cfg.Local.MaxIdleTimeout), Millisecond)
	}
	b := MulD(int64(s.peer.MaxIdleTimeout), Millisecond)
	if a == 0 || b != 0 && b < a {
		return b
	}
	return a
}

// srtt is the session SRTT: the largest pipe SRTT, else the initial
// estimate.
func (s *Session) srtt() Duration {
	if s.cfg.Test.RTT > 0 && s.ack == nil {
		return s.cfg.Test.RTT
	}
	if s.ack != nil {
		if r := s.ack.srttMax(); r > 0 {
			return r
		}
	}
	if s.cfg.Test.RTT > 0 {
		return s.cfg.Test.RTT
	}
	return 333 * Millisecond
}

// CloseLimit bounds how long a close waits for the carriers to take
// CONNECTION_CLOSE; after it the carriers are closed and the session ends.
const CloseLimit = Second

// lingerTimeout is min(2 s, max(250 ms, 3 x SRTT)).
func (s *Session) lingerTimeout() Duration {
	return Duration(carrierio.Linger(time.Duration(s.srtt())))
}

// closeWith enters CLOSING and queues CONNECTION_CLOSE fr on every live
// outbound pipe; with fr nil, or without a live outbound pipe, it closes the
// carriers at once (CLOSED). The first error wins.
func (s *Session) closeWith(e *SessionError, fr *closeFrame) {
	if s.state >= StateClosing {
		return
	}
	s.err = e
	s.endSuspension()
	s.state = StateClosing
	s.cancelShaping()
	s.failAllStreams()
	s.wakeAll()
	s.discardAcceptQueues()
	if s.drain.on {
		s.startReadDrain()
	}
	if fr == nil || !s.hasLiveOutbound() {
		if s.drain.on {
			// No CONNECTION_CLOSE to send: linger from the peer's close.
			s.timers.linger = s.now.Add(s.lingerTimeout())
			s.closeFr.sentAll, s.closeFr.lingering = true, true
			s.emitClosedEvent()
			s.checkLingerDone()
			return
		}
		s.finishClose()
		return
	}
	s.closeFr = *fr
	s.closeFr.pending = true
	// A carrier stuck in an earlier write never takes CONNECTION_CLOSE:
	// the hand-off ends CloseLimit after CONNECTION_CLOSE may first be
	// written, whoever closed (an application call, the idle timeout, a
	// protocol error, the end of a shutdown). The wait for lanes comes
	// before it, so the frame always gets its CloseLimit.
	s.timers.linger = s.now.Add(CloseLimit)
	if !e.Remote && (fr.app || fr.code == wire.NoError) && !s.lanesCovered() {
		s.closeFr.waitLanes = true
		s.timers.laneWait = s.now.Add(s.lingerTimeout())
		s.timers.linger = s.timers.laneWait.Add(CloseLimit)
	}
	s.wakeAllWriters()
}

// LimitLaneWait ends the wait for lanes before CONNECTION_CLOSE by at,
// so that a caller bounding its close hands the frame over within its own
// bound: a lane wait that outlasted it would leave the carriers aborted
// with no CONNECTION_CLOSE, and the peer would take its end for a lost
// pipe. At or after at the frame goes now.
func (s *Session) LimitLaneWait(at Time) {
	if !s.closeFr.waitLanes || at >= s.timers.laneWait {
		return
	}
	if at <= s.now {
		s.endLaneWait()
		return
	}
	s.timers.laneWait = at
	s.timers.linger = at.Add(CloseLimit)
}

// endLaneWait ends the wait for lanes before CONNECTION_CLOSE: the
// hand-off has CloseLimit from now.
func (s *Session) endLaneWait() {
	if !s.closeFr.waitLanes {
		return
	}
	s.closeFr.waitLanes = false
	if s.state == StateClosing && s.closeFr.pending {
		s.timers.linger = s.now.Add(CloseLimit)
	}
	s.wakeAllWriters()
}

// Close closes the session with an application error.
// The reason is cut to the Reason Phrase bound (wire.TruncateReason).
func (s *Session) Close(code uint64, reason []byte) {
	phrase := wire.TruncateReason(string(reason))
	s.closeWith(&SessionError{Kind: CloseApplication, Code: code, Reason: phrase},
		&closeFrame{app: true, code: code, reason: []byte(phrase)})
}

// CloseNoError closes the session with a transport CONNECTION_CLOSE of
// NO_ERROR: an endpoint that ends a session the peer has its parameters
// for, before it started.
func (s *Session) CloseNoError() {
	s.closeTransport(&SessionError{Kind: CloseTransport, Code: wire.NoError})
}

// FailInternal closes the session with a transport INTERNAL_ERROR carrying
// reason: a local failure outside the protocol.
func (s *Session) FailInternal(reason string) {
	s.failLocal(&wire.Error{Code: wire.InternalError, Reason: reason})
}

// HoldHandshakeClock stops the handshake timeout of a session made while a
// secure carrier's handshake runs; StartHandshakeClock starts it at that
// carrier's commit point (Gate.Commit): time in the carrier's
// handshake and its Commit is not charged to the session.
func (s *Session) HoldHandshakeClock() {
	if s.state == StateEstablishing && !s.firstHeld {
		s.timers.handshake, s.hsHeld = Never, true
	}
}

// StartHandshakeClock starts a held handshake timeout from now.
func (s *Session) StartHandshakeClock(now Time) {
	s.SetNow(now)
	if s.hsHeld {
		s.hsHeld = false
		if s.state < StateClosing && !s.handshakeDone() {
			s.timers.handshake = now.Add(s.cfg.HandshakeTimeout)
		}
	}
}

// EndInternal ends a failed drive immediately. Cleanup releases owned state
// without scheduling any more protocol writes.
func (s *Session) EndInternal(reason string) {
	if s.state < StateClosed {
		s.err = &SessionError{Kind: CloseTransport, Code: wire.InternalError, Reason: wire.TruncateReason(reason)}
		s.finishClose()
	}
}

// failLocal closes with a locally detected transport error.
func (s *Session) failLocal(e *wire.Error) {
	s.closeTransport(&SessionError{Kind: CloseTransport, Code: e.Code, FrameType: e.FrameType,
		Reason: e.Reason, Details: e.Details})
}

// closeTransport closes with a transport CONNECTION_CLOSE carrying e.
func (s *Session) closeTransport(e *SessionError) {
	s.closeWith(e, &closeFrame{code: e.Code, frameType: e.FrameType, reason: []byte(wire.Phrase(e.Reason, e.Details))})
}

// closeSilently closes without CONNECTION_CLOSE (handshake timeout, pipes
// lost on the single pipe, idle timeout without acknowledgement).
func (s *Session) closeSilently(e *SessionError, graceful bool) {
	if s.state >= StateClosing {
		return
	}
	s.err = e
	s.endSuspension()
	s.state = StateClosing
	s.cancelShaping()
	s.failAllStreams()
	s.wakeAll()
	if graceful {
		// Shut down write sides without frames, then linger reading.
		for _, p := range s.pipes {
			if p.out != nil {
				for _, l := range p.out.lanes {
					if !l.shut {
						l.shut = true
						s.act(Action{Kind: ActShutdown, Pipe: p.id, Lane: l.lane, Dir: DirOut})
					}
				}
			}
		}
		s.timers.linger = s.now.Add(s.lingerTimeout())
		s.emitClosedEvent()
		return
	}
	s.finishClose()
}

// finishClose releases everything and enters CLOSED.
func (s *Session) finishClose() {
	if s.state == StateClosed {
		return
	}
	if s.err != nil && s.state != StateClosing {
		s.failAllStreams()
	}
	s.endSuspension()
	s.state = StateClosed
	s.cancelShaping()
	s.laneTimers.Clear()
	s.paceTimers.Clear()
	s.qualityTimers.Clear()
	if s.shp != nil {
		s.shp.timers.Clear()
		s.shp.delayed = 0
	}
	if s.dg != nil {
		s.dg.reportTimers.Clear()
		s.dg.expiry.Clear()
	}
	if s.mp != nil {
		c := &s.mp.clock
		c.due.Clear()
		c.rtts.Clear()
		c.ptos.Clear()
		c.ping, c.inOnly, c.unilateral = nil, nil, nil
	}
	for _, p := range s.pipes {
		switch {
		case p.in != nil && p.in.closed:
		case p.in != nil && p.in.ccRead && p.in.ended:
			// The peer's CONNECTION_CLOSE and then its end were read before
			// closePipeIfDone ran: the carrier closes gracefully as it
			// would have (SPEC.md Section 6.5 step 4), not by an abort.
			p.in.closed = true
			s.act(Action{Kind: ActClose, Pipe: p.id, Dir: DirBidi, After: s.lingerTimeout()})
		default:
			s.act(Action{Kind: ActAbort, Pipe: p.id, Dir: DirBidi})
		}
	}
	s.timers = timers{handshake: Never, linger: Never, grace: Never, writeLost: Never}
	s.emitClosedEvent()
	s.releaseAll()
	s.conn.rx.account.memory.close()
	s.flightMemory.close()
	s.sendMemory.close()
	s.wakeAll()
}

func (s *Session) emitClosedEvent() {
	for _, e := range s.events[s.evHead:] {
		if e.Kind == EvClosed {
			return
		}
	}
	if s.closedEmitted {
		return
	}
	s.closedEmitted = true
	s.emit(Event{Kind: EvClosed, Err: s.err})
}

func (s *Session) hasLiveOutbound() bool {
	return slices.ContainsFunc(s.pipes, s.canCarryClose)
}

// sendChanged, recvChanged and streamChanged are the only ways the core
// wakes a stream's waiters (the handle's slots, SetSignals): every change of
// what a part's waiter waits for goes through them. sendChanged: the
// sending part's room, credit, progress or end changed (a writer, a
// Flush, a capacity wait). recvChanged: the receiving part has bytes, its
// end or an error. dgramChanged: the stream's datagram queue has one, or
// ended.
// streamChanged: both parts and the stream's datagram flow (the stream's
// end, the session's end, GOAWAY). Each direction has its own slot, so a
// change of one part never wakes the other part's waiter.
func (s *Session) sendChanged(st *Stream) {
	s.wake(st.wsig)
	if st.pkt != nil {
		s.packetDue(st.pkt)
	}
}

func (s *Session) recvChanged(st *Stream) { s.wake(st.rsig) }

func (s *Session) dgramChanged(st *Stream) { s.wake(st.dsig) }

func (s *Session) streamChanged(st *Stream) {
	s.recvChanged(st)
	s.sendChanged(st)
	s.dgramChanged(st)
}

// wakeStreams wakes the waiters of every stream (the session's end).
func (s *Session) wakeStreams() {
	for _, st := range s.streams {
		s.streamChanged(st)
	}
	for _, st := range s.provisional {
		s.streamChanged(st)
	}
}

// wakeAll queues every waiter of the session (close, GOAWAY).
func (s *Session) wakeAll() {
	s.wakeStreams()
	for i := range 2 {
		for _, w := range s.acceptW[i] {
			s.wake(w)
		}
		s.acceptW[i] = nil
		for _, w := range s.openW[i] {
			s.wake(w)
		}
		s.openW[i] = nil
	}
	for _, w := range s.estW {
		s.wake(w)
	}
	s.estW = nil
	s.ping.wakeAll(s)
	if s.dg != nil {
		s.dg.wakeAll(s)
	}
	s.wake(s.bcast)
}

func (s *Session) wakeAllWriters() {
	for _, p := range s.pipes {
		if p.out != nil {
			s.wakePipe(p)
		}
	}
}

// wakePipe publishes output permissions for the pipe's eligible lanes.
func (s *Session) wakePipe(p *Pipe) {
	blocked := false
	for _, l := range p.out.lanes {
		if s.writeWorkOn(p, l) {
			if l.notWritable {
				blocked = true
			} else {
				s.wakeLaneWriter(p, l)
			}
		}
	}
	if blocked && p.mp != nil {
		s.armPathDeadline(p, pathStall)
	}
}

// wakeLaneWriter wakes the writer of lane l of the outbound pipe p.
func (s *Session) wakeLaneWriter(p *Pipe, l *outLane) {
	if !l.notWritable {
		s.requestPoll(p.id, l.lane, p.writeSignal(l))
	}
}

// StreamByID returns a live stream by identifier.
func (s *Session) StreamByID(id uint64) *Stream { return s.streams[id] }

// syntax is the frame syntax the session negotiated.
func (s *Session) syntax() wire.Syntax { return wire.Syntax{AckTime: s.feat.AckTime} }
