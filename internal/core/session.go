package core

import (
	"crypto/rand"
	"encoding/binary"
	mrand "math/rand/v2"
	"slices"
	"time"

	"github.com/zmuxio/zmux-go/internal/carrierio"
	"github.com/zmuxio/zmux-go/internal/shapeacct"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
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
	Role, GoAway, Preamble, Priority, Family, Multipath, PipeAck, Resume bool
	// AckTime: PIPE_ACK carries ACK Time (both sent zmux_ack_time and
	// PIPE_ACK is in use).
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
	uncertainty                Duration
	service                    func(*Pipe, Time) serviceReading
	gates, pathScans           int
	ecfRejected, blestRejected int
	etaFast, etaSlow, bleNeed  float64
	bleRoom                    uint64
}

type packetQueues struct {
	pkts   []*packetQueue // packet streams that hold capsules
	pktDue []*packetQueue // queues to dispatch at the end of the turn
}

type feedbackQueues struct {
	memberChanges  []MemberHealthChange
	qualityUpdates []QualityObservation
}

// Session is the sans-IO state of one zmux session.
type Session struct {
	// retireObserver runs before the session gives a pipe up, nil without.
	retireObserver func(pipe uint64)
	// directionObserver is never nil: delivery is measured with and without
	// a host that logs it. observing: there is one.
	directionObserver func(uint64, Directions, MeasurementField, uint64)
	observing         bool
	// peerLossSeq is the last accepted loss report of each inbound carrier.
	peerLossSeq map[LossScope]uint64

	writeLostErr   error // the write failure that armed timers.writeLost
	carrierKey     any
	carrierRefs    int
	carriers       map[any]int
	capacityWatch  chan struct{}
	workProbe      *workProbe
	streamCapacity int
	streams        map[uint64]*Stream
	ctlHead        *Stream
	ctlTail        *Stream
	copyHead       *Stream // streams with copyMSD set
	noEffect       *noEffectWindow
	rng            *mrand.Rand // rand
	dg             *dgramState
	early          *earlyState
	earlyHold      *earlyHold // provisional sends held after the early flight (holdSends)
	mp             *multiPath // nil unless multipath is in use
	ack            *ackState
	err            *SessionError
	bcast          *Signal // session-level broadcast for waits that watch state
	rxPipe         *Pipe   // the pipe of the record being processed
	published      *logicalMemory
	sendMemory     *budgetAllowance
	openMemory     *budgetAllowance // indexes and preambles of local streams
	*packetQueues
	readers        readerAccount
	history        *historyFunding
	datagramMemory *budgetAllowance
	shp            *shapeSess // nil until a Shaper is set
	sched          scheduler
	q              sessQuality
	*streamQueues

	pendingPeers []*PeerJoin
	members      []*Member
	*feedbackQueues

	pipes            []*Pipe // pipe 0 first
	laneTimers       DeadlineQueue[*Pipe]
	qualityTimers    DeadlineQueue[*Pipe]
	timingTimers     DeadlineQueue[*ackTiming]
	observationBytes uint64
	peerIndices      uint64
	paceTimers       DeadlineQueue[*Pipe]
	events           []Event
	pollRequests     []PollRequest
	wakes            []*Signal
	actions          []Action
	estW             chan struct{}
	pendingParams    *parameterReservation // consumed by the sole terminal observation

	closeFr          closeFrame
	policy           SessionPolicy
	authGeneration   uint64
	ga               goawayState
	ping             pingState
	peer             wire.Params
	conn             connFlow
	cfg              RuntimeConfig
	stats            liveCounters
	rem              [2]remoteCount
	loc              [2]localCount // [bidi, uni]
	timers           timers
	tn               tuneState
	gates            wire.Gates
	budget           budget
	drain            drainState
	healthSeq        uint64
	authorizingPeers int
	memberID         MemberID
	openers          int
	capacitySeq      uint64
	now              Time
	start            Time
	establishedAt    Time
	// Peer limits for sending.
	peerMaxRecord     uint64
	peerMaxDgram      uint64
	dgRecord, dgLimit int    // raw admission ceilings refreshed with path eligibility
	dgPath, dgNative  int    // previous outgoing payload sizing snapshot
	creditStreams     int    // queued MAX_STREAM_DATA controls
	unsent            uint64 // sum of the streams' unsentPayload (syncUnsent): SessionGauges.BytesUnsent
	evHead            int
	acct              shapeacct.Book // the direction's shaping accounts
	localRecvLow      uint64
	localRecvHigh     uint64
	initConnWin       uint64 // the initial session window
	endedAt           Time   // when it was CLOSED
	suspendedAt       Time   // when the current suspension began
	feat              Features
	pend              pendingCtl

	state     State
	role      Role // resolved role (initiator/responder)
	roleKnown bool
	// Flags of the session, kept together.
	dgNativeAvailable bool
	secretSet         bool // SetJoinSecret supplied the deferred PSK
	declared          bool // pipe 0 is known end to end
	greaseFirst       bool
	closedEmitted     bool
	firstHeld         bool // pipe 0 writes nothing until ReleaseFirstFlight
	exchange          parameterExchange
	bootPhase         holdState // the bootstrap activation hold (active_hold.go)
	earlyAccepted     bool
	carrierEarlyIn    bool // the bootstrap carrier delivers early data not yet confirmed by its handshake
	earlyPlainContext bool // the carrier bound that early data to a plain QMux resumption context
	copyMaxData       bool
	peerZmux          bool
}

// Stats are exact counters of the session.
type Stats struct {
	packetCounters
	pathCounters
	sessionCounters
	StreamGapsStarted, StreamGapsFilled uint64   // with stream tracing enabled
	StreamGapWait                       Duration // sum over filled gaps
}

// Only counters usable before negotiation or on ordinary streams are
// inline. Snapshots own their values even when a capability was never used.
type liveCounters struct {
	sessionCounters
	*packetCounters
	*pathCounters
}

func (s *Session) pathStats() *pathCounters {
	if s.stats.pathCounters == nil {
		s.stats.pathCounters = new(pathCounters)
	}
	return s.stats.pathCounters
}

type sessionCounters struct {
	QualityDeliveryDiscarded     uint64
	BytesSent, BytesReceived     uint64
	RecordsSent, RecordsReceived uint64
	StreamsOpenedLocal           uint64
	StreamsOpenedRemote          uint64
	AppBytesWritten              uint64
	AppBytesRead                 uint64
	// StreamCreditWaits counts opens that waited for stream-count credit.
	StreamCreditWaits uint64
	PipesAdded        uint64 // attachments, the bootstrap pair included
}

func (s *Session) packetStats() *packetCounters {
	if s.stats.packetCounters == nil {
		s.stats.packetCounters = new(packetCounters)
	}
	return s.stats.packetCounters
}

type packetCounters struct {
	PacketResourceRefusals, DatagramsDroppedResource uint64
	DatagramsDroppedSend                             uint64
	CapsulesSent, CapsuleBytesSent                   uint64
	CapsulesDroppedSend                              CapsuleDrops
	DatagramsDroppedRecv                             uint64
	DatagramSendDrops                                DatagramDrops

	DatagramsSent                                      uint64
	DatagramsReceived                                  uint64
	DatagramDuplicatesDropped                          uint64
	DatagramStaleDropped                               uint64
	DatagramReceiveDrops                               DatagramDrops
	DatagramCopiesSent, DatagramCopyBytes              uint64
	DatagramCopyBudgetDropped, DatagramCopyPathDropped uint64
	DatagramCopyIndependenceDropped                    uint64
	DatagramsDroppedLimit                              uint64
	// Datagrams sent and received on carrier datagram channels, also
	// counted in DatagramsSent and DatagramsReceived.
	DatagramsSentChannel     uint64
	DatagramsReceivedChannel uint64
	// Payload bytes of the datagrams counted in DatagramsSent and of
	// those the application received.
	DatagramBytesSent     uint64
	DatagramBytesReceived uint64
}

type pathCounters struct {
	BytesRedundant     uint64
	BytesOpportunistic uint64
	// BytesReinjected counts stream bytes sent again after a pipe failed
	// or became suspect, or opportunistically (BytesOpportunistic).
	BytesReinjected uint64
	Penalties       uint64 // pipes penalized
	Reinjections    uint64 // reinjection episodes
	// BytesDuplicateReceived counts stream bytes received again (multipath).
	BytesDuplicateReceived uint64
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
	announced       uint64 // next index whose first frame may be emitted
	reserved        uint64 // provisional streams: opened by the application, no identifier yet
	limit           uint64 // peer's MAX_STREAMS
	blocked         uint64 // limit at which STREAMS_BLOCKED was queued (+1)
	blockedReported uint64
}

type remoteCount struct {
	opened      uint64 // highest opened index + 1
	limit       uint64 // advertised MAX_STREAMS
	initial     uint64 // concurrency funded for publication
	discarded   uint64
	target      uint64      // desired concurrency
	floor       uint64      // slots retained when the direction drains
	slots       uint64      // charged peer stream slots
	wait        *BudgetWait // budget generation that could not fund a slot
	staged      bool        // uni credit waits for the first accept
	activating  bool        // first accept is still funding its target
	resend      bool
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

// After a peer close, left counts streams still awaiting acceptance or
// consumption of received data or ends (recvPart.drainWait).
type drainState struct {
	left         int
	outstanding  int // reliable batches already in the carrier at close
	writeErr     error
	unsent       uint64 // payload discarded at the close
	discards     bool   // the close discarded payload or a stream's end
	on           bool
	carriersDone bool
	outcome      DrainOutcome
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
	s := &Session{cfg: cfg.runtimeConfig(), policy: cfg.SessionPolicy, now: now, start: now, declared: cfg.Declared}
	s.cfg.ShapeLimits = cfg.ShapeLimits.Clone()
	if cfg.ShapeBudget == nil {
		s.cfg.ShapeBudget = new(shaping.Budget) // unset resolves to Lightweight
	} else if cfg.ShapeBudget != shapeacct.LightweightBudget() {
		b := cfg.ShapeBudget.Clone()
		s.cfg.ShapeBudget = &b
	}
	if (cfg.ShapeBudget == nil || cfg.ShapeBudget == shapeacct.LightweightBudget()) && len(cfg.ShapeLimits.Accounts) == 0 {
		s.book().StartLightweight()
	} else {
		s.installAccounts()
	}
	s.installFactory(cfg.ShapeFactory, nil)
	if s.cfg.Local.MaxRecordSize == 0 {
		s.cfg.Local.MaxRecordSize = wire.DefaultMaxRecordSize
	}
	s.peerMaxRecord = wire.DefaultMaxRecordSize
	l := &s.cfg.Local
	s.rem[0] = remoteCount{limit: l.MaxStreamsBidi, initial: l.MaxStreamsBidi}
	s.rem[1] = remoteCount{limit: l.MaxStreamsUni, initial: l.MaxStreamsUni, staged: cfg.StagedUni}
	for i := range s.rem {
		r := &s.rem[i]
		r.target, r.floor = r.initial, r.initial
		if r.staged {
			r.target = max(r.target, cfg.UniTarget)
		}
		if cfg.receiveHold != 0 {
			r.target, r.slots = cfg.receiveTargets[i], cfg.receiveSlots[i]
		}
	}
	s.directionObserver = func(uint64, Directions, MeasurementField, uint64) {}
	s.conn.initRecv(l.InitialMaxData)
	loanCap := cfg.ReceiveLoanBudget
	if loanCap == 0 {
		loanCap = defaultLoanCap
	}
	s.conn.rx.account = &recvAccount{loanCap: loanCap}
	if cfg.receiveHold != 0 {
		rxFloor := int64(cfg.receiveHold - cfg.joinHold - sendWorkingSpace - openWorkingSpace)
		if cfg.joinHold != 0 {
			rxFloor -= historyFloor
			s.history = &historyFunding{newBudgetAllowance(cfg.Budget, historyFloor), newBudgetAllowance(cfg.Budget, 0)}
			s.history.growth.kind = historyGrowth
		}
		s.conn.rx.account.memory = newBudgetAllowance(cfg.Budget, rxFloor)

		s.conn.rx.account.memory.credit = int64(l.InitialMaxData * receiveCreditCost)
		s.sendMemory = newSendAllowance(cfg.Budget)
		s.openMemory = newBudgetAllowance(cfg.Budget, openWorkingSpace)
		cfg.Budget.mu.Lock()
		s.readers.floor = int64(cfg.joinHold)
		cfg.Budget.changeReaders(0, s.readers.floor, s.readers.floor)
		cfg.Budget.outstanding += l.InitialMaxData
		s.registerReceiver()
		cfg.Budget.generation++
		cfg.Budget.unlock()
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
	s.ping.next = cfg.tracePingSeqStart()
	if cfg.traceEnabled() {
		s.greaseFirst = cfg.traceGreaseTLV() != nil
	} else {
		s.greaseFirst = true
	}
	s.budget.tokens = budgetCap
	s.budget.last = now
	handshake := now.Add(cfg.HandshakeTimeout)
	if cfg.HandshakeDeadline != nil {
		handshake = Time(cfg.HandshakeDeadline.Sub(cfg.ClockOrigin))
	}
	s.timers = timers{handshake: handshake, linger: Never, grace: Never, writeLost: Never}
	if cfg.EarlyCarrier && cfg.EarlyPlainQMux && cfg.EarlyRemembered != nil &&
		!cfg.EarlyRemembered.HasZmuxEvidence() && s.earlyAllowed() {
		s.startEarly(*cfg.EarlyRemembered)
	}

	if s.firstHeld = cfg.HoldFirstFlight; s.firstHeld || cfg.HoldHandshake {
		s.timers.handshake = Never // it runs from the release or ArmHandshake
	}
	return s
}

// rand returns the session's random source of non-secret draws.
func (s *Session) rand() *mrand.Rand {
	if s.rng == nil {
		s.rng = schedulingRand(randUint64())
	}
	return s.rng
}

func schedulingRand(seed uint64) *mrand.Rand {
	return mrand.New(mrand.NewPCG(seed, seed^0x9e3779b97f4a7c15)) //nolint:gosec // G404: scheduling randomness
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
	if over := s.underPressure(); over != s.conn.rx.pressure {
		s.conn.rx.pressure = over
		if over {
			s.trimPeak()
		}
	}
}

// Now returns the session's clock.
func (s *Session) Now() Time { return s.now }

// State returns the session state.
func (s *Session) State() State { return s.state }

// Err returns the terminal error, nil while open.
func (s *Session) Err() *SessionError { return s.err }

// Features returns the features in use (valid once established).
func (s *Session) Features() Features {
	if !s.Established() {
		return Features{}
	}
	return s.feat
}

// Role returns the resolved role and whether it is known.
func (s *Session) Role() (Role, bool) { return s.role, s.roleKnown }

// PeerParams returns the validated peer parameters, even if our write is pending.
func (s *Session) PeerParams() (*wire.Params, bool) { return &s.peer, s.hasPeer() }

// LocalParams returns what the endpoint sends.
func (s *Session) LocalParams() *wire.Params { return &s.cfg.Local }

// Config borrows the live settings. Callers must not mutate them.
func (s *Session) Config() *RuntimeConfig { return &s.cfg }

// SessionStats returns a copy of the counters, SuspendedTime including the
// current suspension.
func (s *Session) SessionStats() Stats { return s.StatsAt(s.now) }

// StatsAt is SessionStats with a current suspension counted up to now.
func (s *Session) StatsAt(now Time) Stats {
	st := Stats{sessionCounters: s.stats.sessionCounters}
	if c := s.stats.packetCounters; c != nil {
		st.packetCounters = *c
	}
	if c := s.stats.pathCounters; c != nil {
		st.pathCounters = *c
	}
	if s.mp != nil && s.mp.gapTrace != nil {
		trace := s.mp.gapTrace
		st.StreamGapsStarted, st.StreamGapsFilled, st.StreamGapWait = trace.started, trace.filled, trace.wait
	}
	if s.state == StateSuspended {
		st.SuspendedTime = Duration(Time(st.SuspendedTime).Add(now.Sub(s.suspendedAt)))
	}
	return st
}

// endSuspension adds the suspension that ends now to SuspendedTime; it is
// called before the state leaves SUSPENDED.
func (s *Session) endSuspension() {
	if s.state == StateSuspended {
		stats := s.pathStats()
		stats.SuspendedTime = Duration(Time(stats.SuspendedTime).Add(s.now.Sub(s.suspendedAt)))
	}
}

// Both orders of the exchange converge here. Only processing valid peer
// parameters and a successful local write advance it. A submitted batch,
// an ACK or the disappearance of a pipe cannot complete the handshake.
type parameterExchange uint8

const (
	awaitingBoth parameterExchange = iota
	awaitingLocal
	awaitingPeer
	exchanged
)

func (s *Session) hasPeer() bool { return s.exchange == awaitingLocal || s.exchange == exchanged }

// Established reports successful completion of both sides of the exchange.
func (s *Session) Established() bool { return s.exchange == exchanged }

// EstablishedAt is the commit time, valid when Established reports true.
func (s *Session) EstablishedAt() Time { return s.establishedAt }

func (s *Session) parametersWritten() {
	if s.state != StateEstablishing || s.expireHandshake() {
		return
	}
	switch s.exchange {
	case awaitingBoth:
		s.exchange = awaitingPeer
	case awaitingLocal:
		s.establish()
	case awaitingPeer, exchanged:
	}
}

// establish is the single commit of the exchange. Peer parameters already
// determine how to decode input, including an ACK of a still pending write.
// Only a successful commit starts the path layer and session clocks.
func (s *Session) establish() {
	// parametersWritten enforces the local write deadline. A peer record
	// processed before the timer verdict completes the exchange first.
	if s.state != StateEstablishing {
		return
	}
	if s.feat.Multipath {
		if err := s.startMultipath(); err != nil {
			s.failLocal(err)
			return
		}
	}
	s.exchange = exchanged
	s.establishedAt = s.now
	s.timers.handshake = Never
	s.enterService()
	s.timers.lastKeepRef = -1
	s.noteActivity(s.now)
	s.emit(Event{Kind: EvEstablished, Features: s.feat, Role: s.role})
	if s.mp != nil {
		if p := s.pipe(0); p != nil && p.mp.keepalivePeer {
			s.holdChanged(p, false, false, false)
		}
	}
	s.wakeEstablishment()
	// Frames can arrive while the carrier still owes completion of our
	// parameters. Only now can the application consume the queued input.
	s.WakeAcceptWaiters(true)
	s.WakeAcceptWaiters(false)
	if d := s.dg; d != nil && len(d.recv) > 0 {
		for _, w := range d.recvW {
			s.wake(w)
		}
	}
	s.wakeCapacityWaiters()
	s.resolveDatagrams()
	s.noteDatagramPath()
	s.wakeAllWriters()
	s.wakeOpeners()
}

// A GOAWAY fence survives both the parameter exchange and a suspension.
func (s *Session) enterService() {
	s.state = StateActive
	if s.ga.sent || s.ga.received {
		s.state = StateDraining
	}
}

func (s *Session) isClosing() bool { return s.state >= StateClosing }

// transportLive reports whether the session still does transport work:
// before CLOSING, and while a graceful close's CONNECTION_CLOSE waits for
// the PIPE_ACK coverage of what was handed to the carriers.
// Then records still go (acknowledgements, path
// frames, credit, reinjected and queued data), received ones are counted
// and acknowledged, the path layer's timers run and a failed pipe's
// records are reinjected; only the application's new writes and opens are
// refused, as in every CLOSING session.
func (s *Session) transportLive() bool { return s.state < StateClosing || s.closeFr.waitLanes }

// processPeerParams runs when the first frame of the inbound bootstrap pipe
// decoded.
func (s *Session) processPeerParams(p *wire.Params) *wire.Error {
	s.peer = *p

	if !p.IsZmux() {
		// A plain QMux peer: its other zmux
		// parameters, validated as sent, take part in nothing.
		s.peer.Has &^= wire.HasAnyZmux
		p = &s.peer
	}
	s.refreshProbeDeadlines() // the idle timeout is known now
	s.peerZmux = p.IsZmux()
	if s.peerZmux {
		// The initial probe may have charged the plain QMux sliding window.
		// A zmux peer never consults that window again.
		s.noEffect = nil
	}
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
	f.Family = both(wire.HasFamily)
	f.CarrierDatagrams = both(wire.HasCarrierDatagrams) && l.Has&wire.HasDatagram != 0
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
	s.gates.Lanes = f.LanesIn
	s.peerMaxRecord = p.MaxRecordSize
	if p.Has&wire.HasDatagram != 0 {
		s.peerMaxDgram = p.MaxDatagramFrameSize
	}
	s.gates.DatagramAck = f.Family && s.peerMaxDgram > 0
	// Flow control from the peer.
	s.conn.sendMax = p.InitialMaxData
	s.sched.releaseConnectionCredit()
	s.loc[0].limit = p.MaxStreamsBidi
	s.loc[1].limit = p.MaxStreamsUni
	if err := s.earlyOutcome(); err != nil {
		return err
	}
	if f.Acked() {
		s.ack = newAckState(s)
	}
	if f.Multipath {
		s.prepareMultipath()
	} else if s.cfg.PSK != nil {
		// The peer ruled out this source. A deferred key is ours to erase.
		if s.secretSet {
			clear(s.cfg.PSK)
		}
		s.cfg.PSK, s.secretSet = nil, false
	}
	if s.exchange == awaitingPeer {
		s.establish()
	} else {
		s.exchange = awaitingLocal
		s.wakeAllWriters()
	}
	for _, st := range s.streams {
		st.applyPeerParams()
	}
	return nil
}

// All callers wait for the same transition. Cancelled callers leave no
// registration behind, even on a long-running bootstrap.
func (s *Session) wakeEstablishment() {
	if s.estW != nil {
		close(s.estW)
		s.estW = nil
	}
}

// WaitEstablished returns nil when establishment or close is observable.
func (s *Session) WaitEstablished() <-chan struct{} {
	if s.Established() || s.isClosing() {
		return nil
	}
	if s.estW == nil {
		s.estW = make(chan struct{})
	}
	return s.estW
}

// IdleTimeout is the effective idle timeout, 0 when there is none.
func (s *Session) IdleTimeout() Duration { return s.idleTimeout() }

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
	if s.cfg.traceRTT() > 0 && s.ack == nil {
		return s.cfg.traceRTT()
	}
	if s.ack != nil {
		if r, ok := s.ack.srttMax(); ok {
			return r
		}
	}
	if s.cfg.traceRTT() > 0 {
		return s.cfg.traceRTT()
	}
	return unobservedRTT
}

// CloseLimit bounds how long a close waits for the carriers to take
// CONNECTION_CLOSE. Only carriers that missed the bound are aborted.
const CloseLimit = Second

// PipeLinger is how long the carrier of pipe id may take to end once closed:
// lingerTimeout, where the SRTT of that pipe counts although it failed.
func (s *Session) PipeLinger(id uint64) time.Duration {
	d := s.srtt()
	if p := s.pipe(id); p != nil {
		if r, ok := p.srtt(); ok {
			d = max(d, r)
		}
	}
	return carrierio.Linger(time.Duration(d))
}

// lingerTimeout is min(2 s, max(250 ms, 3 x SRTT)).
func (s *Session) lingerTimeout() Duration {
	return Duration(carrierio.Linger(time.Duration(s.srtt())))
}

// A closeWait has a sliding inactivity deadline and an absolute limit.
// Acknowledgements, stream recovery and successful reads can move the former.
type closeWait struct {
	deadline, limit Time
}

func (s *Session) beginCloseWait() {
	total := s.idleTimeout()
	if total == 0 {
		total = DefaultIdleTimeout
	}
	s.timers.wait = closeWait{deadline: Never, limit: s.now.Add(min(DefaultIdleTimeout, max(Duration(carrierio.MaxLinger), total)))}
	s.advanceCloseWait()
}

func (s *Session) advanceCloseWait() {
	w := &s.timers.wait
	if s.now >= w.deadline {
		return
	}
	w.deadline = min(w.limit, s.now.Add(Duration(carrierio.MaxLinger)))
	if s.closeFr.waitLanes {
		s.timers.linger = w.deadline.Add(CloseLimit)
	}
}

// closeWith enters CLOSING and queues CONNECTION_CLOSE fr on every live
// outbound pipe; with fr nil, or without a live outbound pipe, it closes the
// carriers at once (CLOSED). The first error wins.
func (s *Session) closeWith(e *SessionError, fr *closeFrame) {
	if s.state >= StateClosing {
		return
	}
	s.prepareDrain()
	s.err = e
	s.endSuspension()
	s.state = StateClosing
	s.NotifyCapacity()
	for _, p := range s.pipes {
		s.releaseTiming(p)
	}
	s.cancelReceiveWaits()
	s.cancelShaping()
	s.failAllStreams()
	s.wakeAll()
	if s.drain.on {
		s.startReadDrain()
	} else {
		s.discardAcceptQueues()
	}
	if fr == nil || !s.hasLiveOutbound() {
		if s.drain.on {
			// No CONNECTION_CLOSE to send: linger from the peer's close.
			s.closeFr.sentAll = true
			s.beginLinger()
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
		s.beginCloseWait()
	}
	s.wakeAllWriters()
}

// LimitLaneWait ends the wait for lanes before CONNECTION_CLOSE by at,
// so that a caller bounding its close hands the frame over within its own
// bound: a lane wait that outlasted it would leave the carriers aborted
// with no CONNECTION_CLOSE, and the peer would take its end for a lost
// pipe. At or after at the frame goes now.
func (s *Session) LimitLaneWait(at Time) {
	if !s.closeFr.waitLanes || at >= s.timers.wait.limit {
		return
	}
	if at <= s.now {
		s.endLaneWait()
		return
	}
	w := &s.timers.wait
	w.limit = at
	w.deadline = min(w.deadline, at)
	s.timers.linger = w.deadline.Add(CloseLimit)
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

func (s *Session) cancelAccepts() {
	if s.state == StateClosing && s.drain.on {
		s.discardAcceptQueues()
		s.checkLingerDone()
	}
}

// Close closes the session with an application error.
// The reason is cut to the Reason Phrase bound (wire.TruncateReason).
func (s *Session) Close(code uint64, reason []byte) {
	s.cancelAccepts()
	phrase := wire.TruncateReason(string(reason))
	s.closeWith(&SessionError{Kind: CloseApplication, Code: code, Reason: phrase},
		&closeFrame{app: true, code: code, reason: []byte(phrase)})
}

// CloseTransport sends a transport close before the session starts.
func (s *Session) CloseTransport(code uint64) {
	s.closeTransport(&SessionError{Kind: CloseTransport, Code: code})
}

// CancelSetup requests a transport close unless the absolute handshake
// deadline has already won, in which case the carrier ends silently.
func (s *Session) CancelSetup() {
	if !s.expireHandshake() {
		s.CloseTransport(wire.NoError)
	}
}

// FailInternal closes the session with a transport INTERNAL_ERROR carrying
// reason: a local failure outside the protocol.
func (s *Session) FailInternal(reason string) {
	s.failLocal(&wire.Error{Code: wire.InternalError, Reason: reason})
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
	s.prepareDrain()
	s.err = e
	s.endSuspension()
	s.state = StateClosing
	s.NotifyCapacity()
	for _, p := range s.pipes {
		s.releaseTiming(p)
	}
	s.cancelReceiveWaits()
	s.cancelShaping()
	s.failAllStreams()
	s.wakeAll()
	s.discardAcceptQueues()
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

// Carrier linger ends independently of the application read drain.
func (s *Session) closeCarriers() {
	if s.drain.carriersDone {
		return
	}
	s.drain.carriersDone = true
	for _, p := range s.pipes {
		switch {
		case p.in != nil && p.in.closed:
		case p.in != nil && p.in.ccRead && p.in.ended:
			// The peer's CONNECTION_CLOSE and then its end were read before
			// closePipeIfDone ran: the carrier closes gracefully as it
			// would have, not by an abort.
			p.in.closed = true
			s.act(Action{Kind: ActClose, Pipe: p.id, Dir: DirBidi, After: s.lingerTimeout()})
		default:
			s.act(Action{Kind: ActAbort, Pipe: p.id, Dir: DirBidi})
		}
	}
}

// finishClose releases everything and enters CLOSED.
func (s *Session) finishClose() {
	if s.state == StateClosed {
		return
	}
	if s.err != nil && s.state != StateClosing {
		s.prepareDrain()
		s.failAllStreams()
	}
	s.endSuspension()
	if s.drain.outcome == DrainPending {
		// A carrier that never reported its result outlived the close bound.
		s.drain.outcome = DrainUnknown
	}
	for _, p := range s.pipes {
		s.settleStall(p, s.now)
	}
	s.state, s.endedAt = StateClosed, s.now
	s.discardAcceptQueues()
	s.drain.left = 0
	s.drain.on = false
	s.cancelReceiveWaits()
	s.cancelShaping()
	s.laneTimers.Clear()
	s.paceTimers.Clear()
	s.qualityTimers.Clear()
	for _, p := range s.pipes {
		s.releaseAckStorage(p)
		s.releaseTiming(p)
	}
	if s.shp != nil {
		s.shp.timers.Clear()
		s.shp.delayed = 0
	}
	if s.dg != nil {
		s.releaseDatagramWindow()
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
	s.closeCarriers()
	s.timers = timers{handshake: Never, linger: Never, grace: Never, writeLost: Never}
	s.emitClosedEvent()
	s.releaseAll()
	if b := s.cfg.Budget; b != nil && s.cfg.receiveHold != 0 {
		for i := range s.rem {
			r := &s.rem[i]
			s.releaseSlots(r.slots)
			r.slots = 0
		}
	}
	s.unregisterReceiver()
	s.conn.rx.account.memory.close()
	if s.history != nil {
		for _, p := range s.pipes {
			s.releaseHistory(p)
		}
		if s.mp != nil && s.mp.prefixScheduler != nil {
			s.mp.prefixScheduler = nil
			s.history.base.adjust(-historySchedulerCost)
		}
		s.history.base.close()
		s.history.growth.close()
	}
	s.closeReaders()
	s.sendMemory.close()
	s.openMemory.close()
	s.PublishMemory()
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
	if sig := st.wsig; sig != nil {
		terminal := (sig.Funding != nil || st.observed()) && !s.writable(st)
		for w := sig; w != nil; w = w.next {
			if terminal {
				w.Funding.Cancel()
			} else if w.turn || w.credit != 0 && !s.CapacityReady(st, w.credit) {
				continue
			}
			s.wakeOne(w)
		}
	}
	if st.optional().pkt != nil {
		s.packetDue(st.optional().pkt)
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
	for _, st := range s.provisionalStreams() {
		s.streamChanged(st)
	}
}

// wakeAll queues every waiter of the session (close, GOAWAY).
func (s *Session) wakeAll() {
	s.wakeStreams()
	if s.streamQueues != nil {
		for i := range s.acceptW {
			for _, w := range s.acceptW[i] {
				s.wake(w)
			}
			s.acceptW[i] = nil
		}
		s.releaseOpeners()
	}
	s.wakeEstablishment()
	s.ping.wakeAll(s)
	for _, p := range s.pipes {
		if p.mp != nil {
			p.mp.ping.wakeAll(s)
		}
	}
	if s.dg != nil {
		s.dg.wakeAll(s)
	}
	s.wake(s.bcast)
}

func (s *Session) wakeAllWriters() {
	for _, p := range s.pipes {
		// Every writer gets a new decision, including those waiting for an ACK.
		if p.mp != nil && p.mp.placementWait {
			p.mp.placementWait = false
			s.armPathDeadline(p, pathPlacement)
		}
		if p.out != nil {
			s.wakePipe(p)
		}
	}
}

// wakePipe publishes output permissions for the pipe's eligible lanes and
// reports whether it woke a writer.
func (s *Session) wakePipe(p *Pipe) bool {
	blocked, woke := false, false
	for _, l := range p.out.lanes {
		if l.notWritable {
			blocked = blocked || l.stallAt != Never || s.writeWorkOn(p, l)
		} else if s.writeWorkOn(p, l) {
			s.wakeLaneWriter(p, l)
			woke = true
		}
	}
	if blocked && p.mp != nil {
		s.armPathDeadline(p, pathStall)
	}
	return woke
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
