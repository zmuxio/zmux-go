package core

import (
	"github.com/zmuxio/zmux-go/internal/join"
	"github.com/zmuxio/zmux-go/internal/wire"
)

// The path layer of a multipath session, with resume. Negotiation reserves
// the protocol state for frames in the first flight. The bootstrap directions
// remain NONE until establishment. Single-pipe sessions never allocate it.

// OutState is the state of an outbound pipe direction.
type OutState uint8

const (
	OutNone OutState = iota
	OutJoining
	OutActive
	OutSuspect
	OutDraining
	OutFailed
	OutClosed
	OutRetired // reported only: the attachment was retired
)

var outStateNames = [...]string{"NONE", "JOINING", "ACTIVE", "SUSPECT", "DRAINING", "FAILED", "CLOSED", "RETIRED"}

func (o OutState) String() string { return outStateNames[o] }

// InState is the state of an inbound pipe direction.
type InState uint8

const (
	InNone InState = iota
	InJoining
	InOpen
	InEnded
	InRetired // reported only: the attachment was retired
)

var inStateNames = [...]string{"NONE", "JOINING", "OPEN", "ENDED", "RETIRED"}

func (i InState) String() string { return inStateNames[i] }

// additionalPipes groups join-only keys and the history of non-live pipe
// IDs. Epoch negotiation and pipe zero's
// scheduler work before any join.
type additionalPipes struct {
	bits        map[uint64]bool           // replay bits of peer IDs without state
	pendAbandon map[uint64]pendingAbandon // PIPE_ABANDON owed for IDs without state
	usable      []uint64                  // the Suites of both sets, ascending
	qualityAt   Time                      // next placement or advice refresh
}

type multiPath struct {
	backupAck *ackSnapshot
	keyW      []*Signal // waits for the deferred PSK

	suspendCause error // the pipe loss that suspended the session
	*additionalPipes
	*prefixScheduler
	gapTrace          *streamGapTrace // nil until stream tracing exposes a receive gap
	fateHist          map[fateKey]*history
	openAs            *Pipe // a pipe evaluated as if its carrier took bytes (waitsFor)
	unpaced           *Pipe // the pipe whose rate probe assumes a write opportunity
	control           controlOrder
	deferredControl   bool
	candidateOrder    []*Pipe
	abandonQ, statusQ pathControls
	pairAcks          pathControls
	joinReservations  []*JoinReservation
	usableGroups      []uint64 // the Groups of both sets, ascending; holds Group 2
	// exporter is the exporter value read at establishment, kept only
	// while keysPending: the keys wait for the deferred PSK or the declaration.
	exporter               []byte
	joinW                  []*Signal // local joins the cap or the backoff holds (JoinPrepare)
	tierSince, tierScratch []tierMark
	satRep, satScratch     []satReport
	copyBytes              uint64
	pickQ                  []*Stream // directions waiting for a custom decision

	clock   pathClock
	aff     affinityState
	gateBuf gate      // one-shot readers' gate (bindings, tiers, picks, PipeInfo)
	dec     *decision // the writer's (mpWrite, writeData)
	probe   *decision // anyStreamOn's
	// ep holds the accepted epochs, their join keys and Locators, and the
	// state of the epoch exchange.
	ep            epochs
	replicaBudget *replicaBudget
	pings         [8]Time // when each PIPE_PING of the rate limit may be sent again
	joinPings     [4]Time // the same for the first ones of joined pipes
	rrFill        rrFill  // the session round-robin chunk being filled
	tierAt        Time
	trial         *pathTrial
	trialed       trialPair // the last trial begun
	candidateGen  uint64
	reservedJoins int
	// joinFailures counts own consecutive failed joins.
	joinFailures     uint64
	nextID           uint64 // next own pipe ID
	h                uint64 // highest verified peer pipe ID
	floor            uint64 // peer pipe IDs below it are used; never decreases
	backoffAt        Time   // when the latest refusal backoff began
	backoffUntil     Time
	backoffExp       int
	backoffJoins     int    // own joins started since backoffAt that succeeded and the peer kept
	lastJoinRefused  bool   // no own join succeeded since the latest refusal
	ackSource        uint64 // pipe that sent the latest primary snapshot
	redundantAt      Time   // when the redundant snapshot copy is due
	busyUntil        Time   // traffic frames within the busy window
	stateGen         uint64 // counts pipe state changes (mpHandleTimeout)
	gaps             gapCharges
	gap              uint64 // acknowledged bytes pinned behind an earlier gap
	preFlight        uint64
	retained         uint64 // unacknowledged stream bytes
	pickSerial       uint64
	pickGen          uint64
	inputEpoch       uint64
	pickDeadline     Time
	redundantPending bool

	candidatesValid  bool
	bootstrapRetired bool // pipe zero needs no replay table entry
	keysPending      bool // the keys wait (exporter)
	usePSK           bool // the P source is configured
	ackChanged       bool // snapshot changed since the last copy
	pickWaiting      bool // wake once on the next input
	pickTimer        bool // a direction waits for an answer until pickDeadline
}

type peerEvidence uint8

const (
	peerPending peerEvidence = iota
	peerObserved
	peerDiscarded // the local confirmation attempt failed
)

// sawPeer records the evidence of the peer's attachment of a joined
// attachment, waking the waiters on the first.
func (s *Session) sawPeer(p *Pipe) {
	s.observePeer(p, false)
}

func (s *Session) observePeer(p *Pipe, receiveRecord bool) {
	a := p.mp
	if a == nil || a.peer == peerDiscarded {
		return
	}
	if a.peer == peerObserved {
		if receiveRecord && a.health.receive.proof == HealthProofNone {
			s.commitPipeHealth(p, true)
		}
		return
	}
	a.peer = peerObserved
	s.armPathDeadline(p, pathJoin)
	s.wakePrefix()
	s.commitPipeHealth(p, receiveRecord)
	if a.joinerLocal && p.id != 0 {
		// The peer has our Confirm, and its Reply came in here. A pipe that
		// stalled before owes this one no further proof.
		a.ackedSent = max(a.ackedSent, a.liveAt)
		s.refreshPathTopology()
		s.emit(Event{Kind: EvPipeAttached, Pipe: p.id})
	}
	// Neither a written Reply nor a received Confirm proves that the
	// other endpoint installed the new attachment.
	s.commitReplacement(p)
}

// attach is the per-attachment state of a multipath session.
type attach struct {
	replyAck                   *ackSnapshot
	failCause                  error
	physicalFault              *PhysicalFault
	notified                   uint64      // p.id + 1 while the peer's PIPE_ABANDON fails the pipe
	group                      *join.Group // the key exchange of the pipe's Join
	reply                      *JoinReplyReader
	sendPrio                   *uint64
	sendStandby                *bool
	quality                    *pathQuality // optional placement and advice measurements
	binding                    []byte
	statusQ                    []statusReq // PIPE_STATUS owed
	copyQ                      copyQueue
	pingEnds                   []uint64 // outbound positions after unanswered PIPE_PINGs
	pingThrough, combinedPings uint64
	ping                       pipePing           // the application's measurement
	rttIndex, ptoIndex         Deadline[struct{}] // only the maximum durations are queried
	deadlines                  [pathDeadlineCount]*Deadline[*Pipe]
	health                     pipeHealth
	pathState
	tried     Time
	unproven  Time     // since when trials found no gain
	against   float64  // the least service of the source the last one compared with
	occupied  Duration // how long the last one sent copies and waited for them
	sharing   sharedLink
	prob      probState
	hist      history      // fate group 0
	live      PipeLiveness // the pipe's own liveness settings
	joinEpoch uint64       // the epoch of the authenticated Hello
	// The SESSION_EPOCH frame repeated until the next phase: sent on this pipe
	// (epochSent) at epochAt, again one probe interval later.
	epochAt            Time
	fate               uint64
	attachedAt         Time
	joinDeadline       Time
	replace            uint64 // target ID + 1 until replacement commits, zero for an ordinary slot
	replacedBy         uint64 // ID of the pipe that took over the slot, zero for none
	pingSince          Time
	abandonCode        uint64
	abandonRecvAt      Time
	abandonCodeRecv    uint64
	lingerUntil        Time
	ackedAbandonAt     Time
	drainStart         Time
	dataAt             Time // last arrival of peer data on the pipe
	judged             judgedPipe
	lastAdvance        Time
	ackedSent          Time // latest proven send time of an acknowledged eliciting record
	stallStart         Time // stall that caused the current suspicion
	stallCount         uint64
	stallTime          Duration // spent beyond ackDueAt, settled until stallTo
	stallTo            Time
	stallOf            Time    // tref of the wait counted last
	replaceSeen        Time    // the replaceableAt last announced
	stallQuiet         bool    // input paused for T_suspect during that stall
	unheard            bool    // nothing arrived since sending lost its proof of service
	ackLags            ackLags // stalls that ended while input kept arriving
	altSince           Time    // first evidence during continuous alternative service
	hasAlternative     bool
	heardAt            Time     // the last PIPE_ACK that advanced any lane
	relievedAt         Time     // when a relief let the pipe go, 0 for never
	awaitingProof      bool     // ACTIVE without proof of a post-stall send
	returning          bool     // a proven pipe serves until all before returnEnd is acknowledged
	returnEnd          uint64   // send position at the last return from suspicion
	deliveryAt         Time     // last current-generation cumulative delivery proof
	deliveryCost       Duration // provenCost after applying that ACK
	deliveryGen        uint64
	measuredGen        uint64
	relativeDue        Time
	writeDue           Time
	liveAt             Time
	oldestAt           Time // send time of the oldest unacknowledged ack-eliciting byte
	lastElicit         Time // when an ack-eliciting byte was last sent
	suspectAt          Time
	ackTerm, writeTerm stallTerm
	left               leftFlight
	arrivedAt          Time     // when the peer had the last bytes acknowledged
	passed             bool     // left data to another pipe since it last looked
	busy               busySpan // the last deliveries without an idle moment
	noSampleAt         Time     // samples of bytes sent at or before this are discarded (E2)
	suspectEnd         uint64   // the send order behind them
	suspFloor          Duration // the SuspectFloor in force when the pipe turned suspect
	suspDead           Duration // the DeadTimeout in force then (0: derived, negative: off)
	peerPrio           uint64
	peerSeq            uint64
	recvPrio           uint64
	statusSeq          uint64
	statusWritten      uint64
	weight             uint64
	probOpt            Duration // per-pipe Probation; <0: the session default
	probeH             Duration // H_p of the current probe wait, taken when it started
	probeCut           float64  // the current probe wait is k_eff x (1 - probeCut): in [0, j], or [0, 1] for the first wait of a bootstrap pipe
	revalEnd           uint64
	rrCur              float64
	rrWeight           float64 // scratch for one round-robin decision
	idleArm            uint64  // bytes of the idle copy left

	// Reinjection hold: a new pipe reinjects one chunk until
	// its first acknowledgement or one smoothed RTT.
	penaltyEnd uint64
	holdUntil  Time
	holdSent   uint64

	suspects, failures, reinjectedBytes, oppBytes, pingsSent uint64
	redundantBytes, dupBytes, pingsAnswered                  uint64
	bytesLost                                                uint64 // unacknowledged outbound bytes at the failure

	lastRecord Time
	inAltSince Time // first eligible inbound record after the missed probe interval
	maxGap     Duration
	gapAt      Time
	nextGap    Duration
	sawRecord  bool

	// The settling of the local hold (hold.go): keepaliveGen counts the
	// times this end entered it, keepaliveStatusSeq is the PIPE_STATUS
	// sequence number that carries it (0: the Hello), keepalivePeerApplied
	// and keepaliveSettled its progress; keepaliveWaiters wait for it.
	keepaliveGen            uint64
	keepaliveStatusSeq      uint64
	keepaliveWaiters        []*Signal
	topologyOut, topologyIn bool
	joinEpochKnown          bool
	epochSent               bool
	joinerLocal             bool
	peer                    peerEvidence
	dir                     uint8 // the pipe direction as the joiner states it: 0 up, 1 down, 2 bidi
	out                     OutState
	in                      InState
	hs                      bool      // the Join handshake is running: nothing but it on the carrier
	hold                    holdState // the activation hold: Activating and Failed allow no I/O on the carrier
	mode                    join.Mode
	proven                  bool // the Reply verified and activation is pending
	early                   bool // JoinPrepare found no usable pipe
	held                    bool // a local join waits for room or the backoff
	resLimited              bool // abandoned by the peer with ZMUX_PIPE_RESOURCE_LIMIT
	endsBackoff             bool // counted in backoffJoins
	firstRecord             bool // our first record on the outbound direction is still due
	abandonSent             bool // own PIPE_ABANDON handed to a carrier
	abandonAcked            bool
	abandonRecv             bool
	unilateral              bool
	draining                bool
	drainSuspect            bool
	carrierEnded            bool
	retired                 bool
	unacked                 bool // unacknowledged ack-eliciting bytes exist
	ackWatching             bool
	placementWait           bool // a writer yielded for ACK credit
	lingering               bool
	noSample                bool
	recoveryAcked           bool // cumulative ACK advanced during this suspicion
	suspPing                bool // the pending PIPE_PING is that of a suspicion
	suspHeld                bool // suspFloor and suspDead hold: set on turning suspect
	statusHeld              bool // the owed request was changed while JOINING
	peerStandby             bool
	recvStandby             bool
	takeover                bool
	wasSuspect              bool
	reval                   bool // awaiting revalidation
	revalPing               bool // its PIPE_PING is still to be written
	needPing                bool // a PIPE_PING is owed on this pipe
	penalized               bool // opportunistic penalization: no new data until penaltyEnd is acknowledged
	held1                   bool
	// The hold of the attachment: set by the
	// local host, and by the peer's latest PIPE_STATUS or Hello Status.
	keepaliveLocal       bool
	keepalivePeer        bool
	keepalivePeerApplied bool
	keepaliveSettled     bool
	ownFail              bool // the carrier reports its own failure (CarrierInfo.OwnFailure)
}

// keepaliveOnly reports a held attachment: held in both directions while
// either end holds it.
func (a *attach) keepaliveOnly() bool { return a.keepaliveLocal || a.keepalivePeer }

// peerAttached reports whether the peer has attached the attachment
// (the peer holds it as an attachment of its own): one the endpoint joined
// itself once it has evidence (peerSeen), every other from its creation.
func (a *attach) peerAttached(id uint64) bool {
	return a.peer == peerObserved || !a.joinerLocal || id == 0
}

// prepareMultipath supplies the replay window, positions and retention
// needed even for control and STREAM frames alongside the parameters.
// There is no live route, join secret or failure detector yet.
func (s *Session) prepareMultipath() {
	l, p := &s.cfg.Local, &s.peer
	m := &multiPath{usePSK: l.SecretFlags&wire.SecretPSK != 0, keysPending: true}
	m.usableGroups = wire.Intersect(l.SessionCrypto.Groups, p.SessionCrypto.Groups)
	if s.role == RoleInitiator {
		m.nextID = 2
	} else {
		m.nextID = 1
	}
	s.mp = m
	for _, pp := range s.pipes {
		pp.mp = &attach{live: pp.out.lane(0).info.Liveness, joinEpochKnown: true, mode: s.firstPipeMode(),
			joinerLocal: s.role == RoleInitiator, dir: 2, weight: 1, probOpt: -1,
			ownFail: pp.ownFailure()}
		if pp.single != nil {
			pp.mp.pathState = *pp.single
			if l := pp.out.snd.lim; l != nil {
				l.pathState = &pp.mp.pathState
			}
			pp.single = nil
		}
		pp.mp.rtt = s.initialRTT(pp.id)
	}
}

// multipathActive excludes the provisional history kept for the first flight.
func (s *Session) multipathActive() bool { return s.Established() && s.mp != nil }

// startMultipath activates the bootstrap pair at the exchange commit.
func (s *Session) startMultipath() *wire.Error {
	m := s.mp
	if s.cfg.Local.SecretFlags&wire.SecretExporter != 0 && s.cfg.Exporter != nil {
		b, err := s.cfg.Exporter()
		if err != nil {
			return &wire.Error{Code: wire.InternalError, Reason: "exporter: " + err.Error()}
		}
		m.exporter = b
	}
	if !s.keyInputsMissing() {
		if err := s.deriveKeys(); err != nil {
			return err
		}
	}
	m.busyUntil = s.now.Add(15 * Second)
	for _, pp := range s.pipes {
		a := pp.mp
		a.out, a.in = OutActive, InOpen
		a.attachedAt, a.liveAt, a.lastAdvance, a.lastRecord = s.now, s.now, s.now, s.now
		s.drawProbe(a, pp, true)
		s.syncPipeHealth(pp)
		if s.cfg.PathAdvice {
			s.enablePathQuality(pp)
		}
	}
	s.refreshPathTopology()
	return nil
}

// prepareAdditional activates the join state once, including the keys
// for every epoch still accepted on this session. It also handles
// protocol history arriving before a locally requested attachment.
func (s *Session) prepareAdditional() *additionalPipes {
	m := s.mp
	if m.additionalPipes == nil {
		m.additionalPipes = &additionalPipes{
			bits: make(map[uint64]bool), pendAbandon: make(map[uint64]pendingAbandon),
			usable: wire.Intersect(s.cfg.Local.SessionCrypto.Suites, s.peer.SessionCrypto.Suites),
		}
		for _, e := range m.ep.list {
			if err := s.deriveEpochKeys(e); err != nil {
				s.failLocal(err)
				break
			}
		}
	}
	return m.additionalPipes
}

type pendingAbandon struct {
	code     uint64
	repeated bool
}

func (m *multiPath) owedAbandons() map[uint64]pendingAbandon {
	if m.additionalPipes == nil {
		return nil
	}
	return m.pendAbandon
}

// joinKeys are join_psk of the session's initiator and responder.
type joinKeys struct {
	id   uint64
	i, r []byte
}

// keyInputsMissing reports what keeps a session join pending.
func (s *Session) keyInputsMissing() bool {
	return !s.declared || s.mp.usePSK && s.cfg.DeferredPSK && !s.secretSet
}

// deriveKeys derives the join keys once, from the configured
// sources. session_crypto is built from the local configured value and the value
// received from the peer; the local value is never read back from the wire.
func (s *Session) deriveKeys() *wire.Error {
	m := s.mp
	var psk []byte
	if m.usePSK {
		psk = s.cfg.PSK
	}
	initN, respN := s.cfg.Local.SessionNonce[:], s.peer.SessionNonce[:]
	setI, setR := s.cfg.Local.SessionCrypto, s.peer.SessionCrypto
	if s.role == RoleResponder {
		initN, respN = respN, initN
		setI, setR = setR, setI
	}
	enc, err := join.SessionCrypto(setI, setR)
	if err != nil {
		return wire.ErrParam("zmux_session_crypto")
	}
	e := &epoch{secret: wire.SessionSecret(initN, respN, m.exporter, psk), local: s.cfg.Local.Locator, peer: s.peer.Locator}
	m.ep = epochs{crypto: enc, list: []*epoch{e}, last: -1}
	m.ep.join = e
	if err := s.deriveEpochKeys(e); err != nil {
		return err
	}
	// Only a deferred secret belongs to this session. An admission
	// PSK can still belong to a listener or another session.
	if s.secretSet {
		clear(s.cfg.PSK)
	}
	s.cfg.PSK = nil
	s.cfg.Exporter = nil
	m.exporter, m.keysPending = nil, false
	m.ep.stableSince = s.now
	return nil
}

// deriveEpochKeys derives both join_psk values of every usable Suite of an
// epoch, kept while the epoch is.
func (s *Session) deriveEpochKeys(e *epoch) *wire.Error {
	if s.mp.additionalPipes == nil {
		return nil
	}
	e.keys = make([]joinKeys, 0, len(s.mp.usable))
	for _, id := range s.mp.usable {
		su, ok := join.LookupSuite(id)
		if !ok {
			continue
		}
		ki, e1 := join.PSK(su, e.secret, join.RoleInitiator, s.mp.ep.crypto)
		kr, e2 := join.PSK(su, e.secret, join.RoleResponder, s.mp.ep.crypto)
		if e1 != nil || e2 != nil {
			return &wire.Error{Code: wire.InternalError, Reason: "join keys"}
		}
		e.keys = append(e.keys, joinKeys{id: id, i: ki, r: kr})
	}
	return nil
}

// keysArrived derives the keys when the last missing input came.
func (s *Session) keysArrived() {
	m := s.mp
	if !s.Established() || m == nil || !m.keysPending || s.keyInputsMissing() {
		return
	}
	if err := s.deriveKeys(); err != nil {
		s.failLocal(err)
		return
	}
	s.emit(Event{Kind: EvJoinKeys})
	for _, w := range s.mp.keyW {
		s.wake(w)
	}
	s.mp.keyW = nil
}

// DeclareEndToEnd states that the host proved pipe 0 end to end.
func (s *Session) DeclareEndToEnd() {
	s.declared = true
	s.keysArrived()
}

// SetJoinSecret supplies the deferred PSK (Config.DeferredPSK). Before establishment
// it is kept for it.
func (s *Session) SetJoinSecret(psk []byte) error {
	if s.isClosing() {
		return s.err
	}
	if s.hasPeer() && (!s.feat.Multipath || s.cfg.Local.SecretFlags&wire.SecretPSK == 0) {
		return ErrNotNegotiated
	}
	if s.secretSet {
		return ErrJoinSecretSet
	}
	s.cfg.PSK, s.secretSet = append([]byte(nil), psk...), true
	s.keysArrived()
	return nil
}

// SessionBinding is the session's binding value (wire.SessionBinding),
// nil before establishment or without multipath, whose parameter carries
// the Session Nonces.
func (s *Session) SessionBinding() []byte {
	if !s.multipathActive() {
		return nil
	}
	initN, respN := s.cfg.Local.SessionNonce[:], s.peer.SessionNonce[:]
	if s.role == RoleResponder {
		initN, respN = respN, initN
	}
	return wire.SessionBinding(initN, respN)
}

// JoinPendingNow reports whether the session is join pending.
func (s *Session) JoinPendingNow() bool { return s.multipathActive() && s.mp.keysPending }

// WaitJoinKeys registers sig until the join keys exist or the session
// closes; it reports true when that is already so.
func (s *Session) WaitJoinKeys(sig *Signal) bool {
	if !s.JoinPendingNow() || s.isClosing() {
		return true
	}
	s.mp.keyW = append(s.mp.keyW, sig)
	return false
}

// UnwaitJoinKeys removes sig registered by WaitJoinKeys.
func (s *Session) UnwaitJoinKeys(sig *Signal) {
	if s.mp == nil {
		return
	}
	for i, w := range s.mp.keyW {
		if w == sig {
			s.mp.keyW = append(s.mp.keyW[:i], s.mp.keyW[i+1:]...)
			return
		}
	}
}

// initialRTT starts with the RFC 9002 initial estimate.
func (s *Session) initialRTT(pipe uint64) rttEst {
	d := unobservedRTT
	if s.cfg.traceRTT() > 0 {
		d = s.cfg.traceRTT()
	}
	if v, ok := s.cfg.tracePipeRTT(pipe); ok {
		d = v
	}
	return rttEst{smoothed: d, rttvar: d / 2}
}

// ownParity reports whether a pipe ID has the local endpoint's parity.
func (s *Session) ownParity(id uint64) bool { return (id&1 == 1) == (s.role == RoleResponder) }

// idRetired reports whether a peer-parity pipe ID without attachment state
// was used: its bit is set or it is stale.
func (m *multiPath) idRetired(id uint64) bool {
	if id == 0 && m.bootstrapRetired || m.additionalPipes != nil && m.bits[id] {
		return true
	}
	return m.stale(id)
}

func (m *multiPath) stale(id uint64) bool { return id < m.floor }

// replayReach is how far the replay window extends on each side of h:
// twice its width, since the peer's IDs share one parity.
func (s *Session) replayReach() uint64 {
	return 2 * uint64(max(64, 2*s.policy.Limits.AttachmentLimit()))
}

// inReplayWindow reports whether id is within the bitmap's span.
func (s *Session) inReplayWindow(id uint64) bool {
	return !s.mp.stale(id) && id <= s.mp.h+s.replayReach()
}

// raiseReplay moves h after a verified join and drops what slides out. Only
// here does the floor move: bits below it are gone, so a wider window must
// not reach back over them.
func (s *Session) raiseReplay(id uint64) {
	m := s.mp
	if id <= m.h {
		return
	}
	m.h = id
	if reach := s.replayReach(); id > reach {
		m.floor = max(m.floor, id-reach)
	}
	if m.additionalPipes == nil {
		return
	}
	for k := range m.bits {
		if m.stale(k) {
			delete(m.bits, k)
		}
	}
	for k := range m.pendAbandon {
		if m.stale(k) {
			delete(m.pendAbandon, k)
		}
	}
}

// PipeState returns the states of a pipe's two directions.
func (s *Session) PipeState(id uint64) (out OutState, in InState, ok bool) {
	p := s.pipe(id)
	if p == nil {
		return OutNone, InNone, false
	}
	out, in = s.pipeState(p)
	return out, in, true
}

func (s *Session) pipeState(p *Pipe) (OutState, InState) {
	a := p.mp
	switch {
	case !s.Established():
		return OutNone, InNone
	case s.mp == nil || a == nil:
		return OutActive, InOpen
	case a.retired:
		return OutRetired, InRetired
	}
	return a.out, a.in
}

// sampleOK reports whether bytes sent at sent may give estimator samples:
// not when sent before or at the moment the pipe last became suspect.
func (a *attach) sampleOK(sent Time) bool { return !a.noSample || sent > a.noSampleAt }

// JoinPendingError is ErrJoinPending with what is missing: the end-to-end
// declaration, the deferred PSK, or both.
type JoinPendingError struct{ Declare, Secret bool }

func (e *JoinPendingError) Error() string {
	switch {
	case e.Declare && e.Secret:
		return "zmux: join pending: the first pipe is not declared end to end (DeclareEndToEnd) and the deferred PSK is not set (SetJoinSecret)"
	case e.Secret:
		return "zmux: join pending: the deferred PSK is not set (SetJoinSecret)"
	case e.Declare:
		return "zmux: join pending: the first pipe is not declared end to end (DeclareEndToEnd)"
	}
	return "zmux: join pending"
}

// Is matches ErrJoinPending.
func (e *JoinPendingError) Is(t error) bool { return t == ErrJoinPending }

// joinPendingErr says what keeps the session join pending.
func (s *Session) joinPendingErr() error {
	return &JoinPendingError{Declare: !s.declared, Secret: s.mp != nil && s.mp.usePSK && s.cfg.DeferredPSK && !s.secretSet}
}
