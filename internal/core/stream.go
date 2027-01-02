package core

import (
	"slices"

	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
)

// Sending part states (RFC 9000 Section 3.1).
type sendState uint8

const (
	sendReady sendState = iota
	sendSend
	sendDataSent
	sendDataRecvd
	sendResetSent
	sendResetRecvd
)

// Receiving part states (RFC 9000 Section 3.2).
type recvState uint8

const (
	recvRecv recvState = iota
	recvSizeKnown
	recvDataRecvd
	recvDataRead
	recvResetRecvd
	recvResetRead
)

// Stream is the core state of one stream. All fields are guarded by the
// session lock; handles in the public package wrap it.
type Stream struct {
	sess     *Session
	observer StreamObserver
	// Rarely used state (priority requests, capacity waiters).
	ext     *streamExt
	rsig    *Signal
	wsig    *Signal
	dsig    *Signal // stream datagrams (dgramChanged)
	ctlNext *Stream
	ctlPrev *Stream
	dg      *streamDgrams
	// Scheduler and control links.
	sch   schedLink
	rcv   recvPart
	snd   sendPart
	cnt   streamCounters
	id    uint64
	idSet bool
	local bool
	bidi  bool
	hasS  bool // has a sending part
	hasR  bool // has a receiving part
	// Life cycle.
	offered     bool // peer stream offered through accept
	accepted    bool
	stackReject bool // rejected by the stack, never offered
	discarded   bool
	pinned      bool // identifier pinned, opening frame owed
	openWant    bool // Flush before establishment: opening frame owed once allowed
	opened      bool // first frame emitted (local) or opened (peer)
	cancelled   bool // cancelled before any frame: never on the wire
	replayable  bool
	// Local scheduling priority.
	urgency  uint8
	incr     bool
	forceMSD bool
	copyMSD  bool
	ctl      uint8 // pending control frame bits
	inCtl    bool
	pol      uint8 // scheduling policy + 1; 0: the session's
	redund   int8  // SetRedundant: 1 on, -1 off, 0 the session default
}

// streamCounters are the counts of StreamStats that no other field keeps;
// they are never reset, so a released stream keeps them.
type streamCounters struct {
	acknowledged uint64 // payload acknowledged before freeing the ACK index
	received     uint64 // payload received before freeing the receipt index
	bytesSent    uint64 // payload bytes put into STREAM frames, every copy
	appRead      uint64 // payload bytes returned to the application
}
type streamDgramCounters struct {
	dgSent          uint64
	dgBytesSent     uint64
	dgReceived      uint64
	dgBytesReceived uint64
	dgDropped       uint64 // dropped from the stream's full queue
}

// countFrame counts the payload bytes of a STREAM frame [off, off+n) of
// st that is put into a record, the preamble excluded.
func (st *Stream) countFrame(off, n uint64) {
	if pre := st.snd.preLen; off < pre {
		n -= min64(n, pre-off)
	}
	st.cnt.bytesSent += n
}

// streamExt is the rarely used state of a stream, allocated on first use.
// optional returns the read-only defaults until the first setter calls x.
var emptyStreamExt streamExt

func (st *Stream) optional() *streamExt {
	if st.ext != nil {
		return st.ext
	}
	return &emptyStreamExt
}

type streamExt struct {
	packetEgress *PacketEgressPolicy
	dgOptions    *DatagramOptions
	pkt          *packetQueue // packet stream capsule queue (EnablePacketStream)
	// Local preamble settings (before the first frame; nil: empty).
	pre *wire.PreambleSpec
	// Peer preamble (copied out of the read buffer).
	peerPre *peerPreamble

	// Receiving direction overrides, termination and reliable reset gap.
	initWin, maxWin                      uint64
	stopCode, resetCode, resetRel, relLo uint64
	streamDgramCounters
	// Pending redundant MAX_STREAM_DATA snapshot (Session.copyHead).
	copyNext, copyPrev *Stream
	// The request for the peer's part's priority.
	reqSeq         uint64
	reqSent        uint64 // sequence acknowledged as sent
	reqAcked       uint64
	prioSeqApplied uint64
	reqPrio        bool // a priority request exists
	reqUrgency     uint8
	reqIncr        bool
	openPrio       bool // the opening preamble carried a PRIORITY request
	openUrgency    uint8
	openIncr       bool
	prioApplied    bool
}

func (st *Stream) x() *streamExt {
	if st.ext == nil {
		st.ext = &streamExt{}
	}
	return st.ext
}

// preSpec returns the local preamble settings, allocated on first use.
func (st *Stream) preSpec() *wire.PreambleSpec {
	if st.optional().pre == nil {
		st.x().pre = &wire.PreambleSpec{}
	}
	return st.optional().pre
}

const emptyPreambleSize = 1 // the encoded length alone

// preSize is the encoded size of the local preamble.
func (st *Stream) preSize() int {
	if st.optional().pre == nil {
		return emptyPreambleSize
	}
	return st.optional().pre.Size()
}

type peerPreamble struct {
	openInfo    []byte
	app         []wire.TLV
	hasOpenInfo bool
	hasPrio     bool
	urgency     uint8
	incr        bool
	pipeCarrier bool
}

// pending control bits of a stream.
const (
	ctlMaxStreamData uint8 = 1 << iota
	ctlStop
	ctlReset
	ctlPrio
	ctlBlocked
)

type sendPart struct {
	errState        *StreamError // terminal outcome for writes
	mps             *mpSend      // multipath retention state (nil outside multipath)
	res             *block       // block lent by WriteSpace until CommitWrite, with a reference
	q               sendQ
	pending         uint64 // outstanding bytes of the current write while blocked
	unsentC         uint64 // the part's share of Session.unsent (syncUnsent)
	waiting         waitShare
	sent            uint64 // every byte below was sent at least once
	maxData         uint64 // peer's limit
	blocked         uint64 // limit+1 at which STREAM_DATA_BLOCKED was queued
	blockedReported uint64
	creditHold      *int // the count st is in while it awaits credit (holdCredit)
	preLen          uint64
	boundary        uint64 // SetReliableBoundary (wire offset)
	// Reset state.
	resetCode  uint64
	resetRel   uint64 // reliable size (0: RESET_STREAM)
	stopCode   uint64
	bufLimit   uint64
	appWritten uint64 // application bytes written (excludes the preamble)
	// Ages for tier saturation.
	waitAt      Time // the oldest unsent byte's write
	wwaitAt     Time // the writer's wait for buffer space began
	writeDone   Time
	creditAt    Time // stream credit arrived while data waited for it
	lease       int  // bytes held by a write reservation
	preQueued   uint16
	preReserved uint16 // encoded local preamble, bounded by wire.MaxPreambleSize
	indexFunded bool   // fixed direction allocation, independent of table growth
	big         bool   // last water-filling class recorded by syncUnsent
	state       sendState
	finWr       bool
	finSent     bool
	hasBound    bool
	reset       bool // the application or a STOP_SENDING asked to reset
	resetAt     bool // send RESET_STREAM_AT
	resetSent   bool
	stopped     bool
	wwait       bool
	wwaitSet    bool
}

type recvPart struct {
	errState *StreamError
	arrived  receivedRanges
	buf      recvBuf
	highest  uint64
	final    uint64
	readOff  uint64 // wire offset consumed (read, discarded or preamble)
	window   uint64 // the advertised window: auto-tuning grows it
	use      windowUse

	adv uint64 // advertised limit L

	preSize   uint64
	blockSeen blockedLimit

	state recvState

	finKnown bool
	stopped  bool
	stopSent bool
	reset    bool
	preDone  bool
	// drainWait counts this stream until acceptance and consumption
	// of its buffered data and end.
	drainWait bool
}

// ID returns the identifier and whether it is allocated.
func (st *Stream) ID() (uint64, bool) { return st.id, st.idSet }

// Local reports whether the stream was opened locally.
func (st *Stream) Local() bool { return st.local }

// Bidi reports whether the stream is bidirectional.
func (st *Stream) Bidi() bool { return st.bidi }

// Replayable reports whether the opening frame arrived as carrier early data
// and the carrier handshake has not completed.
func (st *Stream) Replayable() bool { return st.replayable }

// SetSignals installs the waiter slots of the handle: the core wakes them
// (sendChanged, recvChanged) whenever what its waiters wait for changed.
func (st *Stream) SetSignals(r, w, d *Signal) { st.rsig, st.wsig, st.dsig = r, w, d }

func typeIndex(bidi bool) int {
	if bidi {
		return 0
	}
	return 1
}

// streamID composes an identifier (RFC 9000 Section 2.1).
func streamID(idx uint64, bidi, responder bool) uint64 {
	id := idx << 2
	if !bidi {
		id |= 2
	}
	if responder {
		id |= 1
	}
	return id
}

func isLocalID(id uint64, role Role) bool { return (id&1 == 1) == (role == RoleResponder) }

func isBidiID(id uint64) bool { return id&2 == 0 }

// ---- opening ----

// TryOpen checks order and peer slots before funding the empty preamble.
func (s *Session) TryOpen(bidi bool, sig *Signal, slot **BudgetWait) (*Stream, error) {
	var prior *BudgetWait
	if slot != nil {
		prior, *slot = *slot, nil
		if sig != nil {
			sig.Funding = nil
		}
		defer func() {
			if prior != *slot {
				prior.Recycle()
			}
		}()
	}

	if err := s.openErr(); err != nil {
		return nil, err
	}
	t := typeIndex(bidi)
	if s.streamQueues != nil && len(s.openW[t]) != 0 && s.openW[t][0] != sig {
		return nil, ErrStreamLimit
	}
	if s.Established() && !s.openRoom(t) {
		s.markStreamsBlocked(t)
		return nil, ErrStreamLimit
	}
	// Reserve the empty preamble now. A later payload must not consume
	// the bytes that let the scheduler open the stream and drain it.
	prior.Claim()
	if !s.fundWhole(s.openMemory, int64(s.openMinimum()), 0, false, slot, prior) {
		return nil, ErrMemoryBudget
	}
	st := s.newStream(bidi, true)
	if s.openMemory != nil {
		st.snd.indexFunded, st.snd.preReserved = true, emptyPreambleSize
	}
	s.loc[t].reserved++
	st.urgency, st.incr = 3, true
	s.ensureStreamQueues()
	s.provisional = append(s.provisional, st)
	return st, nil
}

func (s *Session) openErr() error {
	if s.err != nil {
		return s.err
	}
	if s.ga.received || s.ga.closeWhenDone {
		return &StreamError{Kind: StreamGoingAway}
	}
	return nil
}

// streamQueues is allocated on the first peer offer or application wait.
func (s *Session) provisionalStreams() []*Stream {
	if s.streamQueues == nil {
		return nil
	}
	return s.provisional
}

type streamQueues struct {
	provisional   []*Stream
	capWaiters    []creditWait
	handoffEvents []HandoffEvent

	roomWaiters    []roomRequest
	roomWatch      []*Stream
	acceptW, openW [2][]*Signal
	acceptQ        [2]fifo[*Stream]
}

func (s *Session) ensureStreamQueues() {
	if s.streamQueues == nil {
		s.streamQueues = new(streamQueues)
	}
}

func (s *Session) releaseOpeners() {
	if s.streamQueues == nil {
		return
	}
	for i := range s.openW {
		for _, w := range s.openW[i] {
			w.Funding.Cancel()
			s.wake(w)
		}
		s.openW[i] = nil
	}
}

// WaitOpen registers sig until credit for an open of this type may exist.
// A waiter that asks again keeps its place (FIFO).
func (s *Session) WaitOpen(bidi bool, sig *Signal) {
	s.ensureStreamQueues()
	t := typeIndex(bidi)
	if !slices.Contains(s.openW[t], sig) {
		s.openW[t] = append(s.openW[t], sig)
	}
}

// OpenersWaiting reports application openers waiting for stream credit.
func (s *Session) OpenersWaiting(bidi bool) bool {
	return s.streamQueues != nil && len(s.openW[typeIndex(bidi)]) > 0
}

// CancelOpenWait removes sig from the open waiters.
// The waiter's turn passes on: it is called when its open succeeded, as
// when it gave up.
func (s *Session) CancelOpenWait(bidi bool, sig *Signal) {
	if s.streamQueues == nil {
		return
	}
	t := typeIndex(bidi)
	s.openW[t] = removeSig(s.openW[t], sig)
	s.wakeOpeners()
}

func removeSig(l []*Signal, sig *Signal) []*Signal {
	for i, w := range l {
		if w == sig {
			copy(l[i:], l[i+1:])
			l[len(l)-1] = nil
			return l[:len(l)-1]
		}
	}
	return l
}

// openRoom reports whether the peer's stream count admits one more
// reservation: the limit counts identifiers ever opened, so the allocated
// ones and the reserved provisional ones are both below it.
func (s *Session) openRoom(t int) bool { return s.loc[t].next+s.loc[t].reserved < s.loc[t].limit }

// wakeOpeners is the one entry of the open waiters: while credit is left
// it wakes the first waiter (FIFO), which re-checks; the next one is woken
// when the first leaves the queue (CancelOpenWait), opened or not.
func (s *Session) wakeOpeners() {
	if s.streamQueues == nil {
		return
	}
	for t := range 2 {
		if (!s.Established() || s.openRoom(t)) && len(s.openW[t]) > 0 && s.openW[t][0].Funding == nil {
			s.wake(s.openW[t][0])
		}
	}
}

func (s *Session) ensureStreamIndex() {
	if s.streams == nil {
		s.streams = make(map[uint64]*Stream)
	}
}

func (s *Session) newStream(bidi, local bool) *Stream {
	s.ensureStreamIndex()
	st := &Stream{sess: s, local: local, bidi: bidi, replayable: !local && s.carrierEarlyIn}
	st.hasS = local || bidi
	if st.hasS {
		st.snd.q.budget = s.sendMemory
	}
	st.hasR = !local || bidi
	if st.hasR {
		s.conn.rx.ensureIndex()
		st.rcv.buf.memory = &s.conn.rx
	}
	return st
}

// openingTurn applies to both STREAM and control frames. Pinning may
// run ahead of emission, independently for each stream type.
func (s *Session) openingTurn(st *Stream) bool {
	if !st.local || st.opened {
		return true
	}
	lc := &s.loc[typeIndex(st.bidi)]
	if st.idSet {
		return st.id>>2 <= lc.announced
	}
	return lc.next == lc.announced
}

// announce releases the next pinned stream as soon as the first frame
// carrying this identifier has been accepted into a batch on p (nil: a
// batch of no particular pipe). Only that stream's opening turn changes.
// Its control frames wake writers as they are queued; data it has to send
// wakes p's writer when p is the session's only pipe. With several pipes
// the next stream may fit only on another, whose writer p's turn need not
// reach (its work can be control alone, or its stream turn held), so
// every writer with work is woken. The check stays inlinable: every
// STREAM and stream control frame passes here, nearly all on streams that
// opened long ago.
func (s *Session) announce(st *Stream, p *Pipe) {
	if st.local && !st.opened {
		s.announceOpening(st, p)
	}
}

func (s *Session) announceOpening(st *Stream, p *Pipe) {
	lc := &s.loc[typeIndex(st.bidi)]
	if st.id>>2 != lc.announced {
		return
	}
	lc.announced++
	if lc.announced >= lc.next {
		return
	}
	next := s.streams[st.id+4]
	if next != nil {
		s.openedCtl(next)
		if !next.sendable() {
			return
		}
	}
	if p == nil || p.out == nil || s.mp != nil || !s.wakePipe(p) {
		s.wakeAllWriters()
	}
}

// allocID allocates the identifier and queues the preamble. A preamble
// above the peer's limit (which may have shrunk since it was set) fails
// the stream locally instead: nothing is sent, and it returns false.
func (s *Session) allocID(st *Stream) bool {
	t := typeIndex(st.bidi)
	if s.loc[t].next >= s.loc[t].limit {
		s.markStreamsBlocked(t)
		return false
	}
	var preamble []byte
	var owner *Buf
	if s.feat.Preamble {
		if lim := s.preambleMax(); uint64(st.preSize()) > lim {
			s.failPreamble(st, lim)
			return false
		}
		var pre wire.PreambleSpec
		if st.optional().pre != nil {
			pre = *st.optional().pre
		}
		if s.greaseFirst {
			if s.cfg.traceEnabled() {
				pre.Grease = s.cfg.traceGreaseTLV()
			} else {
				g := randUint64()
				pre.Grease = &wire.TLV{Type: 0x21 + 0x1f*(g%1000), Value: nil}
			}
			if uint64(pre.Size()) > s.preambleMax() || !st.reservePreamble(pre.Size()) {
				pre.Grease = nil // a later stream carries it
			} else {
				s.greaseFirst = false
			}
		}
		if s.openMemory == nil {
			preamble = make([]byte, 0, pre.Size())
		} else {
			if !st.reservePreamble(pre.Size()) {
				s.failUnopened(st, &StreamError{Kind: StreamMemoryBudget})
				return false
			}
			owner = reservedBacking(s.openMemory, pre.Size())
			st.snd.preReserved = 0
			preamble = owner.B[:0]
		}
		preamble = wire.AppendPreamble(preamble, &pre)
		if pre.HasPriority {
			x := st.x()
			x.openPrio, x.openUrgency, x.openIncr = true, pre.Urgency, pre.Incr
		}
	}
	idx := s.loc[t].next
	s.loc[t].next++
	st.id = streamID(idx, st.bidi, s.role == RoleResponder)
	st.idSet = true
	// Pinning and first emission share this irreversible allocation.
	s.stats.StreamsOpenedLocal++
	if s.Established() && s.dg != nil {
		if f := s.dg.flows[st]; f != nil {
			f.bindID()
		}
	}
	s.dropProvisional(st)
	s.streams[st.id] = st
	s.streamCapacity = max(s.streamCapacity, len(s.streams))
	if s.shp != nil {
		s.shapeStream(shaping.EventStreamOpen, st.id)
	}
	s.localWindowChanged(st, 0, st.rcv.window)
	st.applyPeerParams()
	s.syncWaiting(st) // no longer of an unopened stream
	if len(preamble) != 0 {
		st.snd.preLen = uint64(len(preamble))
		st.snd.q.prepend(preamble, owner)
		s.syncUnsent(st)
	}
	if st.ext != nil {
		st.ext.pre = nil
	}
	s.openedCtl(st)
	if st.snd.cancelledLocally() {
		// A reset with a reliable prefix waited for stream credit.
		s.startReset(st, st.snd.errState.Code, false)
	}
	return true
}

// floorPreamble is the preamble limit assumed while the peer's parameter is
// unknown; a stream above the parameter that then arrives fails before it
// is announced (failPreamble).
const floorPreamble = 1024

// preambleMax is the largest preamble a stream can send: the peer's
// parameter, known or remembered for plain QMux early data,
// else the floor, and no more than the carrier record floor less the 32-byte
// margin for the first STREAM frame's header.
// Every pipe's records are at least the floor, so a preamble within this
// bound fits any pipe, attached now or later, and never stalls.
// openFunding is the memory a local open needs before its first frame: its
// preamble backing and minimum dispatch index.
func (s *Session) openFunding() uint64 { return s.preambleMax() + s.cfg.slotCost() }

const openMinimum = emptyPreambleSize + directionIndexCost

func (s *Session) openMinimum() uint64 { return emptyPreambleSize + s.cfg.slotCost() }

func (s *Session) preambleMax() uint64 {
	lim := uint64(floorPreamble)
	if (s.hasPeer() || s.earlyActive()) && s.peer.Has&wire.HasPreamble != 0 {
		lim = s.peer.Preamble
	}
	return min(lim, preambleRecordMax)
}

// preambleRecordMax is the record floor less the frame-header margin.
const preambleRecordMax = wire.MaxPreambleSize

// preambleErr is the error of a preamble above lim.
func preambleErr(lim uint64) *StreamError {
	return &StreamError{Kind: StreamPreambleTooLarge, Code: lim}
}

// failPreamble fails a stream whose preamble the peer would not accept,
// before it is announced.
func (s *Session) failPreamble(st *Stream, lim uint64) {
	s.failUnopened(st, preambleErr(lim))
}

func (s *Session) failUnopened(st *Stream, e *StreamError) {
	if st.hasS && st.snd.errState == nil {
		st.snd.errState = e
	}
	if st.hasR && st.rcv.errState == nil {
		st.rcv.errState = e
	}
	s.cancelUnopened(st)
}

// editPreamble applies f to the local preamble and keeps the change only
// when the result fits the peer's limit.
func (s *Session) editPreamble(st *Stream, f func(ps *wire.PreambleSpec)) error {
	ps := st.preSpec()
	old := *ps
	f(ps)
	if lim := s.preambleMax(); uint64(ps.Size()) > lim {
		*ps = old
		return preambleErr(lim)
	}
	if !st.reservePreamble(ps.Size()) {
		*ps = old
		return ErrMemoryBudget
	}
	return nil
}

// applyPeerParams sets the initial send credit from the peer's parameters.
func (st *Stream) applyPeerParams() {
	s := st.sess
	if !s.hasPeer() && !s.earlyActive() || !st.idSet {
		return
	}
	if st.hasS && st.snd.maxData == 0 {
		switch {
		case !st.bidi:
			st.snd.maxData = s.peer.MaxStreamDataUni
		case st.local:
			st.snd.maxData = s.peer.MaxStreamDataBidiRem
		default:
			st.snd.maxData = s.peer.MaxStreamDataBidiLoc
		}
		s.syncCredit(st)
		s.sendChanged(st)
	}
	if r := &st.rcv; st.hasR && r.adv == 0 {
		// Receive windows come from the local parameters, which are what
		// the peer knows: a window SetReceiveWindow raised before is
		// advertised by MAX_STREAM_DATA.
		w := s.localWindow(st)
		r.adv = w
		if r.window == 0 {
			s.localWindowChanged(st, 0, w)
			r.window = w
		}
	}
}

// PinID returns the identifier, pinning it before the first frame
// in the order identifiers are allocated.
func (s *Session) PinID(st *Stream) (uint64, error) {
	if st.idSet {
		return st.id, nil
	}
	if st.cancelled {
		return 0, st.snd.errState
	}
	if !s.Established() {
		return 0, ErrNotEstablished
	}
	if !s.allocID(st) {
		if !st.cancelled {
			return 0, ErrStreamLimit
		}
		return 0, st.snd.errState
	}
	st.pinned = true
	s.sched.ensure(st)
	s.wakeAllWriters()
	return st.id, nil
}

// Flush makes st's opening frame owed and reports the send offset that
// covers what is buffered now; FlushDone tells when it was sent. After
// establishment it pins the identifier (PinID); before, the opening frame
// goes as soon as the stream may open, in early data if that is in use.
// Data written before goes in the opening frame.
func (s *Session) Flush(st *Stream) (uint64, error) {
	sp := &st.snd
	switch {
	case !st.hasS:
		return 0, ErrInvalid
	case s.err != nil:
		return 0, s.err
	case st.opened && sp.sent >= sp.q.end && !sp.cancelledLocally():
		// Everything written already left (the scheduler sends without a
		// Flush): a STOP_SENDING or peer reset that came since is reported
		// by the next operation, as FlushDone does. A local Reset
		// fails the Flush that follows it.
		return sp.q.end, nil
	case sp.errState != nil:
		return 0, sp.errState
	}
	if !st.idSet {
		if st.cancelled {
			return 0, sp.errState
		}
		if t := typeIndex(st.bidi); s.Established() && s.loc[t].next < s.loc[t].limit {
			if _, err := s.PinID(st); err != nil {
				return 0, err
			}
		} else {
			st.openWant = true
		}
	}
	s.becomeSend(st)
	return sp.q.end, nil
}

// FlushDone reports whether st's opening frame and its data up to target
// were sent (or are queued in the held first flight, which leaves with
// it), or the stream or session failed (err). What was sent counts even if
// a STOP_SENDING or reset arrived afterwards: that error is reported by the
// next operation, not by the Flush it overtook.
func (s *Session) FlushDone(st *Stream, target uint64) (bool, error) {
	sp := &st.snd
	switch {
	case st.opened && sp.sent >= min64(target, sp.q.end):
		return true, nil
	case sp.reset || sp.errState != nil:
		return true, sp.errState
	case s.err != nil:
		return true, s.err
	case s.firstHeld:
		return true, nil
	}
	return false, nil
}

// ---- local preamble settings ----

func (s *Session) beforeFirstFrame(st *Stream) error {
	if !st.local || st.idSet || st.openWant {
		return ErrTooLate
	}
	if s.hasPeer() && !s.feat.Preamble {
		return ErrNotNegotiated
	}
	return nil
}

// SetOpenInfo sets OPEN_INFO before the first frame.
func (s *Session) SetOpenInfo(st *Stream, b []byte) error {
	if err := s.beforeFirstFrame(st); err != nil {
		return err
	}
	return s.editPreamble(st, func(ps *wire.PreambleSpec) {
		ps.OpenInfo = append([]byte(nil), b...)
		ps.HasOpenInfo = true
	})
}

// AddPreambleTLV adds an application TLV before the first frame.
func (s *Session) AddPreambleTLV(st *Stream, t uint64, v []byte) error {
	if !wire.IsAppTLV(t) {
		return ErrInvalid
	}
	if err := s.beforeFirstFrame(st); err != nil {
		return err
	}
	return s.editPreamble(st, func(ps *wire.PreambleSpec) {
		ps.App = append(ps.App, wire.TLV{Type: t, Value: append([]byte(nil), v...)})
	})
}

// SetPipeCarrier marks the stream as a carrier before the first frame.
func (s *Session) SetPipeCarrier(st *Stream) error {
	if err := s.beforeFirstFrame(st); err != nil {
		return err
	}
	return s.editPreamble(st, func(ps *wire.PreambleSpec) { ps.PipeCarrier = true })
}

// SetPriority sets local scheduling priority.
func (s *Session) SetPriority(st *Stream, urgency uint8, incr bool) {
	if urgency > 7 {
		urgency = 7
	}
	lane0 := s.onLane0(st)
	st.urgency, st.incr = urgency, incr
	s.datagramPriority(st)
	s.sched.reprio(st)
	if s.onLane0(st) != lane0 {
		s.wakeAllWriters() // another lane may write it now
	}
}

// Priority returns the local scheduling priority of st's sending part:
// the last value set by SetPriority or by the peer's PRIORITY signals.
func (s *Session) Priority(st *Stream) (urgency uint8, incr bool) { return st.urgency, st.incr }

// PeerPriority returns the priority this endpoint last requested for the
// peer's sending part of st (the preamble's PRIORITY TLV or a PRIORITY_UPDATE,
// whichever came last); ok is false when none was requested.
func (s *Session) PeerPriority(st *Stream) (urgency uint8, incr, ok bool) {
	if x := st.ext; x != nil {
		if x.reqPrio {
			return x.reqUrgency, x.reqIncr, true
		}
		if x.openPrio {
			return x.openUrgency, x.openIncr, true
		}
	}
	if p := st.optional().pre; p != nil && p.HasPriority {
		return p.Urgency, p.Incr, true
	}
	return 0, false, false
}

// SetPeerPriority requests a priority for the peer's sending part:
// the PRIORITY TLV before a local stream's first frame, PRIORITY_UPDATE
// otherwise.
func (s *Session) SetPeerPriority(st *Stream, urgency uint8, incr bool) error {
	if urgency > 7 {
		return ErrInvalid
	}
	if st.local && !st.idSet {
		return s.editPreamble(st, func(ps *wire.PreambleSpec) {
			ps.HasPriority, ps.Urgency, ps.Incr = true, urgency, incr
		})
	}
	if !s.feat.Priority {
		return ErrNotNegotiated
	}
	if !st.bidi && st.local {
		return ErrInvalid
	}
	x := st.x()
	x.reqPrio, x.reqUrgency, x.reqIncr = true, urgency, incr
	x.reqSeq++
	s.queueCtl(st, ctlPrio)
	return nil
}

// A peer-opened bidirectional stream converts its slot reservation
// to live storage. A local open pays through the send allowance.
func (s *Session) peerIndex(delta int64) {
	b := s.cfg.Budget
	b.mu.Lock()
	b.reserves.indices += uint64(delta)
	s.peerIndices += uint64(delta)
	b.generation++
	b.unlock()
}

func (st *Stream) indexCost() uint64 {
	if !st.hasS {
		return streamCost
	}
	return st.sess.cfg.slotCost()
}

func (st *Stream) releaseIndex() {
	if !st.snd.indexFunded {
		return
	}
	if m := st.snd.mps; m != nil {
		st.cnt.acknowledged = m.acked.total() - m.acked.covered(0, st.snd.preLen)
		cost := m.releaseAckPages()
		m.acked = rangeSet{}
		m.ackStorage = ackStorage{}
		st.snd.q.budget.adjust(-cost)
	}
	st.snd.indexFunded = false
	if st.local {
		st.sess.openMemory.adjust(-int64(st.indexCost()))
	} else {
		st.sess.peerIndex(-int64(st.indexCost()))
	}
}

func (st *Stream) reservePreamble(size int) bool {
	sp, a := &st.snd, st.sess.openMemory
	if a == nil {
		return true
	}
	if !a.adjust(int64(size) - int64(sp.preReserved)) {
		return false
	}
	sp.preReserved = uint16(size)
	return true
}

func (s *Session) dropProvisional(st *Stream) {
	st.reservePreamble(0)
	for i, x := range s.provisionalStreams() {
		if x != st {
			continue
		}
		copy(s.provisional[i:], s.provisional[i+1:])
		s.provisional[len(s.provisional)-1] = nil
		s.provisional = s.provisional[:len(s.provisional)-1]
		s.loc[typeIndex(st.bidi)].reserved--
		if s.ga.closeWhenDone {
			s.ga.recheck = true
		}
		return
	}
}

// PeerPreamble is the preamble a peer stream arrived with.
type PeerPreamble struct {
	OpenInfo    []byte
	App         []wire.TLV
	HasOpenInfo bool
	HasPriority bool
	Urgency     uint8
	Incremental bool
	PipeCarrier bool
}

// PeerPreamble returns the stream's peer preamble, ok false when none.
func (st *Stream) PeerPreamble() (PeerPreamble, bool) {
	p := st.optional().peerPre
	if p == nil {
		return PeerPreamble{}, false
	}
	return PeerPreamble{OpenInfo: p.openInfo, HasOpenInfo: p.hasOpenInfo, HasPriority: p.hasPrio,
		Urgency: p.urgency, Incremental: p.incr, PipeCarrier: p.pipeCarrier, App: p.app}, true
}
