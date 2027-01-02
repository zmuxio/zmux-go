package core

import (
	"math"
	"slices"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// ---- writing (sending part) ----

// SendCapacity returns the bytes the part could transmit now:
// the smaller remaining credit minus what it already holds unsent.
func (s *Session) SendCapacity(st *Stream) uint64 {
	sp := &st.snd
	if !s.Established() || !s.writable(st) {
		return 0
	}
	unsent := st.unsent()
	credit := sp.maxData - min64(sp.maxData, sp.sent)
	if !st.idSet {
		credit = s.openingCredit(st)
	}
	conn := s.conn.sendMax - min64(s.conn.sendMax, s.conn.sent)
	c := min64(credit, conn)
	if c <= unsent {
		return 0
	}
	return c - unsent
}

// openingCredit is the payload the peer accepts on a stream not opened yet:
// its initial window, less the preamble the opening frame will carry.
func (s *Session) openingCredit(st *Stream) uint64 {
	w := s.peer.MaxStreamDataBidiRem
	if !st.bidi {
		w = s.peer.MaxStreamDataUni
	}
	pre := uint64(0)
	if s.feat.Preamble {
		pre = uint64(st.preSize())
	}
	return w - min64(w, pre)
}

// unsent is what the part holds and has not sent yet.
func (st *Stream) unsent() uint64 {
	sp := &st.snd
	end := sp.sendEnd()
	from := max64(sp.sent, sp.q.base)
	if end <= from {
		return 0
	}
	return end - from
}

// sendEnd is the end of the data that may still be sent: the written end,
// cut at the Reliable Size once reset.
func (sp *sendPart) sendEnd() uint64 {
	if sp.reset {
		return min64(sp.q.end, sp.resetRel)
	}
	return sp.q.end
}

// writable reports whether the part takes writes now: the one test of
// every write, capacity and room check (writeErr names why not). A part
// that was reset, stopped, cancelled or discarded has its error state set
// or its FIN written, so these four cover them.
func (s *Session) writable(st *Stream) bool {
	return s.err == nil && st.canWrite()
}

func (st *Stream) canWrite() bool {
	return st.hasS && st.snd.errState == nil && !st.snd.finWr && (st.optional().pkt == nil || !st.optional().pkt.fin)
}

// writeErr returns the error a write gets now, nil when it may proceed
// (writable).
func (s *Session) writeErr(st *Stream) error {
	if s.writable(st) {
		return nil
	}
	sp := &st.snd
	switch {
	case !st.hasS:
		return ErrInvalid
	case sp.errState != nil:
		return sp.errState
	case s.err != nil:
		return s.err
	}
	return &StreamError{Kind: StreamClosedLocally, StreamID: st.id}
}

// admitWrite is writeErr for a write that takes bytes: a write that fails
// also ends its wait for room, so the stream stops counting as a waiting
// writer whatever ended the part (Close, reset, stop, session end).
func (s *Session) admitWrite(st *Stream) error {
	if st.snd.res != nil {
		panic("zmux: a write during a WriteSpace loan") // one writer at a time (the caller's wmu)
	}
	err := s.writeErr(st)
	if err != nil {
		s.endWaitWrite(st)
	}
	return err
}

// Write takes as much of p as the send buffer admits and returns the count;
// 0 with a nil error means wait (WaitWrite). With fin, FIN follows p once
// all of p was taken.
func (s *Session) Write(st *Stream, p []byte, fin bool) (int, error) {
	return s.write(st, p, nil, fin, nil, nil)
}

// write absorbs pending input before committing bytes, regardless of whether
// the send queue will copy them or take its own reference.
func (s *Session) write(st *Stream, p []byte, buf *Buf, fin bool, report func(sent, unsent int), w *WriteWait) (int, error) {
	s.pickInput()
	if err := s.admitWrite(st); err != nil {
		return 0, err
	}
	room, retain, err := s.prefix(st, len(p), 1, pin{rb: buf}, true, w)
	if err != nil {
		s.endWaitWrite(st)
		return 0, err
	}
	var root *Buf
	if retain {
		root = buf
	}
	taken := s.writeAdmitted(st, p[:room], root, fin, room == len(p), report)
	if w != nil && taken > 0 && taken < len(p) {
		w.progress = true
		if s.queueRoom(st) > 0 {
			// A maximal copy ended on a block boundary. The next
			// block may now require a larger table.
			err = s.shortage(st, len(p)-taken, 1, pin{rb: buf}, w)
		}
	}
	st.snd.pending = uint64(len(p) - taken)
	s.noteWrite(st, taken)
	return taken, err
}

// commitSegment appends a funded prefix. Nested batches carry a pin
// already acquired by the outer write. Only ordinary input needs a loan.
func (s *Session) commitSegment(st *Stream, p []byte, buf *Buf, held *pin, report func(sent, unsent int)) {
	sp := &st.snd
	n := len(p)
	if n > 0 {
		if st.unsent() == 0 {
			sp.waitAt = s.now
		}
		switch {
		case held != nil:
			sp.q.writePin(p, *held)
		case buf == nil:
			start := sp.q.end
			sp.q.appendCopy(p)
			if report != nil {
				sp.q.handoffs = append(sp.q.handoffs, queueHandoff{start: start, end: sp.q.end, receipt: s.newHandoff(n, report)})
			}
		case report != nil:
			sp.q.writeAccounted(p, buf, s.newHandoff(n, report))
		default:
			sp.q.writeRef(p, buf)
		}
	}
}

// finishSegments accounts a whole admitted prefix and wakes the sender once.
func (s *Session) finishSegments(st *Stream, n int, complete bool) {
	sp := &st.snd
	s.stats.AppBytesWritten += uint64(n)
	sp.appWritten += uint64(n)
	if complete {
		sp.wwait = false
		sp.pending = 0
		sp.writeDone = s.now
	}
	if n > 0 || sp.finWr {
		s.becomeSend(st)
	}
}

// writeAdmitted uses a room decision already made under this session's lock.
// Both the data and any index replacement have already been funded.
func (s *Session) writeAdmitted(st *Stream, p []byte, buf *Buf, fin, complete bool, report func(sent, unsent int)) int {
	n := len(p)
	s.commitSegment(st, p, buf, nil, report)
	if fin && complete {
		st.snd.finWr = true
	}
	s.syncUnsent(st)
	s.finishSegments(st, n, complete)
	if fin && complete {
		s.maybeDiscard(st)
	}
	return n
}

// TryWriteAll queues an owned copy only if the whole write can be admitted.
func (s *Session) TryWriteAll(st *Stream, p []byte) (bool, error) {
	s.pickInput()
	if err := s.admitWrite(st); err != nil {
		return false, err
	}
	if len(p) == 0 {
		return true, nil
	}
	n, _, err := s.prefix(st, len(p), len(p), pin{}, true, nil)
	if n == 0 {
		return false, err
	}
	s.writeAdmitted(st, p, nil, false, true, nil)
	return true, nil
}

// WritePrefix is a writable scatter view of reserved send backing. The
// caller may fill it outside the session lock until CommitWrite.
type WritePrefix struct {
	first *block
	size  int
}

func (p WritePrefix) Len() int { return p.size }

// Buffers visits the writable ranges in stream order. Nothing beyond the
// reservation is addressable through any of the returned slices.
func (p WritePrefix) Buffers(yield func([]byte) bool) {
	left := p.size
	for b := p.first; b != nil; b = b.next {
		n := min(left, int(b.budget.blockPlan().width)-b.n)
		if !yield(b.b[b.n : b.n+n : b.n+n]) {
			return
		}
		left -= n
	}
}

// WriteSpace lends one contiguous slice for io.Reader callers. The
// scatter form below can reserve beyond the end of that slice.
func (s *Session) WriteSpace(st *Stream, limit int) ([]byte, error) {
	return (*WriteWait)(nil).Space(s, st, limit)
}

func (w *WriteWait) Space(s *Session, st *Stream, limit int) ([]byte, error) {
	p, err := s.reserveWritePrefix(st, limit, 1, true, w)
	if err != nil || p.first == nil {
		return nil, err
	}
	at := p.first.n
	return p.first.b[at : at+p.size : at+p.size], nil
}

// ReserveWritePrefix atomically funds as much of the ordinary copy
// prefix as possible. A grant below minimum changes neither the logical
// queue accounting nor the backing ledger.
func (s *Session) ReserveWritePrefix(st *Stream, maximum, minimum int) (WritePrefix, error) {
	return s.reserveWritePrefix(st, maximum, minimum, false, nil)
}

func (s *Session) reserveWritePrefix(st *Stream, maximum, minimum int, contiguous bool, w *WriteWait) (WritePrefix, error) {
	s.pickInput()
	if err := s.admitWrite(st); err != nil {
		return WritePrefix{}, err
	}
	if maximum <= 0 || minimum > maximum {
		return WritePrefix{}, nil
	}
	sp := &st.snd
	if contiguous {
		sp.q.beyond = false // any tail block can take the prefix
		width := sp.q.tailRoom()
		if width == 0 {
			width = int(sp.q.budget.blockPlan().width)
		}
		maximum = min(maximum, width)
	}
	n, _, err := s.prefix(st, maximum, max(1, minimum), pin{}, true, w)
	if n == 0 {
		return WritePrefix{}, err
	}
	var first *block
	next := &first
	left := n
	if b, tail := sp.q.writableTail(); b != nil {
		b.ref()
		first, next = b, &b.next
		left -= min(left, tail)
	}
	for left > 0 {
		b := getReservedBlock(sp.q.payer())
		*next, next = b, &b.next
		left -= min(left, int(b.budget.blockPlan().width))
	}
	if sp.q.sendSegments != nil && len(sp.q.arr) > inlineSegments {
		sp.q.leased = true
	}
	sp.res, sp.lease = first, n
	s.conn.leased += uint64(n)
	s.syncUnsent(st)
	s.endWaitWrite(st)
	return WritePrefix{first: first, size: n}, nil
}

// CommitWrite takes the first n bytes of the backing a write reservation lent (n may be
// 0) and ends the loan. The bytes are taken even when the send buffer
// shrank meanwhile, because the reservation already paid for them. A part
// reset or closed meanwhile discards them and returns its error.
func (s *Session) CommitWrite(st *Stream, n int) error {
	sp := &st.snd
	blk := sp.res
	if blk == nil {
		panic("zmux: CommitWrite without WriteSpace")
	}
	if n < 0 || n > sp.lease {
		panic("zmux: commit outside WriteSpace")
	}
	s.conn.leased -= uint64(sp.lease)
	sp.lease = 0
	sp.res = nil
	s.pickInput()
	err := s.admitWrite(st)
	left := n
	if err != nil {
		left = 0
	}
	if left > 0 && st.unsent() == 0 {
		sp.waitAt = s.now
	}
	for blk != nil {
		next := blk.next
		blk.next = nil
		if left == 0 {
			blk.unref()
		} else {
			taken := min(left, int(blk.budget.blockPlan().width)-blk.n)
			sp.q.commitTail(blk, taken)
			left -= taken
		}
		blk = next
	}
	if sp.q.sendSegments != nil && sp.q.leased {
		sp.q.leased = false
		sp.q.trimIndex()
	}
	if err != nil || n == 0 {
		s.syncUnsent(st)
		return err
	}
	s.stats.AppBytesWritten += uint64(n)
	sp.appWritten += uint64(n)
	s.noteWrite(st, n)
	sp.wwait = false
	sp.pending = 0
	sp.writeDone = s.now
	s.syncUnsent(st)
	s.becomeSend(st)
	return nil
}

func (s *Session) becomeSend(st *Stream) {
	// A new writable tail can satisfy an observer without a refund.
	if st.observed() && st.snd.q.tailRoom() > 0 {
		s.sendChanged(st)
	}
	if st.snd.state == sendReady && st.idSet {
		st.snd.state = sendSend
	}
	if !st.sch.in && s.holdFreshCredit(st) {
		return
	}
	s.sched.ensure(st)
	s.wakeAllWriters()
}

// holdFreshCredit parks data at the limit that can unblock it. An
// opening frame and queued reinjection have their own eligibility.
func (s *Session) holdFreshCredit(st *Stream) bool {
	if !st.idSet {
		return false
	}
	sp := &st.snd
	stream := max(sp.sent, sp.q.base) >= sp.maxData
	conn := s.conn.sent >= s.conn.sendMax
	if !stream && !conn || st.unsent() == 0 || !st.opened && (st.pinned || st.openWant) && sp.preLen == 0 {
		return false
	}
	if m := sp.mps; m != nil && (m.resend.len() > 0 || m.finResend) {
		return false
	}
	if stream {
		s.sched.remove(st)
		s.holdCredit(st)
	} else {
		s.sched.waitConnectionCredit(st)
	}
	s.blockedOn(st, stream, conn)
	return true
}

// awaitsCredit reports whether st holds unsent data that its own stream
// credit, or before it has an identifier the stream limit, keeps back.
func (s *Session) awaitsCredit(st *Stream) bool {
	if st.cancelled || st.discarded || s.state == StateClosed || st.unsent() == 0 {
		return false
	}
	if !st.idSet {
		lc := &s.loc[typeIndex(st.bidi)]
		return lc.next >= lc.limit
	}
	sp := &st.snd
	off := max(sp.sent, sp.q.base)
	return off >= sp.maxData || off == 0 && sp.preLen > sp.maxData
}

// holdCredit counts st while it awaits credit (awaitsCredit): on the pipe
// an affinity direction is bound to, on the session, for every pipe, when
// it may go on any. syncCredit ends the count.
func (s *Session) holdCredit(st *Stream) {
	sp := &st.snd
	if sp.creditHold != nil || !s.awaitsCredit(st) {
		return
	}
	sp.creditHold = &s.conn.creditHeld
	if p := s.boundPipe(st); p != nil && s.policyOf(st) == PolicyAffinity {
		sp.creditHold = &p.creditHeld
	}
	*sp.creditHold++
}

// syncCredit ends st's count once it no longer awaits credit; it follows
// every change of the stream's credit and, through syncUnsent, of its
// unsent bytes.
func (s *Session) syncCredit(st *Stream) {
	s.syncWaiting(st)
	if st.snd.creditHold != nil && !s.awaitsCredit(st) {
		st.dropCreditHold()
	}
}

func (st *Stream) dropCreditHold() {
	*st.snd.creditHold--
	st.snd.creditHold = nil
}

// rebindCredit moves st's count after its binding changed.
func (s *Session) rebindCredit(st *Stream) {
	if st.snd.creditHold != nil {
		st.dropCreditHold()
		s.holdCredit(st)
	}
}

// connCreditHolds reports whether the session's credit holds data back.
func (s *Session) connCreditHolds() bool {
	return s.conn.sent >= s.conn.sendMax && s.unsent != 0
}

// creditHolds reports whether the peer's credit holds back data that may
// go on p.
func (s *Session) creditHolds(p *Pipe) bool {
	return s.conn.creditHeld != 0 || p.creditHeld != 0 || s.connCreditHolds()
}

// smallHeld is the most a "small" stream direction holds.
const smallHeld = 64 << 10

// heldClass is a direction's place in the send-buffer accounting.
type heldClass struct {
	held uint64

	big bool // above 64 KiB held
}

func classOf(st *Stream) heldClass {
	sp := &st.snd
	h := st.unsentPayload() + uint64(sp.lease)
	if st.sess != nil && st.sess.holdSends() && st.local {
		from := max(sp.q.base, sp.preLen)
		h += min(sp.sent, sp.sendEnd()) - min(sp.sent, sp.sendEnd(), from)
	}
	return heldClass{held: h, big: h > smallHeld}
}

// queueRoom gives the candidate one share. Only other directions
// holding more than the floor compete with it for that share.
func (s *Session) queueRoom(st *Stream) uint64 {
	if pq := st.optional().pkt; pq != nil && (pq.suffix != nil || pq.headInWorkspace()) {
		return 0
	}
	return s.sharedRoom(st, s.directionRoom(st))
}

func (s *Session) directionRoom(st *Stream) uint64 {
	cl := classOf(st)
	c := &s.conn
	n := c.bigCount
	total := s.cfg.SendBuffer
	small := c.smallHeld
	if !cl.big {
		n++
		small -= min(small, cl.held)
	}
	pool := total - min(total, small)
	share := min(s.SendBuffer(st), max(uint64(smallHeld), pool/uint64(max(n, 1))))
	if cl.held >= share {
		return 0
	}
	room := share - cl.held
	totalRoom := total - min64(total, s.unsent)
	floor := uint64(smallHeld)
	if st.snd.bufLimit > 0 {
		floor = min64(floor, st.snd.bufLimit)
	}
	floorRoom := floor - min64(floor, cl.held)
	return min64(room, max64(totalRoom, floorRoom))
}

func (s *Session) sendRoom(st *Stream) uint64 {
	n, _, _ := s.prefix(st, math.MaxInt, 1, pin{}, false, nil)
	return uint64(n)
}

// SendBuffer returns the bound of the part's unsent bytes:
// the one SetSendBuffer set, else the session's configured send buffer.
func (s *Session) SendBuffer(st *Stream) uint64 {
	if st.snd.bufLimit > 0 {
		return st.snd.bufLimit
	}
	return s.cfg.SendBuffer
}

// SetSendBuffer bounds the part's unsent bytes.
func (s *Session) SetSendBuffer(st *Stream, n uint64) {
	st.snd.bufLimit = max64(n, 16<<10)
	if s.streamQueues != nil {
		s.wakeRoomWaiters()
	}
	s.sendChanged(st)
}

// WaitWrite makes st a writer that waits for send-buffer room, until the
// write takes its last byte, fails or ends its wait (EndWaitWrite); the core
// wakes its slot (SetSignals) on every change of room, credit or state.
// A write that begins waiting within 1 ms of the stream's previous write
// completing continues the same wait (age).
func (s *Session) WaitWrite(st *Stream) {
	sp := &st.snd
	if !sp.wwait {
		if !sp.wwaitSet || s.now.Sub(sp.writeDone) > Millisecond {
			sp.wwaitAt = s.now
		}

		sp.wwait, sp.wwaitSet = true, true
	}
}

// Register uses the failed plan after arming the local signal. A local
// wake with no progress may leave the same registration in place.
func (w *WriteWait) Register(s *Session, st *Stream, old *BudgetWait, observe bool) *BudgetWait {
	if w.need != 0 && !w.progress && old != nil && old.send == w.from && old.reprice(w) {
		return old
	}
	old.Recycle()
	if w.need != 0 {
		if !observe {
			s.endWaitWrite(st)
		}
		return w.from.register(w.need, w.minimum, w.fixed, observe)
	}
	minimum := max(w.minimum, 1)
	if !observe {
		s.WaitWrite(st)
	}
	s.waitRoom(st, minimum, observe)
	return nil
}

func (s *Session) waitRoom(st *Stream, minimum uint64, observe bool) {
	held := st.snd.unsentC
	if held+minimum <= smallHeld || held+minimum > s.SendBuffer(st) {
		return
	}
	s.ensureStreamQueues()
	// Observers and plain writes need only a wake. A plain write needs one
	// byte, which the floor and the fair share already guarantee; holding
	// it in the ordered turns would hold the other bulk writers to their
	// floor. Only larger requests take a turn.
	if observe || minimum <= 1 {
		if !slices.Contains(s.roomWatch, st) {
			s.roomWatch = append(s.roomWatch, st)
		}
		return
	}
	for i := range s.roomWaiters {
		if s.roomWaiters[i].st == st {
			s.roomWaiters[i].minimum = minimum
			return
		}
	}
	s.roomWaiters = append(s.roomWaiters, roomRequest{st: st, minimum: minimum})
}

// One turn owner per stream can wait for shared logical space. A full
// direction waits on its own slot and cannot block other directions.
type roomRequest struct {
	st       *Stream
	minimum  uint64
	bypassed bool
}

func (s *Session) roomOrder() (head *roomRequest, ready *Stream) {
	for i := range s.roomWaiters {
		w := &s.roomWaiters[i]
		st := w.st
		pq := st.optional().pkt
		suffix := pq != nil && pq.suffix != nil
		if !suffix && !s.writable(st) || st.snd.unsentC+w.minimum > s.SendBuffer(st) {
			continue
		}
		if head == nil {
			head = w
		}
		if s.directionRoom(st) >= w.minimum {
			return head, st
		}
		if w.bypassed {
			break
		}
	}
	return head, nil
}

// A fitting older consumer gets the next shared turn. Independent
// floors do not compete for that turn, even during accumulation.
func (s *Session) sharedRoom(st *Stream, room uint64) uint64 {
	if room == 0 || s.streamQueues == nil || len(s.roomWaiters) == 0 {
		return room
	}
	floor := smallHeld - min(uint64(smallHeld), st.snd.unsentC)
	if room <= floor {
		return room
	}
	head, ready := s.roomOrder()
	if head != nil && st != ready && (ready != nil || head.bypassed && st != head.st) {
		return floor
	}
	return room
}

func (s *Session) endRoomTurn(st *Stream) {
	if s.streamQueues == nil {
		return
	}
	for i, w := range s.roomWaiters {
		if w.st == st {
			s.roomWaiters = slices.Delete(s.roomWaiters, i, i+1)
			s.wakeRoomWaiters()
			return
		}
	}
}

func (s *Session) wakeRoomWaiters() {
	if _, ready := s.roomOrder(); ready != nil {
		s.sendChanged(ready)
	}
	keep := s.roomWatch[:0]
	for _, st := range s.roomWatch {
		if !st.observed() && !st.snd.wwait {
			continue
		}
		if s.queueRoom(st) > 0 {
			s.sendChanged(st)
		} else {
			keep = append(keep, st)
		}
	}
	clear(s.roomWatch[len(keep):])
	s.roomWatch = keep
}

// EndWaitWrite ends the wait WaitWrite began: the stream no longer counts as
// a waiting writer (the scheduler's expected bytes and the
// tier's aging). A write that waits calls it when it stops waiting without
// having taken its last byte: room found, cancelled or past its deadline.
// The core ends the wait itself when the write completes or fails, and
// when the part ends (Finish, reset).
func (s *Session) EndWaitWrite(st *Stream) { s.endWaitWrite(st) }

func (s *Session) endWaitWrite(st *Stream) {
	st.snd.forgetDemand()
	sp := &st.snd
	sp.pending = 0
	if !sp.wwait {
		return
	}

	sp.wwait = false
	s.endRoomTurn(st)
}

// Finish queues FIN after the buffered data (Close of a SendStream). It
// wakes a writer that waits for room: its write fails now.
func (s *Session) Finish(st *Stream) error {
	if st.hasS && st.snd.finWr && st.snd.errState == nil {
		return nil
	}
	if err := s.writeErr(st); err != nil {
		return err
	}
	if pq := st.optional().pkt; pq != nil && pq.suffix != nil {
		pq.fin = true
		for pq.q.n > 0 {
			s.dropCapsule(pq, pq.q.n-1, DatagramDropFlowClosed, s.writeErr(st))
		}
	} else {
		st.snd.finWr = true
	}
	s.endWaitWrite(st)
	s.sendChanged(st)
	s.becomeSend(st)
	s.maybeDiscard(st)
	return nil
}

// SetReliableBoundary marks the data written so far as delivered even if the
// stream is reset later.
func (s *Session) SetReliableBoundary(st *Stream) {
	st.snd.boundary = st.snd.appWritten
	st.snd.hasBound = true
}

// cancelledLocally reports whether the application reset the sending part
// (Reset) before any STOP_SENDING ended it.
func (sp *sendPart) cancelledLocally() bool {
	return sp.errState != nil && sp.errState.Kind == StreamClosedLocally
}

// Reset resets the sending part with code (Reset).
func (s *Session) Reset(st *Stream, code uint64) {
	sp := &st.snd
	if !st.hasS || sp.reset || sp.errState != nil && sp.errState.Kind != StreamStopped ||
		sp.state == sendDataRecvd || sp.state == sendResetRecvd {
		s.maybeDiscard(st)
		return
	}
	if sp.errState == nil {
		sp.errState = &StreamError{Kind: StreamClosedLocally, StreamID: st.id, Code: code}
	}
	if !st.idSet {
		if !st.snd.hasBound || st.snd.boundary == 0 || !s.Established() {
			s.cancelUnopened(st)
			return
		}
		// Keep the reliable prefix scheduled until an identifier is
		// available. Allocation supplies the preamble size to startReset.
		s.endWaitWrite(st)
		s.sendChanged(st)
		s.becomeSend(st)
		s.maybeDiscard(st)
		return
	}
	s.startReset(st, code, false)
}

// startReset queues RESET_STREAM or RESET_STREAM_AT.
// stopReply: the reset answers STOP_SENDING.
func (s *Session) startReset(st *Stream, code uint64, stopReply bool) {
	sp := &st.snd
	if sp.reset {
		if stopReply && sp.resetRel > sp.sent {
			sp.resetRel = sp.sent
			s.syncUnsent(st)
			sp.resetSent = false
			s.queueCtl(st, ctlReset)
		}
		return
	}
	s.clearStreamTrial(st)
	sp.reset = true
	if sp.mps != nil {
		s.cancelPrefixTail(sp.mps)
		s.untrackPrefix(st)
	}
	sp.resetCode = code
	switch {
	case stopReply:
		sp.resetRel = 0
	case sp.hasBound:
		sp.resetRel = sp.preLen + sp.boundary
		sp.resetAt = true
	case s.feat.Preamble && st.local:
		sp.resetRel = sp.preLen
		sp.resetAt = true
	}
	if sp.resetAt && s.peer.Has&wire.HasResetAt == 0 {
		sp.resetAt, sp.resetRel = false, 0
	}
	sp.resetRel = min64(sp.resetRel, sp.q.end)
	if m := sp.mps; m != nil && m.firstCopy != nil {
		s.refreshCopies(m, sp.resetRel, sp.q.end, true)
	}
	// Before our first frame, a reset ends the stream's first-frame intents.
	s.endStreamCover(st.id)
	if sp.resetRel == 0 {
		sp.resetAt = false
	}
	sp.finWr = false
	s.endWaitWrite(st)
	s.syncUnsent(st)
	s.queueCtl(st, ctlReset)
	s.sched.ensure(st)
	s.sendChanged(st) // the part takes no more writes: a blocked one fails now
	s.wakeAllWriters()
	s.maybeDiscard(st)
}

// cancelUnopened forgets a stream that never emitted a frame.
func (s *Session) cancelUnopened(st *Stream) {
	if st.cancelled {
		return
	}
	st.cancelled = true
	// An unannounced identifier cannot receive a reverse half from the peer.
	if st.hasR {
		st.rcv.state = recvDataRead
	}
	s.streamChanged(st)
	s.unlinkCtl(st)
	st.ctl = 0
	s.dropProvisional(st)

	st.snd.wwait, st.snd.pending = false, 0
	st.snd.q.drop()
	st.releaseIndex()
	s.syncUnsent(st)
	s.sched.remove(st)
	if s.dg != nil {
		if f := s.dg.flows[st]; f != nil {
			s.dg.checkHead(f)
		}
	}
	s.wakeOpeners()
	s.maybeDiscard(st)
}

// onStopSending handles a received STOP_SENDING.
func (s *Session) onStopSending(st *Stream, code uint64) {
	sp := &st.snd
	if sp.state == sendDataRecvd || sp.state == sendResetRecvd {
		return
	}
	if !sp.stopped {
		sp.stopped, sp.stopCode = true, code
		if sp.errState == nil || sp.errState.Kind == StreamClosedLocally && !sp.reset {
			sp.errState = &StreamError{Kind: StreamStopped, StreamID: st.id, Code: code, Remote: true}
		}
	}
	rc := code
	if sp.reset {
		rc = sp.resetCode
	}
	s.startReset(st, rc, true)
}

// onSendCredit applies MAX_STREAM_DATA.
func (s *Session) onSendCredit(st *Stream, v uint64) bool {
	if v <= st.snd.maxData {
		return false
	}
	if st.unsent() > 0 && max64(st.snd.sent, st.snd.q.base) >= st.snd.maxData {
		st.snd.creditAt = s.now
	}
	st.snd.maxData = v
	s.syncCredit(st)
	s.sched.ensure(st)
	s.sendChanged(st)
	s.wakeAllWriters()
	return true
}

// sendTerminal records a terminal sending state and releases buffers.
func (s *Session) sendTerminal(st *Stream, state sendState) {
	sp := &st.snd
	sp.state = state
	if sp.mps != nil {
		s.clearPrefixRepair(sp.mps)
		s.untrackPrefix(st)
	}
	s.releaseRetention(st)

	sp.wwait = false
	sp.pending = 0
	sp.q.drop()
	s.syncUnsent(st)
	s.sched.remove(st)
	s.sendChanged(st)
	s.maybeDiscard(st)
}

// ---- send capacity ----

type creditWait struct {
	st  *Stream
	sig *Signal
}

// WatchSendCredit registers one operation for connection credit changes.
func (s *Session) WatchSendCredit(st *Stream, sig *Signal, n uint64) {
	s.ensureStreamQueues()
	if sig.credit == 0 {
		s.capWaiters = append(s.capWaiters, creditWait{st, sig})
	}
	sig.credit = n
}
func (s *Session) CancelCapacityWait(sig *Signal) {
	if sig.credit != 0 {
		sig.credit = 0
		for i, w := range s.capWaiters {
			if w.sig == sig {
				s.capWaiters = slices.Delete(s.capWaiters, i, i+1)
				return
			}
		}
	}
}

func (s *Session) CapacityReady(st *Stream, n uint64) bool {
	if !s.writable(st) {
		return true
	}
	c := s.SendCapacity(st)
	return c >= max64(n, 1) || c > 0 && st.unsent() == 0
}

// wakeCapacityWaiters wakes the streams that wait for capacity when the
// session's credit or parameters changed, the one input of SendCapacity
// that is not the stream's own.
func (s *Session) wakeCapacityWaiters() {
	if s.streamQueues == nil {
		return
	}
	for _, w := range s.capWaiters {
		if s.CapacityReady(w.st, w.sig.credit) {
			s.wakeOne(w.sig)
		}
	}
}

// WriteChunk queues data that references buf without copying;
// the queue takes its own reference. It returns how much it took (the send
// buffer bounds it, as for Write).
func (s *Session) WriteChunk(st *Stream, data []byte, buf *Buf, fin bool) (int, error) {
	return s.write(st, data, buf, fin, nil, nil)
}

// WriteErrOf returns the error a write would get now, nil when it may
// proceed.
func (s *Session) WriteErrOf(st *Stream) error { return s.writeErr(st) }

// WritableRoom reports ordinary copy readiness without taking an offer.
func (s *Session) WritableRoom(st *Stream) (uint64, error) {
	return (*WriteWait)(nil).Writable(s, st)
}

// SendRoom returns what the send buffer admits for the part now.
func (s *Session) SendRoom(st *Stream) uint64 { return s.sendRoom(st) }

// BatchCursor belongs to one nested write. Each retry starts at the
// first unaccepted range and retains its actual pin, if any.
type BatchCursor struct {
	segment, offset int
	Written         int
}

func (s *Session) WriteBatch(st *Stream, b *Batch, cur *BatchCursor, w *WriteWait) error {
	if err := s.admitWrite(st); err != nil {
		return err
	}
	start := cur.Written
	sp := &st.snd
	var err error
	for cur.segment < len(b.segs) {
		sg := b.segs[cur.segment]
		data := b.seg(sg)[cur.offset:]
		if len(data) == 0 {
			cur.segment++
			cur.offset = 0
			continue
		}
		var n int
		var retain bool
		n, retain, err = s.prefix(st, len(data), 1, sg.pin, true, w)
		if n == 0 {
			break
		}
		var held *pin
		if retain {
			held = &sg.pin
		}
		s.commitSegment(st, data[:n], nil, held, nil)
		s.syncUnsent(st)
		cur.Written += n
		if n == len(data) {
			cur.segment++
			cur.offset = 0
		} else {
			cur.offset += n
		}
	}
	taken := cur.Written - start
	sp.pending = uint64(b.n - cur.Written)
	w.progress = taken > 0
	s.noteWrite(st, taken)
	s.finishSegments(st, taken, cur.Written == b.n)
	return err
}

// Flushable reports whether a stream holds written data, a FIN or a
// RESET_STREAM not yet sent, on a session that has a live outbound pipe: what a graceful close
// sends before CONNECTION_CLOSE, waiting for credit as for the carriers
// within the close's bound, streams that have no identifier yet included.
// Data that waits for a pipe does not count.
func (s *Session) Flushable() bool {
	if s.isClosing() {
		return false
	}
	if out, _ := s.LiveDirections(); !out {
		return false
	}
	if s.hasFrozenWrites() {
		return true
	}
	for _, st := range s.streams {
		if st.flushable() {
			return true
		}
	}
	for _, st := range s.provisionalStreams() { // written before their first frame
		if st.flushable() {
			return true
		}
	}
	return false
}

// flushable reports whether the stream holds written data, a FIN or a
// RESET_STREAM not yet sent.
func (st *Stream) flushable() bool {
	sp := &st.snd
	if !st.hasS || st.cancelled {
		return false
	}
	if sp.reset {
		return !sp.resetSent && st.idSet
	}
	if sp.state >= sendDataSent {
		return false
	}
	return st.unsent() > 0 || sp.finWr && !sp.finSent
}

// Unassigned roots obtain a charge on first publication. A retained
// reference can share a funded root only within its original domain.
func sameDomain(src, dst *budgetAllowance) bool {
	return src == nil || src == dst || dst != nil && src.b.budgetLedger == dst.b.budgetLedger
}

func (p pin) shared(a *budgetAllowance) bool {
	owner := p.blk.budget
	return sameDomain(owner, a) && (owner != nil || a == nil)
}
