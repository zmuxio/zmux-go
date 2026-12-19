package core

import (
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
		// Not opened yet: the peer's initial window, less the preamble
		// the opening frame will carry.
		w := s.peer.MaxStreamDataBidiRem
		if !st.bidi {
			w = s.peer.MaxStreamDataUni
		}
		pre := uint64(0)
		if s.feat.Preamble {
			pre = uint64(st.preSize())
		}
		credit = w - min64(w, pre)
	}
	conn := s.conn.sendMax - min64(s.conn.sendMax, s.conn.sent)
	c := min64(credit, conn)
	if c <= unsent {
		return 0
	}
	return c - unsent
}

// HoldsUnsent reports whether the part holds bytes not yet sent.
func (s *Session) HoldsUnsent(st *Stream) bool { return st.unsent() > 0 }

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
	return st.hasS && st.snd.errState == nil && s.err == nil && !st.snd.finWr && (st.optional().pkt == nil || !st.optional().pkt.fin)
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
	return s.write(st, p, nil, fin, nil)
}

// write absorbs pending input before committing bytes, regardless of whether
// the send queue will copy them or take its own reference.
func (s *Session) write(st *Stream, p []byte, buf *Buf, fin bool, report func(sent, unsent int)) (int, error) {
	s.pickInput()
	if err := s.admitWrite(st); err != nil {
		return 0, err
	}
	offer := s.offerWrite(st, uint64(len(p)), buf, false)
	if offer.root != nil && !st.snd.q.reserveIndex(offer.root) {
		offer = s.offerWrite(st, uint64(len(p)), nil, false)
	}
	if offer.err != nil {
		s.endWaitWrite(st)
		return 0, offer.err
	}
	room := offer.room
	if offer.root == nil {
		// The copy transaction owns the backing decision. A preceding
		// advisory quote cannot cap a grant after a concurrent refund.
		room = min(uint64(len(p)), s.queueRoom(st))
	}
	taken := s.writeAdmitted(st, p[:room], offer.root, fin, room == uint64(len(p)), false, report)
	st.snd.pending = uint64(len(p) - taken)
	s.noteWrite(st, taken)
	return taken, nil
}

// writeAdmitted uses a room decision already made under this session's lock.
// Physical backing is acquired here unless the caller supplied it.
func (s *Session) writeAdmitted(st *Stream, p []byte, buf *Buf, fin, complete, all bool, report func(sent, unsent int)) int {
	sp := &st.snd
	n := len(p)

	if n > 0 {
		if st.unsent() == 0 {
			sp.waitAt = s.now
		}
		switch {
		case buf == nil:
			start := sp.q.end
			n = sp.q.writeBlocks(p, all)
			if report != nil && n != 0 {
				sp.q.handoffs = append(sp.q.handoffs, queueHandoff{start: start, end: sp.q.end, receipt: s.newHandoff(n, report)})
			}
		case !buf.charge(s.sendMemory):
			n = 0
		case report != nil:
			sp.q.writeAccounted(p[:n], buf, s.newHandoff(n, report))
		default:
			sp.q.writeRef(p[:n], buf)
		}
		s.stats.AppBytesWritten += uint64(n)
		st.snd.appWritten += uint64(n)
	}
	if complete && n == len(p) {
		sp.finWr = sp.finWr || fin
		sp.wwait = false
		sp.pending = 0
		sp.writeDone = s.now
	}
	s.syncUnsent(st)
	if n > 0 || sp.finWr {
		s.becomeSend(st)
	}
	return n
}

// TryWriteAll queues an owned copy only if the whole write can be admitted.
func (s *Session) TryWriteAll(st *Stream, p []byte) (bool, error) {
	s.pickInput()
	if err := s.admitWrite(st); err != nil {
		return false, err
	}
	if offer := s.offerWrite(st, uint64(len(p)), nil, true); offer.state != grantReady {
		return false, offer.err
	}
	if len(p) == 0 {
		return true, nil
	}
	return s.writeAdmitted(st, p, nil, false, true, true, nil) == len(p), nil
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
	p, err := s.reserveWritePrefix(st, limit, 1, true)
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
	return s.reserveWritePrefix(st, maximum, minimum, false)
}

func (s *Session) reserveWritePrefix(st *Stream, maximum, minimum int, contiguous bool) (WritePrefix, error) {
	s.pickInput()
	if err := s.admitWrite(st); err != nil {
		return WritePrefix{}, err
	}
	if maximum <= 0 || minimum > maximum {
		return WritePrefix{}, nil
	}
	sp := &st.snd
	b, tail := sp.q.writableTail()
	if contiguous {
		width := tail
		if width == 0 {
			width = int(sp.q.budget.blockPlan().width)
		}
		maximum = min(maximum, width)
	}
	maximum = int(min(uint64(maximum), s.queueRoom(st)))
	n := sp.q.reserveBlocks(maximum, max(1, minimum), tail)
	if n == 0 {
		return WritePrefix{}, s.offerWrite(st, 1, nil, false).err
	}
	var first *block
	next := &first
	left := n
	if b != nil {
		b.ref()
		first, next = b, &b.next
		left -= min(left, tail)
	}
	for left > 0 {
		b := getReservedBlock(sp.q.budget)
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
	if id, bound := affinityTargetID(st); bound && s.policyOf(st) == PolicyAffinity {
		if p := s.pipe(id); p != nil {
			sp.creditHold = &p.creditHeld
		}
	}
	*sp.creditHold++
}

// syncCredit ends st's count once it no longer awaits credit; it follows
// every change of the stream's credit and, through syncUnsent, of its
// unsent bytes.
func (s *Session) syncCredit(st *Stream) {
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
	held  uint64
	small bool // at most 64 KiB held and no write waiting
	big   bool // otherwise, with bytes held or a write waiting
}

func classOf(st *Stream) heldClass {
	sp := &st.snd
	h := st.unsentPayload() + uint64(sp.lease)
	if st.sess != nil && st.sess.holdSends() && st.local {
		from := max(sp.q.base, sp.preLen)
		h += min(sp.sent, sp.sendEnd()) - min(sp.sent, sp.sendEnd(), from)
	}
	small := h <= smallHeld && !sp.wwait
	return heldClass{held: h, small: small && h > 0, big: !small}
}

// queueRoom applies the session send buffer by water-filling: small directions
// come off first, every other direction may hold max(64 KiB, (send_buffer -
// small bytes) / n); each direction may always hold 64 KiB.
func (s *Session) queueRoom(st *Stream) uint64 {
	if st.optional().pkt != nil && st.optional().pkt.suffix != nil {
		return 0
	}
	return s.directionRoom(st)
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

// sendBackingRoom quotes additional whole blocks after using the send
// workspace. Blocks already in the queue transfer to flight at no cost.
func (s *Session) sendBackingRoom() uint64 {
	if s.cfg.Budget == nil {
		return ^uint64(0)
	}
	if a := s.sendMemory; a != nil {
		return a.room() / uint64(a.blocks.charge) * uint64(a.blocks.width)
	}
	return s.cfg.Budget.room() / sendBlockCharge * blockSize
}
func (s *Session) copyRoom(st *Stream, room uint64) uint64 {
	if room == 0 || s.sendMemory == nil {
		return room
	}
	tail := uint64(st.snd.q.tailRoom())
	if room <= tail {
		return room
	}
	width := uint64(s.sendMemory.blocks.width)
	blocks := st.snd.q.fitBlocks(1+(room-tail-1)/width, s.sendMemory.room())
	return min(room, tail+blocks*width)
}
func (s *Session) sendRoom(st *Stream) uint64 { return s.copyRoom(st, s.queueRoom(st)) }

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
		s.syncUnsent(st)
	}
}

// WaitWriteRoom registers a blocked write after its local signal is armed.
// Only a write with logical room can benefit from returned backing.
func (s *Session) WaitWriteRoom(st *Stream, buf *Buf) *BudgetWait {
	// Exclusive transfer requires room for the entire remaining view.
	// Quoting one byte here could repeatedly wake a writer that only
	// has room for a copy and cannot fund the minimum copy block.
	offer := s.offerWrite(st, max(1, st.snd.pending), buf, false)
	if offer.state != grantShort {
		if offer.room != 0 && s.sendMemory != nil {
			// The refund won the race with registration.
			return s.sendMemory.subscribe(offer.need, s.fixedBeside(s.sendMemory))
		}
		s.sendChanged(st)
		return nil
	}
	s.WaitWrite(st)
	if offer.need == 0 {
		// The part's own progress and changes to its limit signal it
		// directly. Only the shared pool can depend on other streams.
		held := st.snd.unsentC
		if held >= smallHeld && held < min(s.SendBuffer(st), s.cfg.SendBuffer) {
			s.ensureStreamQueues()
			if !slices.Contains(s.roomWaiters, st) {
				s.roomWaiters = append(s.roomWaiters, st)
			}
		}
		return nil
	}
	return s.sendMemory.subscribe(offer.need, s.fixedBeside(s.sendMemory))
}

// A transfer into flight or a departing competitor can free a share
// without returning a single physical byte to the budget.
func (s *Session) wakeRoomWaiters() {
	keep := s.roomWaiters[:0]
	for _, st := range s.roomWaiters {
		if !st.snd.wwait {
			continue
		}
		if s.queueRoom(st) > 0 {
			s.sendChanged(st)
		} else {
			keep = append(keep, st)
		}
	}
	clear(s.roomWaiters[len(keep):])
	s.roomWaiters = shrinkSlice(keep)
}

// EndWaitWrite ends the wait WaitWrite began: the stream no longer counts as
// a waiting writer (its size class, the scheduler's expected bytes and the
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
	s.syncUnsent(st)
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
		for len(pq.q) > 0 {
			s.dropCapsule(pq, len(pq.q)-1, DatagramDropFlowClosed, s.writeErr(st))
		}
	} else {
		st.snd.finWr = true
	}
	s.endWaitWrite(st)
	s.sendChanged(st)
	s.becomeSend(st)
	return nil
}

// SetReliableBoundary marks the data written so far as delivered even if the
// stream is reset later.
func (s *Session) SetReliableBoundary(st *Stream) {
	st.snd.boundary = st.snd.appWritten
	st.snd.hasBound = true
}

// cancelledLocally reports whether the application reset the sending part
// (CancelWrite) before any STOP_SENDING ended it.
func (sp *sendPart) cancelledLocally() bool {
	return sp.errState != nil && sp.errState.Kind == StreamClosedLocally
}

// Reset resets the sending part with code (CancelWrite).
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
	s.wakeOpeners()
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

// WaitSendCapacity reports whether the part's capacity is at least n, or
// above 0 while it holds nothing unsent, or the part can no longer send.
// When not, st waits for capacity until CancelCapacityWait or a later call
// that holds: its waiter (the handle's write slot) is woken through
// sendChanged by every change the condition depends on, the session's
// credit included (wakeCapacityWaiters).
func (s *Session) WaitSendCapacity(st *Stream, n uint64) bool {
	if s.capReady(st, n) {
		s.CancelCapacityWait(st)
		return true
	}
	if x := st.x(); !x.capWait {
		x.capWait = true
		s.ensureStreamQueues()
		s.capWaiters = append(s.capWaiters, st)
	}
	return false
}

// CancelCapacityWait ends st's capacity wait.
func (s *Session) CancelCapacityWait(st *Stream) {
	if st.ext == nil || !st.ext.capWait {
		return
	}
	st.ext.capWait = false
	if i := slices.Index(s.capWaiters, st); i >= 0 {
		s.capWaiters = slices.Delete(s.capWaiters, i, i+1)
	}
}

func (s *Session) capReady(st *Stream, n uint64) bool {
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
	for _, st := range s.capWaiters {
		s.sendChanged(st)
	}
}

// WriteChunk queues data that references buf without copying;
// the queue takes its own reference. It returns how much it took (the send
// buffer bounds it, as for Write).
func (s *Session) WriteChunk(st *Stream, data []byte, buf *Buf, fin bool) (int, error) {
	return s.write(st, data, buf, fin, nil)
}

// WriteSpliceChunk admits bytes and attaches their first-carrier handoff
// accounting to the send queue, including every retained copy and retry.
func (s *Session) WriteSpliceChunk(st *Stream, data []byte, buf *Buf, report func(sent, unsent int)) (int, error) {
	return s.write(st, data, buf, false, report)
}

// WriteErrOf returns the error a write would get now, nil when it may
// proceed.
func (s *Session) WriteErrOf(st *Stream) error { return s.writeErr(st) }

// WritableRoom returns the room a write takes now, or the error it gets;
// room found ends a write's wait for it (the caller writes next or not).
func (s *Session) WritableRoom(st *Stream) (uint64, error) {
	if err := s.admitWrite(st); err != nil {
		return 0, err
	}
	offer := s.offerWrite(st, ^uint64(0), nil, false)
	if offer.room > 0 || offer.err != nil {
		s.endWaitWrite(st)
	}
	return offer.room, offer.err
}

// SendRoom returns what the send buffer admits for the part now.
func (s *Session) SendRoom(st *Stream) uint64 { return s.sendRoom(st) }

// WriteBatch writes the bytes of b from skip on as stream data of st, as
// far as the send buffer admits (the carrier of a nested
// session): the payload segments b pins are referenced, not copied (their
// blocks and buffers are reference-counted across sessions), the record
// headers are copied. The caller owns b until it reports the write to b's
// session. It returns the bytes taken.
func (s *Session) WriteBatch(st *Stream, b *Batch, skip int) (int, error) {
	if err := s.admitWrite(st); err != nil {
		return 0, err
	}
	sp := &st.snd
	room := s.queueRoom(st)
	start, taken := skip, 0

	for _, sg := range b.segs {
		if room == 0 {
			break
		}
		d := b.seg(sg)
		if skip >= len(d) {
			skip -= len(d)
			continue
		}
		d = d[skip:]
		skip = 0
		if uint64(len(d)) > room {
			d = d[:room]
		}
		if st.unsent() == 0 {
			sp.waitAt = s.now
		}
		if src := sg.pin.owner(); sg.ext != nil && !sg.pin.none() && (src != nil || s.sendMemory == nil) && sameDomain(src, s.sendMemory) && sp.q.reserveIndex(nil) {
			sp.q.writePin(d, sg.pin)
		} else {
			offer := s.offerWrite(st, uint64(len(d)), nil, false)
			if offer.err != nil && taken == 0 {
				return 0, offer.err
			}
			if n := sp.q.write(d[:offer.room]); n != len(d) {
				taken += n
				break
			}
		}
		taken += len(d)
		room -= uint64(len(d))
	}
	s.stats.AppBytesWritten += uint64(taken)
	sp.appWritten += uint64(taken)
	sp.pending = uint64(b.n - start - taken)
	s.noteWrite(st, taken)
	if start+taken == b.n {
		sp.wwait = false
		sp.pending = 0
		sp.writeDone = s.now
	}
	s.syncUnsent(st)
	if taken > 0 {
		s.becomeSend(st)
	}
	return taken, nil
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

func (p pin) owner() *budgetAllowance {
	if p.blk != nil {
		return p.blk.budget
	}
	if p.rb != nil {
		return p.rb.memory.Load()
	}
	return nil
}
