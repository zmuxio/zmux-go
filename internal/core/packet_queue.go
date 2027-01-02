package core

import (
	"errors"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// PacketForm is how a packet stream sent a packet.
type PacketForm uint8

const (
	// PacketDatagram is a packet admitted as a datagram.
	PacketDatagram PacketForm = iota + 1
	// PacketCapsule is a packet committed whole to reliable delivery.
	PacketCapsule
	// PacketCapsuleQueued is a packet in the stream's capsule queue.
	PacketCapsuleQueued
)

// DatagramDropFlowClosed is the drop of a packet whose stream ended its
// sending part (or whose session closed) before the packet was sent.
const DatagramDropFlowClosed DatagramDropReason = "flow_closed"

// PacketSendStats are the send-side counts of one packet stream.
type PacketSendStats struct {
	SentDatagrams, SentCapsules     uint64
	DroppedTooLarge, DroppedLimited uint64
	// QueuedCapsules counts the capsules that entered the queue instead
	// of being committed at once.
	QueuedCapsules                                  uint64
	DroppedOverflow, DroppedDeadline, DroppedClosed uint64
	// PendingCapsuleBytes is the gauge of queued plus committed unsent
	// capsule payload.
	PendingCapsuleBytes uint64
}

// CapsuleDrops counts dropped capsules by reason.
type CapsuleDrops struct {
	QueueOverflow, Deadline, FlowClosed, NoEligiblePath uint64
}

// CapsuleWait observes a capsule queue entry under the session lock.
// Only blocking writes retain their entry against eviction.
type CapsuleWait struct {
	err  error // set when removed: the stream, session or deadline error
	done bool  // committed or removed
}

// Done reports whether the entry was committed (err nil) or removed.
func (w *CapsuleWait) Done() (bool, error) { return w.done, w.err }

type capsuleEntry struct {
	egress    PacketEgressSelection
	report    func(sent, unsent int)
	commit    func(end uint64)
	blocking  bool
	buf       *Buf // header and payload, charged to the send memory
	wait      *CapsuleWait
	admission uint64
	deadline  Time
	n         int // payload bytes
}

type committedCapsule struct {
	end uint64 // application offset after the capsule, independent of preamble insertion
	n   int
}

// packetQueue is a packet stream's core-owned capsule FIFO: the try and
// the blocking writes both enter it. A committed packet keeps its root
// while successive prefixes move into the stream send queue.
type packetQueue struct {
	st        *Stream
	q         fifo[capsuleEntry]
	committed []committedCapsule
	suffix    *Buf
	cursor    int
	report    func(int, int)
	stats     PacketSendStats
	queued    int // payload bytes in q
	unsent    int // payload bytes of committed capsules not yet written
	blocked   int // blocking entries in q
	capCap    int // encoded size of the stream's largest capsule
	maxPacket int
	fin       bool
	due       bool
	oldest    Deadline[evictSource]
	listed    int // 1 + the index in Session.pkts; 0 while it holds no capsule
}

// EnablePacketStream makes st a packet stream whose packets carry at most
// maxPacket payload bytes.
func (s *Session) EnablePacketStream(st *Stream, maxPacket int) {
	if st.optional().pkt != nil {
		return
	}
	if s.packetQueues == nil {
		s.packetQueues = new(packetQueues)
	}
	st.x().pkt = &packetQueue{st: st, capCap: wire.MaxCapsuleLen(maxPacket), maxPacket: maxPacket}
}

// listPacketQueue lists pq while it holds queued or committed capsules, so
// that an idle or ended stream costs the session nothing.
func (s *Session) listPacketQueue(pq *packetQueue) {
	held := pq.q.n != 0 || pq.suffix != nil || len(pq.committed) != 0
	switch {
	case held && pq.listed == 0:
		s.pkts = append(s.pkts, pq)
		pq.listed = len(s.pkts)
	case !held && pq.listed != 0:
		s.dg.oldest.Cancel(&pq.oldest)
		last := len(s.pkts) - 1
		moved := s.pkts[last]
		s.pkts[pq.listed-1], moved.listed = moved, pq.listed
		s.pkts[last] = nil
		s.pkts = s.pkts[:last]
		pq.listed = 0
	}
}

// PacketStats returns st's packet send counts.
func (s *Session) PacketStats(st *Stream) PacketSendStats {
	pq := st.optional().pkt
	if pq == nil {
		return PacketSendStats{}
	}
	r := pq.stats
	r.PendingCapsuleBytes = uint64(pq.queued + pq.unsent)
	return r
}

// SendPacket sends a packet of a packet stream (EnablePacketStream). With
// wait, a capsule that is not committed at once queues a non-evictable
// entry whose CapsuleWait the caller waits on (CancelCapsule removes it);
// otherwise it queues an evictable one.
func (s *Session) SendPacket(r DatagramRequest, wait bool) (PacketForm, *CapsuleWait, error) {
	st := r.Stream
	pq := st.optional().pkt
	if pq == nil {
		return 0, nil, ErrInvalid
	}
	r.FirstDatagram = nil
	plan, result, err := s.planDatagram(r, len(r.Payload))
	if result == DatagramQueued {
		result, err = s.admitOriginal(r, plan)
	}
	switch result {
	case DatagramQueued:
		return PacketDatagram, nil, nil
	case DatagramCapsule:
		return s.queueCapsule(pq, r, plan, wait)
	case DatagramRefused, DatagramWaiting:
	}
	if _, ok := errors.AsType[*DatagramTooLargeError](err); ok {
		pq.stats.DroppedTooLarge++
	} else if d, ok := errors.AsType[DatagramDroppedError](err); ok && d.Reason == DatagramDropLimiter {
		pq.stats.DroppedLimited++
	}
	return 0, nil, err
}

func (s *Session) queueCapsule(pq *packetQueue, r DatagramRequest, plan datagramPlan, wait bool) (PacketForm, *CapsuleWait, error) {
	st := pq.st
	if err := s.writeErr(st); err != nil {
		return 0, nil, err
	}
	n := len(r.Payload)
	buf := s.packetCapsule(r)
	if buf == nil {
		if r.Funding != nil && *r.Funding != nil {
			*r.WaitDeadline = plan.deadline
		}
		return 0, nil, s.refuseForMemory(r, 1)
	}
	d := s.dgState()
	s.makePacketRoom(st, n)
	d.nextAdmission++
	e := capsuleEntry{buf: buf, admission: d.nextAdmission, deadline: plan.deadline, n: n, egress: plan.egress, blocking: wait}
	if wait {
		e.wait = &CapsuleWait{}
	}
	d.queueCapsule(pq, e)
	s.listPacketQueue(pq)
	s.dispatchCapsules(pq)
	if pq.q.n == 0 || pq.q.at(pq.q.n-1).admission != e.admission {
		return PacketCapsule, nil, nil // committed: nothing drops a new entry
	}
	pq.stats.QueuedCapsules++
	return PacketCapsuleQueued, e.wait, nil
}

func (s *Session) packetCapsule(r DatagramRequest) *Buf {
	context, payload := r.Context, r.Payload
	h := wire.CapsuleHeaderLen(wire.CapsuleDatagram, context, len(payload))
	n := h + len(payload)
	a, ok := s.fundCapsules(r, int64(n), capsuleCost)
	if !ok {
		return nil
	}
	buf := reservedBacking(a, n)
	buf.capsule, buf.descriptor = true, uint16(capsuleCost)
	encodeCapsule(buf, context, payload)
	return buf
}

// fundCapsules charges n encoded bytes like a write of the same length.
func (s *Session) fundCapsules(r DatagramRequest, n, meta int64) (*budgetAllowance, bool) {
	st := r.Stream
	payer := func() *budgetAllowance {
		if st.creditRoom() < uint64(n) {
			return s.sendMemory.beyond
		}
		return s.sendMemory
	}
	a := payer()
	if a.adjustBacking(n+meta, true, meta) {
		return a, true
	}
	if !st.idSet {
		if _, err := s.Flush(st); err != nil {
			return nil, false
		}
		a = payer()
	}
	return a, s.fundWhole(a, n+meta, meta, true, r.Funding, r.prior)
}

// headInWorkspace reports a queued capsule paid within the stream credit.
// Other bytes must not take its place in the stream.
func (pq *packetQueue) headInWorkspace() bool {
	a := pq.st.snd.q.budget
	return pq.q.n != 0 && a != nil && a.beyond != nil && pq.q.at(0).buf.memory.Load() == a
}

func encodeCapsule(buf *Buf, context uint64, payload []byte) {
	header := wire.AppendCapsuleHeader(buf.B[:0], wire.CapsuleDatagram, context, len(payload))
	copy(buf.B[len(header):], payload)
}

// CancelCapsule removes a blocking entry that was not committed yet and
// reports whether it did; false means it was settled already.
func (s *Session) CancelCapsule(st *Stream, w *CapsuleWait) bool {
	pq := st.optional().pkt
	if pq == nil || w.done {
		return false
	}
	for i := range pq.q.n {
		if pq.q.at(i).wait == w {
			s.removeCapsule(pq, i)
			w.done = true
			return true
		}
	}
	return false
}

// queueCapsule appends e to the queue and its counts.
func (d *dgramState) queueCapsule(pq *packetQueue, e capsuleEntry) {
	pq.q.push(e)
	pq.queued += e.n
	d.capsuleCount++
	d.capsuleBytes += e.n
	if e.blocking {
		pq.blocked++
		return
	}
	d.looseCount++
	d.looseBytes += e.n
	if pq.oldest.index == 0 {
		pq.oldest.Value = evictSource{capsules: pq}
		d.oldest.Set(&pq.oldest, Time(e.admission))
	}
}

// takeCapsule removes the queued entry i. It still counts as held.
func (d *dgramState) takeCapsule(pq *packetQueue, i int) capsuleEntry {
	e := pq.q.remove(i)
	d.unqueueCapsule(pq, &e)
	return e
}

func (d *dgramState) unqueueCapsule(pq *packetQueue, e *capsuleEntry) {
	pq.queued -= e.n
	if e.blocking {
		pq.blocked--
		return
	}
	d.looseCount--
	d.looseBytes -= e.n
}

func (s *Session) removeCapsule(pq *packetQueue, i int) capsuleEntry {
	e := s.dg.takeCapsule(pq, i)
	s.listPacketQueue(pq)
	if i == 0 && pq.suffix == nil {
		s.endRoomTurn(pq.st)
		s.packetDue(pq)
	}
	s.releaseCapsule(e.n)
	e.buf.Unref()
	s.sendChanged(pq.st)
	return e
}

// dropCapsule removes the queued entry i as a counted drop.
func (s *Session) dropCapsule(pq *packetQueue, i int, reason DatagramDropReason, err error) {
	e := s.removeCapsule(pq, i)
	s.settleCapsuleDrop(pq, &e, reason, err)
	if e.wait != nil {
		s.sendChanged(pq.st)
	}
}

func (s *Session) settleCapsuleDrop(pq *packetQueue, e *capsuleEntry, reason DatagramDropReason, err error) {
	if e.wait != nil {
		if err == nil {
			err = DatagramDroppedError{Reason: reason}
		}
		e.wait.done, e.wait.err = true, err
	}
	if !e.blocking {
		s.countCapsuleDrop(pq, reason)
	}
}

// dropCapsules removes in one pass the queued entries drop selects, as
// counted drops.
func (s *Session) dropCapsules(pq *packetQueue, reason DatagramDropReason, drop func(*capsuleEntry) bool) {
	head := false
	dropped := pq.q.filter(func(i int, e *capsuleEntry) bool {
		if !drop(e) {
			return true
		}
		head = head || i == 0
		s.dg.unqueueCapsule(pq, e)
		s.settleCapsuleDrop(pq, e, reason, nil)
		s.dg.capsuleCount--
		s.dg.capsuleBytes -= e.n
		e.buf.Unref()
		return false
	})
	if dropped == 0 {
		return
	}
	s.listPacketQueue(pq)
	if head && pq.suffix == nil {
		s.endRoomTurn(pq.st)
		s.packetDue(pq)
	}
	s.wakeSendRoom(dropped)
	s.sendChanged(pq.st)
}

func (s *Session) countCapsuleDrop(pq *packetQueue, reason DatagramDropReason) {
	c := &s.packetStats().CapsulesDroppedSend
	switch reason {
	case DatagramDropQueueOverflow:
		pq.stats.DroppedOverflow++
		c.QueueOverflow++
	case DatagramDropDeadline:
		pq.stats.DroppedDeadline++
		c.Deadline++
	case DatagramDropFlowClosed:
		pq.stats.DroppedClosed++
		c.FlowClosed++
	case DatagramDropNoEligiblePath:
		c.NoEligiblePath++
	case DatagramDropNoNativePath, DatagramDropLimiter, DatagramDropSequenceExhausted, DatagramDropCoDel, DatagramDropTooLarge,
		DatagramDropMemory, DatagramDropCarrier, DatagramDropNotNegotiated:
		// Admission reasons a capsule never meets, and CoDel, which runs
		// only on the datagram queue as a datagram leaves it.
	}
}

// evictStreamOldest drops st's evictable entry (a queued datagram or try
// capsule) with the lowest admission; false when none is left.
func (s *Session) evictStreamOldest(st *Stream) bool {
	var f *datagramFlow
	if s.dg != nil {
		f = s.dg.flows[st]
	}
	if f != nil && len(f.queue) == 0 {
		f = nil
	}
	if st != nil && st.optional().pkt != nil {
		pq := st.optional().pkt
		ci := pq.evictable()
		if ci >= 0 && (f == nil || pq.q.at(ci).admission < f.queue[0].admission) {
			s.dropCapsule(pq, ci, DatagramDropQueueOverflow, nil)
			return true
		}
	}
	if f == nil {
		return false
	}
	s.dropDatagram(f, DatagramDropQueueOverflow)
	s.countPacketOverflow(st)
	return true
}

// countPacketOverflow counts an evicted datagram of a packet stream.
func (s *Session) countPacketOverflow(st *Stream) {
	if st != nil && st.optional().pkt != nil {
		st.optional().pkt.stats.DroppedOverflow++
	}
}

// evictable is the index of the oldest queued entry without a blocking
// writer, -1 when there is none.
func (pq *packetQueue) evictable() int {
	if pq.blocked != pq.q.n {
		for i := range pq.q.n {
			if !pq.q.at(i).blocking {
				return i
			}
		}
	}
	return -1
}

// packetDue schedules a dispatch of st's capsule queue at the end of the
// owner turn (DispatchCapsules).
func (s *Session) packetDue(pq *packetQueue) {
	if !pq.due && (pq.q.n != 0 || pq.suffix != nil) {
		pq.due = true
		s.pktDue = append(s.pktDue, pq)
	}
}

// DispatchCapsules moves capsules into their streams' send buffers as the
// stream's unsent bytes and send-buffer room allow. The driver calls it at
// the end of every critical section.
func (s *Session) DispatchCapsules() {
	if s.packetQueues == nil {
		return
	}
	for len(s.pktDue) != 0 {
		pq := s.pktDue[0]
		s.pktDue[0] = nil
		s.pktDue = s.pktDue[1:]
		pq.due = false
		s.dispatchCapsules(pq)
	}
	s.pktDue = nil
}

// The capsule already owns its bytes. Reserve the index once, before
// committing the head or advancing the irrevocable suffix.
func (s *Session) capsuleRoom(pq *packetQueue, buf *Buf, need uint64) uint64 {
	st := pq.st
	if st.snd.res != nil {
		return 0
	}
	minimum := uint64(1)
	if u := st.unsent(); pq.suffix == nil && u != 0 {
		if u+need > uint64(pq.capCap) {
			return 0
		}
		minimum = need
	}
	room := s.sharedRoom(st, s.directionRoom(st))
	if room < minimum {
		s.waitRoom(st, minimum, false)
		return 0
	}
	q := &st.snd.q
	q.beyond = buf.memory.Load() != q.budget
	if ok, _, _ := q.reserveIndex(nil, true, true); !ok {
		// A full index has outstanding entries. Their delivery
		// requeues the FIFO even without a physical refund.
		s.endRoomTurn(st)
		return 0
	}
	return room
}

func (s *Session) stageCapsule(pq *packetQueue, room uint64) bool {
	st, buf := pq.st, pq.suffix
	end := pq.cursor + int(min(room, uint64(len(buf.B)-pq.cursor)))
	last := end == len(buf.B)
	s.writeAdmitted(st, buf.B[pq.cursor:end], buf, last && pq.fin, last, pq.report)
	pq.cursor = end
	if last {
		buf.Unref()
		pq.suffix, pq.report, pq.cursor = nil, nil, 0
		s.listPacketQueue(pq)
		s.sendChanged(st)
	}
	return last
}

func (s *Session) dispatchCapsules(pq *packetQueue) {
	st := pq.st
	if pq.suffix != nil {
		if st.snd.errState != nil || s.err != nil {
			s.closePacketQueue(pq, s.writeErr(st))
			return
		}
		if room := s.capsuleRoom(pq, pq.suffix, 1); room == 0 || !s.stageCapsule(pq, room) {
			return
		}
	}
	for pq.q.n != 0 {
		if err := s.writeErr(st); err != nil {
			s.closePacketQueue(pq, err)
			return
		}
		e := pq.q.at(0)
		if e.deadline <= s.now {
			s.dropCapsule(pq, 0, DatagramDropDeadline, DatagramDroppedError{Reason: DatagramDropDeadline})
			continue
		}
		if e.egress.Guarded() && e.egress.pathMax(s, st, 0) < e.n {
			s.dropCapsule(pq, 0, DatagramDropNoEligiblePath, nil)
			continue
		}
		need := uint64(len(e.buf.B))
		room := s.capsuleRoom(pq, e.buf, need)
		if room == 0 {
			return
		}
		head := s.dg.takeCapsule(pq, 0)
		buf, n, w, report, commit := head.buf, head.n, head.wait, head.report, head.commit
		end := st.snd.appWritten + need
		pq.suffix, pq.report = buf, report
		pq.committed = append(pq.committed, committedCapsule{end: end, n: n})
		pq.unsent += n
		pq.stats.SentCapsules++
		s.packetStats().CapsulesSent++
		s.packetStats().CapsuleBytesSent += uint64(n)
		if commit != nil {
			commit(end)
		}
		if w != nil {
			w.done = true
			s.sendChanged(st)
		}
		if !s.stageCapsule(pq, room) {
			return
		}
	}
}

// closePacketQueue drops every queued entry: try entries count as
// flow_closed, blocking writers get err.
func (s *Session) closePacketQueue(pq *packetQueue, err error) {
	if b := pq.suffix; b != nil {
		if pq.report != nil {
			s.newHandoff(len(b.B)-pq.cursor, pq.report).unref()
		}
		b.Unref()
		pq.suffix, pq.report = nil, nil
		s.endRoomTurn(pq.st)
	}
	for pq.q.n != 0 {
		s.dropCapsule(pq, pq.q.n-1, DatagramDropFlowClosed, err)
	}
	for _, c := range pq.committed {
		s.releaseCapsule(c.n)
	}
	pq.committed, pq.unsent = nil, 0
	s.listPacketQueue(pq)
}

// closePacketQueues ends every packet stream's queue (session end).
func (s *Session) closePacketQueues() {
	for s.packetQueues != nil && len(s.pkts) != 0 {
		pq := s.pkts[0]
		err := s.writeErr(pq.st)
		if err == nil {
			err = &StreamError{Kind: StreamClosedLocally, StreamID: pq.st.id}
		}
		s.closePacketQueue(pq, err)
	}
}

func (s *Session) releaseCapsule(n int) {
	s.dg.capsuleCount--
	s.dg.capsuleBytes -= n
	s.wakeSendRoom(1)
}

func (s *Session) releaseWrittenCapsules(pq *packetQueue) {
	sp := &pq.st.snd
	from := max(sp.sent, sp.q.base)
	from -= min(from, sp.preLen)
	for len(pq.committed) > 0 && pq.committed[0].end <= from {
		pq.unsent -= pq.committed[0].n
		s.releaseCapsule(pq.committed[0].n)
		pq.committed = pq.committed[1:]
	}
	if len(pq.committed) != 0 {
		c := &pq.committed[0]
		if remain := c.end - from; remain < uint64(c.n) {
			s.dg.capsuleBytes -= c.n - int(remain)
			pq.unsent -= c.n - int(remain)
			c.n = int(remain)
			s.wakeSendRoom(1)
		}
	}
	s.listPacketQueue(pq)
}

// makePacketRoom refuses ordinary datagrams before eviction if protected
// entries would prevent admission. A packet stream (Z3) always keeps the
// new original after exhausting eligible entries, even at session scope.
// Waiting copies leave before any original.
func (s *Session) makePacketRoom(st *Stream, n int) bool {
	d, need := s.dg, n+sendEntryCost
	packet := st != nil && st.optional().pkt != nil
	fits := func() bool {
		return s.datagramSendSlots() > 0 && (s.datagramSendRoom() >= need || d.sendEntries() == 0)
	}
	if !packet && st != nil {
		// Native submissions cannot be evicted. Reject before removing
		// any queued entry if they alone make the stream limit impossible.
		if f := d.flows[st]; f != nil && f.nativeCount != 0 {
			if s.cfg.DgramStreamQ > 0 && f.nativeCount >= s.cfg.DgramStreamQ ||
				s.cfg.DgramStreamSize != 0 && uint64(f.nativeBytes+f.nativeCount*sendEntryCost+need) > s.cfg.DgramStreamSize {
				return false
			}
		}
	}
	if !packet && !fits() {
		slots := d.nativeCount + d.capsuleCount - d.looseCount
		held := d.nativeBytes + d.capsuleBytes - d.looseBytes
		if s.cfg.DgramSendQ > 0 && slots >= s.cfg.DgramSendQ ||
			slots != 0 && need > s.cfg.DatagramSendBytes-held-slots*sendEntryCost {
			return false
		}
	}
	if st != nil {
		for s.streamSendSlots(st) <= 0 || s.streamSendRoom(st) < need {
			if !s.evictStreamOldest(st) {
				break
			}
		}
	}
	for !fits() {
		if !s.evictDatagramCopy() && !s.evictOldest() {
			return packet
		}
	}
	return true
}
