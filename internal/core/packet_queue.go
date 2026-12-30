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
	q         []capsuleEntry
	committed []committedCapsule
	suffix    *Buf
	cursor    int
	report    func(int, int)
	stats     PacketSendStats
	queued    int // payload bytes in q
	capCap    int // encoded size of the stream's largest capsule
	maxPacket int
	fin       bool
	due       bool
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
	held := len(pq.q) != 0 || pq.suffix != nil || len(pq.committed) != 0
	switch {
	case held && pq.listed == 0:
		s.pkts = append(s.pkts, pq)
		pq.listed = len(s.pkts)
	case !held && pq.listed != 0:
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
	r.PendingCapsuleBytes = uint64(pq.queued + pq.committedUnsent())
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
		return 0, nil, ErrMemoryBudget
	}
	d := s.dgState()
	s.makePacketRoom(st, n)
	d.nextAdmission++
	e := capsuleEntry{buf: buf, admission: d.nextAdmission, deadline: plan.deadline, n: n, egress: plan.egress, blocking: wait}
	if wait {
		e.wait = &CapsuleWait{}
	}
	pq.q = append(pq.q, e)
	pq.queued += n
	s.listPacketQueue(pq)
	d.capsuleCount++
	d.capsuleBytes += n
	s.dispatchCapsules(pq)
	if len(pq.q) == 0 || pq.q[len(pq.q)-1].admission != e.admission {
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
	return len(pq.q) != 0 && a != nil && a.beyond != nil && pq.q[0].buf.memory.Load() == a
}

func encodeCapsule(buf *Buf, context uint64, payload []byte) {
	header := wire.AppendCapsuleHeader(buf.B[:0], wire.CapsuleDatagram, context, len(payload))
	copy(buf.B[len(header):], payload)
}

func (s *Session) capsuleQueueFits(pq *packetQueue, entries, payload int) bool {
	s.dgState()
	return entries <= s.datagramSendSlots() && payload <= s.datagramSendRoom() && entries <= s.streamSendSlots(pq.st) && payload <= s.streamSendRoom(pq.st)
}

// CancelCapsule removes a blocking entry that was not committed yet and
// reports whether it did; false means it was settled already.
func (s *Session) CancelCapsule(st *Stream, w *CapsuleWait) bool {
	pq := st.optional().pkt
	if pq == nil || w.done {
		return false
	}
	for i := range pq.q {
		if pq.q[i].wait == w {
			s.removeCapsule(pq, i)
			w.done = true
			return true
		}
	}
	return false
}

func (s *Session) removeCapsule(pq *packetQueue, i int) capsuleEntry {
	e := pq.q[i]
	copy(pq.q[i:], pq.q[i+1:])
	pq.q[len(pq.q)-1] = capsuleEntry{}
	pq.q = pq.q[:len(pq.q)-1]
	pq.queued -= e.n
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
	if e.wait != nil {
		if err == nil {
			err = DatagramDroppedError{Reason: reason}
		}
		e.wait.done, e.wait.err = true, err
		s.sendChanged(pq.st)
	}
	if !e.blocking {
		s.countCapsuleDrop(pq, reason)
	}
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
	case DatagramDropNoNativePath, DatagramDropLimiter, DatagramDropSequenceExhausted, DatagramDropCoDel:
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
	ci := -1
	if st != nil && st.optional().pkt != nil {
		pq := st.optional().pkt
		for i := range pq.q {
			if !pq.q[i].blocking {
				ci = i
				break
			}
		}
		if ci >= 0 && (f == nil || pq.q[ci].admission < f.queue[0].admission) {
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

// committedUnsent is the payload of committed capsules not yet written.
func (pq *packetQueue) committedUnsent() int {
	n := 0
	for _, c := range pq.committed {
		n += c.n
	}
	return n
}

// packetDue schedules a dispatch of st's capsule queue at the end of the
// owner turn (DispatchCapsules).
func (s *Session) packetDue(pq *packetQueue) {
	if !pq.due && (len(pq.q) != 0 || pq.suffix != nil) {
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
	for len(pq.q) != 0 {
		if err := s.writeErr(st); err != nil {
			s.closePacketQueue(pq, err)
			return
		}
		e := &pq.q[0]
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
		buf, n, w, report, commit := e.buf, e.n, e.wait, e.report, e.commit
		copy(pq.q, pq.q[1:])
		pq.q[len(pq.q)-1] = capsuleEntry{}
		pq.q = pq.q[:len(pq.q)-1]
		pq.queued -= n
		end := st.snd.appWritten + need
		pq.suffix, pq.report = buf, report
		pq.committed = append(pq.committed, committedCapsule{end: end, n: n})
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
	for len(pq.q) != 0 {
		s.dropCapsule(pq, len(pq.q)-1, DatagramDropFlowClosed, err)
	}
	for _, c := range pq.committed {
		s.releaseCapsule(c.n)
	}
	pq.committed = nil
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
		s.releaseCapsule(pq.committed[0].n)
		pq.committed = pq.committed[1:]
	}
	if len(pq.committed) != 0 {
		c := &pq.committed[0]
		if remain := c.end - from; remain < uint64(c.n) {
			s.dg.capsuleBytes -= c.n - int(remain)
			c.n = int(remain)
			s.wakeSendRoom(1)
		}
	}
	s.listPacketQueue(pq)
}

// Ordinary datagrams also run the protected-entry and eviction scans,
// including on sessions that have never opened a packet stream.
func (q *packetQueues) open() []*packetQueue {
	if q == nil {
		return nil
	}
	return q.pkts
}

// makePacketRoom refuses ordinary datagrams before eviction if protected
// entries would prevent admission. A packet stream (Z3) always keeps the
// new original after exhausting eligible entries, even at session scope.
func (s *Session) makePacketRoom(st *Stream, n int) bool {
	d := s.dg
	packet := st != nil && st.optional().pkt != nil
	oversized := n > s.cfg.DatagramSendBytes
	fits := func() bool {
		if oversized {
			return s.datagramSendSlots() == s.cfg.DgramSendQ
		}
		return s.datagramSendSlots() > 0 && s.datagramSendRoom() >= n
	}
	if !packet && st != nil {
		// Native submissions cannot be evicted. Reject before removing
		// any queued entry if they alone make the stream limit impossible.
		if f := d.flows[st]; f != nil && f.nativeCount != 0 {
			if s.cfg.DgramStreamQ >= 0 && f.nativeCount >= s.cfg.DgramStreamQ ||
				s.cfg.DgramStreamSize != 0 && uint64(f.nativeBytes+n) > s.cfg.DgramStreamSize {
				return false
			}
		}
	}
	if !packet && !fits() {
		slots, held := d.nativeCount+d.copyCount, d.nativeBytes+d.copyBytes
		for _, pq := range s.packetQueues.open() {
			slots += len(pq.committed)
			held += pq.committedUnsent()
			for i := range pq.q {
				if e := &pq.q[i]; e.blocking {
					slots++
					held += e.n
				}
			}
		}
		if slots >= s.cfg.DgramSendQ || n > s.cfg.DatagramSendBytes-held && (!oversized || slots != 0) {
			return false
		}
	}
	if st != nil {
		for s.streamSendSlots(st) <= 0 || s.streamSendRoom(st) < n {
			if !s.evictStreamOldest(st) {
				break
			}
		}
	}
	for !fits() {
		var oldest uint64
		var target *Stream
		found := false
		for _, f := range d.active {
			if seq := f.queue[0].admission; !found || seq < oldest {
				oldest, target, found = seq, f.stream, true
			}
		}
		for _, pq := range s.packetQueues.open() {
			for i := range pq.q {
				e := &pq.q[i]
				if e.blocking {
					continue
				}
				if !found || e.admission < oldest {
					oldest, target, found = e.admission, pq.st, true
				}
				break
			}
		}
		if !found || !s.evictStreamOldest(target) {
			return packet
		}
	}
	return true
}
