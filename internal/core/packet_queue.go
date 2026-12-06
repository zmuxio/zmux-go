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
	// PacketCapsule is a packet committed whole to the stream's send buffer.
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
	end uint64 // stream offset after the capsule
	n   int
}

// packetQueue is a packet stream's core-owned capsule FIFO: the try and
// the blocking writes both enter it, and capsules move whole into the
// stream's send buffer as it drains (dispatchCapsules).
type packetQueue struct {
	st        *Stream
	q         []capsuleEntry
	committed []committedCapsule
	stats     PacketSendStats
	queued    int // payload bytes in q
	capCap    int // encoded size of the stream's largest capsule
	maxPacket int
	due       bool
	closed    bool
}

// EnablePacketStream makes st a packet stream whose packets carry at most
// maxPacket payload bytes.
func (s *Session) EnablePacketStream(st *Stream, maxPacket int) {
	if st.pkt != nil {
		return
	}
	st.pkt = &packetQueue{st: st, capCap: wire.MaxCapsuleLen(maxPacket), maxPacket: maxPacket}
	s.pkts = append(s.pkts, st.pkt)
}

// PacketStats returns st's packet send counts.
func (s *Session) PacketStats(st *Stream) PacketSendStats {
	pq := st.pkt
	if pq == nil {
		return PacketSendStats{}
	}
	r := pq.stats
	r.PendingCapsuleBytes = uint64(pq.queued + pq.committedUnsent())
	return r
}

// WritePacket sends a packet of a packet stream (EnablePacketStream). With
// wait, a capsule that is not committed at once queues a non-evictable
// entry whose CapsuleWait the caller waits on (CancelCapsule removes it);
// otherwise it queues an evictable one.
func (s *Session) WritePacket(r DatagramRequest, wait bool) (PacketForm, *CapsuleWait, error) {
	st := r.Stream
	pq := st.pkt
	if pq == nil {
		return 0, nil, ErrInvalid
	}
	var egress PacketEgressSelection
	r.FirstDatagram, r.Egress = nil, &egress
	result, err := s.AdmitDatagram(r)
	switch result {
	case DatagramQueued:
		return PacketDatagram, nil, nil
	case DatagramCapsule:
		return s.queueCapsule(pq, r, egress, wait)
	case DatagramRefused, DatagramWaiting:
	}
	if _, ok := errors.AsType[*DatagramTooLargeError](err); ok {
		pq.stats.DroppedTooLarge++
	} else if d, ok := errors.AsType[DatagramDroppedError](err); ok && d.Reason == DatagramDropLimiter {
		pq.stats.DroppedLimited++
	}
	return 0, nil, err
}

func (s *Session) queueCapsule(pq *packetQueue, r DatagramRequest, egress PacketEgressSelection, wait bool) (PacketForm, *CapsuleWait, error) {
	st := pq.st
	if err := s.writeErr(st); err != nil {
		return 0, nil, err
	}
	n := len(r.Payload)
	if egress.Guarded() && !s.capsuleQueueFits(pq, 1, n) {
		return 0, nil, s.rejectCapsule(st, DatagramDropQueueOverflow)
	}
	buf := s.packetCapsule(r.Context, r.Payload)
	if buf == nil {
		return 0, nil, ErrMemoryBudget
	}
	o := s.DatagramOptions(st, r.Options)
	deadline, err := o.ResolveDeadline(r.At)
	if err != nil {
		buf.Unref()
		return 0, nil, err
	}
	d := s.dgState()
	d.nextAdmission++
	e := capsuleEntry{buf: buf, admission: d.nextAdmission, deadline: deadline, n: n, egress: egress, blocking: wait}
	if wait {
		e.wait = &CapsuleWait{}
	}
	pq.q = append(pq.q, e)
	pq.queued += n
	if !egress.Guarded() {
		s.fitStreamBudget(st, e.admission)
	}
	s.dispatchCapsules(pq)
	if len(pq.q) == 0 || pq.q[len(pq.q)-1].admission != e.admission {
		return PacketCapsule, nil, nil // committed: nothing drops a new entry
	}
	pq.stats.QueuedCapsules++
	return PacketCapsuleQueued, e.wait, nil
}

func (s *Session) packetCapsule(context uint64, payload []byte) *Buf {
	h := wire.CapsuleHeaderLen(wire.CapsuleDatagram, context, len(payload))
	buf := newBacking(s.sendMemory, h+len(payload))
	if buf != nil {
		wire.AppendCapsuleHeader(buf.B[:0], wire.CapsuleDatagram, context, len(payload))
		copy(buf.B[h:], payload)
	}
	return buf
}

func (s *Session) capsuleQueueFits(pq *packetQueue, entries, payload int) bool {
	return entries <= s.streamSendSlots(pq.st) && payload <= s.streamSendRoom(pq.st)
}

// CancelCapsule removes a blocking entry that was not committed yet and
// reports whether it did; false means it was settled already.
func (s *Session) CancelCapsule(st *Stream, w *CapsuleWait) bool {
	pq := st.pkt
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
	e.buf.Unref()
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
	c := &s.stats.CapsulesDroppedSend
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
// capsule) with the lowest admission, never keep; false when none is left.
func (s *Session) evictStreamOldest(st *Stream, keep uint64) bool {
	var f *datagramFlow
	if s.dg != nil {
		f = s.dg.flows[st]
	}
	dg := uint64(0)
	if f != nil && len(f.queue) != 0 && f.queue[0].admission != keep {
		dg = f.queue[0].admission
	}
	ci := -1
	if pq := st.pkt; pq != nil {
		for i := range pq.q {
			if !pq.q[i].blocking && pq.q[i].admission != keep {
				ci = i
				break
			}
		}
		if ci >= 0 && (dg == 0 || pq.q[ci].admission < dg) {
			s.dropCapsule(pq, ci, DatagramDropQueueOverflow, nil)
			return true
		}
	}
	if dg == 0 || f == nil {
		return false
	}
	s.dropDatagram(f, DatagramDropQueueOverflow)
	s.countPacketOverflow(st)
	return true
}

// fitStreamBudget evicts st's oldest evictable entries other than keep
// until its send charge fits DgramStreamSize or none is left.
func (s *Session) fitStreamBudget(st *Stream, keep uint64) {
	for (s.streamSendRoom(st) < 0 || s.streamSendSlots(st) < 0) && s.evictStreamOldest(st, keep) {
		continue
	}
}

// countPacketOverflow counts an evicted datagram of a packet stream.
func (s *Session) countPacketOverflow(st *Stream) {
	if st != nil && st.pkt != nil {
		st.pkt.stats.DroppedOverflow++
	}
}

// committedUnsentCount is the number of committed capsules not yet written.
func (pq *packetQueue) committedUnsentCount() int {
	pq.committedUnsent() // drops the written ones
	return len(pq.committed)
}

// committedUnsent is the payload of committed capsules not yet written.
func (pq *packetQueue) committedUnsent() int {
	sp := &pq.st.snd
	from := max64(sp.sent, sp.q.base)
	i := 0
	for i < len(pq.committed) && pq.committed[i].end <= from {
		i++
	}
	if i != 0 {
		pq.committed = append(pq.committed[:0], pq.committed[i:]...)
	}
	n := 0
	for _, c := range pq.committed {
		n += c.n
	}
	return n
}

// packetDue schedules a dispatch of st's capsule queue at the end of the
// owner turn (DispatchCapsules).
func (s *Session) packetDue(pq *packetQueue) {
	if !pq.due && !pq.closed && len(pq.q) != 0 {
		pq.due = true
		s.pktDue = append(s.pktDue, pq)
	}
}

// DispatchCapsules moves capsules into their streams' send buffers as the
// stream's unsent bytes and send-buffer room allow. The driver calls it at
// the end of every critical section.
func (s *Session) DispatchCapsules() {
	for len(s.pktDue) != 0 {
		pq := s.pktDue[0]
		s.pktDue[0] = nil
		s.pktDue = s.pktDue[1:]
		pq.due = false
		s.dispatchCapsules(pq)
	}
	s.pktDue = nil
}

func (s *Session) dispatchCapsules(pq *packetQueue) {
	st := pq.st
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
		if u := st.unsent(); u != 0 && (u+need > uint64(pq.capCap) || s.sendRoom(st) < need) {
			return
		}
		buf, n, w, report, commit := e.buf, e.n, e.wait, e.report, e.commit
		copy(pq.q, pq.q[1:])
		pq.q[len(pq.q)-1] = capsuleEntry{}
		pq.q = pq.q[:len(pq.q)-1]
		pq.queued -= n
		_, err := s.writeAdmitted(st, buf.B, buf, false, true, report)
		buf.Unref()
		if err != nil {
			if w != nil {
				w.done, w.err = true, err
				s.sendChanged(st)
			}
			s.closePacketQueue(pq, err)
			return
		}
		pq.committed = append(pq.committed, committedCapsule{end: st.snd.q.end, n: n})
		pq.stats.SentCapsules++
		s.stats.CapsulesSent++
		s.stats.CapsuleBytesSent += uint64(n)
		if commit != nil {
			commit(st.snd.appWritten)
		}
		if w != nil {
			w.done = true
			s.sendChanged(st)
		}
	}
}

// closePacketQueue drops every queued entry: try entries count as
// flow_closed, blocking writers get err.
func (s *Session) closePacketQueue(pq *packetQueue, err error) {
	for len(pq.q) != 0 {
		s.dropCapsule(pq, len(pq.q)-1, DatagramDropFlowClosed, err)
	}
	pq.committed = nil
	pq.closed = true
	for i, x := range s.pkts {
		if x == pq {
			s.pkts = append(s.pkts[:i], s.pkts[i+1:]...)
			break
		}
	}
}

// closePacketQueues ends every packet stream's queue (session end).
func (s *Session) closePacketQueues() {
	for len(s.pkts) != 0 {
		pq := s.pkts[0]
		err := s.writeErr(pq.st)
		if err == nil {
			err = &StreamError{Kind: StreamClosedLocally, StreamID: pq.st.id}
		}
		s.closePacketQueue(pq, err)
	}
}
