package core

import (
	"math"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// SpliceCapsuleMember tracks an evictable member of a converted group.
// Report uses the usual handoff machinery. Commit registers handoff and
// prefix accounting under the owner lock before Report can be delivered.
type SpliceCapsuleMember struct {
	Payload []byte
	Report  func(sent, unsent int)
	Commit  func(end uint64)
	Wait    CapsuleWait
}

// StageSpliceCapsules installs a converted group at its reliable ordering
// slot. Each member shares the ordinary packet queue and completes when
// its whole capsule enters the send buffer.
func (s *Session) StageSpliceCapsules(r DatagramRequest, g PacketEgressSelection, deadline Time, members []SpliceCapsuleMember) error {
	st := r.Stream
	if err := s.writeErr(st); err != nil {
		return err
	}
	if deadline <= s.now {
		return s.rejectCapsule(st, DatagramDropDeadline)
	}
	if g.policy != st.optional().packetEgress {
		return s.rejectCapsule(st, DatagramDropNoEligiblePath)
	}
	total, largest := 0, 0
	var need int64
	for _, m := range members {
		header := wire.CapsuleHeaderLen(wire.CapsuleDatagram, r.Context, len(m.Payload))
		if math.MaxInt64-need-capsuleCost-int64(header) < int64(len(m.Payload)) {
			return ErrMemoryBudget
		}
		need += int64(header) + int64(len(m.Payload)) + capsuleCost
		total += len(m.Payload)
		largest = max(largest, len(m.Payload))
	}
	plan, result, err := s.planDatagram(r, largest)
	if err != nil {
		return err
	}
	if result != DatagramCapsule || plan.egress != g {
		return s.rejectCapsule(st, DatagramDropNoEligiblePath)
	}
	s.EnablePacketStream(st, r.PacketMax)
	pq := st.optional().pkt
	if !s.capsuleQueueFits(pq, len(members), total) {
		return s.rejectCapsule(st, DatagramDropQueueOverflow)
	}
	d := s.dgState()
	// A failed group must not publish a partial queue or wait for a
	// single child whose grant could never cover the whole group.
	if !s.fundWhole(s.sendMemory, need, int64(len(members))*capsuleCost, true, r.Funding, r.prior) {
		return ErrMemoryBudget
	}
	for i := range members {
		m := &members[i]
		h := wire.CapsuleHeaderLen(wire.CapsuleDatagram, r.Context, len(m.Payload))
		buf := reservedBacking(s.sendMemory, h+len(m.Payload))
		buf.capsule, buf.descriptor = true, uint16(capsuleCost)
		encodeCapsule(buf, r.Context, m.Payload)
		d.nextAdmission++
		pq.q = append(pq.q, capsuleEntry{buf: buf, n: len(m.Payload), admission: d.nextAdmission, deadline: deadline,
			egress: g, report: m.Report, commit: m.Commit, wait: &m.Wait})
		pq.queued += len(m.Payload)
		d.capsuleCount++
		d.capsuleBytes += len(m.Payload)
	}
	s.dispatchCapsules(pq)
	for i := range members {
		if !members[i].Wait.done {
			pq.stats.QueuedCapsules++
		}
	}
	return nil
}

// ExpireSpliceCapsules settles expired splice entries even if an earlier
// capsule is waiting for the target send buffer.
func (s *Session) ExpireSpliceCapsules(st *Stream) {
	pq := st.optional().pkt
	for i := len(pq.q) - 1; i >= 0; i-- {
		e := &pq.q[i]
		if e.wait != nil && !e.blocking && e.deadline <= s.now {
			s.dropCapsule(pq, i, DatagramDropDeadline, nil)
		}
	}
}
