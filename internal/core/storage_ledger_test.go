package core

import (
	"testing"
	"unsafe"
)

func TestAckIndexPrepaid(t *testing.T) {
	cfg := cwMPConfigs()[0]
	b := NewBudget(16 << 20)
	cfg.Budget = b
	s := admitBudgetSession(t, cfg)
	base := b.Snapshot()
	st, err := s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	paid := b.Snapshot().LiveUniqueBacking
	if paid-base.LiveUniqueBacking != s.openMinimum() || cfg.slotCost() != streamCost+uint64(unsafe.Sizeof(mpSend{})+unsafe.Sizeof(sendSegments{})) {
		t.Fatal("incomplete direction price")
	}
	// Make extension fail before sending a sixth disjoint range.
	w := &recWriter{retain: true}
	for range inlineSegments {
		if slot, ok := st.planAck(w, 1, 1); !slot || !ok {
			t.Fatal("seed")
		}
		st.snd.mps.pending++
	}
	m := st.snd.mps
	other := b.room()
	if !b.TryCharge(other) || !s.sendMemory.adjust(s.sendMemory.available.Load()) {
		t.Fatal("freeze")
	}
	if st.ackRoom() || m.ackCost() != 0 {
		t.Fatal("unfunded growth")
	}
	if slot, ok := st.planAck(w, 0, 1); slot || !ok {
		t.Fatal("prefix deadlocked")
	}
	b.Release(other)
	const n = 16 * seqChunk
	var first *rng
	for i := inlineSegments; i < n; i++ {
		if !st.ackRoom() {
			t.Fatal(i)
		}
		m.pending++
		chunk := &m.acked.q.cs[:1][0][:seqChunk][0]
		if first != nil && first != chunk {
			t.Fatal("directory growth replaced a funded chunk")
		}
		first = chunk
	}
	cost := m.ackCost()
	if cost == 0 || b.Snapshot().LiveUniqueBacking != paid+uint64(cost)+sendWorkingSpace-s.openMinimum() {
		t.Fatal("wrong index charge", cost, b.Snapshot())
	}
	other = b.room()
	if !b.TryCharge(other) {
		t.Fatal("exhaustion")
	}
	// Even positions become islands first, from the end to force splits.
	for pass := range 2 {
		for i := n - 2 + pass; i >= 0; i -= 2 {
			d := frameDesc{ackSlot: true}
			m.packAckIndex()
			if m.acked.add(uint64(i), uint64(i+1)) != 1 {
				t.Fatal("lost ACK", i)
			}
			st.finishAckSlot(&d)
		}
		if pass == 0 && m.acked.len() != n/2 {
			t.Fatal("holes")
		}
	}
	if m.pending != 0 || m.acked.prefix() != n || m.ackCost() != 0 || b.room() != uint64(cost) {
		t.Fatal("ACK did not return its pages", b.room(), cost)
	}
	b.Release(other)
	s.sendMemory.adjust(-int64(sendWorkingSpace - s.openMinimum()))
	s.cancelUnopened(st)
	if b.Snapshot().LiveUniqueBacking != base.LiveUniqueBacking {
		t.Fatal("open rollback")
	}
}

func TestBudgetObservationLifetimes(t *testing.T) {
	s := capacityMP()
	p := s.pipes[0]
	a := p.mp
	b := NewBudget(1 << 20)
	s.cfg.Budget = b
	records := []recMark{{size: 12, eliciting: true}, {size: 12, eliciting: true}}
	p.out.snd.sentDeliveryRecords(s, 0, records)
	if p.out.snd.deliverySpace.paid != p.out.snd.deliverySpace.price(1) || b.Used() != p.out.snd.deliverySpace.paid {
		t.Fatal("delivery page")
	}
	if p.out.snd.ackedDeliveryRecords(s, 2*uint64(recordPositionBytes(12))) == 0 || b.Used() != p.out.snd.deliverySpace.price(1) {
		t.Fatal("delivery burst")
	}
	s.ParkWriter(p.id, 0)
	if b.Used() != 0 {
		t.Fatal("delivery release")
	}
	s.recordPing(a, 1)
	if b.Used() != 8 {
		t.Fatal("ping capacity")
	}
	if !b.SetLimit(8 + 16) {
		t.Fatal("limit")
	}
	s.recordPing(a, 2)
	if len(a.pingEnds) != 1 || a.combinedPings != 1 {
		t.Fatal("overlapping renewal used last byte")
	}
	p.out.snd.cum = 1
	s.pingsAcked(p)
	if a.pingsAnswered != 1 || b.Used() != 0 {
		t.Fatal("early group evidence")
	}
	p.out.snd.cum = 2
	s.pingsAcked(p)
	if a.pingsAnswered != 2 {
		t.Fatal("group never settled")
	}
	p.out.snd.sentDeliveryRecords(s, 0, records)
	if p.out.snd.deliveryEnds.n != 0 || b.Used() != 0 {
		t.Fatal("unfunded delivery")
	}
	if !b.SetLimit(1 << 20) {
		t.Fatal("limit")
	}
	s.recordPing(a, 3)
	p.out.snd.sentDeliveryRecords(s, 0, records)
	p.out.snd.re.recordRate(s, 1e8, false, true, 0, 0, nil)
	if b.Used() != 8+p.out.snd.deliverySpace.price(1)+uint64(unsafe.Sizeof(rateSmp{})) {
		t.Fatal("rate charge", b.Used())
	}
	s.releaseAckStorage(p)
	if b.Used() != 0 || s.observationBytes != 0 {
		t.Fatal("retirement")
	}
}

func TestBudgetPendingCredit(t *testing.T) {
	const unit = uint64(unsafe.Sizeof(tunePending{}))
	s := capacitySession()
	b := NewBudget(3 * unit)
	s.cfg.Budget = b
	u := new(tuner)
	s.conn.tune = u
	u.sent(s, 0, 1, 0, true, false)
	if b.Used() != unit || s.Memory().LiveUniqueBacking != unit {
		t.Fatal("first credit")
	}
	u.sent(s, 1, 2, 1, true, false)
	if b.Used() != 0 || u.pend != nil || u.advertised != 2 || u.barrier != 2 || b.Pressure() {
		t.Fatal("lost credit or stale observation")
	}
	u.sent(s, 2, 3, 2, true, false)
	s.pathChange()
	s.refreshEvidence(u)
	if b.Used() != 0 {
		t.Fatal("path changed")
	}
	u.sent(s, 3, 4, 3, true, false)
	s.finishClose()
	if b.Used() != 0 {
		t.Fatal("close")
	}
}

func TestReceivePieceSparePaid(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Budget = NewBudget(8 << 20)
	s := admitBudgetSession(t, cfg)
	m := &s.conn.rx
	rb := recvBuf{memory: m}
	b := NewBuf(make([]byte, RecvBlockSize))

	if rb.insert(0, b, 0, RecvBlockSize) != RecvBlockSize {
		t.Fatal("insert")
	}
	b.Unref()
	rb.clear()
	if m.spareCount != 1 || m.piecesBytes != uint64(piecesCost) || m.metadata() != s.Memory().LiveUniqueBacking {
		t.Fatal("unpaid spare", m.metadata(), s.Memory())
	}
	before := s.Memory().LiveUniqueBacking
	s.trimPeak()
	if m.spare != nil || m.piecesBytes != 0 || m.metadata() != 0 || before == 0 || s.Memory().LiveUniqueBacking != 0 {
		t.Fatal("spare not returned")
	}
	s.finishClose()
	if cfg.Budget.Used() != 0 {
		t.Fatal("close")
	}
}
