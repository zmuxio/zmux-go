package core

import (
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

func copyPaths(t *testing.T) (*Session, *Pipe, *Pipe) {
	t.Helper()
	r, p, q := newCreditPaths(t)
	s := r.s
	s.streams = make(map[uint64]*Stream)
	s.cfg.ReplicaPercent = 100
	s.cfg.Redundancy = true
	s.replicaBytes(1<<20, false)
	s.feat.LanesOut = true
	s.peer.MaxLanes = 2
	for _, x := range s.pipes {
		x.out.offerLanes(true)
		x.out.lanes = append(x.out.lanes, &outLane{lane: 1, confirmed: true, sig: &WriteSignal{}})
	}
	return s, p, q
}

func queueCopy(s *Session, p *Pipe, id, off, n uint64, fin bool) *Stream {
	st := &Stream{sess: s, id: id, idSet: true, opened: true, hasS: true}
	st.snd.q.write(make([]byte, off+n))
	st.snd.sent = off + n
	st.snd.mpState()
	s.streams[id] = st
	var d decision
	s.newDecision(&d, p, p.out.lanes[0])
	s.copyChunk(&d, &recWriter{}, st, off, n, fin)
	return st
}

func TestBlockedCopyLaneReclaimsAcknowledgements(t *testing.T) {
	s, p, q := copyPaths(t)
	lane := q.out.lanes[0]
	lane.notWritable = true
	for i := range uint64(4096) {
		st := queueCopy(s, p, 4*i, 0, 16, false)
		if s.copiesOutstanding() != 16 {
			t.Fatal("missing copy")
		}
		s.acked(&frameDesc{kind: dStream, id: st.id, n: 16})
		delete(s.streams, st.id)
		q.out.lanes[1].pos++
		q.out.tookAt = s.now
	}
	if n := s.copiesOutstanding(); n != 0 || q.mp.copyQ.first != nil || s.waitsFor(q, lane) || s.writeStallDeadline(q) != Never {
		t.Fatalf("charged %d, queued %p, waits %v, deadline %v", n, q.mp.copyQ.first, s.waitsFor(q, lane), s.writeStallDeadline(q))
	}
}

func copyBatch(t *testing.T, s *Session, p *Pipe, limit int) uint64 {
	t.Helper()
	var b Batch
	defer b.Discard()
	var w recWriter
	w.init(&b, FramingRecords, wire.MaxRecordSize, limit)
	var d decision
	s.newDecision(&d, p, p.out.lanes[0])
	s.writeCopies(&d, &w, &p.mp.copyQ)
	w.end()
	return w.copied
}

func TestCopyBudgetAcrossWrites(t *testing.T) {
	s, p, q := copyPaths(t)
	st := queueCopy(s, p, 64, 0, 8192, false)
	n := copyBatch(t, s, q, 2048)
	if got := s.copiesOutstanding(); n == 0 || n >= 8192 || got != 8192 || !s.replicated(st, 0, n) {
		t.Errorf("wrote %d, charged %d", n, got)
	}
	s.dropCopies(q)
	if got := s.copiesOutstanding(); got != n {
		t.Fatalf("cancelled unsent suffix: charged %d, want %d", got, n)
	}
	s.acked(&frameDesc{kind: dStream, id: st.id, n: n})
	if s.copiesOutstanding() != 0 {
		t.Fatal("sent prefix still charged")
	}
}

func TestCopyBudgetAcrossGaps(t *testing.T) {
	s, p, q := copyPaths(t)
	capacityExtra(s)
	st := queueCopy(s, p, 4, 100, 1000, true)
	ack := func(off, n uint64, fin bool) {
		ol := p.out.lanes[1]
		ol.log.seed(retained{d: frameDesc{kind: dStream, id: st.id, off: off, n: n, fin: fin}})
		s.ackLog(ol, 1)
	}
	ack(300, 400, false)
	if n := s.copiesOutstanding(); n != 600 || s.replicated(st, 300, 700) {
		t.Errorf("middle acknowledged: charged %d", n)
	}
	if n := copyBatch(t, s, q, 4096); n != 600 {
		t.Errorf("copied %d, want 600", n)
	}
	ack(100, 1000, false)
	if n := s.copiesOutstanding(); n != 1 {
		t.Errorf("FIN only: charged %d", n)
	}
	ack(1100, 0, true)
	if n := s.copiesOutstanding(); n != 0 {
		t.Errorf("all acknowledged: charged %d", n)
	}
}

func TestCopyResetReliablePrefix(t *testing.T) {
	s, p, q := copyPaths(t)
	s.peer.Has |= wire.HasResetAt
	st := queueCopy(s, p, 4, 0, 1000, true)
	st.snd.hasBound, st.snd.boundary = true, 600
	s.Reset(st, 1)
	if n := s.copiesOutstanding(); n != 600 {
		t.Fatalf("reliable prefix: %d", n)
	}
	s.acked(&frameDesc{kind: dStream, id: st.id, n: 600})
	if q.mp.copyQ.first != nil || s.copiesOutstanding() != 0 {
		t.Fatal("reset left a queued copy")
	}
}

func TestCopyLaneReturnsToPlacement(t *testing.T) {
	s, p, _ := copyPaths(t)
	s.pipes = s.pipes[:1]
	st := queueCopy(s, p, 4, 0, 16, false)
	lane := p.out.lanes[1]
	if !p.out.isCopy(lane) || p.out.lo.copies.first == nil {
		t.Fatal("missing self copy")
	}
	s.acked(&frameDesc{kind: dStream, id: st.id, n: 16})
	s.SetPolicy(PolicySpreadETA)
	if s.laneFor(p, &Stream{urgency: 5}) != lane {
		t.Fatal("idle copy lane unavailable")
	}
}

func TestSessionAffinityCopyLane(t *testing.T) {
	s, p, q := copyPaths(t)
	s.SetPolicy(PolicySessionAffinity)
	st := queueCopy(s, p, 4, 0, 16, false)
	if !s.redundant(st) || p.out.lo.copies.first == nil || q.mp.copyQ.first != nil {
		t.Fatal("urgent copy was not queued on the other lane")
	}
	var d decision
	s.newDecision(&d, q, q.out.lanes[0])
	if d.g.tiers[d.tier].active != p || s.onPipe(&d, st) {
		t.Fatal("redundancy moved the original off the active pipe")
	}
}

func TestCopyPlacementChanges(t *testing.T) {
	s, p, q := copyPaths(t)
	third := capacityExtra(s)
	third.out.sig = &WriteSignal{}
	s.cfg.Redundancy = false
	st := queueCopy(s, p, 4, 0, 64, false)
	lane := p.out.lanes[1]
	check := func(self, other bool) {
		t.Helper()
		if p.out.isCopy(lane) != self || (q.mp.copyQ.first != nil) != other || third.mp.copyQ.first != nil {
			t.Fatalf("copy lane %v, other pipe %v, third pipe %v", p.out.isCopy(lane), q.mp.copyQ.first != nil, third.mp.copyQ.first != nil)
		}
	}
	send := func() {
		var d decision
		s.newDecision(&d, p, p.out.lanes[0])
		s.copyChunk(&d, &recWriter{}, st, 0, 64, false)
	}
	check(false, false)
	on, off := true, false
	s.SetRedundant(st, &on)
	s.SetStreamPolicy(st, PolicySessionAffinity, false)
	send()
	check(true, false)
	s.SetPolicy(PolicySpreadRoundRobin)
	s.SetRedundant(st, &off)
	check(true, false)
	s.dropCopies(p)
	send()
	check(false, false)
	s.SetStreamPolicy(st, PolicyAffinity, true)
	s.SetRedundant(st, nil)
	s.cfg.Redundancy = true
	send()
	check(false, true)
	s.dropCopies(q)
	q.mp.out, third.mp.out = OutDraining, OutDraining
	send()
	check(true, false)
	s.dropCopies(p)
	st.urgency = 5
	p.mp.idleArm = 64
	send()
	check(false, false)
	q.mp.out = OutActive
	p.mp.idleArm = 64
	send()
	check(false, true)
	s.dropCopies(q)
	s.SetStreamPolicy(st, PolicySessionAffinity, false)
	p.mp.idleArm = 64
	send()
	check(false, false)
}

func TestCopyLaneReleaseAfterHandoff(t *testing.T) {
	s, p, _ := copyPaths(t)
	s.SetPolicy(PolicySessionAffinity)
	st := queueCopy(s, p, 4, 0, 64, true)
	var b Batch
	defer b.Discard()
	lane := p.out.lanes[1]
	if !s.PollTransmit(p.id, lane.lane, &b, DefaultBatch, s.now) {
		t.Fatal("no copy batch")
	}
	s.WriteDone(&b, b.Len(), nil, s.now)
	if p.out.isCopy(lane) || s.laneFor(p, &Stream{urgency: 5}) != lane || s.copiesOutstanding() != 64 {
		t.Fatal("sent copy pinned a lane or lost its charge")
	}
	s.acked(&frameDesc{kind: dStream, id: st.id, n: 64, fin: true})
	if s.copiesOutstanding() != 0 {
		t.Fatal("sent copy outlived ACK")
	}
}

func TestCopyQueueUnlinkAndFIN(t *testing.T) {
	s, p, q := copyPaths(t)
	a := queueCopy(s, p, 4, 0, 64, false)
	b := queueCopy(s, p, 8, 0, 64, false)
	c := queueCopy(s, p, 12, 0, 64, true)
	s.Reset(b, 1)
	s.acked(&frameDesc{kind: dStream, id: c.id, n: 64})
	s.acked(&frameDesc{kind: dStream, id: a.id, n: 64})
	if s.copiesOutstanding() != 1 || q.mp.copyQ.first == nil || q.mp.copyQ.first.st != c || q.mp.copyQ.first != q.mp.copyQ.last {
		t.Fatal("expected a single pending FIN")
	}
	if n := copyBatch(t, s, q, 128); n != 0 || q.mp.copyQ.first != nil || s.copiesOutstanding() != 1 {
		t.Fatal("FIN was not handed off separately")
	}
	s.acked(&frameDesc{kind: dStream, id: c.id, off: 64, fin: true})
	if s.copiesOutstanding() != 0 {
		t.Fatal("FIN still charged")
	}
}

func TestCopyAdmissionDoesNotReserveLane(t *testing.T) {
	s, p, _ := copyPaths(t)
	s.pipes = s.pipes[:1]
	s.cfg.ReplicaPercent = 0
	st := queueCopy(s, p, 4, 0, 64, false)
	if s.copiesOutstanding() != 0 || p.out.isCopy(p.out.lanes[1]) {
		t.Fatal("disabled copies reserved a lane")
	}
	s.cfg.ReplicaPercent = 100
	var d decision
	s.newDecision(&d, p, p.out.lanes[0])
	s.copyChunk(&d, &recWriter{}, st, 0, s.copyBound()+1, false)
	if p.out.isCopy(p.out.lanes[1]) {
		t.Fatal("over-budget copy reserved a lane")
	}
}

// An idle allowance shared with an earlier stream may end inside the
// preamble. Such a fragment cannot be a STREAM frame on its own.
func TestIdleCopyWholePreamble(t *testing.T) {
	s, p, q := copyPaths(t)
	st := &Stream{sess: s, id: 4, idSet: true, opened: true, hasS: true, urgency: 5}
	st.snd.preLen = 16
	st.snd.q.write(make([]byte, 64))
	st.snd.sent = 64
	var d decision
	s.newDecision(&d, p, p.out.lanes[0])
	p.mp.idleArm = 8
	s.copyChunk(&d, &recWriter{newData: true}, st, 0, 64, false)
	if q.mp.copyQ.first != nil || s.copiesOutstanding() != 0 {
		t.Fatal("queued part of a preamble")
	}
	p.mp.idleArm = 16
	s.copyChunk(&d, &recWriter{newData: true}, st, 0, 64, false)
	if n := copyBatch(t, s, q, 12); n != 0 || s.copiesOutstanding() != 16 {
		t.Fatal("writer split or discarded the preamble")
	}
	if n := copyBatch(t, s, q, 64); n != 16 {
		t.Fatalf("wrote %d preamble bytes", n)
	}
}

func TestLowWaterCopyBatchDoesNotAdmitOrdinaryData(t *testing.T) {
	s, p, _ := copyPaths(t)
	p.out.lanes[0].info.LowWater, p.out.lanes[1].info.LowWater = true, true
	s.SetPolicy(PolicySessionAffinity)
	queueCopy(s, p, 4, 0, 64, false)
	st := &Stream{sess: s, id: 8, idSet: true, opened: true, hasS: true, urgency: 3}
	st.snd.q.write(make([]byte, 1024))
	st.snd.maxData, s.conn.sendMax = 1024, 1024
	s.streams[st.id] = st
	s.sched.ensure(st)
	var b Batch
	defer b.Discard()
	if !s.PollTransmit(p.id, 1, &b, DefaultBatch, s.now) {
		t.Fatal("missing copy")
	}
	s.WriteDone(&b, b.Len(), nil, s.now)
	if st.snd.sent != 0 {
		t.Fatal("ordinary data used the copy lane's allowance")
	}
	if !s.PollTransmit(p.id, 1, &b, DefaultBatch, s.now) || st.snd.sent == 0 {
		t.Fatal("released lane did not resume data")
	}
	s.WriteDone(&b, b.Len(), nil, s.now)
}
