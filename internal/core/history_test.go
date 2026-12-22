package core

import (
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// Inject synthetic measurements through the same page allocator.
func (q *historyLog) seed(r retained) {
	w := recWriter{retain: true, history: q}
	if !w.historyRoom(1) {
		panic("test history funding")
	}
	q.commit(r)
}

func TestHistoryPreflight(t *testing.T) {
	cfg := cwMPConfigs()[0]
	cfg.Budget = NewBudget(24 << 20)
	s := admitBudgetSession(t, cfg)
	b := cfg.Budget
	held := b.Used()
	if !b.SetLimit(held) {
		t.Fatal("freeze")
	}
	var lane, other outLane
	w := recWriter{retain: true, history: &lane.log, funding: s.history, b: &Batch{}}
	for i := range fifoPage {
		if !w.historyRoom(i + 1) {
			t.Fatal("first page", i)
		}
		w.logFrame(frameDesc{kind: dMaxData, val: uint64(i)})
	}
	if w.historyRoom(fifoPage+1) || cap(w.descs) != fifoPage || lane.log.pages != 1 || b.Used() != held {
		t.Fatal("unfunded extension")
	}
	second := recWriter{retain: true, history: &other.log, funding: s.history}
	if !second.historyRoom(1) {
		t.Fatal("other path starved")
	}
	peak := uint64(historyPageCost + 4*fifoPage*historyEntryCost)
	if !b.SetLimit(held+peak) || !b.Pressure() || w.historyRoom(fifoPage+1) {
		t.Fatal("optional history grew before pressure recovery")
	}
	if !b.SetLimit(24<<20) || b.Pressure() {
		t.Fatal("pressure recovery")
	}
	if !b.SetLimit(held+peak-1) || w.historyRoom(fifoPage+1) || b.Used() != held {
		t.Fatal("old remap not covered")
	}
	if !b.SetLimit(held+peak) || !w.historyRoom(fifoPage+1) {
		t.Fatal("exact peak refused")
	}
	w.logFrame(frameDesc{kind: dMaxData, val: fifoPage})
	if b.Used() != held+peak-uint64(2*fifoPage*historyEntryCost) {
		t.Fatal("old remap not released")
	}
	s.retainBatch(&w, &lane, 0, 0)
	lane.log.drop(fifoPage)
	if lane.log.n != 1 || lane.log.at(0).d.val != fifoPage || lane.log.pages != 1 {
		t.Fatal("page ownership")
	}
	lane.log.drop(1)
	t.Logf("page=%d lane=%d initial=%d peak increment=%d", historyPageCost, historyUnit, historyFloor, peak)
	lane.log.release()
	other.log.release()
	if b.Used() != held {
		t.Fatal(b.Snapshot())
	}
	s.finishClose()
	if b.Used() != 0 {
		t.Fatal(b.Snapshot())
	}
}

// An ACK can retire the very lane whose log it is consuming.
func TestAckRetiringOwnLane(t *testing.T) {
	s, p := statsMP()
	lane := p.out.lanes[0]
	lane.log.seed(retained{end: 1, d: frameDesc{kind: dAbandon, id: p.id}})
	p.mp.abandonSent, p.mp.abandonRecv = true, true
	p.mp.out, p.mp.in = OutClosed, InEnded
	s.ackLog(lane, 1)
	if !p.mp.retired {
		t.Fatal("pipe did not retire")
	}
	if lane.log.historyStore != nil || lane.log.n != 0 {
		t.Fatal("retired lane kept its history")
	}
}

func TestHistorySteady(t *testing.T) {
	var lane outLane
	s := Session{}
	w := recWriter{retain: true, history: &lane.log, b: &Batch{}}
	run := func() {
		for i := range 2 * fifoPage {
			if !w.historyRoom(i + 1) {
				panic("unfunded")
			}
			w.logFrame(frameDesc{kind: dStop, id: uint64(i)})
		}
		s.retainBatch(&w, &lane, 0, 0)
		lane.log.drop(2 * fifoPage)
	}
	if n := testing.AllocsPerRun(500, run); n != 0 {
		t.Fatal(n)
	}
	lane.log.release()
}

// Both lanes can recycle the later original while the first one still
// blocks delivery. Reusing that address must not reattach a stale link.
func TestHistoryPrefixReuse(t *testing.T) {
	s := capacityMP()
	s.mp.prefixScheduler = &prefixScheduler{}
	st := s.newStream(true, true)
	st.snd.mpState()
	var a, b historyLog
	defer a.release()
	defer b.release()
	run := func() {
		for i, q := range []*historyLog{&a, &b, &a} {
			q.seed(retained{confirm: 1, d: frameDesc{kind: dStream, off: uint64(i), n: 1}})
			s.trackPrefix(st, s.pipes[0], q.at(q.n-1))
		}
		s.unlinkOriginal(b.at(0))
		b.drop(1)
		b.seed(retained{confirm: 1, d: frameDesc{kind: dStream, off: 3, n: 1}})
		s.trackPrefix(st, s.pipes[0], b.at(0))
		for _, q := range []*historyLog{&a, &a, &b} {
			_, r := s.prefixHead(st, 0, nil)
			if r != q.at(0) {
				panic("stale prefix")
			}
			s.unlinkOriginal(r)
			q.drop(1)
		}
		if s.mp.prefixFirst != nil || s.mp.prefixLast != nil {
			panic("stale stream")
		}
	}
	if n := testing.AllocsPerRun(256, run); n != 0 {
		t.Fatal(n)
	}
}

func TestAckStorageBudget(t *testing.T) {
	s := capacitySession()
	a, p := newAckState(s), s.pipes[0]
	ol := p.out.lanes[0]
	ps := &p.out.snd
	cost := ps.sampleSpace.price(1) + ol.activitySpace.price(1)
	b := NewBudget(cost + 1)
	s.cfg.Budget = b
	send := func() {
		start := ol.pos
		ol.pos++
		a.onSent(p, ol, start, &recWriter{activity: true, anyElic: true, framing: FramingRecords}, Time(ol.pos), aheadSnap{})
	}
	send()
	if b.Used() != ps.sampleSpace.price(0)+ol.activitySpace.price(0) {
		t.Fatal("unpaid first cursor", b.Snapshot())
	}
	for range fifoPage - 1 {
		send()
	}
	if b.Used() != cost || s.Memory().LiveUniqueBacking != cost {
		t.Fatal("ACK pages not paid", b.Snapshot())
	}
	send()
	if b.Pressure() || ps.samples.n != fifoPage || ps.samples.at(fifoPage-1).end != ol.pos || *ol.activity.at(fifoPage - 1) != ol.pos {
		t.Fatal("denied page lost coverage")
	}
	ol.acked = ol.pos
	a.advanced(p, ol, wire.AckEntry{Position: ol.pos}, Time(Second))
	if ps.cum != ol.pos || b.Used() != cost || p.rtt().has {
		t.Fatal("ACK failed to settle pages")
	}
	send()
	send()
	if b.Used() != cost {
		t.Fatal("page reuse lost its grant")
	}
	s.releaseAckStorage(p)
	if b.Used() != 0 {
		t.Fatal("retirement leaked pages")
	}
	b = NewBudget(1)
	s.cfg.Budget = b
	send()
	if ps.samples.n != 0 || ol.activity.n != 0 || b.Used() != 0 || ol.activityThrough != ol.pos {
		t.Fatal("allocated an unfunded first cursor")
	}
	ol.acked = ol.pos
	a.advanced(p, ol, wire.AckEntry{Position: ol.pos}, Time(2*Second))
	if ps.cum != ol.pos || ol.activityThrough != 0 || p.rtt().has {
		t.Fatal("no-room ACK lost progress or yielded timing")
	}
}

func TestAckPageBursts(t *testing.T) {
	s := capacitySession()
	p := s.pipes[0]
	ps := &p.out.snd
	a, q := &ps.sampleSpace, &ps.samples
	b := NewBudget(1 << 20)
	s.cfg.Budget = b
	push := func(n int) {
		for i := range n {
			if !a.push(s, q, sample{end: uint64(i + 1)}) {
				t.Fatal("push", i)
			}
		}
	}
	push(2)
	first := q.at(0)
	paid := b.Used()
	q.drop(2)
	a.settle(s, q)
	if b.Used() != paid || s.Memory().LiveUniqueBacking != paid || q.fifoPages == nil {
		t.Fatal("empty burst lost its funded page")
	}
	if !b.SetLimit(paid + 1) {
		t.Fatal("freeze")
	}
	push(fifoPage)
	if q.at(0) != first || a.push(s, q, sample{}) || b.Used() != paid {
		t.Fatal("page reuse or growth denial")
	}
	if !b.SetLimit(1 << 20) {
		t.Fatal("thaw")
	}
	push(2 * fifoPage)
	q.drop(2 * fifoPage)
	a.settle(s, q)
	last := q.at(0)
	s.trimPeak()
	if q.at(0) != last || last.end != fifoPage+1 || b.Used() != paid {
		t.Fatal("pressure moved a survivor or kept spare pages")
	}
	q.drop(q.n)
	a.settle(s, q)
	s.ParkWriter(p.id, 0)
	if b.Used() != 0 || q.fifoPages != nil || s.observationBytes != 0 {
		t.Fatal("idle writer kept a page")
	}
}

func TestAckCursorLifetime(t *testing.T) {
	s := capacitySession()
	p := s.pipes[0]
	l := p.out.lanes[0]
	a, q := &l.activitySpace, &l.activity
	b := NewBudget(1 << 20)
	s.cfg.Budget = b
	if !a.push(s, q, 1) {
		t.Fatal("first cursor")
	}
	q.drop(1)
	a.settle(s, q)
	if q.fifoPages != nil || b.Used() != 0 {
		t.Fatal("bootstrap ACK kept its cursor")
	}
	if !a.push(s, q, 2) || !a.push(s, q, 3) || *q.at(0) != 2 {
		t.Fatal("promotion lost the first entry")
	}
	s.ParkWriter(p.id, 0)
	if q.n != 2 || b.Used() != a.price(1) {
		t.Fatal("idle writer dropped live activity")
	}
	q.drop(q.n)
	a.settle(s, q)
	if q.fifoPages != nil || b.Used() != 0 {
		t.Fatal("last ACK after idle retained its grant")
	}
	if !a.push(s, q, 4) || !a.push(s, q, 5) {
		t.Fatal("next burst")
	}
	q.drop(q.n)
	a.settle(s, q)
	if !b.SetLimit(b.Used()) || !b.Pressure() {
		t.Fatal("expected pressure")
	}
	s.SetNow(1)
	if q.fifoPages != nil || b.Used() != 0 || s.observationBytes != 0 {
		t.Fatal("pressure kept the empty page")
	}
}

func TestResendCursor(t *testing.T) {
	var q historyLog
	defer q.release()
	for off := uint64(0); off < 30; off += 10 {
		q.seed(retained{d: frameDesc{kind: dStream, off: off, n: 10, reinjected: true}})
	}
	if q.resendEnd(0, 0, 12, false) != 10 || q.resendEnd(0, 10, 12, false) != 12 {
		t.Fatal("coalesced resend")
	}
	q.drop(1)
	if q.resendEnd(0, 12, 30, false) != 20 || q.resendEnd(0, 20, 30, false) != 30 {
		t.Fatal("partial resend after ACK")
	}
	if q.resendEnd(0, 20, 30, true) != 30 || q.resendEnd(0, 10, 20, true) != 20 || q.resendEnd(0, 0, 10, true) != 0 {
		t.Fatal("out-of-order replay")
	}
}
