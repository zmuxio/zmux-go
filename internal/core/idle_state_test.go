package core

import (
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

func TestIdleSessionCapabilities(t *testing.T) {
	for _, ack := range []bool{false, true} {
		cfg := DefaultConfig()
		s := New(cfg, 0)
		p := s.AttachBootstrap(CarrierInfo{}, CarrierInfo{}, nil)
		if s.streams != nil || s.mp != nil || s.ack != nil || p.out.lo != nil || p.pipeShapeCounters != nil || s.packetQueues != nil || s.feedbackQueues != nil || s.ga.goawayExchange != nil {
			t.Fatal("optional state before negotiation")
		}
		peer := cfg.Local
		if !ack {
			peer.Has &^= wire.HasAnyZmux
		}
		if err := s.processPeerParams(&peer); err != nil {
			t.Fatal(err)
		}
		if (s.ack != nil) != ack || s.mp != nil || p.out.snd.samples.fifoPages != nil || p.out.lanes[0].log.historyStore != nil {
			t.Fatalf("unexpected idle state with PIPE_ACK=%v", ack)
		}
		before := s.SessionStats()
		if s.stats.packetCounters != nil || s.stats.pathCounters != nil {
			t.Fatal("reading stats created counters")
		}
		s.DropReceivedDatagrams(1)
		s.dgState()
		s.countReceived(false)
		s.HelloWithoutBinding()
		after := s.SessionStats()
		if before.DatagramsReceived != 0 || before.JoinAuthFailures != 0 || after.DatagramsReceived != 1 || after.DatagramsDroppedRecv != 1 || after.JoinAuthFailures != 1 {
			t.Fatal("lost counters or mutated an earlier snapshot")
		}
	}
}

func TestCarrierSlotReuse(t *testing.T) {
	s := capacitySession()
	s.policy.Limits.LocalCarriers = 2
	a, b, c := CarrierKeys{1}, CarrierKeys{2}, CarrierKeys{3}
	s.AcquireCarriers(a)
	s.AcquireCarriers(a)
	if s.carriers != nil || s.CarrierCount() != 1 {
		t.Fatal("single carrier allocated a map")
	}
	s.AcquireCarriers(b)
	s.ReleaseCarriers(a)
	if s.CanAcquireCarriers(c) || !s.CanAcquireCarriers(b) {
		t.Fatal("shared half changed the carrier limit")
	}
	s.ReleaseCarriers(a)
	s.AcquireCarriers(b)
	s.AcquireCarriers(c)
	s.ReleaseCarriers(b)
	if s.CarrierCount() != 2 || s.CanAcquireCarriers(a) {
		t.Fatal("a mapped key moved into the free slot")
	}
	s.ReleaseCarriers(b)
	s.ReleaseCarriers(c)
	if s.CarrierCount() != 0 || s.carriers != nil || s.carrierKey != nil {
		t.Fatal("retained carrier identities")
	}
}

func TestIdleWriterKeepsUnconfirmedBytes(t *testing.T) {
	s, p := laneSession(t, 0)
	l := p.out.lanes[0]
	a := newAckState(s)
	l.pos = 150
	a.onSent(p, l, 50, &recWriter{}, 0, 0)
	l.acked = 25
	if l.segs.fifoPages != nil || cumPoint(p.out, l) != 0 {
		t.Fatal("bootstrap prefix in send order")
	}
	l.acked = 90
	p.out.snd.cum = cumPoint(p.out, l)
	if p.out.snd.cum != 40 {
		t.Fatal("single lane lost offset")
	}
	l.activity.push(20)
	l.activity.pop()
	p.out.snd.samples.push(sample{end: 100})
	if _, ok := s.LaneOpened(p.id, CarrierInfo{}, nil); !ok {
		t.Fatal("lane not opened")
	}
	s.TrimIdleWriter(p.id, 0)
	if l.activity.fifoPages != nil || p.out.snd.samples.n != 1 || l.segs.n != 1 || cumPoint(p.out, l) != 40 {
		t.Fatal("idle trim changed live ACK history")
	}
	if top, ok := laneTop(l, 120); !ok || top != 70 {
		t.Fatalf("send order %d, known %v", top, ok)
	}
	l.acked = 150
	if cumPoint(p.out, l) != 100 {
		t.Fatal("outstanding bytes lost on lane transition")
	}
	p.out.snd.samples.drop(1)
	s.TrimIdleWriter(p.id, 0)
	if p.out.snd.samples.fifoPages != nil || l.segs.fifoPages != nil {
		t.Fatal("empty directories retained")
	}
}

func TestLazyQueueAtomicBacking(t *testing.T) {
	b := NewBudget(sendBlockCharge)
	defer b.SetLimit(UnlimitedBudget)
	q := sendQ{budget: newBudgetAllowance(b, 0)}
	if q.tailRoom() != 0 || q.writeBlocks(make([]byte, blockSize+1), true) != 0 || q.sendSegments != nil || b.Used() != 0 {
		t.Fatal("refused atomic write created queue or charged memory")
	}
	if n := q.writeBlocks([]byte{1}, true); n != 1 || b.Used() != sendBlockCharge {
		t.Fatalf("first write took %d, charge %d", n, b.Used())
	}
	if n := q.writeBlocks(make([]byte, blockSize), true); n != 0 || q.end != 1 || q.tailRoom() != blockSize-1 {
		t.Fatal("failed reservation mutated partial tail")
	}
	blk, _ := q.writableTail()
	if blk == nil {
		t.Fatal("missing writable tail")
	}
	blk.ref()
	q.release(q.end)
	if q.sendSegments != nil || b.Used() != sendBlockCharge {
		t.Fatal("outstanding loan lost its backing")
	}
	blk.b[blk.n] = 2
	q.commitTail(blk, 1)
	data, _ := q.peek(1, 1)
	if len(data) != 1 || data[0] != 2 {
		t.Fatal("loan did not survive index recycling")
	}
	q.drop()
	if b.Used() != 0 || q.sendSegments != nil {
		t.Fatal("returned queue kept a charge")
	}
}

func TestStreamOverflowCounters(t *testing.T) {
	cfg := DefaultConfig()
	cfg.DgramRecvSize = recvCharge(1, 3)
	s := New(cfg, 0)
	st := s.newStream(true, false)
	s.queueDatagram(st, receivedDgram{data: []byte{1, 2}})
	s.queueDatagram(st, receivedDgram{data: []byte{3, 4}})
	snap := s.SessionStats()
	if snap.DatagramsDroppedRecv != 1 || snap.DatagramReceiveDrops.QueueOverflow != 1 || s.StreamInfo(st).DatagramsDropped != 1 || s.dg.recvSize != recvCharge(1, 2) {
		t.Fatal("eviction and counters disagree")
	}
	s.queueDatagram(st, receivedDgram{data: []byte{5, 6}})
	if snap.DatagramReceiveDrops.QueueOverflow != 1 || s.SessionStats().DatagramReceiveDrops.QueueOverflow != 2 {
		t.Fatal("snapshot shares live drop counts")
	}
}

func TestAckTimingImplicitTail(t *testing.T) {
	var s Session
	s.cfg.QueueDelayWindow = 100 * Microsecond
	var p Pipe
	var lane inLane
	observe := func(now int64, stamp uint64) {
		s.now = Time(now * Microsecond)
		s.observeAckTiming(&p, &lane, stamp)
	}
	check := func(want int64, valid bool) {
		t.Helper()
		got := s.queueOnLane(&lane, s.now)
		if got.valid != valid || got.delay != want*Microsecond {
			t.Fatalf("at %v: got %+v, want delay %d us, valid %v", s.now, got, want, valid)
		}
	}
	observe(10, 10)
	check(0, false)
	observe(30, 30) // newest wins a tie
	check(0, true)
	if lane.timing.first != nil {
		t.Fatal("single minimum allocated a history")
	}
	observe(50, 45)
	observe(70, 60)
	check(10, true)
	s.now = Time(130 * Microsecond) // oldest expires without another ACK
	check(5, true)
	observe(140, 140)
	check(0, true)
	observe(160, 150)
	check(10, true)
	observe(170, 1) // peer clock restarted
	check(0, false)
	observe(180, 6)
	check(5, true)
	s.now = Time(270 * Microsecond)
	check(0, false)
}

func TestTimingHistoryFunding(t *testing.T) {
	var s Session
	b := NewBudget(2*timingCost + 1)
	s.cfg.Budget = b
	s.cfg.QueueDelayWindow = 100 * Microsecond
	var p Pipe
	var lane inLane
	add := func(at int64, stamp uint64) {
		s.now = Time(at * Microsecond)
		s.observeAckTiming(&p, &lane, stamp)
	}
	add(10, 10)
	if lane.timing.timingWindow != nil || s.queueOnLane(&lane, s.now).valid {
		t.Fatal("first timestamp allocated a window or produced an estimate")
	}
	add(20, 19)
	add(30, 28)
	if b.Snapshot().LiveUniqueBacking != 2*timingCost || s.Memory().LiveUniqueBacking != 2*timingCost {
		t.Fatal("missing timing grant")
	}
	add(40, 37)
	if b.Used() != 0 || s.queueOnLane(&lane, s.now).valid || b.Pressure() || lane.timing.timestamp != 37 {
		t.Fatal("partial estimate or stalled ACK")
	}
	add(50, 46)
	if s.queueOnLane(&lane, s.now).valid {
		t.Fatal("omitted sample still in window")
	}
	s.now = Time(130 * Microsecond)
	if !s.queueOnLane(&lane, s.now).valid || s.timingTimers.Next() != Time(140*Microsecond) {
		t.Fatal("suffix did not recover")
	}
	s.expireTiming(Time(140 * Microsecond))
	if b.Used() != 0 || s.timingTimers.Next() != Never {
		t.Fatal("quiet expiry leaked")
	}
	add(150, 140)
	add(160, 149)
	if b.Used() == 0 {
		t.Fatal("expected predecessor")
	}
	add(170, 1)
	if b.Used() != 0 || s.queueOnLane(&lane, s.now).valid {
		t.Fatal("clock reset leaked")
	}
}
