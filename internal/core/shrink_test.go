package core

import "testing"

func TestSegmentedFIFO(t *testing.T) {
	var q fifo[int]
	for i := range 16 * fifoPage {
		q.push(i)
	}
	first := q.at(12 * fifoPage)
	q.drop(12*fifoPage - 1)
	if len(q.pages) != 16 {
		t.Fatal("premature shrink")
	}
	q.drop(1)
	if len(q.pages) != 8 || first != q.at(0) {
		t.Fatal("quarter-full resize moved a survivor")
	}
	q.reclaim()
	if len(q.pages) != 4 || first != q.at(0) {
		t.Fatal("pressure resize moved a survivor")
	}
	for i := 12 * fifoPage; i < 200*fifoPage; i++ {
		if q.pop() != i {
			t.Fatalf("ring order at %d", i)
		}
		q.push(i + 4*fifoPage)
	}
	if n := testing.AllocsPerRun(1000, func() { q.push(q.pop()) }); n != 0 {
		t.Fatalf("steady allocations: %g", n)
	}
	q.drop(q.n)
	if len(q.pages) != 2 {
		t.Fatal("empty directory not trimmed")
	}
	q.reclaim()
	if q.fifoPages != nil {
		t.Fatal("empty page cached under pressure")
	}
}

func TestStreamTableHysteresis(t *testing.T) {
	s := &Session{streams: make(map[uint64]*Stream), streamCapacity: 1024}
	for i := range uint64(257) {
		s.streams[i] = new(Stream)
	}
	s.trimStreams(false)
	if s.streamCapacity != 1024 {
		t.Fatal("early rebuild")
	}
	delete(s.streams, 256)
	s.trimStreams(false)
	if s.streamCapacity != 512 || len(s.streams) != 256 || s.streams[255] == nil {
		t.Fatal("quarter-full rebuild")
	}
	clear(s.streams)
	s.trimStreams(false)
	if s.streamCapacity != 8 {
		t.Fatal("large drop")
	}
}

func TestBatchScratchHysteresis(t *testing.T) {
	var b Batch
	// Repeatedly finishing a short group after a large one must not
	// reallocate the large group's workspace.
	round := func() {
		for _, n := range []int{128, 1} {
			for range n {
				b.layout.records = append(b.layout.records, sizedRecord{})
				b.layout.parts = append(b.layout.parts, frameRange{})
			}
			b.layout.reset()
		}
		b.reset()
		b.reset() // an empty poll
	}
	if n := testing.AllocsPerRun(100, round); n != 0 {
		t.Fatalf("steady allocations: %g", n)
	}
	peak := cap(b.layout.records)
	for i := range 4 {
		b.layout.records = append(b.layout.records, sizedRecord{})
		b.layout.reset()
		b.reset()
		b.reset() // an empty poll does not count
		if i < 3 && cap(b.layout.records) != peak {
			t.Fatal("premature descriptor shrink")
		}
	}
	if cap(b.layout.records) != 8 {
		t.Fatal("large scratch retained after sustained small batches")
	}
}

func TestPressureReclaimsSparePages(t *testing.T) {
	s := &Session{}
	s.cfg.Budget = NewBudget(UnlimitedBudget)
	defer s.cfg.Budget.SetLimit(UnlimitedBudget)
	s.ensureStreamQueues()
	q := &s.acceptQ[0]
	st := new(Stream)
	for range 6 * fifoPage {
		q.push(st)
	}
	q.drop(3 * fifoPage)
	if !s.cfg.Budget.SetLimit(1) || s.cfg.Budget.Pressure() || !s.cfg.Budget.TryCharge(1) || !s.cfg.Budget.Pressure() {
		t.Fatal("pressure requires actual exhaustion")
	}
	defer s.cfg.Budget.Release(1)
	s.SetNow(1)
	if len(q.pages) != 3 || q.pop() != st {
		t.Fatal("did not trim unused pages on pressure")
	}
	s.cfg.Budget.SetLimit(UnlimitedBudget)
	s.SetNow(2)
	if s.conn.rx.pressure {
		t.Fatal("pressure did not clear")
	}
}

func TestSegmentedFIFOBursts(t *testing.T) {
	var q fifo[int]
	next, first := 0, 0
	for i := range 200 {
		for range (i * 37) % 511 {
			q.push(next)
			next++
		}
		n := min(q.n, (i*73)%613)
		q.drop(n)
		first += n
		if i%7 == 0 {
			q.reclaim()
		}
		if q.n != next-first {
			t.Fatal("length after drop")
		}
		for j := range q.n {
			if *q.at(j) != first+j {
				t.Fatalf("lost item %d in round %d", j, i)
			}
		}
	}
}

func TestBatchByteScratchBursts(t *testing.T) {
	var b Batch
	payload := make([]byte, 4*blockSize)
	use := func(n int) {
		b.n = n
		b.arena = append(b.arena, payload[:n]...)
		b.mbuf.Reserve(n)
		b.reset()
		b.reset()
	}
	if n := testing.AllocsPerRun(200, func() { use(4 * blockSize); use(1); use(1) }); n != 0 {
		t.Fatal(n)
	}
	use(1)
	if cap(b.mbuf) == 0 || cap(b.arena) == 0 {
		t.Fatal("early shrink")
	}
	use(1)
	if cap(b.arena) != 0 || cap(b.mbuf) != 0 {
		t.Fatal("retained cold scratch")
	}
}

func TestBusyBatchReuse(t *testing.T) {
	s := Session{unsent: inlineSendLimit}
	b := &Batch{poolClass: len(batchPools) - 1}
	if next := s.TakeBatch(b); next != b {
		PutBatch(next)
		t.Fatal("busy writer dropped scratch while draining")
	}
	defer PutBatch(b)
	b.segs = make([]bseg, 1, 64)
	b.segs[0].ext = []byte{1}
	b.reset()
	if cap(b.segs) != 64 || b.segs[:1][0].ext != nil {
		t.Fatal("short batch must release references and retain capacity")
	}
}
