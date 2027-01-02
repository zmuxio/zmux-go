package core

import "testing"

// Q_p is what the core handed to a pipe that its carrier has not taken
// (the batch being written) plus the carrier's own unsent count: the
// scheduler's Unsent and tier saturation's committed bytes read it, and
// QueuedBytes reports the carrier's part alone.
func TestQueuedOnSlowCarrier(t *testing.T) {
	s, p := statsMP()
	ol := p.out.lanes[0]
	if s.queuedOn(p) != 0 || s.committed(p) != 0 {
		t.Fatal("an idle pipe has bytes queued")
	}
	// A batch produced and not yet taken by a slow carrier.
	b := GetBatch()
	defer PutBatch(b)
	b.Pipe, b.pos, b.owner = p.id, 3000, ol
	ol.handed += b.pos
	ol.writing = true
	s.SetCarrierUnsent(p.id, 0, 500, s.now)
	if q := s.queuedOn(p); q != 3500 || s.committed(p) != 3500 || s.queued(p) != 3500 {
		t.Fatalf("Q_p %d, committed %v, want 3500", q, s.queued(p))
	}
	// A pacing hold is not a carrier backlog.
	idle := s.pipes[0]
	idle.out.snd.gated = true
	if got := s.queued(idle); got != 0 {
		t.Fatalf("paced idle carrier acquired %.0f queued bytes", got)
	}
	idle.out.snd.gated = false
	// The scheduler sees the queue: the same chunk is due later on p
	// than on the idle pipe 0 of the same rate.
	measuredRate(p, 1e6)
	measuredRate(idle, 1e6)
	if etaOf(s, p) <= etaOf(s, idle) {
		t.Fatalf("ETA on the slow pipe %v, on the idle one %v", etaOf(s, p), etaOf(s, idle))
	}
	var req PickRequest
	s.TakePick(&req)
	var unsent uint64
	for _, pp := range req.Pipes {
		if pp.Pipe == p.id {
			unsent = pp.Unsent
		}
	}
	if unsent != 3500 {
		t.Fatalf("PickPipe.Unsent %d, want 3500", unsent)
	}
	if q := snapshotOf(t, s, p.id).Queued; !q.Current(s.now) || q.Value != 500 {
		t.Fatalf("Queued %+v, want the carrier's 500", q)
	}
	s.WriteDone(b, b.Len(), nil, s.now) // the carrier took the batch
	if q := s.queuedOn(p); q != 500 {
		t.Fatalf("Q_p after the write %d, want 500", q)
	}
}

// etaOf is ETA_p(1000) worked out alone.
func etaOf(s *Session, p *Pipe) float64 {
	return s.estimate(p, s.owdBase(), s.queued(p)).eta(1000)
}

// The refusal floor affects placement only. A local gate can overlap the
// refusal and stay closed after the carrier accepts a pending batch.
func TestExplicitWriteRefusal(t *testing.T) {
	s, p := statsMP()
	lane := p.out.lanes[0]
	s.SetCarrierUnsent(p.id, 0, 500, s.now)
	p.out.snd.gated = true
	check := func(want float64) {
		t.Helper()
		if got := s.queued(p); got != want {
			t.Fatalf("placement queue %v, want %v", got, want)
		}
	}
	check(500)
	s.SetWritable(p.id, 0, false, s.now)
	check(32 << 10)
	if s.committed(p) != 500 {
		t.Fatal("refusal inflated the actual queue")
	}
	s.mp.openAs = p
	check(500)
	s.mp.openAs = nil
	s.SetCarrierUnsent(p.id, 0, 50000, s.now)
	check(50000)
	s.SetCarrierUnsent(p.id, 0, 500, s.now)
	s.SetWritable(p.id, 0, true, s.now)
	check(500)

	b := GetBatch()
	defer PutBatch(b)
	p.out.snd.gated = true // the count above, below the mark, opened the gate
	b.Pipe, b.pos, b.owner = p.id, 3000, lane
	lane.writing, lane.handed = true, b.pos
	check(3500)
	s.SetWritable(p.id, 0, false, s.now)
	check(32 << 10)
	s.WriteDone(b, 3000, nil, s.now)
	check(500)
	if lane.notWritable || s.open(p) {
		t.Fatal("acceptance must clear only the carrier refusal")
	}
}
