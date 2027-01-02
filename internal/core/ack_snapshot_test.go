package core

import (
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

func snapshotEntries(t *testing.T, limit int, write func(*recWriter) bool) ([]wire.AckEntry, bool) {
	t.Helper()
	var b Batch
	defer b.Discard()
	var w recWriter
	w.init(&b, FramingRecords, wire.MaxRecordSize, limit)
	done := write(&w)
	w.end()
	var entries []wire.AckEntry
	for buf := b.Flat(); len(buf) > 0; {
		var f wire.Frame
		n, err := decodeTestFrame(buf, &f)
		if err != nil || f.Kind != wire.KindPipeAck {
			t.Fatalf("frame %v: %v", f.Kind, err)
		}
		it := f.Iter()
		for e, ok := it.Next(); ok; e, ok = it.Next() {
			if f.AckTime-e.Delay != uint64(Second/Microsecond) {
				t.Fatalf("time %d, delay %d", f.AckTime, e.Delay)
			}
			entries = append(entries, e)
		}
		buf = buf[n:]
	}
	t.Logf("bytes %d, entries %d, complete %v", b.Len(), len(entries), done)
	return entries, done
}

func TestSnapshotAcrossBatches(t *testing.T) {
	s := capacityMP()
	s.feat.AckTime = true
	s.ack = newAckState(s)
	s.SetNow(Time(Second))
	const pipes, lanes = 100, 258
	s.pipes = nil
	for i := range pipes {
		p := &Pipe{id: uint64(i * 2), in: &inDir{}}
		for j := range lanes {
			p.in.lanes = append(p.in.lanes, &inLane{lane: uint64(j), pos: 16384, posAt: s.now})
		}
		s.pipes = append(s.pipes, p)
	}
	s.SetNow(Time(2 * Second))
	a := s.ack
	a.positions, a.immediate = true, true
	write := func(w *recWriter) bool { return a.writeSnapshot(w, &a.pending, true) }
	first, done := snapshotEntries(t, DefaultBatch, write)
	if done || !a.due(s.now) || len(first) == 0 {
		t.Fatal("missing continuation")
	}
	s.SetNow(s.now.Add(Millisecond))
	p := s.pipes[pipes-1]
	il := p.in.lanes[lanes-1]
	il.pos++
	il.posAt = s.now
	p.in.lanes = append(p.in.lanes, &inLane{lane: lanes, pos: 1, posAt: s.now})
	a.onRecord(p, 1, recordFacts{elicit: true, pipePing: true}, s.now)
	tail, done := snapshotEntries(t, DefaultBatch, write)
	if !done || len(first)+len(tail) != pipes*lanes {
		t.Fatalf("tail did not complete: %d + %d", len(first), len(tail))
	}
	for i, e := range append(first, tail...) {
		if e.PipeID != uint64(2*(i/lanes)) || e.Lane != uint64(i%lanes) || e.Position != 16384 {
			t.Fatalf("entry %d = %+v", i, e)
		}
	}
	if il.reported != 16384 || p.in.lanes[lanes].reported != 0 || p.in.elicit != 1 || !a.due(s.now) {
		t.Fatal("new arrivals discharged with the old snapshot")
	}
	var b Batch
	defer b.Discard()
	var w recWriter
	w.init(&b, FramingRecords, wire.MaxRecordSize, 2*DefaultBatch)
	if !write(&w) || a.due(s.now) || a.unreported() || il.reported != il.pos || p.in.lanes[lanes].reported != 1 {
		t.Fatal("next snapshot failed to discharge")
	}
}

func TestSnapshotProbeIndependent(t *testing.T) {
	s, p, q := quietWriterPipes()
	s.feat.AckTime = true
	s.SetNow(Time(Second))
	for i := range 12 {
		p.in.lanes = append(p.in.lanes, &inLane{lane: uint64(i + 1), pos: 10, posAt: s.now})
	}
	s.ack.immediate, s.ack.other = true, true
	s.mp.pairAcks.add(q)
	part := func(dst *Pipe, limit int) ([]wire.AckEntry, bool) {
		return snapshotEntries(t, limit, func(w *recWriter) bool { return s.writePathAck(w, dst, p, q, false) })
	}
	probe, done := part(q, 32)
	if done || len(probe) == 0 {
		t.Fatal("expected partial probe")
	}
	main, done := part(p, 128)
	if !done || len(main) != 12 || !s.mp.pairAcks.contains(q) {
		t.Fatal("primary did not send independently")
	}
	tail, done := part(q, 128)
	if !done || s.mp.pairAcks.contains(q) || len(probe)+len(tail) != len(main) {
		t.Fatal("probe restarted or lost")
	}
}

func TestSnapshotContinuationSteady(t *testing.T) {
	s := capacityMP()
	s.ack = newAckState(s)
	s.feat.AckTime = true
	for i := range 32 {
		s.pipes[0].in.lanes = append(s.pipes[0].in.lanes, &inLane{lane: uint64(32 - i), pos: 1})
	}
	a := s.ack
	var b Batch
	defer b.Discard()
	run := func() {
		for i := range 8 {
			var w recWriter
			w.init(&b, FramingRecords, wire.MaxRecordSize, 64)
			done := a.writeSnapshot(&w, &a.pending, true)
			w.end()
			b.reset()
			if done {
				if i == 0 {
					t.Fatal("no continuation")
				}
				return
			}
		}
		t.Fatal("unfinished snapshot")
	}
	if n := testing.AllocsPerRun(100, run); n != 0 {
		t.Fatalf("steady continuation allocations %v", n)
	}
}

func TestSnapshotWriterRearmsNextRound(t *testing.T) {
	s, p, _ := quietWriterPipes()
	s.pipes = s.pipes[:1]
	s.feat.AckTime = true
	s.SetNow(Time(Second))
	for i := range 12 {
		p.in.lanes = append(p.in.lanes, &inLane{lane: uint64(i + 1), pos: 1, posAt: s.now})
	}
	receive := func() {
		p.in.lanes[1].pos += s.ack.threshold
		s.ack.onRecord(p, s.ack.threshold, recordFacts{elicit: true, other: true}, s.now)
	}
	var b Batch
	defer b.Discard()
	write := func(limit int) {
		t.Helper()
		if !s.ClaimWrite(p.id, 0, p.out.sig) || !s.PollTransmit(p.id, 0, &b, limit, s.now) {
			t.Fatal("missing write opportunity")
		}
		s.WriteDone(&b, b.Len(), nil, s.now)
	}
	receive()
	write(40)
	if s.ack.pending == nil {
		t.Fatal("no continuation")
	}
	receive()
	write(256)
	if s.ack.pending != nil || !s.ack.due(s.now) {
		t.Fatal("new threshold lost")
	}
	write(256)
	if s.ack.due(s.now) || s.ClaimWrite(p.id, 0, p.out.sig) {
		t.Fatal("writer still active")
	}
}

func TestSnapshotProbeDuringReply(t *testing.T) {
	s, p, q := quietWriterPipes()
	s.feat.AckTime = true
	q.in = &inDir{}
	for i := range 12 {
		q.in.lanes = append(q.in.lanes, &inLane{lane: uint64(i), pos: 1, posAt: s.now})
	}
	ping := func() {
		t.Helper()
		q.in.lanes[0].pos++
		if err := s.onPipeFrame(q, &wire.Frame{Kind: wire.KindPipePing}); err != nil {
			t.Fatal(err)
		}
		s.ack.onRecord(q, 1, recordFacts{elicit: true, pipePing: true}, s.now)
	}
	var b Batch
	defer b.Discard()
	write := func(limit int) {
		t.Helper()
		if !s.ClaimWrite(q.id, 0, q.out.sig) || !s.PollTransmit(q.id, 0, &b, limit, s.now) {
			t.Fatal("missing reply opportunity")
		}
		s.WriteDone(&b, b.Len(), nil, s.now)
	}
	ping()
	write(32)
	if q.mp.replyAck == nil {
		t.Fatal("no continuation")
	}
	ping()
	write(256)
	if !s.mp.pairAcks.contains(q) || q.in.lanes[0].reported != 2 {
		t.Fatal("new probe cleared by previous answer")
	}
	write(256)
	if s.mp.pairAcks.contains(q) || q.in.lanes[0].reported != 3 || s.ClaimWrite(p.id, 0, p.out.sig) {
		t.Fatal("quiet exchange left the pair")
	}
}
