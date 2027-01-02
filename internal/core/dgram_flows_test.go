package core

import (
	"math"
	"math/rand/v2"
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// Copies of session datagrams arrive as fast as they leave. The stream of
// the same urgency still takes every other turn.
func TestDatagramCopiesShareWithStream(t *testing.T) {
	s, first, second := quietWriterPipes()
	s.peerMaxDgram = 65535
	s.feat.Family = true
	s.loc[0].limit, s.peer.MaxStreamDataBidiRem, s.conn.sendMax = 10, 1<<20, 1<<20
	st, err := s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(st, make([]byte, 64<<10), false); err != nil {
		t.Fatal(err)
	}
	batch := GetBatch()
	defer PutBatch(batch)
	sent := map[wire.Kind]int{}
	for range 20 {
		second.out.lanes[0].writing = true // the copies wait for it
		for range 4 {
			if err := s.TrySendDatagram(nil, 0, make([]byte, 1000), DatagramOptions{Copy: DatagramDuplicate, Copies: 2}, s.now); err != nil {
				t.Fatal(err)
			}
		}
		batch.reset()
		w := new(recWriter)
		w.init(batch, FramingBytes, 65535, DefaultBatch)
		for s.nextDatagram(first, false, 7) != nil {
			s.writeDatagram(w, first, 7, 7)
		}
		w.end()
		second.out.lanes[0].writing = false
		batch.reset()
		w = new(recWriter)
		w.pipe = second
		w.init(batch, FramingBytes, 65535, 4<<10) // less than the waiting copies
		s.writeScheduledData(w, nil, second.out.lanes[0], nil, second)
		w.end()
		for _, record := range batchFrames(t, batch) {
			for _, kind := range record {
				sent[kind]++
			}
		}
	}
	datagrams, streams := sent[wire.KindDatagram], sent[wire.KindStream]
	if streams == 0 || datagrams == 0 || datagrams > streams+20 {
		t.Fatalf("%d copies against %d stream frames", datagrams, streams)
	}
	st.snd.q.drop()
}

// The indexes of many streams agree with a scan of all queues: dispatch
// takes the most urgent registered head, peers alternate, and a full
// session evicts its oldest entry, a datagram or a capsule.
func TestDatagramFlowIndexes(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	s, p := channelSession(t, &testChannel{max: 1200}, true)
	defer s.finishClose()
	s.cfg.DgramTarget = 0
	var streams []*Stream
	for i := range 40 {
		st := s.newStream(true, true)
		st.id, st.idSet, st.opened = uint64(4*i), true, true
		s.streams[st.id] = st
		if i%4 == 0 {
			s.EnablePacketStream(st, 100)
		}
		streams = append(streams, st)
	}
	entries := func() map[uint64]bool {
		held := map[uint64]bool{}
		for _, st := range streams {
			if f := s.dg.flows[st]; f != nil {
				for i := range f.queue {
					held[f.queue[i].admission] = true
				}
			}
			if pq := st.optional().pkt; pq != nil {
				for i := range pq.q.n {
					held[pq.q.at(i).admission] = true
				}
			}
		}
		return held
	}
	s.dgState()
	for range 20000 {
		st := streams[rng.IntN(len(streams))]
		switch rng.IntN(8) {
		case 0:
			s.SetPriority(st, uint8(rng.IntN(8)), false)
		case 1, 2:
			best := 8
			for _, f := range s.dg.active {
				best = min(best, int(f.stream.urgency))
			}
			f := s.nextDatagram(p, true, 7)
			if (f == nil) != (best == 8) || f != nil && int(f.stream.urgency) != best {
				t.Fatalf("selected %v, most urgent %d", f, best)
			}
			if f != nil {
				s.removeDatagram(f, true)
			}
		case 3:
			before := entries()
			oldest := ^uint64(0)
			for seq := range before {
				oldest = min(oldest, seq)
			}
			if s.evictOldest() != (len(before) != 0) {
				t.Fatal("eviction disagrees with the queues")
			}
			after := entries()
			if len(before) != 0 && (len(after) != len(before)-1 || after[oldest]) {
				t.Fatalf("evicted another entry than %d", oldest)
			}
		default:
			r := DatagramRequest{Stream: st, Payload: make([]byte, 50), At: s.now, PacketMax: 100}
			var err error
			if st.optional().pkt == nil {
				err = s.TrySendDatagram(st, 0, r.Payload, DatagramOptions{}, s.now)
			} else {
				if rng.IntN(2) == 0 {
					r.Representation = CapsuleOnly
				}
				_, _, err = s.SendPacket(r, false)
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		count, bytes := 0, 0
		for _, st := range streams {
			if pq := st.optional().pkt; pq != nil {
				count += pq.q.n
				bytes += pq.queued
			}
		}
		if s.dg.looseCount != count || s.dg.looseBytes != bytes || s.dg.capsuleCount < count {
			t.Fatalf("loose capsules %d/%d, held %d/%d", s.dg.looseCount, s.dg.looseBytes, count, bytes)
		}
	}
	// Peers of one urgency take turns.
	for s.evictOldest() {
	}
	for _, st := range streams[1:4] {
		s.SetPriority(st, 3, false)
		for range 2 {
			if err := s.TrySendDatagram(st, 0, []byte{1}, DatagramOptions{}, s.now); err != nil {
				t.Fatal(err)
			}
		}
	}
	for i := range 6 {
		f := s.nextDatagram(p, true, 7)
		if f == nil || f.stream != streams[1+i%3] {
			t.Fatalf("turn %d out of order", i)
		}
		s.removeDatagram(f, true)
	}
}

// A converted group takes the room of waiting copies and stays within the
// session's send bytes.
func TestSpliceCapsulesEvictCopies(t *testing.T) {
	s, a, b, _ := adaptiveDatagramPaths(t)
	s.pipes = s.pipes[:2]
	for range 4 {
		if err := s.TrySendDatagram(nil, 0, make([]byte, 100), DatagramOptions{Copy: DatagramDuplicate, Copies: 2}, s.now); err != nil {
			t.Fatal(err)
		}
		out, _ := s.PollChannel(a.id, a.chUse, nil, s.now)
		s.ChannelDone(out, s.now)
	}
	if b.datagramCopies.n != 4 {
		t.Fatalf("%d copies wait", b.datagramCopies.n)
	}
	st := s.newStream(true, true)
	st.id, st.idSet, st.opened = 0, true, true
	s.streams[st.id] = st
	s.cfg.DatagramSendBytes = sendCharge(4, 400)
	members := []SpliceCapsuleMember{{Payload: make([]byte, 100)}, {Payload: make([]byte, 100)}, {Payload: make([]byte, 100)}}
	r := DatagramRequest{Stream: st, Representation: CapsuleOnly, PacketMax: 1000, At: s.now}
	if err := s.StageSpliceCapsules(r, PacketEgressSelection{}, Never, members); err != nil {
		t.Fatal(err)
	}
	if room := s.datagramSendRoom(); room < 0 || b.datagramCopies.n != 1 || s.stats.DatagramCopyBudgetDropped != 3 {
		t.Fatalf("room %d, %d copies left, %d evicted", room, b.datagramCopies.n, s.stats.DatagramCopyBudgetDropped)
	}
}

// A pressure edge after a quiet period returns the evidence that nothing
// can change any more, and keeps an unsettled dispatch without a gap.
func TestPressureTrimsIdleDatagramEvidence(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Budget = NewBudget(UnlimitedBudget)
	s, p := channelSessionWithConfig(t, cfg, nil, false)
	defer s.finishClose()
	s.gates.DatagramAck = true
	s.dgState()
	idle := s.observationBytes
	for i := range uint64(50000) {
		s.SetNow(s.now.Add(10 * Microsecond))
		s.datagramDispatch(p, false, i)
		s.advanceDatagramWindow(i)
	}
	if s.observationBytes < 50000 {
		t.Fatalf("only %d bytes of evidence", s.observationBytes)
	}
	cfg.Budget.SetLimit(1)
	s.SetNow(s.now.Add(Millisecond))
	h := &p.datagramFeedback.sent[0]
	if q, _ := s.DatagramQuality(p.id, false); h.entries.n == 0 || q.Tracking != 50000 || q.Incomplete {
		t.Fatalf("recent evidence lost: %d entries, %+v", h.entries.n, q)
	}
	cfg.Budget.SetLimit(UnlimitedBudget)
	s.SetNow(s.now)
	cfg.Budget.SetLimit(1)
	s.SetNow(s.now.Add(20 * Second)) // the first turn after the quiet period
	if h.entries.n != 0 || len(s.dg.window.blocks) != dedupBaseBlocks || s.observationBytes != idle {
		t.Fatalf("%d entries, %d blocks, %d bytes left", h.entries.n, len(s.dg.window.blocks), s.observationBytes)
	}
}

// The path falls quiet while the pressure lasts. Its undecided dispatches
// leave with the session's own timer, once no report can confirm them.
func TestLastingPressureTrimsQuietPath(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Budget = NewBudget(UnlimitedBudget)
	s, p := channelSessionWithConfig(t, cfg, nil, false)
	defer s.finishClose()
	s.gates.DatagramAck = true
	s.dgState()
	idle := s.observationBytes
	send := func(first uint64) {
		for i := range uint64(5000) {
			s.SetNow(s.now.Add(10 * Microsecond))
			s.datagramDispatch(p, false, first+i)
			s.advanceDatagramWindow(first + i)
		}
	}
	h := &p.feedback().sent[0]
	settle := func(name string) {
		t.Helper()
		end := s.now.Add(3 * dedupEpoch)
		for turns := 0; s.dg.expiry.Next() != Never; turns++ {
			if turns > 8 || s.dg.expiry.Next() > end {
				t.Fatalf("%s: still armed for %v after %d turns", name, s.dg.expiry.Next(), turns)
			}
			s.SetNow(s.dg.expiry.Next())
			s.expireDatagramSends(s.now)
		}
		if h.entries.n != 0 || len(s.dg.window.blocks) != dedupBaseBlocks || s.observationBytes != idle {
			t.Fatalf("%s: %d entries, %d blocks, %d bytes left", name, h.entries.n, len(s.dg.window.blocks), s.observationBytes)
		}
	}
	send(0)
	cfg.Budget.SetLimit(1)
	s.SetNow(s.now.Add(Millisecond))
	if h.entries.n == 0 {
		t.Fatal("recent evidence lost at the edge")
	}
	settle("edge")
	cfg.Budget.SetLimit(UnlimitedBudget)
	s.SetNow(s.now)
	send(5000)
	if s.dg.expiry.Next() != Never {
		t.Fatal("armed without pressure")
	}
	// A pending carrier write cannot be settled, and keeps one slow timer.
	s.datagramDispatchPending(p, 10000)
	cfg.Budget.SetLimit(1)
	s.SetNow(s.now.Add(Millisecond))
	for range 3 {
		next := s.dg.expiry.Next()
		if next <= s.now || next == Never {
			t.Fatalf("pending: next turn %v at %v", next, s.now)
		}
		s.SetNow(next)
		s.expireDatagramSends(s.now)
	}
	s.datagramDispatchDone(p, 10000, false)
	settle("pending")
}

// A full report leaves a gap only where no earlier report has been.
func TestFullReportGap(t *testing.T) {
	full := func(pipe, largest uint64) *wire.DatagramAck {
		a := &wire.DatagramAck{PipeID: pipe, Largest: largest}
		for len(a.Ranges) <= datagramReportRoom { // every other sequence
			a.Ranges = append(a.Ranges, 0, 0)
			a.RangeCount++
		}
		return a
	}
	const span = datagramReportRoom + 2 // sequences a full report goes back
	for _, tc := range []struct {
		name  string
		first uint64 // largest of an earlier short report
		gap   bool
	}{
		{"continues", 3000, false},
		{"skips", 2000, true},
	} {
		s, p := channelSession(t, nil, false)
		s.gates.DatagramAck = true
		const last = 3000 + span
		for i := range uint64(last + 1) {
			s.datagramDispatch(p, false, i)
		}
		s.SetNow(s.now.Add(Millisecond))
		s.onDatagramAck(&wire.DatagramAck{PipeID: p.id, Largest: tc.first, FirstRange: 10})
		s.onDatagramAck(full(p.id, last))
		if q, _ := s.DatagramQuality(p.id, false); q.Incomplete != tc.gap {
			t.Errorf("%s: %+v", tc.name, q)
		}
	}
}

// One pass takes out the expired copies behind a live head.
func TestExpiredCopiesLeaveInOnePass(t *testing.T) {
	s, a, b, _ := adaptiveDatagramPaths(t)
	s.pipes = s.pipes[:2]
	for i := range 10 {
		o := DatagramOptions{Copy: DatagramDuplicate, Copies: 2, DeadlineMode: DatagramDeadlineAfter, TTL: Second}
		if i%3 == 0 {
			o.TTL = 2 * Second
		}
		if err := s.TrySendDatagram(nil, 0, make([]byte, 100), o, s.now); err != nil {
			t.Fatal(err)
		}
		out, _ := s.PollChannel(a.id, a.chUse, nil, s.now)
		s.ChannelDone(out, s.now)
	}
	s.SetNow(s.now.Add(Second))
	s.expireDatagramSends(s.now)
	if b.datagramCopies.n != 4 || s.dg.copyCount != 4 || s.dg.copyBytes != 400 || s.stats.DatagramCopyPathDropped != 6 ||
		s.dg.expiry.Next() != s.now.Add(Second) {
		t.Fatalf("%d copies, %d counted, %d bytes, %d dropped", b.datagramCopies.n, s.dg.copyCount, s.dg.copyBytes, s.stats.DatagramCopyPathDropped)
	}
}

// backlogFlows gives n streams of one urgency a standing queue on a session
// of two record pipes.
func backlogFlows(t *testing.T, n int) (*Session, []*Pipe, map[*Stream]int) {
	t.Helper()
	s, a, b := quietWriterPipes()
	s.peerMaxDgram = 65535
	s.feat.Family = true
	s.cfg.DgramTarget = 0
	sent := make(map[*Stream]int, n)
	for i := range n {
		st := s.newStream(true, false)
		st.id, st.idSet, st.opened = uint64(4*i+1), true, true
		s.streams[st.id] = st
		sent[st] = 0
		for range 2 {
			if err := s.TrySendDatagram(st, 0, make([]byte, 100), DatagramOptions{}, s.now); err != nil {
				t.Fatal(err)
			}
		}
	}
	return s, []*Pipe{a, b}, sent
}

// sendTurns takes up to n heads for p and refills the queues they leave.
func sendTurns(t *testing.T, s *Session, p *Pipe, n int, sent map[*Stream]int) int {
	t.Helper()
	for i := range n {
		f := s.nextDatagram(p, false, 7)
		if f == nil {
			return i
		}
		st := f.stream
		sent[st]++
		s.removeDatagram(f, true)
		if err := s.TrySendDatagram(st, 0, make([]byte, 100), DatagramOptions{}, s.now); err != nil {
			t.Fatal(err)
		}
	}
	return n
}

func turnSpread(sent map[*Stream]int) int {
	least, most := math.MaxInt, 0
	for _, n := range sent {
		least, most = min(least, n), max(most, n)
	}
	return most - least
}

// Two pipes fill up in turn, so every batch routes the backlog again. Each
// batch is shorter than the list of streams, which still take equal turns.
func TestDatagramTurnsSurviveRerouting(t *testing.T) {
	s, pipes, sent := backlogFlows(t, 12)
	for i := range 240 {
		p, full := pipes[i%2], pipes[1-i%2]
		p.out.lanes[0].writing, full.out.lanes[0].writing = false, true
		s.routeWaitingDatagrams()
		if n := sendTurns(t, s, p, 5, sent); n != 5 {
			t.Fatalf("batch %d sent %d", i, n)
		}
		if d := turnSpread(sent); d > 1 {
			t.Fatalf("after batch %d the streams are %d datagrams apart", i, d)
		}
	}
}

// Equal turns hold for any sequence of full pipes, batches and partial or
// whole rerouting.
func TestDatagramTurnsRandomRouting(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	s, pipes, sent := backlogFlows(t, 20)
	total := 0
	for range 20000 {
		switch rng.IntN(4) {
		case 0:
			for _, p := range pipes {
				p.out.lanes[0].writing = rng.IntN(2) == 0
			}
			s.routeWaitingDatagrams()
		case 1:
			s.routeDatagram(s.dg.active[rng.IntN(len(s.dg.active))])
		case 2:
			pipes[0].out.lanes[0].writing = !pipes[0].out.lanes[0].writing
			s.routeWaitingDatagrams()
		default:
			for _, p := range pipes {
				if !p.out.lanes[0].writing {
					total += sendTurns(t, s, p, 1+rng.IntN(7), sent)
				}
			}
		}
		if d := turnSpread(sent); d > 1 {
			t.Fatalf("after %d datagrams the streams are %d apart", total, d)
		}
	}
	if total < 10000 {
		t.Fatalf("only %d datagrams sent", total)
	}
}
