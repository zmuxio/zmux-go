package core

import (
	"errors"
	"fmt"
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

func lanePaths(n int) (*Session, *Pipe) {
	s, p, _ := quietWriterPipes()
	for len(s.pipes) < n {
		q := capacityExtra(s)
		q.out.lanes[0].confirmed, q.out.lanes[0].tpSent = true, true
	}
	s.SetNow(Time(Second))
	s.feat.Multipath, s.feat.PipeAck, s.feat.LanesOut = true, true, true
	s.mp.clock.inbound, s.mp.clock.activeOut = 2, n
	s.loc[0].limit, s.peer.MaxStreamDataBidiRem, s.conn.sendMax = 10, 1<<20, 1<<20
	s.peer.MaxLanes = 3
	p.out.offerLanes(true)
	p.mp.rtt = rttEst{has: true, minV: validity{expires: Never}, min: 10 * Millisecond, smoothed: 10 * Millisecond}
	return s, p
}

func TestLaneSetupKeepsPathClock(t *testing.T) {
	for _, busy := range []bool{false, true} {
		for _, result := range []string{"ack", "refused", "timeout"} {
			t.Run(fmt.Sprintf("%t/%s", busy, result), func(t *testing.T) {
				s, p := lanePaths(2)
				a := p.mp
				b := GetBatch()
				defer PutBatch(b)
				if busy {
					a.needPing = true
					if !s.PollTransmit(0, 0, b, DefaultBatch, s.now) {
						t.Fatal("missing initial probe")
					}
					s.WriteDone(b, b.Len(), nil, s.now)
					s.SetNow(s.now.Add(Millisecond))
				}
				so, old, last := p.out.snd.so, a.oldestAt, a.lastElicit
				lane, ok := s.LaneOpened(0, CarrierInfo{}, nil)
				if !ok || !s.PollTransmit(0, lane, b, DefaultBatch, s.now) {
					t.Fatal("no opening record")
				}
				l := p.out.lane(lane)
				if t0, _, stalled := s.writeStall(p); stalled {
					t.Errorf("opening write stalled path at %d", t0)
				}
				s.WriteDone(b, b.Len(), nil, s.now)
				s.SetNow(s.now.Add(10 * Millisecond))
				switch result {
				case "ack":
					if err := s.mpAckEntry(wire.AckEntry{Lane: lane, Position: l.pos}, s.now, p); err != nil || !l.confirmed {
						t.Fatalf("confirmation: %v", err)
					}
				case "refused":
					s.PipeWriteFailed(0, lane, errors.New("refused"), nil, s.now)
				case "timeout":
					s.expireLanes(s.now.Add(s.cfg.JoinTimeout))
				}
				if a.unacked != busy || a.oldestAt != old || a.lastElicit != last || p.out.snd.so != so || (!busy && s.pathDeadlineAt(p, pathStall) != Never) {
					t.Fatalf("setup %d bytes: unacked=%v oldest=%d last=%d so=%d deadline=%d", l.pos, a.unacked, a.oldestAt, a.lastElicit, p.out.snd.so, s.pathDeadlineAt(p, pathStall))
				}
			})
		}
	}
}

func TestLaneRoomRotation(t *testing.T) {
	s, p := laneSession(t, 2)
	s.ack = newAckState(s)
	s.peerMaxRecord = 65535
	p.out.lanes[0].tpSent = true
	l1, l2 := p.out.lanes[1], p.out.lanes[2]
	b := GetBatch()
	defer PutBatch(b)
	for _, l := range []*outLane{l1, l2} {
		st := laneStream(t, s, 128<<10)
		t.Cleanup(func() { s.Release(st) })
		if !s.PollTransmit(0, l.lane, b, 512, s.now) {
			t.Fatal("no binding")
		}
		s.WriteDone(b, b.Len(), nil, s.now)
	}
	run := func(rounds int) [2]int {
		var count [2]int
		for range rounds {
			s.SetNow(s.now.Add(Second))
			// The lanes, not the startup flight, limit the writes.
			p.path().setRate(s.now, 1e9, true)
			for _, l := range []*outLane{l1, l2} {
				if s.PollTransmit(0, l.lane, b, 512, s.now) {
					count[l.lane-1]++
					s.WriteDone(b, b.Len(), nil, s.now)
					break
				}
			}
		}
		return count
	}
	allocs := testing.AllocsPerRun(100, func() {
		s.turnLane(p, l1, nil)
		s.turnLane(p, l2, nil)
	})
	if allocs != 0 {
		t.Fatalf("turn allocations %v", allocs)
	}
	if got := run(100); got != [2]int{50, 50} {
		t.Errorf("batches %v", got)
	}
	s.SetWritable(0, 2, false, s.now)
	if got := run(2); got != [2]int{2, 0} {
		t.Errorf("partially blocked %v", got)
	}
	s.SetWritable(0, 2, true, s.now)
	if got := run(1); got != [2]int{0, 1} {
		t.Errorf("resumed %v", got)
	}
}

func TestRefusalReleasesLaneWriter(t *testing.T) {
	for _, result := range []string{"refused", "timeout", "write"} {
		t.Run(result, func(t *testing.T) {
			s, p := laneSession(t, 1)
			s.peerMaxRecord = 65535
			p.out.lo.next = 2
			l := p.out.lanes[1]
			l.sig = &WriteSignal{}
			st := laneStream(t, s, 1)
			defer s.Release(st)
			produce(s, p, l, true)
			lane, ok := s.LaneOpened(0, CarrierInfo{}, nil)
			if !ok {
				t.Fatal("open")
			}
			b := GetBatch()
			defer PutBatch(b)
			if !s.PollTransmit(0, lane, b, DefaultBatch, s.now) {
				t.Fatal("missing setup")
			}
			if result != "write" {
				s.WriteDone(b, b.Len(), nil, s.now)
			}
			next := laneStream(t, s, 1)
			defer s.Release(next)
			if s.dataPendingOn(p, l) {
				t.Fatal("did not wait")
			}
			s.TakePollRequests()
			l.sig.Ready.Store(false)
			switch result {
			case "refused":
				s.PipeWriteFailed(0, lane, errors.New("refused"), nil, s.now)
			case "timeout":
				s.expireLanes(s.now.Add(s.cfg.JoinTimeout))
			case "write":
				s.WriteDone(b, 0, errors.New("write"), s.now)
			}
			requests := s.TakePollRequests()
			if !l.sig.Ready.Load() || len(requests) != 1 || requests[0].Lane != 1 || !s.PollTransmit(0, 1, b, DefaultBatch, s.now) {
				t.Fatalf("ready=%v polls=%v pending=%v", l.sig.Ready.Load(), requests, s.dataPendingOn(p, l))
			}
			s.WriteDone(b, b.Len(), nil, s.now)
		})
	}
}

func TestSendingFramesFollowStream(t *testing.T) {
	for _, kind := range []wire.Kind{wire.KindResetStream, wire.KindResetStreamAt, wire.KindStreamDataBlocked} {
		t.Run(kind.String(), func(t *testing.T) {
			s, p := laneSession(t, 2)
			s.peerMaxRecord = 65535
			p.out.lanes[0].tpSent = true
			l := p.out.lanes[1]
			st := laneStream(t, s, 1024)
			defer s.Release(st)
			if produce(s, p, l, true) == 0 {
				t.Fatal("missing STREAM")
			}
			old := l.pos
			s.SetWritable(0, 1, false, s.now)
			if kind == wire.KindStreamDataBlocked {
				s.blockedOn(st, true, false)
			} else {
				if kind == wire.KindResetStreamAt {
					s.peer.Has |= wire.HasResetAt
					s.SetReliableBoundary(st)
				}
				s.Reset(st, 1)
			}
			b := GetBatch()
			defer PutBatch(b)
			for _, lane := range []uint64{0, 2} {
				if s.PollTransmit(0, lane, b, DefaultBatch, s.now) {
					t.Fatalf("lane %d overtook STREAM: %v (%d bytes)", lane, batchFrames(t, b), b.Len())
				}
			}
			s.SetWritable(0, 1, true, s.now)
			if !s.WantsWrite(0, 1) || !s.PollTransmit(0, 1, b, DefaultBatch, s.now) {
				t.Fatal("bound control not sent")
			}
			if got := batchFrames(t, b); got[0][0] != kind {
				t.Fatalf("frames %v", got)
			}
			s.WriteDone(b, b.Len(), nil, s.now)
			l.acked = old
			s.lanesAcked(p, l)
			if lane, end, ok := boundOn(p, st); !ok || lane != 1 || end != l.pos {
				t.Fatal("binding not extended")
			}
			l.acked = l.pos
			s.lanesAcked(p, l)
			if p.out.boundLane(st) != nil {
				t.Fatal("binding not released")
			}
		})
	}
}

func TestRefusalWaitsForWork(t *testing.T) {
	for _, idle := range []Duration{30 * Second, 300 * Second} {
		for _, kind := range []string{"control", "data", "resend", "credit"} {
			t.Run(fmt.Sprintf("%d/%s", idle/Second, kind), func(t *testing.T) {
				s, p := lanePaths(3)
				for _, q := range s.pipes[1:] {
					q.mp.topologyOut = true
				}
				if kind == "credit" {
					s.conn.sendMax = 0
					defer s.Release(laneStream(t, s, 64))
				}
				s.SetWritable(0, 0, false, s.now)
				if at := s.writeStallDeadline(p); at != Never {
					t.Fatalf("idle deadline %d", at)
				}
				s.SetNow(s.now.Add(idle))
				switch kind {
				case "control":
					s.pend.maxData = true
				case "credit":
					s.conn.sendMax = 1 << 20
				case "data":
					defer s.Release(laneStream(t, s, 64))
				case "resend":
					st := laneStream(t, s, 64)
					defer s.Release(st)
					st.snd.sent = 64
					st.snd.mpState().resend.add(0, 64)
				}
				s.wakeAllWriters()
				want := s.now.Add(s.tSuspect(p))
				if at := s.writeStallDeadline(p); at != want {
					t.Fatalf("deadline %d want %d", at, want)
				}
				if kind == "control" {
					s.pend.maxData = false
					s.wakeAllWriters()
					s.SetNow(s.now.Add(idle))
					s.pend.maxData = true
					s.wakeAllWriters()
					if at := s.writeStallDeadline(p); at != s.now.Add(s.tSuspect(p)) {
						t.Fatalf("reused deadline %d", at)
					}
				}
			})
		}
	}
}

func TestPingRecordLaneAck(t *testing.T) {
	for _, framing := range []Framing{FramingBytes, FramingRecords} {
		s, p := lanePaths(3)
		l := &outLane{lane: 1, confirmed: true, pos: 100}
		p.out.lanes = append(p.out.lanes, l)
		l.mapSendOrder(0, 0)
		p.out.snd.so = 100
		p.mp.needPing, p.mp.reval, p.mp.revalPing = true, true, true
		b := GetBatch()
		var w recWriter
		w.init(b, framing, 1024, 4096)
		s.mpPipeFrames(&w, p, p, nil)
		w.end()
		end := uint64(w.lanePos())
		if !w.frame(2, true, func(b []byte) []byte { return wire.AppendMaxData(b, 1) }) {
			t.Fatal("tail")
		}
		w.end()
		s.afterBatch(&w, p, p.out.lanes[0])
		PutBatch(b)
		ack := func(lane, pos uint64) {
			if err := s.mpAckEntry(wire.AckEntry{Lane: lane, Position: pos}, s.now, s.pipes[2]); err != nil {
				t.Fatal(err)
			}
		}
		ack(0, end-1)
		if p.mp.pingsAnswered != 0 {
			t.Fatal("partial record counted")
		}
		ack(0, end)
		ack(0, end)
		if p.mp.pingsAnswered != 1 || p.out.snd.cum != 0 || !p.mp.reval {
			t.Errorf("framing %v sent=%d answered=%d end=%d cum=%d reval=%v", framing, p.mp.pingsSent, p.mp.pingsAnswered, end, p.out.snd.cum, p.mp.reval)
		}
		ack(1, l.pos)
		if p.mp.pingsAnswered != 1 || p.mp.reval {
			t.Errorf("gap closed: answered=%d reval=%v", p.mp.pingsAnswered, p.mp.reval)
		}
	}
}

func TestLaneWriteProgressIsLocal(t *testing.T) {
	s, p := lanePaths(3)
	s.cfg.Policy = PolicySessionAffinity
	for _, q := range s.pipes[1:] {
		q.mp.rtt = rttEst{has: true, minV: validity{expires: Never}, min: 100 * Millisecond, smoothed: 100 * Millisecond}
	}
	for i := uint64(1); i <= 2; i++ {
		p.out.lanes = append(p.out.lanes, &outLane{lane: i, confirmed: true, sig: &WriteSignal{}})
	}
	a, b := GetBatch(), GetBatch()
	defer PutBatch(a)
	defer PutBatch(b)
	defer s.Release(laneStream(t, s, 64<<10))
	start := s.now
	if !s.PollTransmit(0, 1, a, 1024, start) {
		t.Fatal("no first batch")
	}
	s.SetWritable(0, 1, false, start.Add(Millisecond))
	defer s.Release(laneStream(t, s, 64<<10))
	q := s.pipes[2]
	q.mp.needPing = true
	if !s.PollTransmit(q.id, 0, b, DefaultBatch, s.now) {
		t.Fatal("no third pipe probe")
	}
	s.WriteDone(b, b.Len(), nil, s.now)
	if at, n, waiting := s.writeStall(p); !waiting || at != start || n != a.pos {
		t.Fatalf("write began at %d with %d bytes", at, n)
	}
	if !s.PollTransmit(0, 2, b, 1024, s.now) {
		t.Fatal("sibling held behind first writer")
	}
	s.WriteDone(b, b.Len(), nil, s.now.Add(Millisecond))
	if at, n, waiting := s.writeStall(p); !waiting || at != s.now || n != a.pos {
		t.Fatalf("sibling progress at %d with %d bytes", at, n)
	}
	s.WriteDone(a, a.Len(), nil, s.now)
	if s.writeStallDeadline(p) != Never || !q.mp.unacked {
		t.Fatal("write completion changed another pipe")
	}
}

func TestBlockedFrameBindsBeforeMoreData(t *testing.T) {
	s, p := laneSession(t, 2)
	s.peerMaxRecord = 65535
	zero, data := p.out.lanes[0], p.out.lanes[1]
	zero.tpSent = true
	st := laneStream(t, s, 64)
	defer s.Release(st)
	produce(s, p, data, true)
	data.acked = data.pos
	s.lanesAcked(p, data)
	st.snd.maxData = st.snd.sent
	s.blockedOn(st, true, false)
	b := GetBatch()
	defer PutBatch(b)
	if !s.PollTransmit(0, 0, b, DefaultBatch, s.now) || p.out.boundLane(st) != zero {
		t.Fatal("unbound control did not establish a binding")
	}
	s.WriteDone(b, b.Len(), nil, s.now)
	if !s.onSendCredit(st, 1024) {
		t.Fatal("no credit")
	}
	if _, err := s.Write(st, []byte{1}, false); err != nil {
		t.Fatal(err)
	}
	if s.PollTransmit(0, 1, b, DefaultBatch, s.now) {
		t.Fatal("data overtook blocked frame")
	}
	zero.acked = zero.pos
	s.lanesAcked(p, zero)
	if !s.PollTransmit(0, 1, b, DefaultBatch, s.now) {
		t.Fatal("data failed to resume")
	}
	s.WriteDone(b, b.Len(), nil, s.now)
}

func TestRefusedLaneCannotWriteLateSetup(t *testing.T) {
	s, p := lanePaths(2)
	lane, ok := s.LaneOpened(p.id, CarrierInfo{}, &WriteSignal{})
	if !ok {
		t.Fatal("open")
	}
	s.SetNow(s.now.Add(s.cfg.JoinTimeout))
	s.expireLanes(s.now)
	s.PipeWriteFailed(p.id, lane, errors.New("late failure"), nil, s.now)
	n := 0
	for _, a := range s.TakeActions(nil) {
		if a.Kind == ActResetLane && a.Lane == lane {
			n++
		}
	}
	b := GetBatch()
	defer PutBatch(b)
	if n != 1 || s.WantsWrite(p.id, lane) || s.PollTransmit(p.id, lane, b, DefaultBatch, s.now) {
		t.Fatalf("refused lane remained active, resets=%d", n)
	}
}

func TestLaneSplitsSendingAndReceivingControls(t *testing.T) {
	s, p := laneSession(t, 2)
	s.peerMaxRecord = 65535
	p.out.lanes[0].tpSent = true
	s.peer.MaxStreamDataBidiRem = 64
	st := laneStream(t, s, 128)
	defer s.Release(st)
	b := GetBatch()
	defer PutBatch(b)
	if !s.PollTransmit(0, 1, b, DefaultBatch, s.now) {
		t.Fatal("no STREAM")
	}
	got := batchFrames(t, b)
	if len(got) != 1 || len(got[0]) != 2 || got[0][0] != wire.KindStream || got[0][1] != wire.KindStreamDataBlocked {
		t.Fatalf("expected STREAM and its blocked frame in one batch, got %v", got)
	}
	s.WriteDone(b, b.Len(), nil, s.now)
	s.Stop(st, 1)
	s.Reset(st, 2)
	for _, tc := range []struct {
		lane uint64
		want wire.Kind
	}{{0, wire.KindStopSending}, {1, wire.KindResetStream}} {
		if !s.PollTransmit(0, tc.lane, b, DefaultBatch, s.now) {
			t.Fatalf("no %v", tc.want)
		}
		got = batchFrames(t, b)
		if len(got) != 1 || len(got[0]) != 1 || got[0][0] != tc.want {
			t.Fatalf("lane %d: got %v", tc.lane, got)
		}
		s.WriteDone(b, b.Len(), nil, s.now)
	}
}
