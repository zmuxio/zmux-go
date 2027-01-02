package core

import (
	"slices"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go/internal/recordtest"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
	"github.com/zmuxio/zmux-go/varint"
)

// Data lanes take the paced room in turns; lane 0
// and the copy lane are never held back.
func TestDataLaneTurns(t *testing.T) {
	s, p := laneSession(t, 3)
	s.peer.MaxLanes = 4
	l0, l1, l2, l3 := p.out.lanes[0], p.out.lanes[1], p.out.lanes[2], p.out.lanes[3]
	p.out.lo.copies.lane = l3
	take := func(l *outLane) bool {
		if s.turnLane(p, l, nil) != l {
			return false
		}
		s.tookTurn(p, l, !p.out.isCopy(l))
		return true
	}
	a := laneStream(t, s, 48<<10)
	defer s.Release(a)
	if produce(s, p, l1, true) == 0 || !take(l1) || !take(l1) {
		t.Fatal("lone lane refused")
	}
	b := laneStream(t, s, 48<<10)
	defer s.Release(b)
	if take(l1) {
		t.Fatal("served lane took the turn of a waiting one")
	}
	if !take(l0) || !take(l3) || !take(l3) {
		t.Fatal("lane 0 or the copy lane held back")
	}
	if !take(l2) || !take(l1) {
		t.Fatal("turns did not advance")
	}
	// The copy lane is an ordinary data lane again once its queue is empty.
	p.out.lo.copies.lane = nil
	s.tookTurn(p, l3, false)
	if !take(l2) {
		t.Fatal("a batch of copies took a data turn")
	}
}

// laneSession is an active session whose pipe 0 has confirmed data lanes
// 1..n, the peer accepting 3.
func laneSession(t *testing.T, n uint64) (*Session, *Pipe) {
	t.Helper()
	s := New(DefaultConfig(), 0)
	info := CarrierInfo{Lanes: true}
	p := s.AttachBootstrap(info, info, nil)
	s.exchange = exchanged
	s.state = StateActive
	s.peer.MaxLanes = 3
	s.peer.MaxStreamDataBidiRem = 1 << 20
	s.loc[0].limit = 10
	s.conn.sendMax = 1 << 20
	s.feat = Features{PipeAck: true, LanesOut: true, LanesIn: true}
	p.out.offerLanes(true)
	for i := uint64(1); i <= n; i++ {
		p.out.lanes = append(p.out.lanes, &outLane{lane: i, info: info, confirmed: true})
	}
	return s, p
}

func laneStream(t *testing.T, s *Session, n int) *Stream {
	t.Helper()
	st, err := s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	st.urgency = 3
	if _, err := s.Write(st, make([]byte, n), false); err != nil {
		t.Fatal(err)
	}
	return st
}

// produce has lane ol's writer assemble a batch; handed reports whether
// it is produced (afterBatch) or dropped before that.
func produce(s *Session, p *Pipe, ol *outLane, handed bool) uint64 {
	var b Batch
	var w recWriter
	w.init(&b, ol.info.Framing, 16<<10, 16<<10)
	defer b.Discard()
	s.writeData(&w, p, ol)
	w.end()
	if handed && b.n > 0 {
		s.afterBatch(&w, p, ol)
	}
	return uint64(b.n)
}

func boundOn(p *Pipe, st *Stream) (uint64, uint64, bool) {
	n, ok := p.out.lo.laneOf[st]
	if !ok {
		return 0, 0, false
	}
	for _, b := range n.lane.boundSt {
		if b.st == st {
			return n.lane.lane, b.end, true
		}
	}
	panic("binding listed on the pipe but not on its lane")
}

// A direction binds only to the lane a produced batch carried it on, up
// to the lane position after that batch, and stays until the lane
// acknowledges it.
func TestBatchKeepsDirectionOnItsPhysicalLane(t *testing.T) {
	s, p := laneSession(t, 2)
	st := laneStream(t, s, 48<<10)
	l1, l2 := p.out.lanes[1], p.out.lanes[2]
	if s.laneFor(p, st) != l1 {
		t.Fatal("not placed on the first free data lane")
	}
	if produce(s, p, l1, false) == 0 {
		t.Fatal("nothing assembled")
	}
	if _, _, ok := boundOn(p, st); ok {
		t.Fatal("bound by a batch that was never produced")
	}
	produce(s, p, l1, true)
	n, end, ok := boundOn(p, st)
	if !ok || n != 1 || end != l1.pos {
		t.Fatalf("binding lane %d end %d (bound %v), want lane 1 end %d", n, end, ok, l1.pos)
	}
	// Lane 1 is now the worse lane; the binding still holds.
	if s.laneFor(p, st) != l1 {
		t.Fatal("bound direction placed elsewhere")
	}
	l1.acked = l1.pos - 1
	s.lanesAcked(p, l1)
	if _, _, ok := boundOn(p, st); !ok {
		t.Fatal("released before its batch was acknowledged")
	}
	l1.acked = l1.pos
	s.lanesAcked(p, l1)
	if _, _, ok := boundOn(p, st); ok || len(l1.boundSt) != 0 {
		t.Fatal("acknowledged direction stayed bound")
	}
	if s.laneFor(p, st) != l1 || l2.pos != 0 {
		t.Fatal("placement after release")
	}
	s.Release(st)
}

// laneFor changes nothing, so every lane's writer gets the same answer for
// a direction: a writer whose lane is not the answer sends nothing and
// binds nothing, and the answer's writer sends it. (Placement that
// depended on where a direction was listed once had two idle writers hand
// a direction back and forth forever.)
func TestStaleLaneBindingIsPlacedOnce(t *testing.T) {
	s, p := laneSession(t, 2)
	l1, l2 := p.out.lanes[1], p.out.lanes[2]
	l1.pos, l1.acked = 9000, 9000
	l2.pos, l2.acked = 4000, 4000
	held := laneStream(t, s, 1)
	produce(s, p, l1, true) // lane 1 carries held: lane 2 is the free one
	l1.acked = l1.pos - 1
	st := laneStream(t, s, 4<<10)
	want := s.laneFor(p, st)
	if want != l2 {
		t.Fatalf("placed on lane %d, want 2", want.lane)
	}
	for turn, ol := range []*outLane{l1, p.out.lanes[0], l1, l2} {
		if got := s.laneFor(p, st); got != want {
			t.Fatalf("turn %d: placement changed to lane %d", turn, got.lane)
		}
		before := ol.pos
		produce(s, p, ol, true)
		_, _, bound := boundOn(p, st)
		if ol != want {
			if bound || st.snd.sent != 0 {
				t.Fatalf("turn %d: lane %d's writer took the direction", turn, ol.lane)
			}
			continue
		}
		if !bound || st.snd.sent == 0 || ol.pos == before {
			t.Fatalf("turn %d: the chosen lane's writer did not send it", turn)
		}
	}
	s.Release(st)
	s.Release(held)
}

// A bound direction never moves to another lane of its pipe: a later batch
// on its lane extends the binding, placement keeps returning its lane, and
// only the acknowledgement of the last batch releases it.
func TestReboundLaneEndFollowsNewLane(t *testing.T) {
	s, p := laneSession(t, 2)
	st := laneStream(t, s, 64<<10)
	l1, l2 := p.out.lanes[1], p.out.lanes[2]
	produce(s, p, l1, true)
	_, first, _ := boundOn(p, st)
	l1.acked = first // the first batch is acknowledged as the second goes
	if s.laneFor(p, st) != l1 {
		t.Fatal("bound direction placed elsewhere")
	}
	produce(s, p, l1, true)
	if n, end, ok := boundOn(p, st); !ok || n != 1 || end != l1.pos || end <= first {
		t.Fatalf("binding lane %d end %d, want lane 1 end %d", n, end, l1.pos)
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("a bound direction moved to another lane")
			}
		}()
		s.bindBatch(p, l2, []*Stream{st}, l2.pos+1)
	}()
	s.lanesAcked(p, l1) // acknowledged up to the first batch only
	if n, _, ok := boundOn(p, st); !ok || n != 1 {
		t.Fatal("released by the acknowledgement of an earlier batch")
	}
	l1.acked = l1.pos
	s.lanesAcked(p, l1)
	if _, _, ok := boundOn(p, st); ok {
		t.Fatal("binding outlived its lane's acknowledgement")
	}
	s.Release(st)
}

// Placement asks for a lane only for an unbound direction that finds
// every data lane taken; at the peer's limit the request is not made.
func TestWantsDataLaneAtTheLimit(t *testing.T) {
	s, p := laneSession(t, 1)
	p.out.lanes[0].acked = 1
	a := laneStream(t, s, 1)
	if _, _, want := s.lanePlace(p, nil, a); want {
		t.Fatal("lane wanted while lane 1 is free")
	}
	produce(s, p, p.out.lanes[1], true)
	if _, _, want := s.lanePlace(p, nil, a); want {
		t.Fatal("lane wanted for a bound direction")
	}
	b := laneStream(t, s, 1)
	if _, _, want := s.lanePlace(p, nil, b); !want {
		t.Fatal("no lane wanted with every data lane taken")
	}
	produce(s, p, p.out.lanes[1], true)
	if !p.out.lo.requested {
		t.Fatal("no lane requested")
	}
	p.out.lo.requested = false
	p.out.lanes = append(p.out.lanes, &outLane{lane: 2, info: p.out.lanes[1].info, confirmed: true})
	c := laneStream(t, s, 1)
	produce(s, p, p.out.lanes[2], true)
	d := laneStream(t, s, 1)
	if _, _, want := s.lanePlace(p, nil, d); !want {
		t.Fatal("no lane wanted with every data lane taken")
	}
	s.wantLane(p)
	if p.out.lo.requested {
		t.Fatal("a lane requested beyond the peer's limit")
	}
	for _, st := range []*Stream{a, b, c, d} {
		s.Release(st)
	}
}

// A direction waiting for a coming lane takes the lanes there are once the
// open fails: a driver that keeps failing opens never starves it.
func TestFailedLaneOpenEndsTheWait(t *testing.T) {
	s, p := laneSession(t, 1)
	p.out.lanes[0].acked = 1
	l1 := p.out.lanes[1]
	a := laneStream(t, s, 1)
	produce(s, p, l1, true)
	b := laneStream(t, s, 1)
	if writes, _, want := s.lanePlace(p, l1, b); writes || !want {
		t.Fatalf("with a lane coming: writes %v, want %v", writes, want)
	}
	s.wantLane(p)
	s.LaneOpenFailed(p.id)
	if writes, _, _ := s.lanePlace(p, l1, b); !writes {
		t.Fatal("the direction still waits after the lane open failed")
	}
	if !s.dataPendingOn(p, l1) {
		t.Fatal("the lane reports no data for the direction it writes")
	}
	s.wantLane(p)
	if !p.out.lo.requested {
		t.Fatal("no lane requested again after a failed open")
	}
	for _, st := range []*Stream{a, b} {
		s.Release(st)
	}
}

// A failed pipe forgets its bindings: its lanes carry nothing more.
func TestFailedPipeForgetsLaneBindings(t *testing.T) {
	s, p := laneSession(t, 2)
	st := laneStream(t, s, 1)
	produce(s, p, p.out.lanes[1], true)
	p.out.forgetLaneBindings()
	if _, _, ok := boundOn(p, st); ok || len(p.out.lanes[1].boundSt) != 0 {
		t.Fatal("a failed pipe kept its bindings")
	}
	s.Release(st)
}

// planShaper plans every record with a fixed delay and padding target and
// records the lanes it planned.
type planShaper struct {
	lanes []uint64
	delay time.Duration
	padTo int
}

func (d *planShaper) Capabilities() shaping.Caps { return shaping.CapPlan }
func (d *planShaper) BeginRecords() shaping.RecordCursor {
	return recordtest.Begin(d, (*planShaper).sample)
}
func (d *planShaper) sample(v *shaping.RecordView, p *shaping.RecordPlan) {
	d.lanes = append(slices.Clip(d.lanes), v.Lane)
	p.Delay, p.PadTo = d.delay, d.padTo
}
func (d *planShaper) OnEvent(_ *shaping.Event, _ *shaping.Effects) {}

// A lane's PIPE_LANE record is a record of its pipe like any other:
// the pipe's Shaper plans it, its delay holds it and,
// while it waits, every other lane of the pipe, and its padding is
// applied, PIPE_LANE and PADDING being all the record holds.
func TestLaneFirstRecordShaped(t *testing.T) {
	s := New(DefaultConfig(), 0)
	info := CarrierInfo{Lanes: true}
	p := s.AttachBootstrap(info, info, nil)
	p.out.lanes[0].tpSent = true
	s.exchange = exchanged
	s.state = StateActive
	s.peer.MaxLanes = 3
	s.peerMaxRecord = 65535
	s.feat = Features{PipeAck: true, LanesOut: true, LanesIn: true}
	p.out.offerLanes(true)
	ps := &planShaper{delay: 20 * time.Millisecond, padTo: 200}
	s.SetShaper(func(uint64, uint8, int) shaping.Shaper { return ps })
	lane, ok := s.LaneOpened(p.id, info, nil)
	if !ok {
		t.Fatal("lane not opened")
	}
	now := Time(Second)
	s.SetNow(now)
	b := GetBatch()
	defer PutBatch(b)
	if s.PollTransmit(p.id, lane, b, DefaultBatch, now) {
		t.Fatal("the PIPE_LANE record went during its delay")
	}
	if len(ps.lanes) != 1 || ps.lanes[0] != lane {
		t.Fatalf("planned lanes %v, want [%d]", ps.lanes, lane)
	}
	if s.WantsWrite(p.id, lane) || s.WantsWrite(p.id, 0) {
		t.Fatal("a lane of the pipe wants to write while its record is delayed")
	}
	if d := s.ShapingDeadline(); d != now.Add(20*Millisecond) {
		t.Fatalf("shaping deadline %v, want the delay's end", d)
	}
	now = now.Add(20 * Millisecond)
	s.SetNow(now)
	s.shapeTimeout(now)
	if !s.WantsWrite(p.id, lane) {
		t.Fatal("the lane does not want to write after the delay")
	}
	if !s.PollTransmit(p.id, lane, b, DefaultBatch, now) {
		t.Fatal("no PIPE_LANE record after the delay")
	}
	recs := batchFrames(t, b)
	if len(recs) != 1 || len(recs[0]) < 2 || recs[0][0] != wire.KindPipeLane {
		t.Fatalf("records %v, want one PIPE_LANE record", recs)
	}
	for _, k := range recs[0][1:] {
		if k != wire.KindPadding {
			t.Fatalf("the PIPE_LANE record holds %v", recs[0])
		}
	}
	if size, n := varint.ConsumeVarint(b.Bufs()[0]); int(size)+n != 200 {
		t.Fatalf("PIPE_LANE record of %d bytes on the wire, want the planned 200", int(size)+n)
	}
	s.WriteDone(b, b.Len(), nil, now)
}

// A close that first waits for lanes (up to 2 s without progress)
// still gives CONNECTION_CLOSE its CloseLimit once the wait ends, and the
// whole close stays bounded.
func TestCloseLaneWaitKeepsHandOff(t *testing.T) {
	cfg := DefaultConfig()
	s := New(cfg, 0)
	info := CarrierInfo{Lanes: true}
	p := s.AttachBootstrap(info, info, nil)
	s.ack = newAckState(s)
	p.rtt().has, p.rtt().smoothed = true, Second
	s.exchange = exchanged
	s.state = StateActive
	s.feat = Features{PipeAck: true, LanesOut: true, LanesIn: true}
	p.out.lanes = append(p.out.lanes, &outLane{lane: 1, info: info, confirmed: true, pos: 10, elicitPos: 10})
	start := s.now
	s.Close(0, nil)
	if !s.closeFr.waitLanes || !s.closeFr.pending {
		t.Fatal("close did not wait for the unacknowledged lane")
	}
	wait := s.timers.wait.deadline
	if wait.Sub(start) != 2*Second {
		t.Fatalf("lane wait %v, want 2s", wait.Sub(start))
	}
	if s.timers.linger != wait.Add(CloseLimit) {
		t.Fatalf("hand-off ends %v after the lane wait, want %v", s.timers.linger.Sub(wait), CloseLimit)
	}
	s.HandleTimeout(wait)
	if s.state != StateClosing || s.closeFr.waitLanes || !s.closeFr.pending {
		t.Fatalf("lane wait end: state %v waitLanes %v pending %v", s.state, s.closeFr.waitLanes, s.closeFr.pending)
	}
	if s.timers.linger != wait.Add(CloseLimit) {
		t.Fatal("hand-off not counted from the end of the lane wait")
	}
	s.HandleTimeout(wait.Add(CloseLimit))
	if s.state != StateClosed {
		t.Fatalf("close not bounded: state %v", s.state)
	}
}

// Six streams each way start at once, before the pipe has a data lane,
// over a pipe whose peer accepts three lanes: the pipe opens all three, the streams spread over the data lanes
// (bound counts within one of each other), a bound direction is always
// listed on its lane, every byte arrives, and once everything is
// acknowledged no binding is left.
func TestLanesCappedScenario(t *testing.T) {
	cfg := cwConfigs()
	for i := range cfg {
		cfg[i].Local.MaxLanes = 3
	}
	m := newCWSim(t, cfg, CarrierInfo{Lanes: true}, 5*Millisecond)
	m.established()
	const size = 1 << 20 // beyond the first stream windows: most of it goes on data lanes
	var readers []*cwReader
	type writer struct {
		st   *Stream
		rest []byte
		i    int
	}
	var writers []*writer
	for i := range 2 {
		for k := range 6 {
			st, err := m.end[i].TryOpen(true, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			st.urgency = 3
			writers = append(writers, &writer{st: st, rest: cwPayload(size, byte(10*i+k)), i: i})
			readers = append(readers, &cwReader{m: m, i: i ^ 1})
		}
	}
	// write gives each stream what its send buffer takes now.
	write := func() {
		for _, w := range writers {
			if len(w.rest) == 0 {
				continue
			}
			n, err := m.end[w.i].Write(w.st, w.rest, true)
			if err != nil {
				t.Fatal(err)
			}
			w.rest = w.rest[n:]
		}
	}
	spread := [2]bool{}
	check := func() {
		for i := range 2 {
			p := m.end[i].pipes[0]
			if n := len(p.out.lanes); n > 3 {
				t.Fatalf("side %d: %d lanes, cap 3", i, n)
			}
			listed := 0
			for _, l := range p.out.lanes {
				for j, b := range l.boundSt {
					if slot := p.out.lo.laneOf[b.st]; slot.lane != l || slot.index != j {
						t.Fatalf("side %d: binding listed on lane %d, wrong reverse index", i, l.lane)
					}
					listed++
				}
			}
			if listed != len(p.out.lo.laneOf) {
				t.Fatalf("side %d: %d bindings listed, %d recorded", i, listed, len(p.out.lo.laneOf))
			}
			// Whenever all six directions are on the two data lanes, they
			// are spread evenly.
			if len(p.out.lanes) == 3 {
				a, b := len(p.out.lanes[1].boundSt), len(p.out.lanes[2].boundSt)
				if a+b == 6 {
					if a-b > 1 || b-a > 1 {
						t.Fatalf("side %d: %d and %d directions on the data lanes", i, a, b)
					}
					spread[i] = true
				}
			}
		}
	}
	done := func() bool {
		write()
		check()
		all := true
		for _, r := range readers {
			r.read()
			if len(r.got) < size {
				all = false
			}
		}
		return all
	}
	if !m.run(20*Second, done) {
		for _, r := range readers {
			t.Logf("side %d: %d of %d", r.i, len(r.got), size)
		}
		t.Fatal("streams stalled")
	}
	for _, r := range readers {
		if len(r.got) != size || r.got[1]-r.got[0] != 7 {
			t.Fatalf("side %d: stream content", r.i)
		}
	}
	m.run(200*Millisecond, func() bool {
		return len(m.end[0].pipes[0].out.lo.laneOf) == 0 && len(m.end[1].pipes[0].out.lo.laneOf) == 0
	})
	for i := range 2 {
		p := m.end[i].pipes[0]
		if len(p.out.lanes) != 3 {
			t.Fatalf("side %d: %d lanes, want the cap of 3", i, len(p.out.lanes))
		}
		if !spread[i] {
			t.Fatalf("side %d: the six directions were never all on the data lanes", i)
		}
		if len(p.out.lo.laneOf) != 0 {
			t.Fatalf("side %d: %d bindings left after acknowledgement", i, len(p.out.lo.laneOf))
		}
	}
}

// A shaped group held for later physical writes is produced for its lane
// when it is frozen: its directions bind then, up to the lane position
// after its last part, so no other lane takes them while it waits.
func TestFrozenGroupBindsAtFreeze(t *testing.T) {
	s, p := laneSession(t, 2)
	st := laneStream(t, s, 8<<10)
	l1 := p.out.lanes[1]
	b := GetBatch()
	var w recWriter
	w.init(b, l1.info.Framing, 16<<10, 16<<10)
	s.writeData(&w, p, l1)
	w.end()
	want := l1.pos + uint64(w.lanePos())
	s.freezeWrites(&w, p, l1)
	f := l1.frozen
	defer func() { l1.frozen = nil; f.writer.b.Discard(); PutBatch(f.writer.b); PutBatch(b) }()
	if n, end, ok := boundOn(p, st); !ok || n != 1 || end != want {
		t.Fatalf("binding lane %d end %d (bound %v), want lane 1 end %d", n, end, ok, want)
	}
	if len(f.writer.b.touched) != 0 {
		t.Fatal("the frozen group still lists its directions")
	}
	if s.laneFor(p, st) != l1 {
		t.Fatal("a direction of a frozen group placed elsewhere")
	}
}

// A direction bound to lane 0 for want of a data lane goes on there while
// there is none; once a data lane is confirmed lane 0 writes no more of it,
// and after lane 0 acknowledges what it carried it goes on the data lane.
func TestLane0BindingMovesToADataLane(t *testing.T) {
	s, p := laneSession(t, 0)
	l0 := p.out.lanes[0]
	l0.acked = 1
	st := laneStream(t, s, 64<<10)
	produce(s, p, l0, true)
	if n, _, ok := boundOn(p, st); !ok || n != 0 {
		t.Fatal("not bound to lane 0")
	}
	sent := st.snd.sent
	produce(s, p, l0, true)
	if st.snd.sent == sent {
		t.Fatal("lane 0 stopped writing it without a data lane")
	}
	l1 := &outLane{lane: 1, info: l0.info, confirmed: true}
	p.out.lanes = append(p.out.lanes, l1)
	p.out.lo.requested = false
	sent = st.snd.sent
	produce(s, p, l0, true)
	if st.snd.sent != sent {
		t.Fatal("lane 0 kept writing it with a data lane there")
	}
	if s.laneFor(p, st) != l0 {
		t.Fatal("placement moved a bound direction")
	}
	produce(s, p, l1, true)
	if st.snd.sent != sent {
		t.Fatal("the data lane took it while it is bound to lane 0")
	}
	l0.acked = l0.pos
	s.lanesAcked(p, l0)
	if s.laneFor(p, st) != l1 {
		t.Fatal("not placed on the data lane after lane 0's acknowledgement")
	}
	produce(s, p, l1, true)
	if n, _, ok := boundOn(p, st); !ok || n != 1 || st.snd.sent == sent {
		t.Fatal("the data lane did not take it")
	}
	s.Release(st)
}

// An idle writer on a sibling lane must not mark the whole pipe
// application-limited while a bulk stream is waiting for paced room.
func TestLaneDeliveryRate(t *testing.T) {
	s, p := laneSession(t, 2)
	s.ack = newAckState(s)
	s.peerMaxRecord = 65535
	data := p.out.lanes[1]
	st := laneStream(t, s, 256<<10)
	defer s.Release(st)
	b := GetBatch()
	defer PutBatch(b)
	for range 2 {
		if !s.PollTransmit(p.id, data.lane, b, DefaultBatch, s.now) {
			t.Fatal("data lane did not send")
		}
		s.WriteDone(b, b.Len(), nil, s.now)
		if !s.dataPendingOn(p, data) {
			t.Fatal("no backlog on data lane")
		}
		if s.PollTransmit(p.id, 2, b, DefaultBatch, s.now) {
			t.Fatal("idle lane sent data")
		}
		s.SetNow(s.now.Add(Millisecond))
		data.acked = data.pos
		s.ack.advanced(p, data, wire.AckEntry{Lane: data.lane, Position: data.pos}, s.now)
	}
	// Demand on a sibling lane leaves the delivery of the busy one.
	if _, m := lowerReading(p.path(), s.now); !m.known || m.bytes == 0 {
		t.Fatal("idle lane lost the busy lane's delivery bound")
	}
}

// Both pipes are active, but session affinity selects only the faster one.
// An empty poll on the other pipe must leave it application-limited.
func TestDeliveryRateSeparatesPipes(t *testing.T) {
	s, a, b := quietWriterPipes()
	s.feat.Multipath = true
	s.cfg.Policy = PolicySessionAffinity
	a.mp.rtt = rttEst{has: true, minV: validity{expires: Never}, min: 10 * Millisecond}
	b.mp.rtt = rttEst{has: true, minV: validity{expires: Never}, min: Millisecond}
	s.loc[0].limit, s.peer.MaxStreamDataBidiRem, s.conn.sendMax = 1, 1<<20, 1<<20
	st := laneStream(t, s, 64<<10)
	defer s.Release(st)
	if s.WantsWrite(a.id, 0) || !s.WantsWrite(b.id, 0) {
		t.Fatal("expected only pipe B to take the stream")
	}

	// A has already passed its initial bubble. A small outstanding
	// sample must not become a bottleneck observation on B's account.
	ps := &a.out.snd
	ps.cum, ps.so = 100, 120
	batch := GetBatch()
	defer PutBatch(batch)
	if s.PollTransmit(a.id, 0, batch, DefaultBatch, s.now) {
		t.Fatal("idle pipe sent a batch")
	}
	if a.path().re.measured || ps.appBubble != ps.so {
		t.Fatal("pipe B's backlog made idle pipe A a bottleneck")
	}

	// The limiter holds B, but the waiting stream still belongs to it.
	b.out.snd.gated = true
	s.rateMoment(b)
	if !s.dataForPipe(b) || s.open(b) {
		t.Fatal("rate observation lost the backlog or released pipe B")
	}
}

// busyLane0 is a session of two pipes whose first pipe has an idle data lane
// and a write in progress on lane 0, with data waiting for that data lane.
func busyLane0(t *testing.T) (s *Session, a, b *Pipe, data *outLane) {
	t.Helper()
	s, a, b = quietWriterPipes()
	s.feat.LanesOut, s.feat.LanesIn, s.peer.MaxLanes = true, true, 2
	a.out.offerLanes(true)
	data = &outLane{lane: 1, info: a.out.lanes[0].info, confirmed: true, sig: &WriteSignal{}}
	a.out.lanes = append(a.out.lanes, data)
	s.loc[0].limit, s.peer.MaxStreamDataBidiRem, s.conn.sendMax = 10, 1<<20, 1<<20
	laneStream(t, s, 256<<10)
	a.out.lanes[0].writing = true
	s.TakePollRequests()
	for _, sig := range []*WriteSignal{a.out.sig, b.out.sig, data.sig} {
		sig.Ready.Store(false)
	}
	return s, a, b, data
}

// A write in progress on lane 0 holds back lane 0 only.
func TestDataLaneSendsWhileLane0Writes(t *testing.T) {
	s, a, _, data := busyLane0(t)
	if !s.open(a) || s.lane0Open(a) {
		t.Fatal("an idle data lane does not keep the pipe open")
	}
	batch := GetBatch()
	defer PutBatch(batch)
	if !s.PollTransmit(a.id, data.lane, batch, DefaultBatch, s.now) || s.stats.BytesSent == 0 {
		t.Fatal("the data lane sent nothing during lane 0's write")
	}
	if s.open(a) {
		t.Fatal("open with every lane writing")
	}
	s.WriteDone(batch, batch.Len(), nil, s.now)
}

// A pipe that waits for a preferred one looks again when any of its lanes
// becomes busy.
func TestTierWaiterFollowsDataLanes(t *testing.T) {
	for _, refused := range []bool{false, true} {
		s, a, b, data := busyLane0(t)
		s.waitForTier(b, b.out.lanes[0], a)
		if refused {
			s.SetWritable(a.id, data.lane, false, s.now)
		} else {
			batch := GetBatch()
			sent := s.PollTransmit(a.id, data.lane, batch, DefaultBatch, s.now)
			PutBatch(batch)
			if !sent {
				t.Fatal("no data batch")
			}
		}
		if len(a.out.tierWaiters) != 0 || !slices.ContainsFunc(s.TakePollRequests(), func(r PollRequest) bool { return r.Pipe == b.id }) {
			t.Fatalf("refused %v: the waiter was not woken", refused)
		}
	}
}

// Data placed on a pipe whose lane 0 is writing wakes its idle data lane.
func TestPlacementWakesIdleDataLane(t *testing.T) {
	s, a, _, data := busyLane0(t)
	s.wakeChosen(a)
	req := s.TakePollRequests()
	if len(req) != 1 || req[0].Pipe != a.id || req[0].Lane != data.lane || !a.out.lanes[0].placementWaiting {
		t.Fatalf("requested %v", req)
	}
}
