package core

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
)

// laneWait is a pipe whose two writers have data and neither may send:
// stream held has unacknowledged data on lane 0 and waits to leave it, and
// stream fresh waits for the lane being opened because lane 1 carries taken.
type laneWait struct {
	t                  *testing.T
	s                  *Session
	p                  *Pipe
	held, taken, fresh *Stream
	backwards          bool // the writers that are asked look in reverse order
	fired              int
}

func newLaneWait(t *testing.T, multipath bool) *laneWait {
	t.Helper()
	var s *Session
	var p *Pipe
	if multipath {
		s, p = lanePaths(2)
		s.pipes[1].mp.topologyOut = true
		p.out.lanes = append(p.out.lanes, &outLane{lane: 1, info: CarrierInfo{Lanes: true}})
	} else {
		s, p = laneSession(t, 1)
	}
	s.peerMaxRecord = 65535
	p.out.sig = &WriteSignal{}
	p.out.lo.next = 2
	zero, data := p.out.lanes[0], p.out.lanes[1]
	zero.tpSent, zero.confirmed = true, true
	data.sig, data.confirmed = &WriteSignal{}, false
	x := &laneWait{t: t, s: s, p: p}
	x.held = x.open()
	x.run()
	data.confirmed = true
	x.taken = x.open()
	x.run()
	if p.out.boundLane(x.held) != zero || p.out.boundLane(x.taken) != data {
		t.Fatal("the streams are not on their lanes")
	}
	zero.acked = max(zero.acked, 1) // a lane opens once the peer has answered
	x.write(x.held)
	x.fresh = x.open()
	return x
}

func (x *laneWait) open() *Stream {
	st := laneStream(x.t, x.s, 64)
	x.t.Cleanup(func() { x.s.Release(st) })
	return st
}

func (x *laneWait) write(st *Stream) {
	x.t.Helper()
	if _, err := x.s.Write(st, make([]byte, 64), false); err != nil {
		x.t.Fatal(err)
	}
}

// run serves the writers as the driver does until none is asked to look again
// and returns how often one looked.
func (x *laneWait) run() int {
	x.t.Helper()
	b := GetBatch()
	defer PutBatch(b)
	for polls := 0; ; {
		requests := append([]PollRequest(nil), x.s.TakePollRequests()...)
		if len(requests) == 0 {
			return polls
		}
		if x.backwards {
			slices.Reverse(requests)
		}
		for _, r := range requests {
			if !x.s.ClaimWrite(r.Pipe, r.Lane, r.signal) {
				continue
			}
			if polls++; polls == 1000 {
				x.t.Fatal("the writers wake each other for ever")
			}
			if x.s.PollTransmit(r.Pipe, r.Lane, b, DefaultBatch, x.s.now) {
				x.s.WriteDone(b, b.Len(), nil, x.s.now)
			}
		}
	}
}

// fire moves the clock to at and handles the shaping timer.
func (x *laneWait) fire(at Time) {
	x.t.Helper()
	if x.fired++; x.fired == 1000 {
		x.t.Fatalf("a timer stays due at %v", x.s.now)
	}
	x.s.SetNow(at)
	x.s.shapeTimeout(at)
}

func (x *laneWait) ack(l *outLane) {
	l.acked = l.pos
	x.s.lanesAcked(x.p, l)
}

func (x *laneWait) credit(f wire.Frame) {
	x.t.Helper()
	if err := x.s.dispatch(x.p, &f, Input{}); err != nil {
		x.t.Fatal(err)
	}
}

// Without an event the writers look once each, and every event that lets a
// stream go wakes the writer of its lane.
func TestWaitingLaneWriters(t *testing.T) {
	type check struct {
		name  string
		event func(*laneWait)
		sends func(*laneWait) *Stream
	}
	fresh := func(x *laneWait) *Stream { return x.fresh }
	held := func(x *laneWait) *Stream { return x.held }
	taken := func(x *laneWait) *Stream { return x.taken }
	openLane := func(x *laneWait) *outLane {
		lane, ok := x.s.LaneOpened(x.p.id, CarrierInfo{Lanes: true}, &WriteSignal{})
		if !ok {
			x.t.Fatal("open")
		}
		x.run()
		return x.p.out.lane(lane)
	}
	for _, c := range []check{
		{"data lane acknowledged", func(x *laneWait) { x.ack(x.p.out.lanes[1]) }, fresh},
		{"lane zero acknowledged", func(x *laneWait) {
			x.s.Reset(x.fresh, 0)
			x.ack(x.p.out.lanes[1])
			x.run()
			if x.held.snd.sent != 64 {
				x.t.Fatal("left lane 0 before its acknowledgement")
			}
			x.ack(x.p.out.lanes[0])
		}, held},
		{"lane confirmed", func(x *laneWait) { x.ack(openLane(x)) }, fresh},
		{"lane open failed", func(x *laneWait) { x.s.LaneOpenFailed(x.p.id) }, fresh},
		{"lane timed out", func(x *laneWait) {
			openLane(x)
			x.s.expireLanes(x.s.now.Add(x.s.cfg.JoinTimeout))
		}, fresh},
		{"lane refused", func(x *laneWait) { x.s.laneRefused(x.p, openLane(x)) }, fresh},
		{"stream on the lane gone", func(x *laneWait) { x.s.unbindLane(x.taken) }, fresh},
		{"session credit", func(x *laneWait) {
			x.s.conn.sendMax = x.s.conn.sent
			x.ack(x.p.out.lanes[1])
			x.run()
			if x.fresh.snd.sent != 0 {
				x.t.Fatal("sent beyond the credit")
			}
			x.credit(wire.Frame{Kind: wire.KindMaxData, Value: 1 << 20})
		}, fresh},
		{"stream credit", func(x *laneWait) {
			x.taken.snd.maxData = x.taken.snd.sent
			x.write(x.taken)
			x.s.wakeAllWriters()
			x.run()
			x.credit(wire.Frame{Kind: wire.KindMaxStreamData, StreamID: x.taken.id, Value: 1 << 10})
		}, taken},
		{"limiter", func(x *laneWait) {
			ps := &x.p.out.snd
			ps.gated = true
			x.ack(x.p.out.lanes[1])
			x.run()
			if x.fresh.snd.sent != 0 {
				x.t.Fatal("sent while held")
			}
			ps.gated = false
			x.s.paceReleased()
		}, fresh},
		{"stream moves to lane zero", func(x *laneWait) { x.s.SetPriority(x.held, 0, false) }, held},
	} {
		for _, multipath := range []bool{false, true} {
			name := c.name
			if multipath {
				name += " with multipath"
			}
			t.Run(name, func(t *testing.T) {
				x := newLaneWait(t, multipath)
				if multipath && c.name == "stream moves to lane zero" {
					x.s.cfg.Redundancy = true
				}
				x.s.wakeAllWriters()
				if polls := x.run(); polls > 4 {
					t.Errorf("%d polls of two writers that wait", polls)
				}
				if x.held.snd.sent != 64 || x.fresh.snd.sent != 0 {
					t.Fatalf("sent %d and %d bytes while waiting", x.held.snd.sent, x.fresh.snd.sent)
				}
				if !x.p.out.lo.requested {
					t.Fatal("no lane asked for")
				}
				st := c.sends(x)
				before := st.snd.sent
				c.event(x)
				if polls := x.run(); st.snd.sent == before || polls > 12 {
					t.Fatalf("%d bytes more after the event, %d polls", st.snd.sent-before, polls)
				}
			})
		}
	}
}

// newGateWait is a shaped pipe with data of stream held waiting on lane 1 and
// of stream taken on lane 2. Lane 1 has the turn and meets taken first.
func newGateWait(t *testing.T, multipath bool, limit Duration) *laneWait {
	t.Helper()
	var s *Session
	var p *Pipe
	if multipath {
		s, p = lanePaths(2)
		s.pipes[1].mp.topologyOut = true
		for i := uint64(1); i <= 2; i++ {
			p.out.lanes = append(p.out.lanes, &outLane{lane: i, info: CarrierInfo{Lanes: true}, confirmed: true})
		}
	} else {
		s, p = laneSession(t, 2)
		s.ack = newAckState(s)
	}
	s.peerZmux, s.peerMaxRecord = true, 65535
	p.out.sig = &WriteSignal{}
	p.out.lanes[0].tpSent, p.out.lanes[0].confirmed = true, true
	l1, l2 := p.out.lanes[1], p.out.lanes[2]
	l1.sig, l2.sig = &WriteSignal{}, &WriteSignal{}
	budget := openBudget()
	budget.MaxAddedDelay = time.Duration(limit)
	if !s.setShapeLimits(shaping.Limits{}, &budget) {
		t.Fatal("budget refused")
	}
	s.SetShaper(func(uint64, uint8, int) shaping.Shaper { return &fixedPlan{} })
	x := &laneWait{t: t, s: s, p: p}
	x.held = x.open()
	x.run()
	x.taken = x.open()
	x.run()
	if p.out.boundLane(x.held) != l1 || p.out.boundLane(x.taken) != l2 {
		t.Fatal("the streams are not on their lanes")
	}
	s.SetPriority(x.held, 4, false)
	p.out.lo.lastData = 2
	x.write(x.held)
	x.write(x.taken)
	return x
}

// hold closes the gate until at and lets the writers meet it.
func (x *laneWait) hold(at Time) int {
	x.t.Helper()
	mustShape(x.t, x.s, x.p).apply(&shaping.Effects{Set: shaping.EffectGate, PauseUntil: time.Duration(at)}, 0)
	x.s.wakeAllWriters()
	return x.run()
}

// While the shaping gate holds a pipe's data, its lanes neither hand each
// other the turn nor wake each other for data, and the gate's end releases
// them all.
func TestShapingGateHoldsLanes(t *testing.T) {
	for _, multipath := range []bool{false, true} {
		t.Run(fmt.Sprintf("multipath %t", multipath), func(t *testing.T) {
			x := newGateWait(t, multipath, Duration(shaping.MaxDelay))
			s, a, b := x.s, x.held, x.taken
			if polls := x.hold(s.now.Add(5 * Millisecond)); polls > 4 {
				t.Errorf("%d polls while the gate holds", polls)
			}
			if a.snd.sent != 64 || b.snd.sent != 64 {
				t.Fatalf("sent %d and %d bytes through the gate", a.snd.sent, b.snd.sent)
			}
			at := s.ShapingDeadline()
			if at != s.now.Add(5*Millisecond) {
				t.Fatalf("gate timer at %v, now %v", at, s.now)
			}
			s.SetNow(at)
			s.shapeTimeout(at)
			if polls := x.run(); a.snd.sent != 128 || b.snd.sent != 128 || polls > 12 {
				t.Fatalf("sent %d and %d bytes after the gate, %d polls", a.snd.sent, b.snd.sent, polls)
			}
		})
	}
}

// Pipes whose gates are closed do not wake each other for data that the policy
// puts on the other one.
func TestShapingGateHoldsPipes(t *testing.T) {
	x := newGateWait(t, true, Duration(shaping.MaxDelay))
	s, q := x.s, x.s.pipes[1]
	q.mp.topologyOut = false
	s.bind(x.held, q) // the writer of q meets the data of taken first
	at := s.now.Add(5 * Millisecond)
	mustShape(t, s, q).apply(&shaping.Effects{Set: shaping.EffectGate, PauseUntil: time.Duration(at)}, 0)
	if polls := x.hold(at); polls > 12 {
		t.Errorf("%d polls while the gates hold", polls)
	}
	if x.held.snd.sent != 64 || x.taken.snd.sent != 64 {
		t.Fatalf("sent %d and %d bytes through the gates", x.held.snd.sent, x.taken.snd.sent)
	}
	s.SetNow(at)
	s.shapeTimeout(at)
	if x.run(); x.held.snd.sent != 128 || x.taken.snd.sent != 128 {
		t.Fatalf("sent %d and %d bytes after the gates", x.held.snd.sent, x.taken.snd.sent)
	}
}

// A lane that writes other frames while the shaping gate holds the data of
// another lane does not delay that data: it goes when the gate opens, or when
// the delay that shaping may add is used up, with no other event.
func TestShapingGateOutlivesOtherFrames(t *testing.T) {
	const opens = 100 * Millisecond
	ping := func(x *laneWait) {
		x.s.ping.want = true
		x.s.wakeLaneWriter(x.p, x.p.out.lanes[0])
	}
	for name, c := range map[string]struct {
		limit  Duration
		frames func(*laneWait)
	}{
		"control frame": {2 * opens, ping},
		"acknowledgement": {2 * opens, func(x *laneWait) {
			x.backwards = true // lane 0, which writes it, looks last
			x.p.in.lanes[0].pos += 64
			x.s.ack.onRecord(x.p, 64, recordFacts{elicit: true, other: true}, x.s.now)
		}},
		"delay used up": {opens, ping},
	} {
		t.Run(name, func(t *testing.T) {
			x := newGateWait(t, false, c.limit)
			s, p := x.s, x.p
			until := s.now.Add(opens)
			x.hold(s.now.Add(2*opens - (c.limit - opens)))
			s.SetNow(s.now.Add(opens / 4))
			before := p.out.lanes[0].pos
			c.frames(x)
			x.run()
			for s.now < until {
				if x.held.snd.sent != 64 || x.taken.snd.sent != 64 {
					t.Fatalf("data sent %v before the gate opens", until.Sub(s.now))
				}
				at := min(s.NextTimeout(), until)
				s.HandleTimeout(at)
				x.run()
			}
			if p.out.lanes[0].pos == before {
				t.Fatal("lane 0 wrote nothing")
			}
			if x.held.snd.sent != 128 || x.taken.snd.sent != 128 {
				t.Errorf("sent %d and %d bytes when the gate opened", x.held.snd.sent, x.taken.snd.sent)
			}
		})
	}
}

// With a shaped rate a writer looks at most about twice each time the gate
// opens: when it is woken, and after its own write or another lane's.
func TestShapedRateLanePolls(t *testing.T) {
	const lanes, size = 8, 64 << 10
	x := newGateWait(t, false, Duration(shaping.MaxDelay))
	s, p := x.s, x.p
	s.ack = nil // the gate alone holds the data
	x.run()
	s.peer.MaxLanes, s.conn.sendMax, s.loc[0].limit = lanes+1, 1<<30, lanes
	streams := []*Stream{x.held, x.taken}
	for i := uint64(3); i <= lanes; i++ {
		p.out.lanes = append(p.out.lanes, &outLane{lane: i, info: CarrierInfo{Lanes: true}, confirmed: true, sig: &WriteSignal{}})
		streams = append(streams, x.open())
		x.run()
	}
	mustShape(t, s, p).apply(&shaping.Effects{Set: shaping.EffectGate, Rate: 1_000_000, Burst: 16 << 10}, 0)
	for _, st := range streams {
		if n, err := s.Write(st, make([]byte, size), false); n != size || err != nil {
			t.Fatal(n, err)
		}
	}
	polls, opened := x.run(), 0
	for s.sched.mask != 0 {
		at := s.NextTimeout()
		if at == Never {
			t.Fatal("data waits for nothing")
		}
		s.HandleTimeout(at)
		opened++
		polls += x.run()
	}
	for _, st := range streams {
		if st.snd.sent < size {
			t.Fatalf("sent %d bytes of %d", st.snd.sent, size)
		}
	}
	if opened == 0 || polls > opened*2*(lanes+1) {
		t.Errorf("%d polls of %d lanes while the gate opened %d times", polls, lanes, opened)
	}
}

// gateLane is the delay that the data of one lane at a closed gate has had.
func gateLane(x *laneWait, lane uint64) Duration {
	return x.p.out.lane(lane).priorWait(x.p.sh, x.s.now)
}

// Each lane counts the time in which the gate alone holds its data. A write
// that its carrier does not finish interrupts that, and no other lane does.
func TestShapingDelayIsOfTheLane(t *testing.T) {
	const limit = 100 * Millisecond
	x := newGateWait(t, false, limit)
	s, p := x.s, x.p
	start := s.now
	x.hold(start.Add(10 * limit))
	advance := func(to Duration) {
		for s.now < start.Add(to) {
			s.HandleTimeout(min(s.NextTimeout(), start.Add(to)))
			x.run()
		}
	}
	advance(limit / 4)
	s.SetWritable(p.id, 2, false, s.now)
	x.run()
	// The carrier of lane 0 takes a control frame and does not return.
	b := GetBatch()
	defer PutBatch(b)
	s.ping.want = true
	if !s.PollTransmit(p.id, 0, b, DefaultBatch, s.now) {
		t.Fatal("lane 0 wrote nothing")
	}
	if polls := x.run(); polls != 0 {
		t.Errorf("%d polls for a blocked carrier", polls)
	}
	advance(limit / 2)
	if a, b, c := gateLane(x, 0), gateLane(x, 1), gateLane(x, 2); a != 0 || b != limit/2 || c != limit/4 {
		t.Errorf("lanes 0 to 2 waited %v, %v and %v", a, b, c)
	}
	s.SetWritable(p.id, 2, true, s.now)
	x.run()
	advance(limit)
	if x.held.snd.sent != 128 || x.taken.snd.sent != 64 || gateLane(x, 1) != 0 {
		t.Errorf("sent %d and %d bytes after the limit of lane 1", x.held.snd.sent, x.taken.snd.sent)
	}
	advance(limit + limit/4)
	if x.taken.snd.sent != 128 {
		t.Error("data still held when the delay of lane 2 was used up")
	}
	if got := s.ShapingStats(); got.StallSpent != time.Duration(limit+limit/4) || got.MaxAddedDelay != time.Duration(limit) {
		t.Errorf("stalled %v, at most %v in a lane", got.StallSpent, got.MaxAddedDelay)
	}
}

// The delay stands still while the congestion limiter holds the pipe.
func TestShapingDelayPausesForLimiter(t *testing.T) {
	const limit = 100 * Millisecond
	x := newGateWait(t, false, limit)
	s, p := x.s, x.p
	start := s.now
	x.hold(start.Add(10 * limit))
	at := func(d Duration, gated bool) {
		s.SetNow(start.Add(d))
		p.out.snd.gated = gated
		s.ping.want = true
		s.wakePipe(p)
		x.run()
	}
	at(limit/4, true)
	at(limit/2, false)
	s.SetNow(start.Add(3 * limit / 4))
	if a, b := gateLane(x, 1), gateLane(x, 2); a != limit/2 || b != limit/2 {
		t.Errorf("lanes 1 and 2 waited %v and %v", a, b)
	}
}

// A lane that is due is released however late the timer is handled and
// whatever another lane does before that.
func TestShapingGateReleasesLateTimer(t *testing.T) {
	const limit = 100 * Millisecond
	release := func(t *testing.T, x *laneWait) {
		t.Helper()
		x.s.shapeTimeout(x.s.now)
		x.run()
		if x.held.snd.sent != 128 {
			t.Errorf("data still held, timer at %v, now %v", x.s.ShapingDeadline(), x.s.now)
		}
	}
	t.Run("data taken", func(t *testing.T) {
		x := newGateWait(t, false, limit)
		s, p := x.s, x.p
		start := s.now
		s.SetWritable(p.id, 2, false, s.now)
		x.hold(start.Add(10 * limit))
		s.SetNow(start.Add(limit / 2))
		s.SetWritable(p.id, 2, true, s.now)
		x.run()
		s.SetNow(start.Add(limit + Millisecond))
		s.wakeLaneWriter(p, p.out.lanes[2])
		x.run()
		release(t, x)
	})
	t.Run("write done", func(t *testing.T) {
		x := newGateWait(t, false, limit)
		s, p := x.s, x.p
		s.ack = nil
		x.write(x.taken)
		p.out.lo.lastData = 1 // lane 2 has the turn
		mustShape(t, s, p).apply(&shaping.Effects{Set: shaping.EffectGate, Rate: 1000, Burst: 64}, 0)
		b := GetBatch()
		defer PutBatch(b)
		if !s.PollTransmit(p.id, 2, b, DefaultBatch, s.now) || x.taken.snd.sent != 128 {
			t.Fatalf("lane 2 sent %d bytes", x.taken.snd.sent)
		}
		s.wakeLaneWriter(p, p.out.lanes[1])
		x.run()
		if x.held.snd.sent != 64 {
			t.Fatal("lane 1 is not held")
		}
		s.SetNow(s.ShapingDeadline().Add(Millisecond))
		s.WriteDone(b, b.Len(), nil, s.now)
		release(t, x)
	})
}

// Shaping that is turned on again starts without the delay of the time before.
func TestShapingOffForgetsDelay(t *testing.T) {
	const limit = 100 * Millisecond
	x := newGateWait(t, false, limit)
	s := x.s
	x.hold(s.now.Add(10 * limit))
	s.SetNow(s.now.Add(limit / 2))
	s.SetShaper(nil)
	for _, l := range x.p.out.lanes {
		if l.gate != (laneGate{}) {
			t.Errorf("lane %d keeps %+v", l.lane, l.gate)
		}
	}
	x.run()
	if x.held.snd.sent != 128 || x.taken.snd.sent != 128 {
		t.Error("data held without a shaper")
	}
}

// A change of the gate while a planned record holds the pipe leaves no lane
// uncounted: none can look at the gate before that record goes.
func TestShapingGateChangeKeepsCounting(t *testing.T) {
	const limit = 100 * Millisecond
	x := newGateWait(t, false, limit)
	s, p := x.s, x.p
	s.ack = nil // no acknowledgement ends the delay of the record
	start := s.now
	plan := &fixedPlan{}
	s.SetShaper(func(uint64, uint8, int) shaping.Shaper { return plan })
	x.hold(start.Add(Second))
	s.SetNow(start.Add(10 * Millisecond))
	plan.plan.Delay = 50 * time.Millisecond
	s.ping.want = true
	s.wakeLaneWriter(p, p.out.lanes[0])
	x.run()
	plan.plan.Delay = 0
	if at := p.sh.delayUntil; at != start.Add(60*Millisecond) {
		t.Fatalf("record held until %v", at)
	}
	s.SetNow(start.Add(20 * Millisecond))
	p.sh.apply(&shaping.Effects{Set: shaping.EffectGate, PauseUntil: time.Duration(start.Add(Second)), Rate: 1 << 20, Burst: 1 << 10}, 0)
	x.run()
	for x.held.snd.sent == 64 && s.now < start.Add(Second) {
		x.fire(s.ShapingDeadline())
		x.run()
	}
	if s.now != start.Add(limit) {
		t.Errorf("lane 1 sent after %v", s.now.Sub(start))
	}
}

// The delay of a record that one lane opened ends for a lane that has waited
// for the gate as long as shaping may hold it.
func TestRecordDelayYieldsToLane(t *testing.T) {
	const limit = 100 * Millisecond
	x := newGateWait(t, false, limit)
	s, p := x.s, x.p
	s.ack = nil
	start := s.now
	plan := &fixedPlan{}
	s.SetShaper(func(uint64, uint8, int) shaping.Shaper { return plan })
	x.hold(start.Add(Second))
	s.SetNow(start.Add(50 * Millisecond))
	plan.plan.Delay = 90 * time.Millisecond
	s.ping.want = true
	s.wakeLaneWriter(p, p.out.lanes[0])
	x.run()
	plan.plan.Delay = 0
	for x.held.snd.sent == 64 && s.now < start.Add(Second) {
		x.fire(s.ShapingDeadline())
		x.run()
	}
	if s.now != start.Add(limit) {
		t.Errorf("lane 1 sent after %v", s.now.Sub(start))
	}
}

// The wait of a lane that was writing when the delay of a record began counts
// from the end of its write.
func TestRecordDelayCountsAfterWrite(t *testing.T) {
	const limit = 100 * Millisecond
	x := newGateWait(t, false, limit)
	s, p := x.s, x.p
	s.ack = nil
	start := s.now
	plan := &fixedPlan{}
	s.SetShaper(func(uint64, uint8, int) shaping.Shaper { return plan })
	b := GetBatch()
	defer PutBatch(b)
	for _, r := range s.TakePollRequests() {
		if s.ClaimWrite(r.Pipe, r.Lane, r.signal) && r.Lane == 1 && !s.PollTransmit(r.Pipe, r.Lane, b, DefaultBatch, s.now) {
			t.Fatal("lane 1 sent nothing")
		}
	}
	x.write(x.held)
	for _, r := range s.TakePollRequests() {
		s.ClaimWrite(r.Pipe, r.Lane, r.signal) // no request is left when the write ends
	}
	plan.plan.Delay = 60 * time.Millisecond
	s.ping.want = true
	s.wakeLaneWriter(p, p.out.lanes[0])
	x.run()
	plan.plan.Delay = 0
	if !s.shapeDelayed(p) {
		t.Fatal("no record is delayed")
	}
	mustShape(t, s, p).apply(&shaping.Effects{Set: shaping.EffectGate, PauseUntil: time.Duration(start.Add(Second))}, 0)
	x.run() // the other lanes look now
	sent := x.held.snd.sent
	s.WriteDone(b, b.Len(), nil, s.now)
	x.run()
	for x.held.snd.sent == sent && s.now < start.Add(Second) {
		x.fire(s.ShapingDeadline())
		x.run()
	}
	if s.now != start.Add(limit) {
		t.Errorf("lane 1 sent after %v", s.now.Sub(start))
	}
}

// Datagrams that share a lane with held stream data leave its wait as it is,
// whether they go at once or their record has a delay of its own.
func TestDatagramsKeepStreamWait(t *testing.T) {
	const limit = 100 * Millisecond
	for name, delay := range map[string]Duration{"at once": 0, "delayed": 60 * Millisecond} {
		t.Run(name, func(t *testing.T) {
			budget := openBudget()
			budget.MaxAddedDelay = time.Duration(limit)
			plan := &fixedPlan{}
			s, p, st := budgetSession(t, shaping.Limits{}, budget, plan)
			p.out.sig = &WriteSignal{}
			x := &laneWait{t: t, s: s, p: p}
			x.run()
			start := s.now
			mustShape(t, s, p).apply(&shaping.Effects{Set: shaping.EffectGate, PauseUntil: time.Duration(start.Add(Second))}, 0)
			datagram := func() {
				if err := s.TrySendDatagram(nil, 0, make([]byte, 32), DatagramOptions{}, s.now); err != nil {
					t.Fatal(err)
				}
			}
			datagram()
			x.write(st)
			plan.plan.Delay = time.Duration(delay)
			x.run()
			plan.plan.Delay = 0
			next := start.Add(30 * Millisecond)
			for st.snd.sent == 0 && s.now < start.Add(Second) {
				x.fire(min(next, s.ShapingDeadline()))
				if s.now == next {
					next = next.Add(30 * Millisecond)
					datagram()
				}
				x.run()
			}
			if s.now != start.Add(limit) {
				t.Errorf("stream data sent after %v", s.now.Sub(start))
			}
		})
	}
}

// stormLimit is the largest delay that a storm lets shaping add.
const stormLimit = 200 * Millisecond

// laneStorm drives a shaped pipe through random events in virtual time. It
// keeps its own account of the time in which shaping alone held each lane.
type laneStorm struct {
	*laneWait
	rng     *rand.Rand
	limit   Duration
	asked   []PollRequest
	writing map[*outLane]*Batch
	waited  map[*outLane]Duration
	parked  map[*outLane]bool // lanes that the gate held and that have not looked since
	paused  map[*Pipe]Time    // when the pause asked for each pipe ends
	log     []string
	calm    bool // the shapers neither delay records nor panic
	lost    bool // a pipe was suspected or removed
}

// stormShaper plans random delays and panics now and then.
type stormShaper struct {
	fixedPlan
	x    *laneStorm
	pipe uint64
}

func (f *stormShaper) BeginRecords() shaping.RecordCursor {
	f.plan = shaping.RecordPlan{}
	if !f.x.calm {
		switch f.x.rng.IntN(100) {
		case 0:
			f.x.forget(f.x.s.pipe(f.pipe))
			panic("storm")
		default:
			if f.x.rng.IntN(3) != 0 {
				break
			}
			f.plan.Delay = time.Duration(f.x.rng.Int64N(2*f.x.limit + 1))
		}
	}
	return f.fixedPlan.BeginRecords()
}

func (x *laneStorm) failf(format string, args ...any) {
	x.t.Helper()
	x.t.Fatalf("%s\n%s", strings.Join(x.log, "\n"), fmt.Sprintf(format, args...))
}

func (x *laneStorm) setShaper(on bool) {
	if !on {
		for _, p := range x.s.pipes {
			x.forget(p)
		}
		x.s.SetShaper(nil)
		return
	}
	clear(x.paused) // a new shaper starts with an open gate
	x.s.SetShaper(func(pipe uint64, _ uint8, _ int) shaping.Shaper { return &stormShaper{x: x, pipe: pipe} })
}

// forget starts the account of p's lanes anew: its shaping ends.
func (x *laneStorm) forget(p *Pipe) {
	delete(x.paused, p)
	for _, l := range p.out.lanes {
		x.waited[l], x.parked[l] = 0, false
	}
}

// hasData reports whether l has data of a stream bound to it. That of other
// streams has no lane yet: it goes to the one that suits when it is sent.
func (x *laneStorm) hasData(p *Pipe, l *outLane) bool {
	if !slices.ContainsFunc([]*Stream{x.held, x.taken}, func(st *Stream) bool {
		return st.snd.sent < st.snd.q.end && (x.s.mp == nil || x.s.boundPipe(st) == p) &&
			(p.out.lo == nil || p.out.boundLane(st) == l)
	}) {
		return false
	}
	return x.s.laneHasData(p, l)
}

// opens is when the gate of p opens. The pause is the storm's own record; what
// a rate adds to it is read from the bucket.
func (x *laneStorm) opens(p *Pipe) Time {
	at := x.paused[p]
	if b := p.sh.bucket; b.rate > 0 {
		b.fill(usOf(x.s.now))
		if us, ok := b.release(); b.held() && ok {
			at = max(at, Time(us*1000))
		}
	}
	return at
}

// advance moves the clock. A closed gate holds each lane with data that could
// write and was not asked to look, until the gate opens or the lane has waited
// its limit. A timer must be set for then; what comes after is its lateness,
// as is all time while a timer is overdue.
func (x *laneStorm) advance(to Time) {
	x.t.Helper()
	s := x.s
	for _, p := range s.pipes {
		if p.out == nil || p.out.failed {
			continue
		}
		for _, l := range p.out.lanes {
			switch {
			case p.sh == nil || p.sh.sh == nil || !x.hasData(p, l):
				x.waited[l], x.parked[l] = 0, false
				continue
			case l.stalled() || s.limHeld(p) || p.writeSignal(l).Ready.Load():
				continue
			}
			timer, held := s.shapeDeadline(), x.opens(p)
			if s.shapeDelayed(p) {
				end := p.sh.recordDelayEnd()
				timer = min(timer, end)
				if p.sh.delayLane == l && !p.sh.delayDatagram {
					// The delay of a record is that of the lane that opens it, or
					// of the Flow of the datagram that it was opened for.
					held = max(held, end)
				}
			}
			if held <= s.now && (!x.parked[l] || s.shapeDelayed(p)) {
				continue // it looked while the gate was open, or the record of another lane holds the pipe
			}
			if s.mp != nil && !x.parked[l] && slices.ContainsFunc(p.out.lanes, func(o *outLane) bool { return !o.stalled() && p.writeSignal(o).Ready.Load() }) {
				continue // another pipe may have left l the data just now: the lane that is to look passes it on
			}
			x.parked[l] = true
			due := max(s.now, min(held, s.now.Add(x.limit-x.waited[l])))
			if timer > due {
				x.failf("pipe %d lane %d waited %v of %v at %v and is due at %v, timer at %v: gate %+v opens %v, delayed %t until %v", p.id, l.lane,
					x.waited[l], x.limit, s.now, due, timer, l.gate, held, s.shapeDelayed(p), p.sh.delayUntil)
			}
			if timer > s.now {
				x.waited[l] += min(to, due).Sub(s.now)
			}
		}
	}
	s.SetNow(to)
}

// check holds after every event: what waits for the gate counts, and what
// counts is timed.
func (x *laneStorm) check() {
	x.t.Helper()
	if got := x.s.ShapingStats().MaxAddedDelay; got > time.Duration(stormLimit) {
		x.failf("shaping reports a delay of %v", got)
	}
	for _, p := range x.s.pipes {
		ps := p.sh
		if ps == nil || p.out == nil {
			continue
		}
		d := &ps.deadlines[shapeGateUntil]
		for _, l := range p.out.lanes {
			if l.gate.counting && (d.index == 0 || d.at > max(l.gate.until, x.s.now)) {
				x.failf("pipe %d lane %d counts until %v, timer set %t at %v, now %v", p.id, l.lane, l.gate.until, d.index != 0, d.at, x.s.now)
			}
			if l.gate.counting && l.stalled() {
				x.failf("pipe %d lane %d counts while its carrier holds it", p.id, l.lane)
			}
		}
	}
}

// poll serves the request at i unless the carrier of its lane is writing.
func (x *laneStorm) poll(i int) {
	r := x.asked[i]
	p := x.s.pipe(r.Pipe)
	if p == nil || p.out == nil {
		x.asked = slices.Delete(x.asked, i, i+1)
		return
	}
	l := nonNil(p.out.lane(r.Lane))
	if x.writing[l] != nil {
		return
	}
	x.asked = slices.Delete(x.asked, i, i+1)
	if !x.s.ClaimWrite(r.Pipe, r.Lane, r.signal) {
		return
	}
	x.parked[l] = false
	b := GetBatch()
	if !x.s.PollTransmit(r.Pipe, r.Lane, b, DefaultBatch, x.s.now) {
		PutBatch(b)
		return
	}
	x.writing[l] = b
	if l.streamWrite {
		x.waited[l] = 0
	}
}

func (x *laneStorm) done(l *outLane) {
	if b := x.writing[l]; b != nil {
		delete(x.writing, l)
		x.s.WriteDone(b, b.Len(), nil, x.s.now)
		PutBatch(b)
	}
}

func (x *laneStorm) timers() {
	for range 1000 {
		if x.s.ShapingDeadline() > x.s.now || !x.s.shapeTimeout(x.s.now) {
			return
		}
	}
	x.failf("a timer stays due at %v", x.s.now)
}

func (x *laneStorm) event() {
	s, rng := x.s, x.rng
	p := s.pipes[rng.IntN(len(s.pipes))]
	l := p.out.lanes[rng.IntN(len(p.out.lanes))]
	op := rng.IntN(16)
	x.log = append(x.log, fmt.Sprintf("%v op %d pipe %d lane %d", s.now, op, p.id, l.lane))
	switch op {
	case 0, 1:
		x.advance(s.now.Add(rng.Int64N(x.limit/2 + 1)))
	case 2: // the timer is due and not yet handled
		if at := s.ShapingDeadline(); at != Never && at > s.now {
			x.advance(at.Add(rng.Int64N(Millisecond)))
		}
	case 3, 4:
		x.timers()
	case 5, 6, 7:
		if len(x.asked) != 0 {
			x.poll(rng.IntN(len(x.asked)))
		}
	case 8:
		x.done(l)
	case 9:
		s.SetWritable(p.id, l.lane, rng.IntN(2) == 0, s.now)
	case 10:
		e := shaping.Effects{Set: shaping.EffectGate}
		if rng.IntN(2) == 0 {
			e.PauseUntil = time.Duration(s.now.Add(rng.Int64N(5*x.limit + 1)))
		}
		if rng.IntN(2) == 0 {
			e.Rate, e.Burst = 1000+rng.Uint64N(4000), 64+rng.Uint64N(200)
		}
		if ps := s.shapeOf(p); ps != nil {
			if at := Time(e.PauseUntil); x.limit != 0 && at > s.now {
				x.paused[p] = max(x.paused[p], at)
			}
			ps.apply(&e, 0)
		} else {
			x.setShaper(true)
		}
	case 11:
		switch rng.IntN(4) {
		case 0:
			x.setShaper(rng.IntN(3) != 0)
		case 1:
			x.setLimit(Duration(rng.IntN(5)) * 50 * Millisecond)
		default:
			p.out.snd.gated = !p.out.snd.gated
			if !p.out.snd.gated {
				s.paceReleased()
			}
		}
	case 12:
		x.write([]*Stream{x.held, x.taken}[rng.IntN(2)])
	case 13:
		if err := s.TrySendDatagram(nil, 0, make([]byte, 32), DatagramOptions{}, s.now); err != nil {
			x.failf("datagram: %v", err)
		}
	case 14:
		st := &x.held
		if rng.IntN(2) == 0 {
			st = &x.taken
		}
		if rng.IntN(4) == 0 {
			s.Reset(*st, 0)
			*st = x.open()
		}
	case 15:
		if rng.IntN(2) == 0 {
			s.ping.want = true
			s.wakeLaneWriter(p, p.out.lanes[0])
		} else if s.mp != nil && !x.lost && len(x.log) > 100 {
			x.lost = true // its data goes to the other pipe
			if p == x.p {
				s.makeSuspect(p)
			} else if err := s.RemovePipe(p.id, false); err != nil {
				x.failf("remove: %v", err)
			}
		}
	}
	x.settle()
}

// setLimit changes the delay that shaping may add; 0 turns pauses off.
func (x *laneStorm) setLimit(limit Duration) {
	budget := openBudget()
	budget.MaxAddedDelay = time.Duration(limit)
	x.limit = limit
	if limit == 0 {
		clear(x.paused)
	}
	if !x.s.setShapeLimits(shaping.Limits{NoPause: limit == 0}, &budget) {
		x.failf("limit %v refused", limit)
	}
}

// settle stands in for the peer: lanes are acknowledged and none is added.
func (x *laneStorm) settle() {
	for _, p := range x.s.pipes {
		if p.out == nil || p.out.lo == nil {
			continue
		}
		if p.out.lo.requested {
			x.s.LaneOpenFailed(p.id)
		}
	}
	x.asked = append(x.asked, x.s.TakePollRequests()...)
}

// Whatever the order of the events, shaping alone holds no lane longer than
// its limit, and the timers alone let all data go at last.
func TestShapingGateStorm(t *testing.T) {
	skipUnderRace(t)
	for seed := range uint64(1000) {
		ok := t.Run(strconv.FormatUint(seed, 10), func(t *testing.T) {
			x := &laneStorm{laneWait: newGateWait(t, seed%2 == 1, stormLimit), limit: stormLimit,
				rng: rand.New(rand.NewPCG(seed, 0)), writing: map[*outLane]*Batch{},
				waited: map[*outLane]Duration{}, parked: map[*outLane]bool{}, paused: map[*Pipe]Time{}}
			s := x.s
			if s.mp != nil {
				s.pipes[1].mp.topologyOut = false
			}
			s.cfg.IdleTimeout, s.peer.MaxIdleTimeout = Duration(time.Hour), 0
			s.conn.sendMax, s.loc[0].limit = 1<<30, 1<<20
			s.peerMaxDgram, s.gates.MaxDatagram = 65535, 65535
			x.setShaper(true)
			for range 300 {
				x.event()
				x.check()
			}
			x.calm = true
			for _, p := range s.pipes {
				p.out.snd.gated = false
				for _, l := range p.out.lanes {
					s.SetWritable(p.id, l.lane, true, s.now)
				}
			}
			s.paceReleased()
			for round := 0; ; round++ {
				x.settle()
				x.check()
				switch {
				case round > 100000:
					x.failf("the writers wake each other for ever")
				case len(x.writing) != 0:
					for l := range x.writing {
						x.done(l)
					}
				case len(x.asked) != 0:
					x.poll(0)
				case x.held.snd.sent == x.held.snd.q.end && x.taken.snd.sent == x.taken.snd.q.end:
					return
				case s.mp != nil && s.state == StateClosed: // no peer answers for a suspect pipe
					return
				case s.NextTimeout() == Never:
					x.failf("data waits for nothing after %d rounds: sent %d and %d of %d and %d bytes", round,
						x.held.snd.sent, x.taken.snd.sent, x.held.snd.q.end, x.taken.snd.q.end)
				default:
					x.advance(max(s.now, s.NextTimeout()))
					s.HandleTimeout(s.now)
				}
			}
		})
		if !ok {
			return
		}
	}
}
