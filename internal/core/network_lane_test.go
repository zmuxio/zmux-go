package core

import (
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// Partial serialization counts immediately. A late record holds only
// its lane, even if another lane was admitted later.
func TestNetworkLaneSerializer(t *testing.T) {
	e := netEnd{out: &simLink{rate: 1e6, delay: Millisecond}, lanes: make([]netLane, 3)}
	for i := 1; i <= 2; i++ {
		q := &e.lanes[i]
		q.pending = [][]byte{make([]byte, 1448), make([]byte, 1448)}
		q.unsent = 2896
	}
	e.lanes[1].last = Time(9 * Millisecond)
	e.advance(Time(2 * Millisecond))
	if e.unsent(1, Time(2*Millisecond)) != 1448 || e.unsent(2, Time(2*Millisecond)) != 2344 || e.queued(Time(2*Millisecond)) != 3792 {
		t.Fatal("wrong per-lane partial counts")
	}
	e.advance(Time(6 * Millisecond))
	a, b := e.lanes[1].arrivals, e.lanes[2].arrivals
	if len(a) != 2 || len(b) != 2 || a[0].at != a[1].at || b[0].at != Time(3896*Microsecond) || b[1].at != Time(6792*Microsecond) || b[1].at >= a[0].at {
		t.Fatalf("arrival times %v %v", a, b)
	}
}

type netLaneState struct {
	generation, health uint64
	minimum, base      Duration
	pace               *limiter
	probe              limMode
	service            float64
}

func laneState(p *Pipe) netLaneState {
	ps := &p.out.snd
	v := netLaneState{generation: p.path().generation, health: p.sendGeneration(), minimum: p.rtt().min, pace: ps.lim, service: p.path().re.r}
	if ps.lim != nil {
		v.base, v.probe = ps.lim.baseD, ps.lim.mode
	}
	return v
}

func TestNetworkLaneLifecycle(t *testing.T) {
	t.Run("idle", func(t *testing.T) { checkLaneLifecycle(t, false) })
	t.Run("refused", func(t *testing.T) { checkLaneLifecycle(t, true) })
}

func checkLaneLifecycle(t *testing.T, refuse bool) {
	t.Helper()
	// Keep the first bootstrap probe on its full interval. A randomized
	// PIPE_PING on lane zero can update the shared RTT while lane one is idle.
	cfg := cwMPConfigs()
	for i := range cfg {
		cfg[i].ProbeJitter = 0
	}
	m := newCWSim(t, cfg, CarrierInfo{Lanes: true, Framing: FramingRecords}, 5*Millisecond)
	a, b := m.end[0], m.end[1]
	defer a.finishClose()
	defer b.finishClose()
	m.established()
	p := nonNil(a.pipe(0))
	// Drive lane zero until it is measured, deferring the carrier request.
	var requested bool
	for stop := m.now.Add(Second); m.now < stop; m.now = m.now.Add(Millisecond) {
		for i, s := range m.end {
			s.SetNow(m.now)
			m.deliver(i)
			if s.NextTimeout() <= m.now {
				s.HandleTimeout(m.now)
			}
			if i == 0 && m.now%Time(20*Millisecond) == 0 {
				st, err := s.TryOpen(false, nil, nil)
				if err != nil {
					t.Fatal(err)
				}
				if _, err = s.Write(st, []byte{1}, true); err != nil {
					t.Fatal(err)
				}
			}
			m.flush(i)
			for _, act := range s.TakeActions(nil) {
				if i == 0 && act.Kind == ActOpenLane {
					requested = true
				}
			}
		}
		if requested && p.rtt().has && p.out.snd.lim != nil {
			break
		}
	}
	if !requested || p.rtt().min == 0 || p.out.snd.lim == nil {
		t.Fatal("no measured lane request")
	}
	before := laneState(p)
	id, ok := a.LaneOpened(0, m.info, nil)
	if !ok || id != 1 || laneState(p) != before {
		t.Fatal("opening changed path state")
	}
	m.flush(0)
	q := m.link(0, 0, id)
	var frame wire.Frame
	if len(q.q) != 1 {
		t.Fatal("expected one unconfirmed lane record")
	}
	if _, err := wire.DecodeFrameWith(wire.Parts{Head: q.q[0].data}, &frame, b.syntax()); err != nil || frame.Kind != wire.KindPipeLane || !b.LaneKeyMatches(frame.LaneKey) || frame.PipeID != 0 || frame.Lane != id {
		t.Fatal("invalid opener")
	}
	if refuse {
		if b.AcceptLane(new(int), 0, id, m.info) {
			t.Fatal("lane on different connection accepted")
		}
		a.PipeWriteFailed(0, id, errCWDead, nil, m.now)
		if !p.out.lane(id).refused || laneState(p) != before || a.Err() != nil {
			t.Fatalf("refusal changed path state %+v -> %+v", before, laneState(p))
		}
		return
	}
	if !b.AcceptLane(m.conn[0], 0, id, m.info) {
		t.Fatal("lane refused")
	}
	if !m.run(Second, func() bool { return p.out.lane(id).confirmed }) {
		t.Fatal("no lane ACK")
	}
	// Drain both directions before taking the idle baseline.
	if !m.run(100*Millisecond, func() bool {
		if p.mp.unacked || b.pipe(0).mp.unacked {
			return false
		}
		for _, l := range m.links {
			if len(l.q) != 0 {
				return false
			}
		}
		return true
	}) {
		t.Fatal("pipe did not become idle after lane ACK")
	}
	idle := laneState(p)
	lane := nonNil(p.out.lane(id))
	pos := lane.pos
	m.run(500*Millisecond, func() bool { return false })
	if lane.pos != pos || laneState(p) != idle || a.Err() != nil || b.Err() != nil {
		t.Fatalf("idle lane changed path state %+v -> %+v", idle, laneState(p))
	}
}
