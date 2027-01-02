package core

import (
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// The times a snapshot names are those at which the stall clock acts.
func TestSnapshotStallTimes(t *testing.T) {
	for _, tc := range []struct {
		name  string
		live  PipeLiveness
		spare bool
	}{{name: "alone"}, {name: "beside another", spare: true}, {name: "stall death off", live: PipeLiveness{DeadTimeout: -1}}} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.DeadTimeout = 12 * Second
			s, p := stallSession(cfg, false, tc.live)
			if tc.spare {
				s.pipes = append(s.pipes, &Pipe{id: 2, out: p.out, mp: &attach{out: OutActive, in: InNone, probOpt: -1, weight: 1}})
			}
			start := p.mp.tref()
			runTo(s, start.Add(Millisecond))
			if x := detailsOf(t, s, 0); x.AckDueAt != Never || x.SuspectAt != 0 {
				t.Fatalf("no round trip yet: due %v, suspect %v", x.AckDueAt, x.SuspectAt)
			} else if want := start.Add(s.tDead(p)); tc.live.DeadTimeout >= 0 && x.FailsAt != want || tc.live.DeadTimeout < 0 && x.FailsAt != Never {
				t.Fatalf("active pipe fails at %v, want %v", x.FailsAt, want)
			}
			suspect := start.Add(s.tSuspect(p))
			runTo(s, suspect)
			x := detailsOf(t, s, 0)
			if p.mp.out != OutSuspect || x.SuspectAt != suspect {
				t.Fatalf("state %v, suspect at %v, want %v", p.mp.out, x.SuspectAt, suspect)
			}
			if tc.live.DeadTimeout >= 0 {
				runTo(s, x.FailsAt-1)
				if p.mp.out != OutSuspect {
					t.Fatalf("%v before the named time", p.mp.out)
				}
				runTo(s, x.FailsAt)
				if p.mp.out != OutFailed {
					t.Fatalf("%v at the named time", p.mp.out)
				}
				return
			}
			if x.FailsAt != Never {
				t.Fatalf("fails at %v with stall death off", x.FailsAt)
			}
			s.mpAdvanced(p, p.out.lanes[0], &pipeSend{}, s.now.Add(Second), false)
			if x := detailsOf(t, s, 0); p.mp.out != OutActive || x.SuspectAt != suspect {
				t.Fatalf("recovered: %v, suspect at %v, want %v", p.mp.out, x.SuspectAt, suspect)
			}
		})
	}
}

func TestSnapshotAckDue(t *testing.T) {
	s, p := stallSession(DefaultConfig(), false, PipeLiveness{})
	start := p.mp.tref()
	s.SetNow(start.Add(Millisecond))
	p.path().observeRTT(40*Millisecond, 0, s.now, false)
	due := detailsOf(t, s, 0).AckDueAt
	if due != start.Add(s.stallCost(p)) || due < start.Add(40*Millisecond) {
		t.Fatalf("due %v, sent %v, normal wait %v", due, start, s.stallCost(p))
	}
	p.mp.unacked = false
	if x := detailsOf(t, s, 0); x.AckDueAt != Never || x.FailsAt != Never {
		t.Fatalf("nothing waits: due %v, fails %v", x.AckDueAt, x.FailsAt)
	}
}

// stallPipe is a pipe with a round trip of 40 ms that waits for nothing.
func stallPipe(t *testing.T) (s *Session, p *Pipe, send, ack func()) {
	t.Helper()
	s = capacityMP()
	p = s.pipes[0]
	s.ack, s.now = newAckState(s), Time(Second)
	s.refreshPathTopology()
	ol := p.out.lanes[0]
	send = func() {
		if !p.mp.unacked {
			p.mp.unacked, p.mp.oldestAt = true, s.now
		}
		limiterLaneSend(s, p, ol, 1000)
	}
	ack = func() { limiterLaneAck(s, p, ol, ol.pos) }
	send()
	s.now = s.now.Add(40 * Millisecond)
	ack()
	wantStalls(t, s, 0, 0)
	return s, p, send, ack
}

func wantStalls(t *testing.T, s *Session, n uint64, d Duration) {
	t.Helper()
	if x := detailsOf(t, s, 0); x.Stalls != n || x.StallTime != d {
		t.Fatalf("%d stalls of %v, want %d of %v", x.Stalls, x.StallTime, n, d)
	}
}

// A stall lasts from AckDueAt to the progress that ends it, whether or not
// anyone looked meanwhile.
func TestStallStats(t *testing.T) {
	for _, read := range []bool{false, true} {
		s, _, send, ack := stallPipe(t)
		var n uint64
		var total Duration
		for _, late := range []Duration{300 * Millisecond, 0, Second, 70 * Millisecond} {
			send()
			due := detailsOf(t, s, 0).AckDueAt
			s.now = due
			wantStalls(t, s, n, total)
			if late > 0 {
				n++
				if read {
					s.now = due.Add(late / 2)
					wantStalls(t, s, n, total+late/2)
				}
				total += late
			}
			s.now = due.Add(late)
			ack()
			wantStalls(t, s, n, total)
			s.now = s.now.Add(60 * Second) // idle
			wantStalls(t, s, n, total)
		}
	}
}

// What ends the wait or the knowledge of when it should end stops the count,
// and the same wait is one stall however often that happens.
func TestStallStatsInterrupted(t *testing.T) {
	for _, tc := range []struct {
		name         string
		stop, resume func(*Session, *Pipe)
	}{
		{name: "failed", stop: func(s *Session, p *Pipe) {
			capacityExtra(s)
			s.refreshPathTopology()
			s.failPipe(p, wire.PipeFailed, nil)
		}},
		{name: "closed session", stop: func(s *Session, _ *Pipe) { s.finishClose() }},
		// The host slept, which the clock of the session does not show, and
		// says so when it wakes.
		{name: "woken on another network", stop: func(s *Session, _ *Pipe) { s.NetworkChanged(s.now) }},
		{
			name:   "no return direction",
			stop:   func(s *Session, p *Pipe) { p.mp.in = InEnded; s.refreshPathTopology() },
			resume: func(s *Session, p *Pipe) { p.mp.in = InOpen; s.refreshPathTopology() },
		},
		{
			name:   "excluded",
			stop:   func(s *Session, _ *Pipe) { s.SetTopologyExclusion(0, true, false) },
			resume: func(s *Session, _ *Pipe) { s.SetTopologyExclusion(0, false, false) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, p, send, _ := stallPipe(t)
			send()
			s.now = detailsOf(t, s, 0).AckDueAt.Add(100 * Millisecond)
			tc.stop(s, p)
			s.now = s.now.Add(60 * Second)
			if x := detailsOf(t, s, 0); x.AckDueAt != Never {
				t.Fatalf("due %v", x.AckDueAt)
			}
			wantStalls(t, s, 1, 100*Millisecond)
			if tc.resume != nil {
				tc.resume(s, p)
				s.now = s.now.Add(50 * Millisecond)
				wantStalls(t, s, 1, 150*Millisecond)
			}
		})
	}
}

// A rate is a current value only while data moves.
func TestArrivalRateEnds(t *testing.T) {
	s := capacitySession()
	p := s.pipes[0]
	for range 30 {
		s.now = s.now.Add(100 * Millisecond)
		s.recordArrived(p, 1000)
	}
	last := p.in.arrival
	if last.interval != Second {
		t.Fatalf("window of %v", last.interval)
	}
	s.now = last.at.Add(2*Second - 1)
	if x := snapshotOf(t, s, 0).Arrival; !x.Current(s.now) || x.Value != 10_000 {
		t.Fatalf("while the next window can still close: %+v", x)
	}
	s.now = last.at.Add(2 * Second)
	if x := snapshotOf(t, s, 0).Arrival; x.Current(s.now) || !x.Has {
		t.Fatalf("after the data stopped: %+v", x)
	}
}

// The same for the sending side, and for what held it back.
func TestDeliveryRateEnds(t *testing.T) {
	s := capacityMP()
	s.now = Time(10 * Second)
	p := s.pipes[0]
	s.publishDelivery(p, MeasuredDelivery{Start: s.now.Add(-Second), End: s.now, Interval: Second, Bytes: 10_000, BytesPerSecond: 10_000, Load: LoadBacklogged}, s.now.Add(10*Second), false)
	end := s.now
	for _, x := range []struct {
		after   Duration
		current bool
	}{{0, true}, {2*Second - 1, true}, {2 * Second, false}, {10*Second - 1, false}} {
		s.now = end.Add(x.after)
		r := snapshotOf(t, s, 0)
		if r.Throughput.Current(s.now) != x.current || r.Load.Current(s.now) != x.current {
			t.Fatalf("%v after the last delivery: %+v, %+v", x.after, r.Throughput, r.Load)
		}
		if !r.Throughput.Has || r.Throughput.Value != 10_000 || r.Throughput.Proof != end.Add(10*Second) {
			t.Fatalf("the last rate is lost: %+v", r.Throughput)
		}
	}
}

func TestQueueDelayOfAnEmptyQueue(t *testing.T) {
	s := capacitySession()
	l := s.pipes[0].out.lanes[0]
	if x := snapshotOf(t, s, 0); x.QueueDelay.Has {
		t.Fatalf("unknown queue: %+v", x.QueueDelay)
	}
	l.unsentKnown = true
	if x := snapshotOf(t, s, 0); x.Capacity.Has || !x.QueueDelay.Has || x.QueueDelay.Value != 0 {
		t.Fatalf("empty queue: %+v, capacity %+v", x.QueueDelay, x.Capacity)
	}
	l.unsent = 1000
	if x := snapshotOf(t, s, 0); x.QueueDelay.Has {
		t.Fatalf("queue without a capacity: %+v", x.QueueDelay)
	}
}

func TestSnapshotAfterTheEnd(t *testing.T) {
	for name, s := range map[string]*Session{"one pipe": capacitySession(), "multipath": capacityMP()} {
		if s.EndedAt() != 0 {
			t.Fatalf("%s: ended at the start", name)
		}
		s.EndInternal("over")
		x := snapshotOf(t, s, 0)
		if s.EndedAt() == 0 || x.EndedAt != s.EndedAt() || x.OutState != OutClosed || x.InState != InEnded || x.SendLive || x.ReceiveLive {
			t.Fatalf("%s: %+v", name, x)
		}
	}
}
