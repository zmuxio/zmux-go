package core

import (
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// lateAck stalls p for d and then acknowledges it on via. Input arrives on p
// every 20 ms except between quiet and resume.
func lateAck(t *testing.T, m *cwSim, p, via *Pipe, d, quiet, resume Duration) {
	t.Helper()
	s := m.end[0]
	start := m.now
	m.outageProbe(0, p.id)
	for m.now < start.Add(d) || p.mp.out == OutActive && m.now < start.Add(10*Second) {
		if at := m.now.Sub(start); at < quiet || at >= resume {
			s.receiveProgress(p)
		}
		m.run(20*Millisecond, func() bool { return false })
	}
	if p.mp.out != OutSuspect {
		t.Fatalf("no stall: %v", p.mp.out)
	}
	if via == p {
		s.receiveProgress(p)
	}
	if err := s.mpAckEntry(wire.AckEntry{PipeID: p.id, Position: p.out.lanes[0].pos}, m.now, via); err != nil {
		t.Fatal(err)
	}
	if p.mp.out != OutActive {
		t.Fatal("no recovery")
	}
}

func silentUplink(t *testing.T, count int) (*cwSim, *Session) {
	t.Helper()
	m := quietPair(t, count, false, 0)
	for _, p := range m.end[0].pipes {
		m.link(0, p.id, 0).silent = true
	}
	return m, m.end[0]
}

func TestAckLagExpires(t *testing.T) {
	m, s := silentUplink(t, 1)
	p := nonNil(s.pipe(0))
	const long, short = 4 * Second, Second
	lateAck(t, m, p, p, long, long, long)
	first, at := p.mp.ackLags.longest(), p.mp.ackLags[0].at
	if first < long || at != m.now {
		t.Fatalf("lag %d ms", first/Millisecond)
	}
	var kept int
	for {
		lateAck(t, m, p, p, short, short, short)
		if p.mp.stallStart.Sub(at) > 2*first {
			break
		}
		kept++
		if p.mp.ackLags.longest() != first || p.mp.ackLags[0].at != at {
			t.Fatal("a shorter lag renewed the longer one")
		}
		m.run(Second, func() bool { return false })
	}
	if kept < 3 {
		t.Fatalf("only %d short stalls", kept)
	}
	if p.mp.ackLags.longest() >= first || p.mp.ackLags[0].at != m.now {
		t.Fatalf("expired lag still %d ms", p.mp.ackLags.longest()/Millisecond)
	}
	lateAck(t, m, p, p, long, long, long)
	if p.mp.ackLags.longest() < long || p.mp.ackLags[0].at != m.now {
		t.Fatal("longer lag not recorded")
	}
}

// A lag that expires leaves the newer, shorter one in force.
func TestShorterAckLagOutlivesLonger(t *testing.T) {
	at := func(n int64) Time { return Time(n * Second) }
	var l ackLags
	l.add(ackLag{4 * Second, at(10)})
	l.add(ackLag{3 * Second, at(17)})
	l.add(ackLag{Second, at(18)})
	for _, c := range []struct {
		start Time
		want  Duration
	}{{at(18), 4 * Second}, {at(19), 3 * Second}, {at(23), 3 * Second}, {at(24), 0}} {
		if l.expire(c.start); l.longest() != c.want {
			t.Errorf("stall at %d s: lag %d ms, want %d", Duration(c.start)/Second, l.longest()/Millisecond, c.want/Millisecond)
		}
	}
}

func TestOutageIsNoAckLag(t *testing.T) {
	const d = 3 * Second
	for name, tc := range map[string]struct {
		quiet, resume Duration
		other, lag    bool
	}{
		"silent":         {0, d, false, false},
		"trailing input": {200 * Millisecond, d, false, false},
		"input resumes":  {200 * Millisecond, 2 * Second, false, false},
		"other pipe":     {200 * Millisecond, d, true, false},
		"steady input":   {d, d, false, true},
	} {
		t.Run(name, func(t *testing.T) {
			m, s := silentUplink(t, 2)
			p, via := s.pipes[0], s.pipes[0]
			if tc.other {
				via = s.pipes[1]
			}
			lateAck(t, m, p, via, d, tc.quiet, tc.resume)
			if got := p.mp.ackLags.longest() != 0; got != tc.lag {
				t.Fatalf("lag %d ms", p.mp.ackLags.longest()/Millisecond)
			}
		})
	}
}

// Both old pipes lose their input. ACKs on another pipe prove again that one
// of them sends; the repair stays needed until an old pipe receives.
func TestRecoveryNeedsOwnInput(t *testing.T) {
	for _, both := range []bool{false, true} {
		m, s := silentUplink(t, 2)
		p, q := s.pipes[0], s.pipes[1]
		m.outageProbe(0, p.id)
		m.outageProbe(0, q.id)
		m.run(Second, func() bool { return false })
		b, err := s.BeginRecoveryBatch(s.policy.Revision)
		if err != nil {
			t.Fatal(err)
		}
		if b.RecoveryNeed() != DirectionSend {
			t.Fatalf("need %v", b.RecoveryNeed())
		}
		for _, x := range []*Pipe{p, q} {
			if err := s.mpAckEntry(wire.AckEntry{PipeID: x.id, Position: x.out.lanes[0].pos}, m.now, nil); err != nil {
				t.Fatal(err)
			}
			if !both {
				break
			}
		}
		if p.mp.out != OutActive || (q.mp.out == OutActive) != both {
			t.Fatal("wrong recovery")
		}
		if b.RecoveryNeed() != DirectionReceive {
			t.Fatalf("need %v after ACKs on another pipe", b.RecoveryNeed())
		}
		watch := s.WatchCapacity()
		s.receiveProgress(p)
		select {
		case <-watch:
		default:
			t.Error("controller not woken")
		}
		if b.RecoveryNeed() != 0 {
			t.Fatalf("need %v after input", b.RecoveryNeed())
		}
		b.Cancel()
	}
}
