package core

import (
	"fmt"
	"testing"
)

// A timer that runs after the time to fail only then asks the pipe for an
// answer, and waits for it.
func TestLateTimerWaitsForProbe(t *testing.T) {
	for _, count := range []int{1, 2} {
		t.Run(fmt.Sprintf("count=%d", count), func(t *testing.T) {
			m := quietPair(t, count, false, 0)
			s := m.end[0]
			s.cfg.DeadTimeout = 6 * Second
			p := s.pipe(0)
			m.link(0, p.id, 0).silent = true
			m.outageProbe(0, p.id)
			late := m.now.Add(20 * Second)
			s.HandleTimeout(late)
			if p.mp.out != OutSuspect {
				t.Fatalf("failed without waiting: %v", p.mp.out)
			}
			due := s.pathDeadlineAt(p, pathStall)
			if due < late.Add(s.stallCost(p)) {
				t.Fatalf("waits %v, want at least %v", due.Sub(late), s.stallCost(p))
			}
			s.HandleTimeout(due)
			if p.mp.out == OutSuspect {
				t.Fatal("still waits after the time of an answer")
			}
		})
	}
}

// A timer that runs after the idle timeout sends the keep-alive that was due
// before, and the session ends only without an answer to it.
func TestLateTimerSendsKeepAliveFirst(t *testing.T) {
	s := quietPair(t, 1, false, 5*Second).end[0]
	s.noteActivity(s.now)
	idle := s.idleTimeout()
	late := s.now.Add(idle + 10*Second)
	s.HandleTimeout(late)
	if s.state != StateActive || !s.ping.want {
		t.Fatalf("state %v, keep-alive wanted %v", s.state, s.ping.want)
	}
	end := late.Add(idle - 5*Second)
	if at := s.idleAt(idle); at != end {
		t.Fatalf("idle at %v, want %v", at, end)
	}
	s.HandleTimeout(end)
	if s.state == StateActive {
		t.Fatal("still active without an answer")
	}
}
