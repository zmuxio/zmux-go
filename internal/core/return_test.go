package core

import (
	"bytes"
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// returningPair cuts every path while a stream is under way, leaves much of
// it unacknowledged on one pipe and brings up another one. trickle lets the
// oldest record of the old pipe through, as a carrier does that
// retransmits after the cut, and holds back the rest.
type returningPair struct {
	m       *cwSim
	s       *Session
	st      *Stream
	r       cwReader
	data    []byte
	old     uint64
	stopped []cwMsg
}

func newReturningPair(t *testing.T) *returningPair {
	t.Helper()
	m, id := outagePair(t, true, 0)
	s := m.end[0]
	st, err := s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	x := &returningPair{m: m, s: s, st: st, data: cwPayload(256<<10, 7), r: cwReader{m: m, i: 1}}
	for i := range 2 {
		m.link(i, 0, 0).silent, m.link(i, id, 0).silent = true, true
	}
	if n, err := s.Write(st, x.data[:64<<10], false); n != 64<<10 || err != nil {
		t.Fatalf("write: %d %v", n, err)
	}
	m.run(20*Millisecond, func() bool { return false })
	p := s.boundPipe(st)
	if p == nil || p.out.snd.so-p.out.snd.cum < 8<<10 || len(m.link(0, p.id, 0).q) < 3 {
		t.Fatalf("no backlog on the bound pipe: %v", p)
	}
	t.Logf("%d bytes in %d records unacknowledged", p.out.snd.so-p.out.snd.cum, len(m.link(0, p.id, 0).q))
	x.old = p.id
	m.run(3*Second, func() bool { return false })
	// As a replacement does, take away the other one.
	m.fail(map[bool]uint64{true: 0, false: id}[p.id == id])
	if p.mp.out != OutSuspect {
		t.Fatalf("pipe is %v after the cut", p.mp.out)
	}
	return x
}

func (x *returningPair) trickle(t *testing.T) {
	t.Helper()
	l := x.m.link(0, x.old, 0)
	l.q, x.stopped = l.q[:1:1], l.q[1:]
	for i := range l.q {
		l.q[i].at = x.m.now
	}
	l.silent, x.m.link(1, x.old, 0).silent = false, false
	p := x.s.pipe(x.old)
	if !x.m.run(100*Millisecond, func() bool { return p.mp.out == OutActive }) {
		t.Fatal("the pipe did not return")
	}
	l.silent = true
}

func (x *returningPair) write(t *testing.T) {
	t.Helper()
	if n, err := x.s.Write(x.st, x.data[64<<10:], true); n != len(x.data)-64<<10 || err != nil {
		t.Fatalf("write: %d %v", n, err)
	}
}

func (x *returningPair) delivered(d Duration) bool {
	return x.m.run(d, func() bool { x.r.read(); return len(x.r.got) >= len(x.data) })
}

// An ACK for the oldest bytes ends the suspicion, but the rest of what the
// pipe holds may be stuck behind a retransmission timer. Meanwhile a proven
// pipe carries the stream, and what the old one still holds.
func TestReturnedPipeProvesBacklog(t *testing.T) {
	for _, joinFirst := range []bool{true, false} {
		t.Run(map[bool]string{true: "join-first", false: "return-first"}[joinFirst], func(t *testing.T) {
			x := newReturningPair(t)
			var fresh uint64
			if joinFirst {
				fresh = x.m.join()
				x.trickle(t)
			} else {
				x.trickle(t)
				fresh = x.m.join()
			}
			p := x.s.pipe(x.old)
			x.m.run(50*Millisecond, func() bool { return false })
			sent := p.out.snd.so
			start := x.m.now
			x.write(t)
			// The round trip is 10 ms; suspecting the old pipe again takes longer.
			if !x.delivered(150 * Millisecond) {
				t.Fatalf("%d of %d bytes in %d ms, pipe %v", len(x.r.got), len(x.data), x.m.now.Sub(start)/Millisecond, p.mp.out)
			}
			if !bytes.Equal(x.r.got, x.data) {
				t.Fatal("corrupt data")
			}
			if more := p.out.snd.so - sent; more > 1<<10 {
				t.Errorf("%d bytes more went to the pipe that has not delivered its backlog", more)
			}
			if x.s.pipe(fresh).mp.out != OutActive || p.mp.out == OutFailed {
				t.Errorf("new pipe %v, old pipe %v", x.s.pipe(fresh).mp.out, p.mp.out)
			}
		})
	}
}

// Once all it held has arrived, the pipe serves like any other.
func TestReturnedPipeServesAgain(t *testing.T) {
	x := newReturningPair(t)
	x.m.join()
	x.m.run(50*Millisecond, func() bool { return false })
	x.trickle(t)
	p := x.s.pipe(x.old)
	if covered, _ := x.s.directionCoverage(p); covered&DirectionSend != 0 {
		t.Error("counted as service before its backlog arrived")
	}
	l := x.m.link(0, x.old, 0)
	l.q = append(x.stopped, l.q...)
	l.silent = false
	if !x.m.run(100*Millisecond, func() bool { return x.s.pipeUsable(p, true) && p.effectiveOut() }) {
		t.Fatal("not used again")
	}
	if p.mp.suspects != 1 || p.mp.awaitingProof {
		t.Errorf("suspicions %d, awaiting proof %t", p.mp.suspects, p.mp.awaitingProof)
	}
}

// Without a proven pipe the returned one is the best there is.
func TestReturnedPipeAlone(t *testing.T) {
	x := newReturningPair(t)
	x.trickle(t)
	p := x.s.pipe(x.old)
	if !p.effectiveOut() {
		t.Fatal("the only pipe that delivers is not used")
	}
	l := x.m.link(0, x.old, 0)
	l.q = append(x.stopped, l.q...)
	l.silent = false
	x.write(t)
	if !x.delivered(Second) || !bytes.Equal(x.r.got, x.data) {
		t.Fatalf("%d of %d bytes", len(x.r.got), len(x.data))
	}
}

// A new pipe gives no service while a stalled one may still deliver. Once
// the stalled one is gone it does, and the suspension ends with that.
func TestSuspensionEndsWithStalledPipe(t *testing.T) {
	s, p := statsMP()
	old := s.pipes[0]
	s.feat.Resume = true
	p.in = &inDir{lanes: []*inLane{{}}}
	old.mp.out, old.mp.stallStart = OutSuspect, s.now
	s.suspend(nil)
	s.refreshPathTopology()
	s.checkResumed()
	if s.State() != StateSuspended || !p.mp.awaitingProof {
		t.Fatalf("state %v, awaiting proof %t", s.State(), p.mp.awaitingProof)
	}
	s.failPipe(old, wire.PipeFailed, nil)
	if !p.effectiveOut() || s.State() != StateActive {
		t.Fatalf("effective %t, state %v", p.effectiveOut(), s.State())
	}
}
