package core

import (
	"math/rand/v2"
	"testing"

	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/wire"
)

// A sibling has delivered a newer probe. Only the ACK on p waits
// behind the download. Drive the actual deadline heap without letting
// the simulated peer send a shortcut ACK over the sibling.
func delayedAck(t *testing.T) (*Session, *Pipe, Time) {
	t.Helper()
	m := quietPair(t, 2, false, 0)
	s := m.end[0]
	p, q := s.pipes[0], s.pipes[1]
	m.outageProbe(0, p.id)
	q.mp.ackedSent = m.now.Add(Millisecond)
	s.mpHandleTimeout(m.now.Add(s.tSuspect(p)))
	if p.mp.out != OutSuspect || !p.mp.hasAlternative {
		t.Fatal("missing stall or sibling proof")
	}
	return s, p, m.now
}

func TestDownlinkProgress(t *testing.T) {
	for _, kind := range []string{"stream", "control", "partial", "channel", "split-write"} {
		t.Run(kind, func(t *testing.T) {
			s, p, start := delayedAck(t)
			switch kind {
			case "split-write":
				p.in.lanes[0].info.ReceiveCarrier = carrierstats.NewCarrierID()
				p.out.lanes[0].info.CarrierIdentity = new(int)
				l := p.out.lanes[0]
				l.writing, l.stallAt = true, start
				p.mp.unacked = false
			case "channel":
				s.feat.CarrierDatagrams = true
				s.gates.MaxDatagram = 65535
			}
			prefix := make([]byte, 64)
			prefix[0] = 63
			for i := 1; i <= 21; i++ {
				at := start.Add(Duration(i) * Second)
				s.mpHandleTimeout(at)
				if p.mp.out != OutSuspect {
					t.Fatalf("lost or promoted receiving pipe at %ds: %v", i, p.mp.out)
				}
				switch kind {
				case "stream":
					receiveMessageTest(s, p.id, 0, append(wire.AppendStreamHeader(nil, 1, uint64(i-1), 1, false, true), 0), at)
				case "partial":
					if receiveTest(s, p.id, 0, prefix[:i], at) != 0 {
						t.Fatal("partial record consumed")
					}
				case "channel":
					s.ReceiveChannelDatagram(p.id, wire.AppendChannelDatagram(nil, false, 0, []byte{0, 0, 42}), at)
				default:
					receiveMessageTest(s, p.id, 0, []byte{0}, at)
				}
				if s.state != StateActive {
					t.Fatal("invalid input", s.err)
				}
				if old, _ := s.replacementSlots(true, DirectionBoth); i == 1 && old == p {
					t.Error("would volunteer live download for replacement")
				}
			}
			end := s.Now().Add(s.suspectFail(p))
			if kind == "partial" {
				receiveTest(s, p.id, 0, prefix[:21], end-1)
			}
			s.mpHandleTimeout(end - 1)
			if p.mp.out != OutSuspect {
				t.Fatal("failed before a full quiet interval")
			}
			s.mpHandleTimeout(end)
			if p.mp.out != OutFailed {
				t.Fatal("silence no longer expires")
			}
		})
	}
}

func TestOneWayDownlinkProgress(t *testing.T) {
	m := quietPair(t, 1, false, 0)
	for _, s := range m.end {
		s.policy.Limits.SteadyAttachments = 3
	}
	tx, rx := m.joinDirection(0), m.joinDirection(1)
	m.run(Second, func() bool { return false })
	s := m.end[0]
	p, q := nonNil(s.pipe(tx)), nonNil(s.pipe(rx))
	m.outageProbe(0, tx)
	s.pipe(0).mp.ackedSent = m.now.Add(Millisecond)
	s.mpHandleTimeout(m.now.Add(s.tSuspect(p)))
	prefix := make([]byte, 64)
	prefix[0] = 63
	for i := 1; i <= 22; i++ {
		at := m.now.Add(Duration(i) * Second)
		s.mpHandleTimeout(at)
		if q.mp.in != InOpen {
			t.Fatalf("lost active receive-only pipe at %ds", i)
		}
		receiveTest(s, rx, 0, prefix[:i], at)
	}
	if p.mp.out != OutFailed {
		t.Fatal("unrelated receiver protected silent sender")
	}
}

// Replay a FIFO of download records with a trailing ACK. The timing
// model accounts for all bytes. Only one STREAM byte per record needs
// to enter the receiver to exercise its progress and stall clocks.
func TestDownlinkFIFO(t *testing.T) {
	for seed := uint64(1); seed <= 32; seed++ {
		sampleDownlink(t, seed)
	}
}

func sampleDownlink(t *testing.T, seed uint64) {
	t.Helper()
	rng := rand.New(rand.NewPCG(seed, seed+1))
	s, p, start := delayedAck(t)
	rtt := Duration(1+rng.IntN(600)) * Millisecond
	l := outageLink{rng: rng, delay: 1 + rng.Int64N(rtt-1), rto: max(rtt, 200*Millisecond), change: s.Now().Add(rng.Int64N(5 * Second))}
	l.reshape(s.Now())
	base, initial := s.Now(), l.rate
	n := 1 + rng.IntN(1024)
	drop := rng.IntN(n)
	buf := make([]byte, 16384)
	last := start
	var gap Duration
	for i := 0; i <= n; i++ {
		at := max(base, l.free)
		if i == drop {
			l.up = at.Add(rng.Int64N(2 * Second))
		}
		q := []cwMsg{{data: buf[:1+rng.IntN(len(buf))]}}
		l.schedule(at, q)
		l.queued = 0
		next := q[0].at
		gap = max(gap, next.Sub(last))
		s.mpHandleTimeout(next)
		// A true gap reaching the configured silence deadline is a control,
		// not a continuously receiving attachment.
		if next >= last.Add(s.suspectFail(p)) {
			if p.mp.out != OutFailed {
				t.Fatalf("seed %d: missed silence", seed)
			}
			break
		}
		if p.mp.out != OutSuspect {
			t.Fatalf("seed %d: premature failure at %d ms, longest gap %d ms", seed, next.Sub(start)/Millisecond, gap/Millisecond)
		}
		if i == n {
			if err := s.mpAckEntry(wire.AckEntry{PipeID: p.id, Position: p.out.lanes[0].pos}, next, p); err != nil || p.mp.out != OutActive {
				t.Fatalf("seed %d: delayed ACK failed: %v", seed, err)
			}
			break
		}
		receiveMessageTest(s, p.id, 0, append(wire.AppendStreamHeader(nil, 1, uint64(i), 1, false, true), 0), next)
		if s.state != StateActive {
			t.Fatal("invalid input", s.err)
		}
		last = next
	}
	t.Logf("fifo %d,%d,%d,%.6f,%.6f,%d,%d,%d,%t", seed, rtt/Millisecond, l.delay/Microsecond, initial*8/1e6, l.rate*8/1e6, n, s.Now().Sub(start)/Millisecond, gap/Millisecond, p.mp.out == OutActive)
}
