package core

import (
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// A PIPE_PING followed by a batch that elicits nothing (the acknowledgement
// of the peer's PIPE_PONG): the peer's ACK Delay counts from the later
// batch's arrival, so the RTT sample is taken from that batch's send time
// (MULTIPATH.md Section 6.2, send_time(byte Position - 1)), not from the
// PIPE_PING's, which overstated the RTT by the gap between them. An advance
// ending in an earlier one of several such batches has no known send time
// and gives no RTT sample.
func TestAckRTTFromLastByteAfterNonEliciting(t *testing.T) {
	setup := func() (*ackState, *Pipe, *outLane) {
		s := capacitySession()
		return newAckState(s), s.pipes[0], s.pipes[0].out.lanes[0]
	}
	send := func(a *ackState, p *Pipe, ol *outLane, n uint64, elicit bool, at Time) {
		start := ol.pos
		ol.pos += n
		w := recWriter{anyElic: elicit, framing: FramingRecords}
		a.onSent(p, ol, start, &w, at, 0)
	}
	ack := func(a *ackState, p *Pipe, ol *outLane, pos uint64, delay Duration, now Time) {
		ol.acked = pos
		a.advanced(p, ol, wire.AckEntry{Position: pos, Delay: uint64(delay / Microsecond)}, now)
	}
	// Path RTT 20 ms. PIPE_PING at 0, an acknowledgement alone at 20 ms
	// (arriving at 30 ms); the peer acknowledges both at 35 ms, 5 ms after
	// the newest byte arrived, which reaches us at 45 ms.
	a, p, ol := setup()
	send(a, p, ol, 100, true, 0)
	send(a, p, ol, 20, false, Time(20*Millisecond))
	ack(a, p, ol, 120, 5*Millisecond, Time(45*Millisecond))
	if r := p.rtt(); !r.has || r.latest != 25*Millisecond {
		t.Fatalf("sample latest %v, want 25 ms (45 ms from the PIPE_PING)", r.latest)
	}

	// The PIPE_PING alone acknowledged: its own send time.
	a, p, ol = setup()
	send(a, p, ol, 100, true, 0)
	send(a, p, ol, 20, false, Time(20*Millisecond))
	ack(a, p, ol, 100, 5*Millisecond, Time(25*Millisecond))
	if r := p.rtt(); !r.has || r.latest != 25*Millisecond {
		t.Fatalf("sample latest %v, want 25 ms", r.latest)
	}

	// Two batches that elicit nothing, the advance ending in the first:
	// its send time is not kept, so no RTT sample.
	a, p, ol = setup()
	send(a, p, ol, 100, true, 0)
	send(a, p, ol, 20, false, Time(10*Millisecond))
	send(a, p, ol, 20, false, Time(20*Millisecond))
	ack(a, p, ol, 120, 5*Millisecond, Time(35*Millisecond))
	if p.rtt().has {
		t.Fatalf("sample %v from a byte of unknown send time", p.rtt().latest)
	}
}

// With lanes an entry's ACK Delay counts from its own lane's newest byte:
// the RTT sample is that byte's, taken only when the entry advances the
// cumulative point to or past it (MULTIPATH.md Section 6.2). The point's
// own last byte, on another lane, would pair a send time with a delay
// counted from a different arrival.
func TestAckRTTLanesFromTheEntrysNewestByte(t *testing.T) {
	setup := func() (*ackState, *Pipe, *outLane, *outLane) {
		s := capacitySession()
		a := newAckState(s)
		p := s.pipes[0]
		ol1 := &outLane{lane: 1, confirmed: true}
		p.out.lanes = append(p.out.lanes, ol1)
		return a, p, p.out.lanes[0], ol1
	}
	send := func(a *ackState, p *Pipe, ol *outLane, at Time) {
		start := ol.pos
		ol.pos += 100
		w := recWriter{anyElic: true, framing: FramingRecords}
		a.onSent(p, ol, start, &w, at, 0)
	}
	ack := func(a *ackState, p *Pipe, ol *outLane, now Time) {
		ol.acked = ol.pos
		a.advanced(p, ol, wire.AckEntry{Lane: ol.lane, Position: ol.pos}, now)
	}
	// Send order: A on lane 0 at 0, B on lane 1 at 1 ms, C on lane 0 at
	// 2 ms. Path RTT 20 ms.

	// Lane 1 first: the point stays at 0. Lane 0 then moves it to the end,
	// past its newest byte C: sampled from C.
	a, p, ol0, ol1 := setup()
	send(a, p, ol0, 0)
	send(a, p, ol1, Time(Millisecond))
	send(a, p, ol0, Time(2*Millisecond))
	ack(a, p, ol1, Time(21*Millisecond))
	if p.rtt().has {
		t.Fatal("sampled without an advance")
	}
	ack(a, p, ol0, Time(22*Millisecond))
	if r := p.rtt(); !r.has || r.latest != 20*Millisecond {
		t.Fatalf("sample %v, want 20 ms from C", r.latest)
	}

	// Lane 0 first: the point stops at B, which lane 1 holds, below C, from
	// whose arrival the entry's delay counts: no RTT sample (from A it
	// would read 22 ms). Lane 1 then moves the point past B: sampled from B.
	a, p, ol0, ol1 = setup()
	send(a, p, ol0, 0)
	send(a, p, ol1, Time(Millisecond))
	send(a, p, ol0, Time(2*Millisecond))
	ack(a, p, ol0, Time(22*Millisecond))
	if p.out.snd.cum != 100 || p.rtt().has {
		t.Fatalf("point %d, sample %v", p.out.snd.cum, p.rtt().latest)
	}
	ack(a, p, ol1, Time(23*Millisecond))
	if r := p.rtt(); p.out.snd.cum != 300 || !r.has || r.latest != 22*Millisecond {
		t.Fatalf("point %d, sample %v, want 22 ms from B", p.out.snd.cum, r.latest)
	}
}

func TestAckSteady(t *testing.T) {
	s := capacitySession()
	a, p := newAckState(s), s.pipes[0]
	ol, il := p.out.lanes[0], p.in.lanes[0]
	var b Batch
	defer b.Discard()
	run := func() {
		start := ol.pos
		ol.pos += 1024
		w := recWriter{anyElic: true, framing: FramingRecords}
		a.onSent(p, ol, start, &w, s.now, 0)
		s.now = s.now.Add(Millisecond)
		ol.acked, il.pos, il.posAt = ol.pos, ol.pos, s.now
		a.advanced(p, ol, wire.AckEntry{Position: ol.pos}, s.now)
		w.init(&b, FramingRecords, blockSize, DefaultBatch)
		if !a.writeSnapshot(&w, &a.pending, true) {
			t.Fatal("ACK did not fit")
		}
		w.end()
		b.reset()
	}
	// Warm the sample storage and the variable-width positions.
	for range 32 {
		run()
	}
	if n := testing.AllocsPerRun(500, run); n != 0 {
		t.Fatalf("ACK steady state: %v allocations", n)
	}
}

// A short transfer can fit in one write. The first record gets a prompt
// ACK and the second waits for the peer's timer.
func TestDeliveryRateBeforeBatchEnd(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func() *Session
	}{
		{"single", capacitySession},
		{"multipath", capacityMP},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := tc.setup()
			a, p := newAckState(s), s.pipes[0]
			ol, ps := p.out.lanes[0], &p.out.snd
			n := uint64(recordPositionBytes(8015))
			ol.pos = 2 * n
			w := recWriter{b: &Batch{recs: []recMark{{size: 8015, eliciting: true}, {size: 8015, eliciting: true}}}, newData: true, anyElic: true, elicEnd: int(ol.pos)}
			a.onSent(p, ol, 0, &w, 0, 0)
			ack := func(pos uint64, at Duration) {
				ol.acked = pos
				a.advanced(p, ol, wire.AckEntry{Position: pos}, Time(at))
			}
			ack(n, 4*Millisecond)
			want := float64(n) * 1e9 / float64(4*Millisecond)
			checkPrefix := func(at Time) {
				t.Helper()
				v, bound := lowerReading(p.path(), at)
				_, service := slopeReading(p.path(), at)
				if !bound.known || bound.bytes != n || v != want || service.known || !matchesRate(p.path(), at, want) {
					t.Fatalf("prefix lower bound %v (%+v), want %v, service %+v", v, bound, want, service)
				}
			}
			checkPrefix(Time(4 * Millisecond))
			if ps.samples.n != 1 || p.rtt().has || ps.prevOK {
				t.Fatalf("prefix pending %d, RTT %v, previous %v", ps.samples.n, p.rtt().has, ps.prevOK)
			}
			ack(2*n, 30*Millisecond)
			checkPrefix(Time(30 * Millisecond))
			if ps.samples.n != 0 || !p.rtt().has {
				t.Fatalf("final pending %d, RTT %v", ps.samples.n, p.rtt().has)
			}
		})
	}
}

func TestNoDeliveryFromUnqualifiedPrefix(t *testing.T) {
	for _, tc := range []struct {
		eliciting bool
		elapsed   Duration
	}{
		{false, 4 * Millisecond}, {true, 0},
	} {
		s := capacitySession()
		a, p := newAckState(s), s.pipes[0]
		ol := p.out.lanes[0]
		n := uint64(recordPositionBytes(8015))
		ol.pos = 2 * n
		w := recWriter{b: &Batch{recs: []recMark{{size: 8015, eliciting: tc.eliciting}, {size: 8015, eliciting: true}}}, newData: true, anyElic: true, elicEnd: int(ol.pos)}
		a.onSent(p, ol, 0, &w, 0, 0)
		ol.acked = n
		a.advanced(p, ol, wire.AckEntry{Position: n}, Time(tc.elapsed))
		if _, m := lowerReading(p.path(), Time(tc.elapsed)); m.known || p.path().re.hasSample || p.out.snd.samples.n != 1 {
			t.Fatalf("invalid sample for %+v", tc)
		}
	}
}
