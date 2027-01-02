package core

import (
	"bytes"
	"slices"
	"testing"
)

// flowSim is one bulk stream from end 0 to end 1 over a carrier whose rate
// changes, as a driver runs it: it reads the unsent count before each turn.
type flowSim struct {
	*cwSim
	down, up simLink
	counts   bool      // the carrier tells its unsent bytes
	shared   *busyLink // takes the place of down's rate, if not nil
	src, dst *Stream
	data     []byte
	got      int
}

func newFlowSim(t *testing.T, delay Duration, rate float64, counts bool) *flowSim {
	t.Helper()
	m := newCWSim(t, cwMPConfigs(), CarrierInfo{Framing: FramingRecords}, delay)
	m.seed([2]uint64{15, 23})
	m.established()
	m.run(6*Second, func() bool { return false })
	x := &flowSim{cwSim: m, counts: counts, data: make([]byte, 1<<20),
		down: simLink{rate: rate, delay: delay}, up: simLink{rate: 125e6, delay: delay}}
	for _, s := range m.end {
		s.EnablePathAdvice()
	}
	var err error
	if x.src, err = m.end[0].TryOpen(true, nil, nil); err != nil {
		t.Fatal(err)
	}
	return x
}

// busyLink is a bottleneck with one FIFO queue for a carrier and a
// competing download. Each has a window of its own, as TCP has, and sends a
// packet for each one acknowledged.
type busyLink struct {
	rate           float64
	delay          Duration // each way
	window         uint64
	free           Time
	cross          []Time // when the competitor's packets are acknowledged
	acks           []busyAck
	backlog        []busyMsg
	unsent, flight uint64
}

type busyAck struct {
	at Time
	n  uint64
}

type busyMsg struct {
	data []byte
	left int
}

func (l *busyLink) pass(now Time, n int) Time {
	l.free = max(l.free, now).Add(Duration(float64(n) * 1e9 / l.rate))
	return l.free
}

func (l *busyLink) next() Time {
	t := Never
	if len(l.cross) > 0 {
		t = l.cross[0]
	}
	if len(l.acks) > 0 {
		t = min(t, l.acks[0].at)
	}
	return t
}

func (l *busyLink) advance(now Time, out *simLink) {
	for t := l.next(); t <= now; t = l.next() {
		if len(l.cross) > 0 && l.cross[0] == t {
			l.cross = append(l.cross[1:], l.pass(t, 1500).Add(2*l.delay))
			continue
		}
		l.flight -= l.acks[0].n
		l.acks = l.acks[1:]
		l.pump(t, out)
	}
}

func (l *busyLink) send(now Time, m []byte, out *simLink) {
	l.backlog = append(l.backlog, busyMsg{m, len(m)})
	l.unsent += uint64(len(m))
	l.pump(now, out)
}

func (l *busyLink) pump(now Time, out *simLink) {
	for len(l.backlog) > 0 && l.flight < l.window {
		m := &l.backlog[0]
		n := min(m.left, 1500)
		m.left -= n
		l.unsent -= uint64(n)
		l.flight += uint64(n)
		at := l.pass(now, n)
		l.acks = append(l.acks, busyAck{at.Add(2 * l.delay), uint64(n)})
		if m.left == 0 {
			out.q = append(out.q, simMsg{at: at.Add(l.delay), data: m.data})
			l.backlog = l.backlog[1:]
		}
	}
}

func (x *flowSim) run(d Duration) {
	x.t.Helper()
	buf := make([]byte, 64<<10)
	for end := x.now.Add(d); x.now < end; {
		for i, s := range x.end {
			s.SetNow(x.now)
			in, out := &x.up, &x.down
			if i == 1 {
				in, out = out, in
			}
			if i == 1 && x.shared != nil {
				x.shared.advance(x.now, in)
			}
			for len(in.q) > 0 && in.q[0].at <= x.now {
				receiveMessageTest(s, 0, 0, in.q[0].data, x.now)
				in.q = in.q[1:]
			}
			if s.NextTimeout() <= x.now {
				s.HandleTimeout(x.now)
			}
			if i == 0 && x.src != nil {
				if _, err := s.Write(x.src, x.data, false); err != nil {
					x.t.Fatal(err)
				}
				s.WaitWrite(x.src)
			}
			if i == 1 {
				if x.dst == nil {
					x.dst, _ = s.TryAccept(true)
				}
				for x.dst != nil {
					n, _, err := s.Read(x.dst, buf)
					if err != nil {
						x.t.Fatal(err)
					}
					if n == 0 {
						break
					}
					x.got += n
				}
			}
			for {
				if x.counts {
					n := uint64(out.queued(x.now))
					if i == 0 && x.shared != nil {
						n = x.shared.unsent
					}
					s.SetCarrierUnsent(0, 0, n, x.now)
				}
				if !s.WantsWrite(0, 0) {
					break
				}
				b := GetBatch()
				if !s.PollTransmit(0, 0, b, DefaultBatch, x.now) {
					PutBatch(b)
					break
				}
				for _, m := range b.Messages() {
					if i == 0 && x.shared != nil {
						x.shared.send(x.now, bytes.Clone(m), out)
					} else {
						out.send(x.now, bytes.Clone(m))
					}
				}
				s.WriteDone(b, b.Len(), nil, x.now)
				PutBatch(b)
			}
		}
		next := min(end, x.end[0].NextTimeout(), x.end[1].NextTimeout())
		for _, l := range []*simLink{&x.down, &x.up} {
			if len(l.q) > 0 {
				next = min(next, l.q[0].at)
			}
		}
		if x.shared != nil {
			next = min(next, x.shared.next())
		}
		x.now = max(next, x.now.Add(Microsecond))
	}
}

// The queue of a bulk transfer is the base of neither end: not of the sender,
// whose carrier can hide it, and not of the receiver, whose acknowledgements
// wait behind the peer's data.
func TestBaseRTTWhileDataFlows(t *testing.T) {
	for _, counts := range []bool{true, false} {
		for _, delay := range []Duration{5 * Millisecond, 20 * Millisecond} {
			x := newFlowSim(t, delay, 384<<10, counts)
			for _, rate := range []float64{384 << 10, 96 << 10, 384 << 10, 32 << 10} {
				x.down.rate = rate
				for range 15 {
					x.run(Second)
					for i, s := range x.end {
						// The path, and the time of a small record on it.
						if b := snapshotOf(t, s, 0).BaseRTT; b.Current(x.now) && b.Value > 3*delay {
							t.Fatalf("counts %t, %v each way, %.0f KiB/s, end %d: base %v", counts, delay, rate/1024, i, b.Value)
						}
					}
				}
			}
		}
	}
}

// Now and then the limiter empties the path to measure its round trip. The
// rate that the transfer feeds to the candidate cache stays that of the link
// meanwhile, and there always is one.
func TestDeliveryRateThroughDrains(t *testing.T) {
	const rate = 512 << 10
	for _, delay := range []Duration{5 * Millisecond, 50 * Millisecond} {
		x := newFlowSim(t, delay, rate, true)
		s := x.end[0]
		s.EnableMemberFeedback()
		x.run(2 * Second)
		snd := &nonNil(s.pipe(0)).out.snd
		l := snd.lim
		var last QualityObservation
		held := 0
		var rates []float64
		for ms := 0; ms < 10000; ms += 5 {
			if ms%1000 == 500 {
				l.mode, l.pr = limProbe, limProbeState{since: x.now, length: probeMin, startSent: snd.elicitEnd, drainedAt: x.now, oldBase: l.baseD}
			}
			x.run(5 * Millisecond)
			for _, o := range s.TakeQualityUpdates() {
				if o.Rate > 0 && o.At >= last.At {
					last = o
				}
			}
			if l.held && l.probing() {
				held++
			}
			if x.now >= last.At.Add(last.ValidFor) {
				t.Fatalf("delay %v: no rate at %v, the last one from %v for %v", delay, x.now, last.At, last.ValidFor)
			}
			rates = append(rates, last.Rate)
			// The limiter takes its rate from when reports arrive, and the
			// peer may hold each of them for its ACK delay. Routing takes two
			// rates closer than this for one service.
			if last.Rate*fullGrowth < rate || last.Rate > rate*fullGrowth {
				t.Fatalf("delay %v: rate %.0f at %v, link %d", delay, last.Rate, last.At, rate)
			}
		}
		// Most of them are exact.
		slices.Sort(rates)
		mid, high := rates[len(rates)/2], rates[len(rates)*19/20]
		t.Logf("delay %v: median %.0f, 95 %% up to %.0f, link %d", delay, mid, high, rate)
		if off := mid/rate - 1; off > 0.02 || off < -0.02 {
			t.Errorf("delay %v: median rate %.0f, link %d", delay, mid, rate)
		}
		if held < 10 {
			t.Fatalf("delay %v: the drains held nothing", delay)
		}
	}
}
