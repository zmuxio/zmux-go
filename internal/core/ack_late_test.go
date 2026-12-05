package core

import (
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// An entry whose ACK Delay is above the peer's maximum gives an RTT sample
// on a pipe that never had one and on a pipe without one for 1 s, and no
// other: a peer whose acknowledgements are always late must
// not leave the pipe, and the window auto-tuning it feeds, without an RTT.
func TestLateAckSamplesOnlyStalePipes(t *testing.T) {
	s := capacitySession()
	a := newAckState(s)
	p := s.pipes[0]
	ol := p.out.lanes[0]
	ps := &p.out.snd
	var end uint64
	ack := func(sent, now Time, delay Duration) {
		t.Helper()
		start := end
		end += 100
		ol.pos, ol.acked, ps.so = end, end, end
		ol.segs = []sendSeg{{pos: start, end: end, so: start}}
		ps.samples = []sample{{end: end, sent: sent, firstSentAt: sent, deliveredAt: sent}}
		a.advanced(p, ol, wire.AckEntry{Position: end, Delay: uint64(delay / Microsecond)}, now)
	}
	late := 2 * a.peerDelay

	first := Time(200 * Millisecond)
	ack(Time(100*Millisecond), first, late)
	if p.rtt().latestAt != first || !p.rtt().has || !s.tn.loopMin.has {
		t.Fatalf("first late entry gave no sample: rttAt %d, has %v, tune %v", p.rtt().latestAt, p.rtt().has, s.tn.loopMin.has)
	}

	soon := first.Add(500 * Millisecond)
	ack(first, soon, late)
	if p.rtt().latestAt != first {
		t.Fatalf("late entry within 1 s of a sample was sampled at %d", p.rtt().latestAt)
	}

	stale := first.Add(Second)
	ack(soon, stale, late)
	if p.rtt().latestAt != stale {
		t.Fatalf("late entry 1 s after the last sample was not sampled: %d", p.rtt().latestAt)
	}
}

// When multipath starts, pipe 0 moves to the attachment's estimator,
// which has no sample yet: the late-entry rule waits for its first sample,
// a single-pipe sample just before not counting.
func TestLateAckAfterMultipathStarts(t *testing.T) {
	s := capacitySession()
	a := newAckState(s)
	p := s.pipes[0]
	ol := p.out.lanes[0]
	ps := &p.out.snd
	var end uint64
	ack := func(sent, now Time, delay Duration) {
		t.Helper()
		start := end
		end += 100
		ol.pos, ol.acked, ps.so = end, end, end
		ol.segs = []sendSeg{{pos: start, end: end, so: start}}
		ps.samples = []sample{{end: end, sent: sent, firstSentAt: sent, deliveredAt: sent}}
		a.advanced(p, ol, wire.AckEntry{Position: end, Delay: uint64(delay / Microsecond)}, now)
	}
	first := Time(200 * Millisecond)
	ack(Time(100*Millisecond), first, 0)
	if p.rtt().latestAt != first {
		t.Fatalf("single-pipe sample at %d", p.rtt().latestAt)
	}
	s.mp = &multiPath{}
	p.mp = &attach{out: OutActive, in: InOpen, probOpt: -1, weight: 1, rtt: s.initialRTT(p.id)}
	if p.rtt().latestAt != 0 || p.rtt().latest != 0 {
		t.Fatal("the attachment's estimator starts with a sample")
	}
	soon := first.Add(100 * Millisecond)
	ack(first, soon, 2*a.peerDelay)
	if p.rtt().latestAt != soon {
		t.Fatalf("a late entry before the attachment's first sample was not sampled: %d", p.rtt().latestAt)
	}
	ack(soon, soon.Add(100*Millisecond), 2*a.peerDelay)
	if p.rtt().latestAt != soon {
		t.Fatal("a late entry within 1 s of the attachment's sample was sampled")
	}
}

func TestAckRTTEvidenceValidity(t *testing.T) {
	for _, tc := range []struct {
		name             string
		current, minimum Duration
	}{
		{"default", 30 * Second, 300 * Second},
		{"configured", 2 * Second, 4 * Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig()
			if tc.name == "configured" {
				cfg.RTTEvidenceValidity = tc.current
				cfg.MinRTTEvidenceValidity = tc.minimum
			}
			s, p := probeSession(cfg)
			s.EnableMemberFeedback()
			a := newAckState(s)
			ol, ps := p.out.lanes[0], &p.out.snd
			ol.pos, ol.acked, ps.so = 100, 100, 100
			ol.segs = []sendSeg{{end: 100}}
			sampled := Time(2 * Second)
			ps.samples = []sample{{end: 100, sent: sampled.Add(-Millisecond)}}
			s.SetNow(sampled)
			a.advanced(p, ol, wire.AckEntry{Position: 100}, sampled)
			got := s.DirectionQuality(p.id)
			if got.RTT == 0 || got.Minimum == 0 ||
				got.RTTExpiry != sampled.Add(tc.current) || got.MinimumExpiry != sampled.Add(tc.minimum) {
				t.Fatalf("RTT evidence: %+v", got)
			}
		})
	}
}
