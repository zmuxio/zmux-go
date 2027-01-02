package core

import (
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

func TestSRTTMaxOutPreservesZero(t *testing.T) {
	s := &Session{mp: &multiPath{}}
	if got := s.srttMaxOut(); got != 333*Millisecond {
		t.Fatalf("without a live outbound pipe: srtt %v", got)
	}
	p := &Pipe{out: &outDir{}, mp: &attach{out: OutActive}}
	p.rtt().update(0, 0, 0, 0, false, 0, testLapse)
	s.indexPathRTT(p)
	if got := s.srttMaxOut(); got != 0 {
		t.Fatalf("with a zero RTT sample: srtt %v", got)
	}
}

// The latest round trip and its age on the session clock, from each source: none
// before a sample, the acknowledgement sample of the pipe's estimator, and
// QX_PING on a single pipe without one.
func TestLatestRTTAge(t *testing.T) {
	s := capacitySession()
	p := s.pipes[0]
	if x := snapshotOf(t, s, p.id); x.LatestRTT.Has {
		t.Fatalf("before a sample: %+v", x.LatestRTT)
	}
	// QX_PING on the single pipe.
	s.SetNow(Time(Second))
	s.ping.outstanding, s.ping.maxSent, s.ping.sentAt = 1, 1, s.now
	s.SetNow(s.now.Add(30 * Millisecond))
	if err := s.onPing(&wire.Frame{Kind: wire.KindPing, Response: true, Value: 0}); err != nil {
		t.Fatal(err)
	}
	s.SetNow(s.now.Add(2 * Second))
	check := func(source RTTSource, rtt, age Duration) {
		t.Helper()
		r := snapshotOf(t, s, p.id).LatestRTT
		if got := detailsOf(t, s, p.id).RTTSource; got != source || !r.Has || r.Value != rtt || s.now.Sub(r.At) != age {
			t.Fatalf("source %d, latest %+v at %d", got, r, s.now)
		}
	}
	check(RTTFromPings, 30*Millisecond, 2*Second)
	// An acknowledgement sample takes over.
	a := newAckState(s)
	ol, ps := p.out.lanes[0], &p.out.snd
	ol.pos, ol.acked, ps.so = 100, 100, 100
	ps.samples = fifo[sample]{}
	ps.samples.push(sample{end: 100, sent: s.now.Add(-40 * Millisecond)})
	a.advanced(p, ol, wire.AckEntry{Position: 100}, s.now)
	s.SetNow(s.now.Add(500 * Millisecond))
	check(RTTFromAcks, 40*Millisecond, 500*Millisecond)
}

// Under multipath each attachment reports its own sample; a held pipe's
// keepalive PIPE_PING, once acknowledged, is one.
func TestLatestRTTAgeMultipath(t *testing.T) {
	s, _, p := heldPipes(t)
	hold(t, s, p, true)
	if x := snapshotOf(t, s, p.id); x.LatestRTT.Has {
		t.Fatalf("seeded estimator reports a sample: %+v", x.LatestRTT)
	}
	pollAll(t, s, p)
	p.mp.needPing, p.mp.pingSince = true, s.now
	sent := s.now
	if kinds, _ := pollAll(t, s, p); len(kinds) == 0 {
		t.Fatal("the held pipe sent no PIPE_PING")
	}
	s.SetNow(s.now.Add(20 * Millisecond))
	ackAll(t, s, p, p)
	if !p.rtt().has || p.rtt().latestAt != s.now {
		t.Fatalf("the keepalive PIPE_PING gave no sample (sent %d, at %d)", sent, p.rtt().latestAt)
	}
	s.SetNow(s.now.Add(Second))
	if r := snapshotOf(t, s, p.id).LatestRTT; r.Value != 20*Millisecond || s.now.Sub(r.At) != Second {
		t.Fatalf("held pipe: latest %+v at %d", r, s.now)
	}
}
