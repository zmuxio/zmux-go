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
	p.rtt().update(0, 0, 0, 0, false)
	s.indexPathRTT(p)
	if got := s.srttMaxOut(); got != 0 {
		t.Fatalf("with a zero RTT sample: srtt %v", got)
	}
}

// LatestRTT and its age on the session clock, from each source: none
// before a sample, the acknowledgement sample of the pipe's estimator, and
// QX_PING on a single pipe without one.
func TestPipeInfoSinceLastRTT(t *testing.T) {
	s := capacitySession()
	p := s.pipes[0]
	if pi, _ := s.PipeInfo(p.id); pi.LatestRTT != 0 || pi.SinceLastRTT != 0 {
		t.Fatalf("before a sample: latest %v, age %v", pi.LatestRTT, pi.SinceLastRTT)
	}
	// QX_PING on the single pipe.
	s.SetNow(Time(Second))
	s.ping.outstanding, s.ping.maxSent, s.ping.sentAt = 1, 1, s.now
	s.SetNow(s.now.Add(30 * Millisecond))
	if err := s.onPing(&wire.Frame{Kind: wire.KindPing, Response: true, Value: 0}); err != nil {
		t.Fatal(err)
	}
	s.SetNow(s.now.Add(2 * Second))
	pi, _ := s.PipeInfo(p.id)
	if pi.RTTSource != "ping" || pi.LatestRTT != 30*Millisecond || pi.SinceLastRTT != 2*Second {
		t.Fatalf("ping: source %q, latest %v, age %v", pi.RTTSource, pi.LatestRTT, pi.SinceLastRTT)
	}
	// An acknowledgement sample takes over.
	a := newAckState(s)
	ol, ps := p.out.lanes[0], &p.out.snd
	ol.pos, ol.acked, ps.so = 100, 100, 100
	ps.samples = fifo[sample]{}
	ps.samples.push(sample{end: 100, sent: s.now.Add(-40 * Millisecond)})
	a.advanced(p, ol, wire.AckEntry{Position: 100}, s.now)
	s.SetNow(s.now.Add(500 * Millisecond))
	pi, _ = s.PipeInfo(p.id)
	if pi.RTTSource != "ack" || pi.LatestRTT != 40*Millisecond || pi.SinceLastRTT != 500*Millisecond {
		t.Fatalf("ack: source %q, latest %v, age %v", pi.RTTSource, pi.LatestRTT, pi.SinceLastRTT)
	}
}

// Under multipath each attachment reports its own sample; a held pipe's
// keepalive PIPE_PING, once acknowledged, is one.
func TestPipeInfoSinceLastRTTMultipath(t *testing.T) {
	s, _, p := heldPipes(t)
	hold(t, s, p, true)
	if pi, _ := s.PipeInfo(p.id); pi.LatestRTT != 0 || pi.SinceLastRTT != 0 {
		t.Fatalf("seeded estimator reports a sample: latest %v, age %v", pi.LatestRTT, pi.SinceLastRTT)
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
	pi, _ := s.PipeInfo(p.id)
	if pi.LatestRTT != 20*Millisecond || pi.SinceLastRTT != Second {
		t.Fatalf("held pipe: latest %v, age %v", pi.LatestRTT, pi.SinceLastRTT)
	}
}
