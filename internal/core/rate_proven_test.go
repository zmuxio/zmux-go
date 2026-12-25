package core

import (
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// rateFeeder acknowledges ranges of n bytes on pipe 0, each sent at sent
// and acknowledged at now, delivered over iv: a delivery-rate sample of
// n / iv, in an application-limited bubble.
type rateFeeder struct {
	a   *ackState
	p   *Pipe
	end uint64
	// backlog is the pipe's bytes unacknowledged ahead of each range: a
	// deep buffer's by default
	backlog uint64
	// pause is the time from the last acknowledged range to each range
	pause Duration
}

// ack acknowledges n more bytes sent at sent, now, with a 100 ms delivery
// interval.
func (f *rateFeeder) ack(sent, now Time, n uint64) {
	const iv = 100 * Millisecond
	ol := f.p.out.lanes[0]
	ps := &f.p.out.snd
	f.end += n
	ol.pos, ol.acked, ps.so = f.end, f.end, f.end
	ps.samples = fifo[sample]{}
	ps.samples.push(sample{end: f.end, sent: sent, firstSentAt: sent.Add(-f.pause), delivered: ps.cum,
		deliveredAt: now.Add(-iv), bubble: true, backlog: f.backlog})
	ps.deliveredAt = now.Add(-iv)
	f.a.advanced(f.p, ol, wire.AckEntry{Position: f.end}, now)
}

// On a deep-buffered carrier the pipe stays writable and its ranges are
// application-limited, below the initial 1 MB/s: only the queue-proven rule
// lets R_p converge to the path rate.
func TestRateConvergesOnDeepBuffer(t *testing.T) {
	s := capacitySession()
	f := &rateFeeder{a: newAckState(s), p: s.pipes[0], backlog: 1 << 20}
	e := &f.p.out.snd.re
	f.ack(0, Time(20*Millisecond), 3000) // min_rtt 20 ms, no queue
	if e.measured || e.value() != initialRate {
		t.Fatalf("an unqueued application-limited sample was taken: R_p %v", e.value())
	}
	at := Time(Second)
	for range 20 {
		f.ack(at, at.Add(500*Millisecond), 3000) // queued 480 ms
		at = at.Add(100 * Millisecond)
	}
	if !e.measured || e.value() != 3e4 {
		t.Fatalf("R_p %v (measured %v), want the path's 30 kB/s", e.value(), e.measured)
	}
	if r := f.p.rtt(); r.min != 20*Millisecond {
		t.Fatalf("min_rtt %v", r.min)
	}
}

// Bytes sent before the pipe turned suspect give no RTT sample, but a
// queue-proven rate sample: R_p leaves its old maximum once that ages out
// instead of keeping it for want of samples.
func TestRateLeavesOldMaximumAfterSuspect(t *testing.T) {
	s := capacityMP()
	f := &rateFeeder{a: newAckState(s), p: s.pipes[0], backlog: 1 << 20}
	e := &f.p.out.snd.re
	f.ack(0, Time(20*Millisecond), 3000)
	measuredRate(f.p, 2e6)
	e.samples[0].at = Time(20 * Millisecond)
	a := f.p.mp
	suspectAt := Time(30 * Second)
	a.noSampleAt, a.noSample = suspectAt, true
	srtt := f.p.rtt().smoothed
	at := suspectAt.Add(-5 * Second)
	for range 10 {
		f.ack(at, suspectAt.Add(Second), 3000) // sent before the suspicion, queued
		at = at.Add(100 * Millisecond)
	}
	if got := f.p.rtt().smoothed; got != srtt {
		t.Fatalf("bytes sent before the suspicion gave an RTT sample: %v, was %v", got, srtt)
	}
	if e.value() != 3e4 {
		t.Fatalf("R_p %v after the suspicion, want 30 kB/s, not the old 2 MB/s", e.value())
	}
	// An unqueued range sent before the suspicion still gives nothing.
	n := len(e.samples)
	f.ack(suspectAt.Add(-Second), suspectAt.Add(-Second+20*Millisecond), 30000)
	if len(e.samples) != n {
		t.Fatal("an unqueued range sent before the suspicion gave a rate sample")
	}
}

// A rise of the propagation delay delays a range as much as a queue would:
// a backlog of the pipe that R_p drains well within the delay (none, or a
// few control bytes ahead) does not explain it, so the sample, a few bytes
// over the idle time before them, stays application-limited and cannot pull
// R_p down to the small message's rate.
func TestRateIgnoresSmallBacklogAfterDelayRise(t *testing.T) {
	for _, backlog := range []uint64{0, 36} {
		s := capacitySession()
		f := &rateFeeder{a: newAckState(s), p: s.pipes[0]}
		e := &f.p.out.snd.re
		f.ack(0, Time(50*Millisecond), 3000) // min_rtt 50 ms
		measuredRate(f.p, 2e6)
		f.backlog = backlog
		at := Time(Second)
		for range 20 {
			f.ack(at, at.Add(400*Millisecond), 36) // the path's delay is now 400 ms
			at = at.Add(Second)
		}
		if e.value() != 2e6 {
			t.Fatalf("backlog %d: R_p %v on a slower path, want the measured 2 MB/s", backlog, e.value())
		}
		// The same delay behind a backlog that takes it at R_p is queue-proven.
		f.backlog = 1 << 20
		for range 20 {
			f.ack(at, at.Add(400*Millisecond), 3000)
			at = at.Add(100 * Millisecond)
		}
		if e.value() != 3e4 {
			t.Fatalf("backlog %d: R_p %v behind a backlog, want 30 kB/s", backlog, e.value())
		}
	}
}

// A queue keeps the pipe busy while a range waits in it. A sample over an
// interval more than twice as long tells no more than that the pipe is at
// least as fast: the sender paused, or the peer held its ACK back.
func TestRateNeedsQueueForHalfTheInterval(t *testing.T) {
	for _, s := range []*Session{capacitySession(), capacityMP()} {
		f := &rateFeeder{a: newAckState(s), p: s.pipes[0], backlog: 1 << 20}
		e := &f.p.out.snd.re
		f.ack(0, Time(100*Microsecond), 3000) // min_rtt 100 us
		measuredRate(f.p, 64<<10)
		f.ack(Time(Second), Time(Second+40*Millisecond), 100) // of 100 ms
		if e.value() != 64<<10 {
			t.Fatalf("R_p %v after an ACK held back, want the measured 64 KiB/s", e.value())
		}
		f.pause = Second
		at := Time(2 * Second)
		for range 20 {
			f.ack(at, at.Add(10*Millisecond), 100)
			at = at.Add(Second)
		}
		if e.value() != 64<<10 {
			t.Fatalf("R_p %v after pauses, want the measured 64 KiB/s", e.value())
		}
		f.ack(at, at.Add(10*Millisecond), 1<<20) // 1 MiB over the pause
		if e.value() != 1<<20 {
			t.Fatalf("R_p %v, want what the pipe carried in spite of the pause", e.value())
		}
		f.pause = 0
		for range 20 {
			at = at.Add(Second)
			f.ack(at, at.Add(60*Millisecond), 3000)
		}
		if e.value() != 3e4 {
			t.Fatalf("R_p %v behind a backlog, want 30 kB/s", e.value())
		}
	}
}
