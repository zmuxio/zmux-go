package core

import (
	"cmp"
	"math"
	"slices"
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// windowRig drives one outbound pipe of a multipath session with path
// quality and peer reports through sends and acknowledgements on a fake
// clock, collecting the delivery windows it publishes.
type windowRig struct {
	t       *testing.T
	s       *Session
	a       *ackState
	p       *Pipe
	ol      *outLane
	ps      *pipeSend
	windows []MeasuredDelivery
}

func newWindowRig(t *testing.T) *windowRig {
	t.Helper()
	s := capacityMP()
	p := s.pipes[0]
	s.enablePathQuality(p)
	s.feat.PeerQuality = true
	s.ack = newAckState(s)
	p.out.lanes[0].info.LowWater = true // unpaced: a window may prove a backlog
	return &windowRig{t: t, s: s, a: s.ack, p: p, ol: p.out.lanes[0], ps: &p.out.snd}
}

func (r *windowRig) send(at Time) { r.sendLimited(at, 0) }

// sendLimited sends a batch of flowBatch bytes of stream data with the given limits.
func (r *windowRig) sendLimited(at Time, limits deliveryLimits) {
	const n = flowBatch
	r.s.SetNow(at)
	ps := r.ps
	if ps.samples.n == 0 {
		ps.delivery.discard() // as onSent does for an idle pipe
	}
	ps.samples.push(sample{end: ps.so + n, lead: n, sent: at, delivered: ps.cum, deliveredAt: at, firstSentAt: at, limits: limits, stream: true})
	ps.so += n
	ps.elicitEnd = ps.so
	r.ol.pos = ps.so
}

// ack acknowledges through pos, arriving at with the given ACK Delay;
// peer is the ACK Time in the peer's clock (µs), 0: untimed.
func (r *windowRig) ack(pos uint64, at Time, delay Duration, peer uint64) {
	r.s.SetNow(at)
	r.a.ackTime, r.a.timed = peer, peer != 0
	r.ol.acked = pos
	r.a.advanced(r.p, r.ol, wire.AckEntry{Position: pos, Delay: uint64(delay / Microsecond)}, at)
	if d := r.p.mp.quality.measured.Delivery; d.Interval > 0 && (len(r.windows) == 0 || r.windows[len(r.windows)-1] != d) {
		r.windows = append(r.windows, d)
	}
}

// report takes the span the next PIPE_QUALITY carries, as a written report
// does.
func (r *windowRig) report() (MeasuredDelivery, bool) {
	q := r.ps.qualityReport()
	if q == nil {
		return MeasuredDelivery{}, false
	}
	v := *q
	r.ps.qualityReported()
	return v, true
}

// transmit is the time n bytes take at flowRate.
func transmit(n uint64) Duration { return Duration(float64(n) / flowRate * 1e9) }

func ceilTo(t Time, g Duration) Time {
	if g <= 0 {
		return t
	}
	return Time((int64(t) + g - 1) / g * g)
}

// The flows run at 768 KiB/s, acknowledged every 16 KiB.
const flowRate, flowBatch = 768 << 10, 16 << 10

// within reports whether bytes over d is within flowRate x (1 ± slack/d).
func within(bytes uint64, d, slack Duration) bool {
	got := float64(bytes) * 1e9 / float64(d)
	return math.Abs(got/flowRate-1) <= float64(slack)/float64(d)+1e-9
}

// bulkEvent is a send or an acknowledgement of the constant-rate flow.
type bulkEvent struct {
	at    Time
	ack   bool
	pos   uint64
	delay Duration
	peer  uint64
}

// constantFlow builds a flow at flowRate acknowledged every flowBatch,
// 50 ms apart: sends at the rate, each acknowledgement's arrival shaped by
// arrive from its true receipt at the peer.
func constantFlow(length Duration, arrive func(k int, receipt Time) (Time, Duration, uint64)) []bulkEvent {
	return roundTripFlow(length, 50*Millisecond, arrive)
}

// roundTripFlow is constantFlow with sends and receipts rtt apart.
func roundTripFlow(length, rtt Duration, arrive func(k int, receipt Time) (Time, Duration, uint64)) []bulkEvent {
	var events []bulkEvent
	start := Time(Second)
	step := transmit(flowBatch)
	for k := 0; Duration(k)*step < length; k++ {
		sent := start.Add(Duration(k) * step)
		events = append(events, bulkEvent{at: sent, pos: uint64(k+1) * flowBatch})
		at, delay, peer := arrive(k, sent.Add(rtt))
		events = append(events, bulkEvent{at: at, ack: true, pos: uint64(k+1) * flowBatch, delay: delay, peer: peer})
	}
	sortEvents(events)
	return events
}

// sortEvents orders events by time, an acknowledgement before a send at
// the same time.
func sortEvents(events []bulkEvent) {
	slices.SortStableFunc(events, func(a, b bulkEvent) int {
		if c := cmp.Compare(a.at, b.at); c != 0 {
			return c
		}
		if a.ack == b.ack {
			return 0
		}
		if a.ack {
			return -1
		}
		return 1
	})
}

// run plays the events, takes a report each second, and returns the
// reports.
func (r *windowRig) run(events []bulkEvent) []MeasuredDelivery {
	return r.runReporting(events, Second, nil)
}

// runReporting plays the events, takes a report every spacing from 2 s,
// and returns the reports; before, if set, runs ahead of each event.
func (r *windowRig) runReporting(events []bulkEvent, spacing Duration, before func(bulkEvent)) []MeasuredDelivery {
	var reports []MeasuredDelivery
	next := Time(2 * Second)
	acked := uint64(0)
	for _, e := range events {
		if e.at >= next {
			if q, ok := r.report(); ok {
				reports = append(reports, q)
			}
			next = next.Add(spacing)
		}
		if before != nil {
			before(e)
		}
		if !e.ack {
			r.send(e.at)
			continue
		}
		if e.pos > acked {
			acked = e.pos
			r.ack(e.pos, e.at, e.delay, e.peer)
		}
	}
	return reports
}

// A flow at a constant rate, acknowledged every 16 KiB, read on a clock of
// granularity g: every window and every report is the rate within
// 2g over its duration, and the reports cover about a second each.
func TestDeliveryWindowCoarseClock(t *testing.T) {
	for _, g := range []Duration{Millisecond, 5 * Millisecond, 10 * Millisecond} {
		r := newWindowRig(t)
		events := constantFlow(5*Second, func(_ int, receipt Time) (Time, Duration, uint64) {
			return ceilTo(receipt, g), 0, 0
		})
		reports := r.run(events)
		if len(r.windows) < 20 {
			t.Fatalf("g %v: %d windows", g, len(r.windows))
		}
		for _, w := range r.windows {
			d := w.Interval
			if d < r.a.peerDelay || d > deliveryWindowTarget || !within(w.Bytes, d, 2*g) || w.BytesPerSecond != float64(w.Bytes)*1e9/float64(d) {
				t.Fatalf("g %v: window %+v (%v) outside the rate x (1 ± 2g/W)", g, w, d)
			}
		}
		if len(reports) < 3 {
			t.Fatalf("g %v: %d reports", g, len(reports))
		}
		for _, q := range reports[1:] {
			d := q.Interval
			if d < 900*Millisecond || d > deliveryWindowTarget || !within(q.Bytes, d, 2*g) {
				t.Fatalf("g %v: report %+v (%v) outside the rate x (1 ± 2g/W)", g, q, d)
			}
		}
	}
}

// Acknowledgements arriving in clusters (four at once, as after ACK
// compression or receive offload) move a window's ends by at most the
// cluster's spread: every window stays within that bound.
func TestDeliveryWindowAckClusters(t *testing.T) {
	const cluster = 4
	spread := transmit((cluster - 1) * flowBatch)
	r := newWindowRig(t)
	var last Time
	events := constantFlow(5*Second, func(k int, receipt Time) (Time, Duration, uint64) {
		if k%cluster == 0 {
			last = receipt.Add(spread)
		}
		return last, 0, 0
	})
	reports := r.run(events)
	if len(r.windows) < 10 || len(reports) < 3 {
		t.Fatalf("%d windows, %d reports", len(r.windows), len(reports))
	}
	for _, w := range r.windows {
		if d := w.Interval; !within(w.Bytes, d, 2*spread) {
			t.Fatalf("window %+v (%v) outside the rate x (1 ± 2 x %v/W)", w, d, spread)
		}
	}
	for _, q := range reports {
		if d := q.Interval; !within(q.Bytes, d, 2*spread) {
			t.Fatalf("report %+v (%v) outside the cluster bound", q, d)
		}
	}
}

// The peer holds each acknowledgement up to its maximum ACK delay and
// reports the delay: the windows remove it. With ACK Time, the peer's
// clock also removes the acknowledgements' return-trip jitter.
func TestDeliveryWindowAckDelay(t *testing.T) {
	jitter := func(k int, limit Duration) Duration { return Duration(k*7919%23) * limit / 23 }
	for _, timed := range []bool{false, true} {
		r := newWindowRig(t)
		events := constantFlow(5*Second, func(k int, receipt Time) (Time, Duration, uint64) {
			delay := jitter(k, r.a.peerDelay)
			if !timed {
				return receipt.Add(delay), delay, 0
			}
			// The return trip varies by up to 20 ms; the peer's clock
			// is 3 s ahead of ours.
			return receipt.Add(delay + jitter(k+5, 20*Millisecond)), delay, uint64(receipt.Add(delay+3*Second) / Time(Microsecond))
		})
		r.run(events)
		if len(r.windows) < 20 {
			t.Fatalf("timed %v: %d windows", timed, len(r.windows))
		}
		for i, w := range r.windows {
			// Only the ACK Delay's microsecond truncation remains.
			if d := w.Interval; !within(w.Bytes, d, 2*Microsecond) {
				t.Fatalf("timed %v: window %+v (%v) not the rate", timed, w, d)
			}
			// The peer's clock times the window; the local clock places
			// it, each window starting where the previous one ended.
			if i > 0 && w.Start != r.windows[i-1].End {
				t.Fatalf("timed %v: window %+v does not start at %v", timed, w, r.windows[i-1].End)
			}
		}
	}
	// Without the correction the same acknowledgements are off by the
	// delays.
	r := newWindowRig(t)
	events := constantFlow(5*Second, func(k int, receipt Time) (Time, Duration, uint64) {
		return receipt.Add(jitter(k, r.a.peerDelay)), 0, 0
	})
	r.run(events)
	off := false
	for _, w := range r.windows {
		off = off || !within(w.Bytes, w.Interval, 2*Microsecond)
	}
	if !off {
		t.Fatal("uncorrected ACK delays left every window exact")
	}
}

// After an idle pipe resumes, the first window starts after the pause; a
// burst shorter than the minimum window is no evidence.
func TestDeliveryWindowIdleGap(t *testing.T) {
	r := newWindowRig(t)
	at := func(receipt Time) (Time, Duration, uint64) { return receipt, 0, 0 }
	first := constantFlow(Second, func(_ int, receipt Time) (Time, Duration, uint64) { return at(receipt) })
	r.run(first)
	published := len(r.windows)
	if published == 0 {
		t.Fatal("no window before the pause")
	}
	// A burst of three batches acknowledged within 10 ms, after a pause.
	resume := Time(5 * Second)
	pos := r.ps.cum
	for i := range 3 {
		r.send(resume.Add(Duration(i) * Millisecond))
	}
	for i := range 3 {
		r.ack(pos+uint64(i+1)*flowBatch, resume.Add(50*Millisecond+Duration(i)*5*Millisecond), 0, 0)
	}
	if len(r.windows) != published {
		t.Fatalf("a burst after the pause published %+v", r.windows[published:])
	}
	if q := r.ps.qualityReport(); q != nil && q.End > Time(3*Second) {
		t.Fatalf("a burst after the pause was reported: %+v", q)
	}
	// A second flow after another pause: its first window starts after it.
	second := Time(8 * Second)
	pos = r.ps.cum
	step := transmit(flowBatch)
	var events []bulkEvent
	for k := range 100 {
		sent := second.Add(Duration(k) * step)
		events = append(events, bulkEvent{at: sent}, bulkEvent{at: sent.Add(50 * Millisecond), ack: true, pos: pos + uint64(k+1)*flowBatch})
	}
	sortEvents(events)
	for _, e := range events {
		if e.ack {
			r.ack(e.pos, e.at, 0, 0)
		} else {
			r.send(e.at)
		}
	}
	if len(r.windows) == published {
		t.Fatal("no window after the second resumption")
	}
	if w := r.windows[published]; w.Start < second || !within(w.Bytes, w.Interval, Microsecond) {
		t.Fatalf("first window after the pause %+v spans it or is not the rate", w)
	}
}

// A window is Backlogged only when no batch it acknowledges was sent in an
// application-limited bubble or on an unproven share; a bubble sent after
// the window closed does not reach back into it.
func TestDeliveryWindowLoad(t *testing.T) {
	cases := []struct {
		name   string
		limits deliveryLimits
		want   LoadEvidence
	}{
		{"backlogged", 0, LoadBacklogged},
		{"bubble", limitBubble, LoadApplicationLimited},
		{"restricted", limitRestricted, LoadUnknown},
	}
	for _, tc := range cases {
		r := newWindowRig(t)
		step := transmit(flowBatch)
		var events []bulkEvent
		for k := range 40 {
			sent := Time(Second).Add(Duration(k) * step)
			events = append(events, bulkEvent{at: sent, pos: uint64(k+1) * flowBatch},
				bulkEvent{at: sent.Add(50 * Millisecond), ack: true, pos: uint64(k+1) * flowBatch})
		}
		sortEvents(events)
		// The tenth batch carries the limit: the window acknowledging it
		// takes it, earlier ones do not.
		limitedEnd := uint64(10) * flowBatch
		acked := uint64(0)
		for _, e := range events {
			if !e.ack {
				var limits deliveryLimits
				if e.pos == limitedEnd {
					limits = tc.limits
				}
				r.sendLimited(e.at, limits)
				continue
			}
			if e.pos > acked {
				acked = e.pos
				r.ack(e.pos, e.at, 0, 0)
			}
		}
		if len(r.windows) < 4 {
			t.Fatalf("%s: %d windows", tc.name, len(r.windows))
		}
		end := uint64(flowBatch) // the first window opens at the first advance
		for _, w := range r.windows {
			first, last := end, end+w.Bytes
			end = last
			want := LoadBacklogged
			if first < limitedEnd && limitedEnd <= last {
				want = tc.want
			}
			if w.Load != want {
				t.Fatalf("%s: window over (%d, %d] load %v, want %v", tc.name, first, last, w.Load, want)
			}
		}
	}
}

// A window that ends with bytes that asked for no acknowledgement holds the
// time the pipe ran dry before them: it proves no backlog.
func TestDeliveryWindowPastTheData(t *testing.T) {
	r := newWindowRig(t)
	for _, e := range constantFlow(2*Second, func(_ int, receipt Time) (Time, Duration, uint64) { return receipt, 0, 0 }) {
		if e.ack {
			r.ack(e.pos, e.at, 0, 0)
		} else {
			r.send(e.at)
		}
	}
	n := len(r.windows)
	if n == 0 || r.windows[n-1].Load != LoadBacklogged {
		t.Fatalf("no backlogged window: %+v", r.windows)
	}
	now := r.s.now
	for range 2 {
		r.send(now)
	}
	r.ack(r.ps.so-flowBatch, now.Add(50*Millisecond), 0, 0)
	n = len(r.windows)
	r.ps.so += 20
	r.ol.pos = r.ps.so
	r.ack(r.ps.so, now.Add(2*Second), 0, 0)
	if len(r.windows) != n+1 || r.windows[n].Load == LoadBacklogged {
		t.Fatalf("window past the data: %+v", r.windows[n:])
	}
}

// A window open when the pipe turns suspect is discarded, also when the
// advance that recovers the pipe would close it, no window is published
// while the pipe is suspect, also while acknowledgements still trickle in,
// and the first window after the recovery is published.
func TestDeliveryWindowStall(t *testing.T) {
	t.Run("silent", func(t *testing.T) { testDeliveryWindowStall(t, false) })
	t.Run("trickle", func(t *testing.T) { testDeliveryWindowStall(t, true) })
}

func testDeliveryWindowStall(t *testing.T, trickle bool) {
	t.Helper()
	r := newWindowRig(t)
	p := r.p
	const (
		stallAt   = Time(2 * Second)
		recoverAt = Time(2500 * Millisecond)
	)
	var events []bulkEvent
	k := 0
	for _, e := range constantFlow(5*Second, func(_ int, receipt Time) (Time, Duration, uint64) { return receipt, 0, 0 }) {
		if e.ack && e.at >= stallAt && e.at < recoverAt {
			// Without trickle no acknowledgement arrives during the stall;
			// with it every fourth does, slowly advancing the pipe.
			if k++; !trickle || k%4 != 0 {
				continue
			}
		}
		events = append(events, e)
	}
	var suspect, recovered, firstAfter Time
	r.runReporting(events, Second, func(e bulkEvent) {
		switch {
		case suspect == 0 && e.at >= stallAt:
			suspect = e.at
			r.s.makeSuspect(p)
			// The lane stays stalled: advances do not recover the pipe.
			r.ol.notWritable = true
		case suspect != 0 && recovered == 0 && e.ack && e.at >= recoverAt:
			r.ol.notWritable = false
			recovered = e.at // this advance recovers the pipe
		case recovered != 0 && firstAfter == 0 && e.ack:
			firstAfter = e.at
		}
	})
	if p.mp.out != OutActive || firstAfter == 0 {
		t.Fatalf("trickle %v: the stall did not end: %v", trickle, p.mp.out)
	}
	published := false
	for _, w := range r.windows {
		if w.Start < recovered && w.End > suspect {
			t.Fatalf("trickle %v: window %+v overlaps the stall [%v, %v]", trickle, w, suspect, recovered)
		}
		published = published || w.Start == firstAfter
	}
	if !published {
		t.Fatalf("trickle %v: no window opened at the first advance after the recovery (%v) among %d windows", trickle, firstAfter, len(r.windows))
	}
}

// A window opened between round ends waits for a whole round trip: with a
// 300 ms round trip, a window reopened mid-round after a withdrawal is no
// shorter than the round trip.
func TestDeliveryWindowWholeRound(t *testing.T) {
	const rtt = 300 * Millisecond
	r := newWindowRig(t)
	events := roundTripFlow(5*Second, rtt, func(_ int, receipt Time) (Time, Duration, uint64) { return receipt, 0, 0 })
	withdrawn := false
	r.runReporting(events, Second, func(e bulkEvent) {
		if !withdrawn && e.ack && e.at >= Time(3100*Millisecond) {
			withdrawn = true
			r.ps.delivery.discard()
		}
	})
	if len(r.windows) < 8 {
		t.Fatalf("%d windows", len(r.windows))
	}
	for _, w := range r.windows {
		if w.Interval < rtt-transmit(flowBatch) {
			t.Fatalf("window %+v shorter than the round trip %v", w, rtt)
		}
	}
}

// Reports further apart than a second: each report is the newest span of
// at most 1 s, spans never overlap, and a span completed while an earlier
// one waits replaces it.
func TestDeliveryWindowReportSpacing(t *testing.T) {
	r := newWindowRig(t)
	events := constantFlow(9*Second, func(_ int, receipt Time) (Time, Duration, uint64) { return receipt, 0, 0 })
	const spacing = 1300 * Millisecond
	reports := r.runReporting(events, spacing, nil)
	if len(reports) < 5 {
		t.Fatalf("%d reports", len(reports))
	}
	var covered Duration
	for i, q := range reports {
		taken := Time(2 * Second).Add(Duration(i) * spacing)
		if q.Interval > deliveryWindowTarget || !within(q.Bytes, q.Interval, Microsecond) {
			t.Fatalf("report %d %+v exceeds the bound or is not the rate", i, q)
		}
		// The span ends within a second and a window of the report.
		if q.End < taken.Add(-deliveryWindowTarget-100*Millisecond) {
			t.Fatalf("report %d at %v carries a stale span %+v", i, taken, q)
		}
		if i > 0 && q.Start < reports[i-1].End {
			t.Fatalf("report %d %+v overlaps the previous one", i, q)
		}
		covered += q.Interval
	}
	t.Logf("%d reports cover %v of %v", len(reports), covered, Duration(len(reports))*spacing)
}

// Where the cumulative point advances less than once a second, as on a slow
// carrier acknowledged in large units, each window closes at the next
// advance and a report carries it whole; none is dropped for its length.
func TestDeliveryWindowSparseAdvances(t *testing.T) {
	for _, rtt := range []Duration{50 * Millisecond, 3 * Second} {
		const gap = 1333 * Millisecond
		r := newWindowRig(t)
		events := roundTripFlow(20*Second, rtt, func(_ int, receipt Time) (Time, Duration, uint64) {
			return ceilTo(receipt, gap), 0, 0
		})
		// One acknowledgement per gap: the last of those arriving together.
		last := make(map[Time]uint64)
		for _, e := range events {
			if e.ack {
				last[e.at] = max(last[e.at], e.pos)
			}
		}
		events = slices.DeleteFunc(events, func(e bulkEvent) bool { return e.ack && e.pos != last[e.at] })
		reports := r.run(events)
		var covered Duration
		for _, w := range r.windows {
			if w.End > Time(20*Second) {
				break // the flow ended within it
			}
			if w.Interval < gap || !within(w.Bytes, w.Interval, 2*transmit(flowBatch)) {
				t.Fatalf("rtt %v: window %+v", rtt, w)
			}
			covered += w.Interval
		}
		if covered < 14*Second || len(reports) < 5 {
			t.Fatalf("rtt %v: %d windows cover %v, %d reports", rtt, len(r.windows), covered, len(reports))
		}
	}
}
