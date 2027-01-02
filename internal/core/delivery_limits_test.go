package core

import (
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// limitsRig sends batches through onSent on a single pipe and reads the
// limits its samples record.
type limitsRig struct {
	s  *Session
	a  *ackState
	p  *Pipe
	ol *outLane
	ps *pipeSend
}

func newLimitsRig() *limitsRig {
	s := capacitySession()
	a := newAckState(s)
	s.ack = a
	p := s.pipes[0]
	return &limitsRig{s: s, a: a, p: p, ol: p.out.lanes[0], ps: &p.out.snd}
}

func (r *limitsRig) send(n uint64, restricted bool) {
	start := r.ol.pos
	r.ol.pos += n
	w := recWriter{anyElic: true, framing: FramingRecords}
	w.deliveryRestricted, w.newData = restricted, n > 0
	r.a.onSent(r.p, r.ol, start, &w, r.s.now, 0)
}

func (r *limitsRig) ack(pos uint64) {
	r.ol.acked = pos
	r.a.advanced(r.p, r.ol, wire.AckEntry{Position: pos}, r.s.now)
}

// last is the newest sample's limits.
func (r *limitsRig) last() deliveryLimits {
	return r.ps.samples.at(r.ps.samples.n - 1).limits
}

// The limits a batch records when it is sent: none for a new pipe's start
// on a drained pipe, a bubble while an
// observed application-limited moment is in flight and no longer once the
// acknowledgements reach it, and a credit block's while its bytes are.
func TestDeliveryLimitsOnSend(t *testing.T) {
	r := newLimitsRig()
	r.send(100, false)
	if x := r.ps.samples.at(0); !x.drained || x.limits != 0 {
		t.Fatalf("new pipe: drained %v limits %b, want drained and no limits", x.drained, x.limits)
	}
	r.s.rateMoment(r.p) // nothing waits: an application-limited moment at 100
	r.send(100, false)
	if got := r.last(); got != limitBubble {
		t.Fatalf("in the bubble: limits %b", got)
	}
	r.ack(100) // the acknowledgements reach the moment's position
	r.send(100, false)
	if got := r.last(); got != 0 {
		t.Fatalf("past the bubble: limits %b", got)
	}
	// Data waits for connection credit when the write opportunity ends.
	r.s.unsent = 1
	r.s.conn.sendMax = 0
	r.s.rateMoment(r.p)
	r.send(100, false)
	if got := r.last(); got != limitCredit {
		t.Fatalf("behind a credit block: limits %b", got)
	}
	r.send(100, true)
	if got := r.last(); got != limitCredit|limitRestricted {
		t.Fatalf("restricted behind a credit block: limits %b", got)
	}
}

// A batch absorbed into the newest sample, past ackKeepMany samples or when
// the sample space cannot grow, keeps its limits.
func TestDeliveryLimitsSurviveAbsorption(t *testing.T) {
	r := newLimitsRig()
	for range ackKeepMany - 1 {
		r.send(10, false)
	}
	r.send(10, true)
	r.send(10, false) // absorbed into the restricted one
	if n := r.ps.samples.n; n != ackKeepMany || r.last() != limitRestricted {
		t.Fatalf("%d samples, newest limits %b", n, r.last())
	}
	// An advance into the absorbed batch alone still takes its limits.
	r.s.openDelivery(r.p, r.s.now, r.s.now, 0, false, true, false)
	r.ack(r.ps.so - 15)
	if w := &r.ps.delivery; !w.open || w.limits != limitRestricted {
		t.Fatalf("part of an absorbed batch: window open %v limits %b", w.open, w.limits)
	}

	r = newLimitsRig()
	r.s.cfg.Budget = NewBudget(1 << 20)
	r.send(10, false)
	r.send(10, false) // the sample space has its first page
	var held uint64
	for c := uint64(1 << 20); c > 0; c /= 2 {
		for r.s.fundObservation(c) {
			held += c
		}
	}
	// Until the space would grow: the batch merges into the newest sample.
	for i := 0; i < ackKeepMany && !r.ps.samples.at(r.ps.samples.n-1).coarse; i++ {
		r.send(10, false)
	}
	r.send(10, true)
	x := r.ps.samples.at(r.ps.samples.n - 1)
	if !x.coarse || !x.limits.has(limitRestricted) {
		t.Fatalf("coarse merge: coarse %v limits %b", x.coarse, x.limits)
	}
	r.s.refundObservation(held)
}

func (l deliveryLimits) has(x deliveryLimits) bool { return l&x != 0 }

// An advance that reaches a coarse batch, wholly or in part, discards the
// open window even when it also acknowledges later batches; one that
// acknowledges part of a batch takes that batch's limits into the window.
func TestDeliveryLimitsOnAdvance(t *testing.T) {
	r := newLimitsRig()
	ps := r.ps
	push := func(end, lead uint64, limits deliveryLimits, coarse bool) {
		ps.samples.push(sample{end: end, lead: lead, limits: limits, coarse: coarse})
		ps.so, r.ol.pos = end, end
	}
	open := func() {
		r.s.openDelivery(r.p, r.s.now, r.s.now, 0, false, true, false)
	}
	push(100, 100, 0, false)
	push(200, 100, limitRestricted, true)
	push(300, 100, 0, false)
	r.ack(100)
	open()
	r.ack(300)
	if ps.delivery.open && ps.delivery.cum != 300 {
		t.Fatal("an advance over a coarse batch kept the window")
	}

	r = newLimitsRig()
	ps = r.ps
	push(100, 100, 0, false)
	push(200, 100, limitBubble, false)
	r.ack(10)
	open()
	r.ack(150) // all of the first batch, part of the second
	if !ps.delivery.open || ps.delivery.limits != limitBubble {
		t.Fatalf("window open %v limits %b, want the partly acknowledged batch's", ps.delivery.open, ps.delivery.limits)
	}

	// Part of a coarse batch is as much as all of it.
	r = newLimitsRig()
	ps = r.ps
	push(100, 100, 0, false)
	push(200, 100, 0, true)
	r.ack(10)
	open()
	r.ack(150)
	if ps.delivery.open && ps.delivery.cum != 150 {
		t.Fatal("an advance into a coarse batch kept the window")
	}
}

// A window that acknowledges no stream data proves no backlog, however
// unlimited its batches: an acknowledgement or control record after the
// transfer is not the pipe's capacity.
func TestDeliveryLoadNeedsStream(t *testing.T) {
	r := newLimitsRig()
	start := r.ol.pos
	r.ol.pos += 20
	r.a.onSent(r.p, r.ol, start, &recWriter{anyElic: true, framing: FramingRecords}, r.s.now, 0)
	load := func() LoadEvidence {
		r.s.openDelivery(r.p, r.s.now, r.s.now, 0, false, true, false)
		r.ack(r.ps.so)
		return r.s.deliveryLoad(r.ps.delivery.limits, r.ps.delivery.carried)
	}
	if got := load(); got == LoadBacklogged {
		t.Fatal("a window without stream data was backlogged")
	}
	r.send(100, false)
	if got := load(); got != LoadBacklogged {
		t.Fatalf("stream data without limits: %v", got)
	}
}

// What limited a window does not depend on how the pipe is paced: a paced
// pipe without data waits for the application, and only one that the limiter
// held back while data waited is limited locally.
func TestDeliveryLoadOfPacedPipe(t *testing.T) {
	for _, tc := range []struct {
		name string
		idle bool // nothing waits once the first batch is out
		held bool // the limiter holds the pipe when its acknowledgement arrives
		want LoadEvidence
		// The carrier bounds its own queue: the limiter bounds the rest of the way.
		lowWater bool
	}{
		{"no data", true, false, LoadApplicationLimited, false},
		{"no data and held", true, true, LoadApplicationLimited, false},
		{"held", false, true, LoadLocallyLimited, false},
		{"held behind a low-water mark", false, true, LoadLocallyLimited, true},
		{"data all the time", false, false, LoadBacklogged, false},
		{"data all the time behind a low-water mark", false, false, LoadBacklogged, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newLimitsRig()
			r.p.out.lanes[0].info.LowWater = tc.lowWater
			if r.s.blind(r.p) == tc.lowWater {
				t.Fatal("not the carrier asked for")
			}
			r.s.conn.sendMax, r.s.loc[0].limit, r.s.peer.MaxStreamDataBidiRem = 1<<20, 1, 1<<20
			r.send(100, false)
			if tc.idle {
				r.s.rateMoment(r.p)
			} else {
				st, err := r.s.TryOpen(true, nil, nil)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := r.s.Write(st, make([]byte, 1000), false); err != nil {
					t.Fatal(err)
				}
			}
			r.send(100, false)
			r.ps.lim = r.p.path().newLimiter(r.s.now)
			r.ps.lim.held = tc.held
			r.s.openDelivery(r.p, r.s.now, r.s.now, 0, false, true, false)
			r.s.rateMoment(r.p)
			r.ack(r.ps.so)
			if got := r.s.deliveryLoad(r.ps.delivery.limits, r.ps.delivery.carried); got != tc.want {
				t.Fatalf("%v, want %v", got, tc.want)
			}
		})
	}
}

// A pipe can run empty before each write although data waits all the time: its
// carrier takes little at once. The window spans these writes. Without waiting
// data, or behind the peer's credit, the same pattern has other readings.
func TestDeliveryOfOneWriteAtATime(t *testing.T) {
	for _, tc := range []struct {
		name string
		mark func(ps *pipeSend)
		has  bool
		want LoadEvidence
	}{
		{"data waits", func(*pipeSend) {}, true, LoadBacklogged},
		{"credit", func(ps *pipeSend) { ps.creditBubble = ps.so }, true, LoadCreditLimited},
		{"idle", func(ps *pipeSend) { ps.appBubble = ps.so }, false, LoadUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newLimitsRig()
			r.s.feat.PeerQuality = true
			r.s.conn.sendMax = 1 << 20
			for range 300 {
				r.send(1000, false)
				r.s.now = r.s.now.Add(10 * Millisecond)
				r.ack(r.ps.so)
				tc.mark(r.ps)
			}
			x := snapshotOf(t, r.s, 0)
			if x.Throughput.Current(r.s.now) != tc.has {
				t.Fatalf("throughput %+v", x.Throughput)
			}
			if tc.has && (x.Throughput.Value < 99e3 || x.Throughput.Value > 101e3 || x.Load.Value != tc.want) {
				t.Fatalf("throughput %.0f, load %v, want 100000, %v", x.Throughput.Value, x.Load.Value, tc.want)
			}
		})
	}
}
