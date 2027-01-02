package core

import (
	"slices"
	"strconv"
	"testing"

	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
)

func newQualitySenderMP(t *testing.T) *senderQualityFixture {
	t.Helper()
	var tc peerQualityCase
	tc.Setup.Multipath = true
	s, p := newQualityFixtureSession(t, tc)
	s.SetNow(Time(2 * Second))
	return &senderQualityFixture{session: s, primary: p,
		results: make(map[string]map[string]any), batchCount: make(map[string]int), ackCount: make(map[string]int)}
}

func (h *senderQualityFixture) reported(t *testing.T, name string, on *Pipe) bool {
	t.Helper()
	h.session.mp.control.valid = false
	h.writeData(t, name, on, make([]byte, 100))
	return h.batchCount[name] > 0
}

// MULTIPATH.md Section 11 S1: a SUSPECT pipe carries a report only as a last
// resort, a DRAINING one never after the PIPE_ABANDON exchange.
func TestPeerQualityStateAdmission(t *testing.T) {
	h := newQualitySenderMP(t)
	s, p := h.session, h.primary
	other := h.addOutput(2)
	s.queueQuality(other, MeasureDelivery(0, Time(100*Millisecond), 1200), false)

	p.mp.out = OutSuspect
	if h.reported(t, "suspect-with-active", p) {
		t.Fatal("a SUSPECT pipe carried a report while an ACTIVE one exists")
	}
	other.mp.out = OutFailed
	if !h.reported(t, "suspect-last-resort", p) {
		t.Fatal("the last usable SUSPECT pipe carried no report")
	}

	s.queueQuality(other, MeasureDelivery(0, Time(100*Millisecond), 1200), false)
	s.SetNow(Time(4 * Second))
	p.mp.out, p.mp.abandonSent, p.mp.abandonRecv = OutDraining, true, true
	if h.reported(t, "drained", p) {
		t.Fatal("a DRAINING pipe after the PIPE_ABANDON exchange carried a report")
	}
}

// loss commits a report of delivery on p and returns its first loss entry.
func (h *senderQualityFixture) loss(t *testing.T, name string, p *Pipe) map[string]any {
	t.Helper()
	s := h.session
	s.queueQuality(p, MeasureDelivery(s.now.Add(-100*Millisecond), s.now, 1200), false)
	h.writeData(t, name, h.primary, make([]byte, 100))
	if h.batchCount[name] == 0 {
		t.Fatalf("%s: no report", name)
	}
	l, _ := h.results[name]["loss"].(map[string]any)
	return l
}

func wantLoss(t *testing.T, name string, e map[string]any, interval, delay, sent, lost uint64) {
	t.Helper()
	if e["interval_us"] != interval || e["delay_us"] != delay || e["sent"] != sent || e["lost"] != lost {
		t.Fatalf("%s = %v, want %d of %d lost over %d us, %d us ago", name, e, lost, sent, interval, delay)
	}
}

// Pipes on one carrier share a baseline: what one reported the other does
// not repeat, and the next report continues where the last one ended.
func TestPeerQualitySharedCarrierLoss(t *testing.T) {
	h := newQualitySenderMP(t)
	s, a, b := h.session, h.addOutput(2), h.addOutput(3)
	c := newTestCarrier(carrierstats.SourceQUICGo)
	c.publish(t, s, 0, 0)
	c.carry(a, b)

	s.SetNow(Time(3 * Second))
	c.publish(t, s, 100, 1)
	s.SetNow(Time(3500 * Millisecond))
	wantLoss(t, "first", h.loss(t, "first", a), 1e6, 5e5, 100, 1)
	s.SetNow(Time(4500 * Millisecond))
	if e := h.loss(t, "second", b); e != nil {
		t.Fatalf("no later sample, yet %v", e)
	}
	s.SetNow(Time(6 * Second))
	c.publish(t, s, 300, 11)
	wantLoss(t, "third", h.loss(t, "third", b), 3e6, 0, 200, 10)
}

// A carrier can take back reported losses without sending more. The next
// report counts from the corrected sample, whose time does not change.
func TestPeerQualityIdleLossCorrection(t *testing.T) {
	h := newQualitySenderMP(t)
	s, p := h.session, h.addOutput(2)
	c := newTestCarrier(carrierstats.SourceQUICGo)
	c.publish(t, s, 0, 0)
	c.carry(p)
	s.SetNow(Time(3 * Second))
	c.publish(t, s, 100, 10)
	wantLoss(t, "first", h.loss(t, "first", p), 1e6, 0, 100, 10)
	s.SetNow(Time(5 * Second))
	c.publish(t, s, 100, 6)
	if e := h.loss(t, "correction", p); e != nil {
		t.Fatalf("no interval, yet %v", e)
	}
	s.SetNow(Time(7 * Second))
	c.publish(t, s, 200, 11)
	wantLoss(t, "next", h.loss(t, "next", p), 4e6, 0, 100, 5)
}

// Bulk data that fills its records leaves room for the report that is due,
// unless a shaper plans the pipe's records.
func TestPeerQualityFullRecordLeavesRoom(t *testing.T) {
	planned := func(uint64, uint8, int) shaping.Shaper { return &planShaper{} }
	budget := windowBudget(10, 0, 0, 0)
	for _, c := range []struct {
		name    string
		shape   func(*Session)
		reports bool
	}{
		{"no shaping", func(*Session) {}, true},
		{"another pipe shaped", func(s *Session) {
			s.ConfigureShaper(func(uint64, uint8, int) shaping.Shaper { return nil }, &budget)
		}, true},
		{"shaped", func(s *Session) { s.ConfigureShaper(planned, &budget) }, false},
		{"disabled again", func(s *Session) {
			s.ConfigureShaper(planned, &budget)
			s.ConfigureShaper(nil, nil)
		}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newSharedCreditRig(t, 1<<30)
			s, p := r.s, r.s.pipes[0]
			s.feat.PeerQuality = true
			p.out.records = 1
			c.shape(s)
			r.stream(200 << 10)
			s.queueQuality(p, MeasureDelivery(s.now.Add(-100*Millisecond), s.now, 1200), false)
			b := GetBatch()
			defer PutBatch(b)
			if !s.PollTransmit(p.id, 0, b, DefaultBatch, s.now) || b.Len() < 65000 {
				t.Fatalf("a batch of %d bytes, not a full record", b.Len())
			}
			if reported := s.ack.qualitySeq == 1; reported != c.reports {
				t.Fatalf("the full record carries a report: %v", reported)
			}
			if due := p.out.snd.qualityReport() != nil; due == c.reports {
				t.Fatalf("the report is still due: %v", due)
			}
		})
	}
}

// The baseline lives as long as a pipe uses the carrier; a carrier attached
// again starts at its sample of that moment.
func TestPeerQualityLossBaselineRetirement(t *testing.T) {
	h := newQualitySenderMP(t)
	s, a, b := h.session, h.addOutput(2), h.addOutput(3)
	c := newTestCarrier(carrierstats.SourceQUICGo)
	c.publish(t, s, 0, 0)
	c.carry(a, b)
	s.SetNow(Time(3 * Second))
	c.publish(t, s, 100, 1)
	wantLoss(t, "first", h.loss(t, "first", a), 1e6, 0, 100, 1)

	drop := func(p *Pipe) {
		s.pipes = slices.DeleteFunc(s.pipes, func(q *Pipe) bool { return q == p })
		s.forgetCarrierLoss(p)
	}
	drop(a)
	if len(s.ack.lossBase) != 1 {
		t.Fatal("the baseline went with one of two pipes")
	}
	drop(b)
	if len(s.ack.lossBase) != 0 {
		t.Fatal("the baseline outlived its carrier's last pipe")
	}
	s.SetNow(Time(5 * Second))
	c.publish(t, s, 200, 2)
	again := h.addOutput(4)
	c.carry(again)
	s.SetNow(Time(6 * Second))
	c.publish(t, s, 250, 5)
	wantLoss(t, "again", h.loss(t, "again", again), 1e6, 0, 50, 3)
}

// Samples of different counter sources are not compared: only the baseline of
// the carrier whose source changed moves.
func TestPeerQualityLossSourceChange(t *testing.T) {
	h := newQualitySenderMP(t)
	s, a, b := h.session, h.addOutput(2), h.addOutput(3)
	changed, kept := newTestCarrier(carrierstats.SourceQUICGo), newTestCarrier(carrierstats.SourceLinuxTCPInfo)
	for c, p := range map[*testCarrier]*Pipe{changed: a, kept: b} {
		c.publish(t, s, 0, 0)
		c.carry(p)
	}
	a.out.lanes[0].info.CounterStart.Source = carrierstats.SourceLinuxTCPInfo

	s.SetNow(Time(3 * Second))
	changed.publish(t, s, 100, 1)
	kept.publish(t, s, 100, 2)
	wantLoss(t, "kept", h.loss(t, "kept", a), 1e6, 0, 100, 2)
	if ids := h.results["kept"]["loss_pipes"].([]uint64); !slices.Equal(ids, []uint64{b.id}) {
		t.Fatalf("loss of pipes %v across a source change, want only %d", ids, b.id)
	}
	s.SetNow(Time(4 * Second))
	changed.publish(t, s, 150, 4)
	wantLoss(t, "after", h.loss(t, "after", a), 1e6, 0, 50, 3)
}

// Sessions sharing a connection report its loss independently.
func TestPeerQualityLossPerSession(t *testing.T) {
	first, second := newQualitySenderMP(t), newQualitySenderMP(t)
	c := newTestCarrier(carrierstats.SourceQUICGo)
	c.publish(t, first.session, 0, 0)
	for _, h := range []*senderQualityFixture{first, second} {
		c.carry(h.addOutput(2))
		h.session.SetNow(Time(3 * Second))
	}
	c.publish(t, first.session, 100, 4)
	wantLoss(t, "first", first.loss(t, "r", first.session.pipe(2)), 1e6, 0, 100, 4)
	wantLoss(t, "second", second.loss(t, "r", second.session.pipe(2)), 1e6, 0, 100, 4)
}

func TestPeerQualityTablesShareRoom(t *testing.T) {
	h := newQualitySenderMP(t)
	s, p := h.session, h.addOutput(2)
	c := newTestCarrier(carrierstats.SourceQUICGo)
	c.publish(t, s, 0, 0)
	c.carry(p)
	now := s.now
	for i, want := range []string{"delivery", "loss", "delivery", "loss"} {
		now = now.Add(Second)
		s.SetNow(now)
		c.publish(t, s, uint64(i+1)*100, uint64(i+1))
		s.queueQuality(p, MeasureDelivery(now.Add(-100*Millisecond), now, 1200), false)
		name := strconv.Itoa(i)
		h.offer(t, name, h.primary, 24)
		v := h.results[name]
		deliveries, _ := v["report_pipes"].([]uint64)
		losses, _ := v["loss_pipes"].([]uint64)
		if (len(deliveries) == 1) != (want == "delivery") || (len(losses) == 1) != (want == "loss") {
			t.Fatalf("report %d = %v, want one %s entry", i, v, want)
		}
	}
	if loss := h.results["3"]["loss"].(map[string]any); loss["sent"] != uint64(200) {
		t.Fatalf("second loss report = %v, want what the skipped one left", loss)
	}
}

// A shaping allowance can stay too small for any entry for long, with a
// report due in every record meanwhile.
func TestPeerQualityWithoutRoomDoesNotAllocate(t *testing.T) {
	h := newQualitySenderMP(t)
	s, p := h.session, h.addOutput(2)
	c := newTestCarrier(carrierstats.SourceQUICGo)
	c.publish(t, s, 0, 0)
	c.carry(p)
	now := s.now.Add(Second)
	s.SetNow(now)
	c.publish(t, s, 100, 1)
	s.queueQuality(p, MeasureDelivery(now.Add(-100*Millisecond), now, 1200), false)
	h.primary.in.lanes[0].pos = 2

	var b Batch
	var w recWriter
	w.init(&b, FramingRecords, wire.MaxRecordSize, 25)
	if !s.ack.writeSnapshot(&w, &s.ack.pending, true) {
		t.Fatal("the acknowledgement did not fit")
	}
	if room := w.qualityRoom(); room < wire.MinPipeQualitySize {
		t.Fatalf("room = %d, want some that holds no entry", room)
	}
	sequence := s.ack.qualitySeq
	if n := testing.AllocsPerRun(100, func() { s.ack.writeQuality(&w) }); n != 0 {
		t.Errorf("%v allocations per record", n)
	}
	if s.ack.qualitySeq != sequence {
		t.Fatal("a report was written")
	}
}

// The loss entries of a carrier are ordered by their own sequence, whichever
// pipe names them, and a discarded delivery entry does not take one along.
func TestPeerQualityLossSequence(t *testing.T) {
	var tc peerQualityCase
	tc.Setup.RTT = 100000
	s, p := newQualityFixtureSession(t, tc)
	carrier := carrierstats.NewCarrierID()
	p.in.lanes[0].info.ReceiveCarrier = carrier
	q := &Pipe{id: 2, in: &inDir{lanes: []*inLane{{recs: 1, info: inboundInfo{ReceiveCarrier: carrier}}}}}
	s.pipes = append(s.pipes, q)
	s.SetNow(Time(10 * Second))
	deliver := func(seq, pipe, sent uint64) {
		t.Helper()
		b := wire.AppendPipeQuality(nil, seq, 0, nil, 1, wire.AppendQualityLoss(nil, wire.QualityLoss{PipeID: pipe, Interval: 1000000, Sent: sent}))
		if got := s.ReceiveMessage(p.id, 0, NewBuf(b).Span(0, len(b)), s.now); got != RecordValid {
			t.Fatalf("record = %v, %v", got, s.Err())
		}
	}
	want := func(seq, sent uint64) {
		t.Helper()
		if loss := s.peerLoss(p); loss.Sequence != seq || loss.Sent != sent {
			t.Fatalf("carrier loss = %+v, want %d sent of batch %d", loss, sent, seq)
		}
	}
	deliver(2, 2, 20)
	want(2, 20)
	deliver(1, p.id, 10) // late, through the other pipe
	deliver(2, p.id, 11)
	want(2, 20)
	deliver(3, p.id, 30)
	want(3, 30)
	if p.in.quality.sequence != 0 {
		t.Fatal("loss entries moved the delivery sequence")
	}
}

// Pipes of unknown carriers keep their losses and sequences apart from each
// other, and leave neither behind.
func TestPeerQualityLossWithoutCarrierIdentity(t *testing.T) {
	var tc peerQualityCase
	tc.Setup.RTT = 100000
	s, p := newQualityFixtureSession(t, tc)
	p.in.lanes[0].info.ReceiveCarrier = carrierstats.CarrierID{}
	q := &Pipe{id: 2, in: &inDir{lanes: []*inLane{{recs: 1}}}}
	s.pipes = append(s.pipes, q)
	s.SetNow(Time(10 * Second))
	deliver := func(seq, pipe, sent uint64) {
		t.Helper()
		b := wire.AppendPipeQuality(nil, seq, 0, nil, 1, wire.AppendQualityLoss(nil, wire.QualityLoss{PipeID: pipe, Interval: 1000000, Sent: sent}))
		if got := s.ReceiveMessage(p.id, 0, NewBuf(b).Span(0, len(b)), s.now); got != RecordValid {
			t.Fatalf("record = %v, %v", got, s.Err())
		}
	}
	want := func(pipe *Pipe, seq, sent uint64) {
		t.Helper()
		loss := s.peerLoss(pipe)
		if loss.Sequence != seq || loss.Sent != sent || loss.Pipe != pipe.id || loss.Carrier != (carrierstats.CarrierID{}) {
			t.Fatalf("loss of pipe %d = %+v, want %d sent of batch %d", pipe.id, loss, sent, seq)
		}
	}
	deliver(5, p.id, 50)
	deliver(2, q.id, 20)
	want(p, 5, 50)
	want(q, 2, 20)
	deliver(4, p.id, 40)
	deliver(4, q.id, 41)
	want(p, 5, 50)
	want(q, 4, 41)
	s.pipes = s.pipes[:1]
	s.forgetPeerLossSequence(q)
	want(p, 5, 50)
	if len(s.peerLossSeq) != 1 || len(s.carrierLosses()) != 1 {
		t.Fatalf("after retirement: sequences %v, losses %v", s.peerLossSeq, s.carrierLosses())
	}
}

func TestPeerQualityAfterLaneHeader(t *testing.T) {
	s, p := newQualityFixtureSession(t, peerQualityCase{})
	p.in.lanes = append(p.in.lanes, &inLane{lane: 1, expectLane: true})
	record := wire.AppendPipeLane(nil, make([]byte, 16), p.id, 1)
	record = wire.AppendPipeQuality(record, 1, 1, wire.AppendQualityEntry(nil, wire.QualityEntry{PipeID: p.id, Interval: 100000, Delivered: 100}), 0, nil)
	got := s.ReceiveMessage(p.id, 1, NewBuf(record).Span(0, len(record)), s.now)
	if got != RecordValid || s.Err() != nil || s.stats.QualityDeliveryDiscarded != 1 {
		t.Fatalf("record = %v, error = %v, discarded = %d", got, s.Err(), s.stats.QualityDeliveryDiscarded)
	}
}

// A report the sender should not have sent is ignored, not a violation.
func TestPeerQualityMisplacedIsIgnored(t *testing.T) {
	for _, tc := range []struct {
		name  string
		frame int
		first bool
	}{{"second in record", 2, false}, {"first record of lane", 1, true}} {
		t.Run(tc.name, func(t *testing.T) {
			s, p := newQualityFixtureSession(t, peerQualityCase{})
			il := p.in.lanes[0]
			if tc.first {
				il.recs = 0
			}
			var rec []byte
			for i := range tc.frame {
				rec = wire.AppendPipeQuality(rec, uint64(i+1), 1, wire.AppendQualityEntry(nil, wire.QualityEntry{PipeID: p.id, Interval: 100000, Delivered: 100}), 0, nil)
			}
			if got := s.ReceiveMessage(p.id, 0, NewBuf(rec).Span(0, len(rec)), s.now); got != RecordValid || s.Err() != nil {
				t.Fatalf("record = %v, session error %v", got, s.Err())
			}
			if s.stats.QualityDeliveryDiscarded == 0 {
				t.Fatal("the misplaced frame was not counted as discarded")
			}
			if !tc.first && p.in.quality.sequence != 1 {
				t.Fatalf("accepted sequence %d, want only the first frame", p.in.quality.sequence)
			}
		})
	}
}
