package core

import (
	"testing"

	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/wire"
)

func newQualitySenderMP(t *testing.T) *senderQualityFixture {
	t.Helper()
	var tc peerQualityCase
	tc.Setup.Multipath = true
	s, p := newQualityFixtureSession(t, tc)
	s.SetNow(Time(2 * Second))
	return &senderQualityFixture{session: s, primary: p, carrier: carrierstats.NewCarrierID(),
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
	s.queueQuality(other, MeasuredDelivery{Start: 0, End: Time(100 * Millisecond), Bytes: 1200}, qualityCounters{})

	p.mp.out = OutSuspect
	if h.reported(t, "suspect-with-active", p) {
		t.Fatal("a SUSPECT pipe carried a report while an ACTIVE one exists")
	}
	other.mp.out = OutFailed
	if !h.reported(t, "suspect-last-resort", p) {
		t.Fatal("the last usable SUSPECT pipe carried no report")
	}

	s.queueQuality(other, MeasuredDelivery{Start: 0, End: Time(100 * Millisecond), Bytes: 1200}, qualityCounters{})
	s.SetNow(Time(4 * Second))
	p.mp.out, p.mp.abandonSent, p.mp.abandonRecv = OutDraining, true, true
	if h.reported(t, "drained", p) {
		t.Fatal("a DRAINING pipe after the PIPE_ABANDON exchange carried a report")
	}
}

// MULTIPATH.md Section 6.7: a carrier interval's loss pair is reported at most
// once, also across batches and pipes sharing the carrier.
func TestPeerQualityLossReportedOnce(t *testing.T) {
	h := newQualitySenderMP(t)
	s, p := h.session, h.primary
	a, b := h.addOutput(2), h.addOutput(3)
	counts := qualityCounters{carrier: h.carrier, generation: 1, sent: 100, lost: 1}
	s.queueQuality(a, MeasuredDelivery{Start: 0, End: Time(100 * Millisecond), Bytes: 1200}, counts)
	h.writeData(t, "first", p, make([]byte, 100))
	if e, _ := h.results["first"]["entry"].(map[string]any); e == nil || e["flags"] != 1 {
		t.Fatalf("first report = %v, want loss counts", h.results["first"])
	}

	s.SetNow(Time(4 * Second))
	s.queueQuality(b, MeasuredDelivery{Start: Time(50 * Millisecond), End: Time(150 * Millisecond), Bytes: 1200}, counts)
	h.writeData(t, "second", p, make([]byte, 100))
	e, _ := h.results["second"]["entry"].(map[string]any)
	if e == nil || e["flags"] != 0 || e["delivered"] != uint64(1200) {
		t.Fatalf("overlapping interval = %v, want delivery without counts", h.results["second"])
	}

	s.SetNow(Time(6 * Second))
	s.queueQuality(a, MeasuredDelivery{Start: Time(150 * Millisecond), End: Time(250 * Millisecond), Bytes: 1200}, counts)
	h.writeData(t, "third", p, make([]byte, 100))
	if e, _ := h.results["third"]["entry"].(map[string]any); e == nil || e["flags"] != 1 {
		t.Fatalf("later interval = %v, want loss counts", h.results["third"])
	}
}

func TestPeerQualityAfterLaneHeader(t *testing.T) {
	s, p := newQualityFixtureSession(t, peerQualityCase{})
	p.in.lanes = append(p.in.lanes, &inLane{lane: 1, expectLane: true})
	record := wire.AppendPipeLane(nil, make([]byte, 16), p.id, 1)
	record = wire.AppendPipeQualityHeader(record, 1, 1)
	record = wire.AppendQualityEntry(record, wire.QualityEntry{PipeID: p.id, Interval: 100000, Delivered: 100})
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
				rec = wire.AppendPipeQualityHeader(rec, uint64(i+1), 1)
				rec = wire.AppendQualityEntry(rec, wire.QualityEntry{PipeID: p.id, Interval: 100000, Delivered: 100})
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
