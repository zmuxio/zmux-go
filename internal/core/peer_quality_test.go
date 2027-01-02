package core

import (
	"encoding/json"
	"runtime"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
	"github.com/zmuxio/zmux-go/varint"
)

type peerQualityCase struct {
	ID    string
	Setup struct {
		Attachments  []uint64
		RTT          int64             `json:"measured_srtt_us"`
		Received     map[uint64]uint64 `json:"received_zmux_bytes"`
		Window       uint64            `json:"receive_window_bytes"`
		Shared       [][]uint64        `json:"share_carrier"`
		Unidentified []uint64          `json:"unidentified_carriers"`
		Pending      []uint64          `json:"pending_observations"`
		PendingPipe  uint64            `json:"pending_observation_pipe"`
		Timed        bool              `json:"ack_timing"`
		Multipath    bool
		Shaping      bool
	}
	Steps []peerQualityStep
}

type peerQualityStep struct {
	Op, Target, Action string
	At                 int64 `json:"at_us"`
	Args               struct {
		Entries      []qualityFixtureEntry
		Losses       []qualityFixtureLoss
		Sequence     uint64 `json:"batch_sequence"`
		Time         uint64 `json:"ack_time_us"`
		AckPlacement string `json:"ack_placement"`
		RTT          int64  `json:"srtt_us"`
		FirstAt      int64  `json:"first_at_us"`
		FirstAckTime uint64 `json:"first_ack_time_us"`
		ReceiveStep  int64  `json:"receive_step_us"`
		PeerStep     uint64 `json:"ack_time_step_us"`
		Count        int
		Padding      int `json:"planned_padding_bytes"`
		Attachment   uint64
		Start        int64 `json:"start_us"`
		Delivered    uint64
		Load         string
		Sent, Lost   uint64
		Source       string
		Bind, Field  string
		Intent       string
		Replacement  uint64 `json:"replacement_pipe"`
		StreamBytes  int    `json:"stream_data_bytes"`
	}
	Values map[string]any
}

func newQualityFixtureSession(t *testing.T, tc peerQualityCase) (*Session, *Pipe) {
	t.Helper()
	cfg := DefaultConfig()
	if tc.Setup.Window != 0 {
		cfg.Local.InitialMaxData = tc.Setup.Window
	}
	cfg.ProbeInterval = 0
	cfg.ClockOrigin = time.Unix(0, 0)
	s, p := probeSession(cfg)
	s.role, s.roleKnown = RoleResponder, true
	if !tc.Setup.Multipath {
		s.mp, p.mp = nil, nil
	}
	s.feat.PipeAck, s.feat.Multipath, s.feat.PeerQuality, s.feat.AckTime = !tc.Setup.Multipath, tc.Setup.Multipath, true, tc.Setup.Timed
	s.gates.PipeAck, s.gates.Multipath, s.gates.PeerQuality = s.feat.PipeAck, s.feat.Multipath, true
	s.ack = newAckState(s)
	p.in.lanes[0].expectTP, p.in.lanes[0].recs = false, 1
	p.out.lanes[0].tpSent, p.out.records = true, 1
	p.out.lanes[0].info.Framing = FramingRecords
	if tc.Setup.RTT > 0 {
		p.rtt().update(tc.Setup.RTT*Microsecond, 0, 0, 0, false, 0, testLapse)
	}
	return s, p
}

// testCarrier is a physical carrier whose counters a test sets. Its samples
// are taken on the session clock and completed at once.
type testCarrier struct {
	counts  *carrierstats.Readout
	sampler *carrierstats.Sampler
}

func newTestCarrier(source carrierstats.Source) *testCarrier {
	c := &testCarrier{counts: &carrierstats.Readout{Known: true}}
	c.sampler = carrierstats.For(c.counts, source, func(r *carrierstats.Readout) carrierstats.Readout { return *r })
	return c
}

// publish completes a sample of the counters at s's current time.
func (c *testCarrier) publish(t *testing.T, s *Session, sent, lost uint64) {
	t.Helper()
	previous := carrierstats.Cached(c.sampler)
	c.counts.Sent, c.counts.Lost = sent, lost
	at := s.cfg.ClockOrigin.Add(time.Duration(s.now))
	c.sampler.SampleWith(func() time.Time { return at }, func(query func()) { query() })
	runtime.KeepAlive(c.counts)
	if previous.Known && sent == previous.Sent && lost < previous.Lost {
		at = previous.At // a correction does not renew the sample
	}
	if got := carrierstats.Cached(c.sampler); !got.At.Equal(at) || got.Sent != sent || got.Lost != lost {
		t.Fatalf("published sample %+v, want %d sent, %d lost at %v", got, sent, lost, at)
	}
}

// carry attaches pipes to the carrier at its latest sample.
func (c *testCarrier) carry(pipes ...*Pipe) {
	for _, p := range pipes {
		info := &p.out.lanes[0].info
		info.CounterSampler, info.CounterStart = c.sampler, carrierstats.Cached(c.sampler)
	}
}

func TestPeerReceiveQualityDoesNotScheduleIdleMultipathACK(t *testing.T) {
	cfg := cwMPConfigs()
	for i := range cfg {
		cfg[i].ProbeInterval = 0
		cfg[i].Local.MaxIdleTimeout = 0
		cfg[i].Local.Has |= wire.HasPeerQuality
	}
	m := newCWSim(t, cfg, CarrierInfo{Framing: FramingRecords, MinRTT: true, LowWater: true}, 10*Millisecond)
	m.established()
	m.run(500*Millisecond, func() bool { return false })
	var sent [2]uint64
	for i, s := range m.end {
		if !s.feat.PeerQuality {
			t.Fatal("peer quality did not negotiate")
		}
		sent[i] = s.stats.RecordsSent
		p := s.pipe(0)
		s.queueQuality(p, MeasureDelivery(s.now.Add(-Second), s.now, 100), false)
	}
	m.run(5*Second, func() bool { return false })
	for i, s := range m.end {
		if s.state != StateActive || s.stats.RecordsSent != sent[i] || s.ack.qualitySeq != 0 {
			t.Fatalf("idle endpoint %d state=%v, new records=%d, reports=%d", i, s.state, s.stats.RecordsSent-sent[i], s.ack.qualitySeq)
		}
	}
}

// A client that only downloads sends ACK-only records, which elicit no
// PIPE_ACK: the server's reports ride its data records (MULTIPATH.md Section 6.7).
func TestPeerReceiveQualityRidesDownloadDataRecords(t *testing.T) {
	cfg := cwConfigs()
	for i := range cfg {
		cfg[i].ProbeInterval = 0
		cfg[i].Local.MaxIdleTimeout = 0
		cfg[i].Local.Has |= wire.HasPeerQuality
	}
	m := newCWSim(t, cfg, CarrierInfo{Framing: FramingRecords, MinRTT: true, LowWater: true}, 10*Millisecond)
	m.established()
	client, server := m.end[0], m.end[1]
	if !server.feat.PeerQuality || !server.feat.PipeAck {
		t.Fatalf("peer quality %v, pipe ack %v", server.feat.PeerQuality, server.feat.PipeAck)
	}
	st, err := server.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	r := &cwReader{m: m, i: 0}
	data := cwPayload(4<<10, 7)
	var withData int
	for m.now < Time(5*Second) {
		if !server.Flushable() {
			if _, err := server.Write(st, data, false); err != nil {
				t.Fatal(err)
			}
		}
		m.step()
		r.read()
		for k, l := range m.links {
			if k.from != 1 {
				continue
			}
			for _, msg := range l.q {
				if msg.at != m.now.Add(m.delay) {
					continue
				}
				var quality, stream bool
				for b := msg.data; len(b) > 0; {
					var f wire.Frame
					n, err := wire.DecodeFrameWith(wire.Parts{Head: b}, &f, client.syntax())
					if err != nil {
						t.Fatal(err)
					}
					quality = quality || f.Kind == wire.KindPipeQuality
					stream = stream || f.Kind == wire.KindStream
					b = b[n:]
				}
				if quality && stream {
					withData++
				}
			}
		}
	}
	// The client's flow-control updates elicit an occasional PIPE_ACK;
	// the reports do not wait for one.
	if withData == 0 {
		t.Fatal("no report rode a data record")
	}
	if q := snapshotOf(t, client, 0); !q.PeerDeliveryKnown || q.PeerSequence == 0 {
		t.Fatalf("client projection = %+v", q)
	}
}

type qualityFixtureEntry struct {
	Interval        uint64      `json:"interval_us"`
	Delay           json.Number `json:"report_delay_us"`
	Pipe, Delivered uint64
	Load            uint64
}

type qualityFixtureLoss struct {
	Interval         uint64 `json:"interval_us"`
	Delay            uint64 `json:"delay_us"`
	Pipe, Sent, Lost uint64
}

type senderQualityFixture struct {
	session    *Session
	primary    *Pipe
	results    map[string]map[string]any
	batchCount map[string]int
	ackCount   map[string]int
}

func (h *senderQualityFixture) addOutput(id uint64) *Pipe {
	p := &Pipe{id: id, out: &outDir{records: 1, lanes: []*outLane{{confirmed: true,
		info: CarrierInfo{Framing: FramingRecords, LowWater: true}}}}}
	if h.session.mp != nil {
		p.mp = &attach{out: OutActive, in: InNone, weight: 1}
	}
	h.session.pipes = append(h.session.pipes, p)
	return p
}

func (h *senderQualityFixture) writeData(t *testing.T, target string, p *Pipe, payload []byte) {
	t.Helper()
	if h.primary.in.lanes[0].pos == 0 {
		h.primary.in.lanes[0].pos = 2
	}
	var b Batch
	var w recWriter
	w.init(&b, FramingRecords, wire.MaxRecordSize, DefaultBatch)
	w.quality, w.qualityOn = h.session.ack, p
	frame := append(wire.AppendStreamHeader(nil, 4, 0, len(payload), false, true), payload...)
	if !w.controlFrame(len(frame), true, false, func(b []byte) []byte { return append(b, frame...) }) {
		t.Fatal("fixture data record did not fit")
	}
	w.end()
	h.observeBatch(t, target, &b)
}

func (h *senderQualityFixture) offer(t *testing.T, target string, p *Pipe, padding int) {
	t.Helper()
	s := h.session
	lane := h.primary.in.lanes[0]
	if lane.pos == 0 {
		lane.pos = 2
	}
	var b Batch
	var w recWriter
	budget := DefaultBatch
	if padding >= 0 {
		entry := wire.AckEntry{Position: lane.pos, Delay: uint64(s.now.Sub(lane.posAt) / Microsecond)}
		budget = varint.SizeVarint(wire.TypePipeAck) + 1 + wire.AckEntryLen(entry) + padding
		plan := &fixedPlan{plan: shaping.RecordPlan{UnitPlan: shaping.UnitPlan{PadTo: budget}}}
		s.SetShaper(func(uint64, uint8, int) shaping.Shaper { return plan })
	}
	w.init(&b, FramingRecords, wire.MaxRecordSize, budget)
	w.quality, w.qualityOn = s.ack, p
	if padding >= 0 {
		w.sh = s.shapeOf(p)
	}
	if !s.ack.writeSnapshot(&w, &s.ack.pending, true) {
		t.Fatal("fixture ACK did not fit")
	}
	w.end()
	h.observeBatch(t, target, &b)
	if padding >= 0 {
		values := h.results[target]
		values["record_growth_bytes"] = b.Len() - budget
		values["cover_budget_added"] = b.recs[0].own
		values["ack_on_original_schedule"] = s.ack.at == Never
	}
}

func (h *senderQualityFixture) observeBatch(t *testing.T, target string, b *Batch) {
	t.Helper()
	values := h.results[target]
	if values == nil {
		values = make(map[string]any)
		h.results[target] = values
	}
	for _, msg := range b.Messages() {
		var hasACK, hasData, hasQuality bool
		for len(msg) > 0 {
			var f wire.Frame
			n, err := wire.DecodeFrameWith(wire.Parts{Head: msg}, &f, h.session.syntax())
			if err != nil {
				t.Fatal(err)
			}
			switch f.Kind {
			case wire.KindPipeAck:
				hasACK = true
				h.ackCount[target]++
				it := f.Iter()
				e, ok := it.Next()
				values["last_snapshot_complete"] = ok && e.Position == h.primary.in.lanes[0].pos
				values["snapshot_includes_ack_only_progress"] = ok && e.Position > 2
			case wire.KindStream:
				hasData = true
			case wire.KindPipeQuality:
				hasQuality = true
				h.batchCount[target]++
				it := f.QualityEntries()
				ids, lossIDs := make([]uint64, 0, 1), make([]uint64, 0, 1)
				delete(values, "entry")
				delete(values, "loss")
				for e, ok := it.Next(); ok; e, ok = it.Next() {
					if len(ids) == 0 {
						values["entry"] = qualityEntryObject(e)
					}
					ids = append(ids, e.PipeID)
				}
				for l, ok := it.NextLoss(); ok; l, ok = it.NextLoss() {
					if len(lossIDs) == 0 {
						values["loss"] = map[string]any{"pipe": l.PipeID, "interval_us": l.Interval, "delay_us": l.Delay, "sent": l.Sent, "lost": l.Lost}
					}
					lossIDs = append(lossIDs, l.PipeID)
				}
				values["report_pipes"], values["loss_pipes"], values["batch_sequence"] = ids, lossIDs, f.Seq
				values["quality_frame_bytes"] = n
			default:
			}
			msg = msg[n:]
		}
		if hasQuality {
			values["quality_with_ack_same_record"], values["quality_with_data_same_record"] = hasACK, hasData
		}
	}
	values["quality_batches"], values["ack_records"] = h.batchCount[target], h.ackCount[target]
}

func qualityEntryObject(e wire.QualityEntry) map[string]any {
	return map[string]any{"pipe": e.PipeID, "interval_us": e.Interval, "report_delay_us": e.Delay,
		"delivered": e.Delivered, "load": e.Load}
}
