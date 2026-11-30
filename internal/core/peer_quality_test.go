package core

import (
	"encoding/json"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
	"github.com/zmuxio/zmux-go/varint"
)

type peerQualityCase struct {
	ID    string
	Setup struct {
		Attachments []uint64
		RTT         int64             `json:"measured_srtt_us"`
		Received    map[uint64]uint64 `json:"received_zmux_bytes"`
		Window      uint64            `json:"receive_window_bytes"`
		Shared      [][]uint64        `json:"share_carrier"`
		Pending     []uint64          `json:"pending_observations"`
		PendingPipe uint64            `json:"pending_observation_pipe"`
		Timed       bool              `json:"ack_timing"`
		Multipath   bool
	}
	Steps []peerQualityStep
}

type peerQualityStep struct {
	Op, Target, Action string
	At                 int64 `json:"at_us"`
	Args               struct {
		Entries      []qualityFixtureEntry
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
	cfg.ProbeInterval = -1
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
		p.rtt().update(tc.Setup.RTT*Microsecond, 0, 0, 0, false)
	}
	return s, p
}

func TestPeerReceiveQualityUsesCompatibleCarrierCounters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, p := newQualityFixtureSession(t, peerQualityCase{})
		s.cfg.ClockOrigin = time.Now()
		counts := &carrierstats.Readout{Known: true}
		sampler := carrierstats.For(counts, carrierstats.SourceQUICGo, func(r *carrierstats.Readout) carrierstats.Readout {
			return *r
		})
		carrierstats.Prime(sampler)
		lane := p.out.lanes[0]
		lane.info.CounterSampler = sampler
		lane.info.CarrierIdentity = carrierstats.Cached(sampler).ID

		time.Sleep(time.Second)
		counts.Sent, counts.Lost = 100, 0
		carrierstats.Sample(sampler)
		synctest.Wait()
		s.SetNow(Time(Second))
		s.RecordDelivery(p.id, 0, s.now, 30_000, Never, false)
		entry := p.out.snd.qualityPending.entry(p.id, s.now)
		if !entry.HasLoss || entry.Sent != 100 || entry.Lost != 0 {
			t.Fatalf("compatible carrier counters = %+v", entry)
		}
		s.RecordDelivery(p.id, Time(Millisecond), s.now, 30_000, Never, false)
		if entry := p.out.snd.qualityPending.entry(p.id, s.now); entry.HasLoss {
			t.Fatalf("counter interval did not match delivery: %+v", entry)
		}
	})
}

func TestPeerReceiveQualityDoesNotScheduleIdleMultipathACK(t *testing.T) {
	cfg := cwMPConfigs()
	for i := range cfg {
		cfg[i].ProbeInterval = -1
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
		s.queueQuality(p, MeasuredDelivery{Start: s.now.Add(-Second), End: s.now, Bytes: 100}, qualityCounters{})
	}
	m.run(5*Second, func() bool { return false })
	for i, s := range m.end {
		if s.state != StateActive || s.stats.RecordsSent != sent[i] || s.ack.qualitySeq != 0 {
			t.Fatalf("idle endpoint %d state=%v, new records=%d, reports=%d", i, s.state, s.stats.RecordsSent-sent[i], s.ack.qualitySeq)
		}
	}
}

// A client that only downloads sends ACK-only records, which elicit no
// PIPE_ACK: the server's reports ride its data records (MULTIPATH.md §6.7).
func TestPeerReceiveQualityRidesDownloadDataRecords(t *testing.T) {
	cfg := cwConfigs()
	for i := range cfg {
		cfg[i].ProbeInterval = -1
		cfg[i].Local.MaxIdleTimeout = 0
		cfg[i].Local.Has |= wire.HasPeerQuality
	}
	m := newCWSim(t, cfg, CarrierInfo{Framing: FramingRecords, MinRTT: true, LowWater: true}, 10*Millisecond)
	m.established()
	client, server := m.end[0], m.end[1]
	if !server.feat.PeerQuality || !server.feat.PipeAck {
		t.Fatalf("peer quality %v, pipe ack %v", server.feat.PeerQuality, server.feat.PipeAck)
	}
	st, err := server.OpenStream(true)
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
	if q := client.ReceiveDirectionQuality(0); !q.HasDelivery || q.Sequence == 0 {
		t.Fatalf("client projection = %+v", q)
	}
}

type qualityFixtureEntry struct {
	Interval        uint64      `json:"interval_us"`
	Delay           json.Number `json:"report_delay_us"`
	Pipe, Delivered uint64
	Load, Flags     uint64
	Sent, Lost      uint64
}

func (e qualityFixtureEntry) wire() wire.QualityEntry {
	delay, _ := strconv.ParseUint(string(e.Delay), 10, 64)
	return wire.QualityEntry{PipeID: e.Pipe, Interval: e.Interval, Delay: delay, Delivered: e.Delivered,
		Load: e.Load, HasLoss: e.Flags&1 != 0, Sent: e.Sent, Lost: e.Lost}
}

type senderQualityFixture struct {
	session    *Session
	primary    *Pipe
	backup     *Pipe
	carrier    carrierstats.CarrierID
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

func (h *senderQualityFixture) output(id uint64) *Pipe {
	if p := h.session.pipe(id); p != nil {
		return p
	}
	return h.addOutput(id)
}

func (h *senderQualityFixture) ackDelivery(t *testing.T, id uint64) {
	t.Helper()
	s := h.session
	p := h.output(id)
	lane := p.out.lanes[0]
	lane.pos = max(lane.pos, p.out.snd.so) + 100
	p.out.snd.so = lane.pos
	p.out.snd.samples = append(p.out.snd.samples, sample{end: lane.pos, sent: s.now.Add(-50 * Millisecond)})
	p.out.snd.prevOK, p.out.snd.deliveredAt = true, s.now.Add(-100*Millisecond)
	before := h.primary.in.lanes[0].pos
	ack := wire.AppendPipeAckHeader(nil, false, 0, 1)
	ack = wire.AppendAckEntry(ack, wire.AckEntry{PipeID: id, Position: lane.pos})
	if got := s.ReceiveMessage(h.primary.id, 0, NewBuf(ack).Span(0, len(ack)), s.now); got != RecordValid ||
		h.primary.in.lanes[0].pos <= before || p.out.snd.qualityPending == nil {
		t.Fatalf("ACK-only delivery did not queue a send observation: %v, %v", got, s.Err())
	}
}

func (h *senderQualityFixture) offer(t *testing.T, target string, p *Pipe, padding int) {
	t.Helper()
	h.write(t, target, p, padding, 0)
}

// write offers one record the session writes anyway: a PIPE_ACK snapshot,
// or with data bytes a STREAM record carrying no PIPE_ACK.
func (h *senderQualityFixture) write(t *testing.T, target string, p *Pipe, padding, data int) {
	t.Helper()
	s := h.session
	if h.primary.in.lanes[0].pos == 0 {
		h.primary.in.lanes[0].pos = 2
	}
	var b Batch
	var w recWriter
	budget := DefaultBatch
	lane := h.primary.in.lanes[0]
	ackSize := varint.SizeVarint(wire.TypePipeAck) + 1 + wire.AckEntryLen(wire.AckEntry{Position: lane.pos, Delay: uint64(s.now.Sub(lane.posAt) / Microsecond)})
	if padding >= 0 {
		budget = ackSize + padding
		plan := &fixedPlan{plan: shaping.RecordPlan{UnitPlan: shaping.UnitPlan{PadTo: budget}}}
		s.SetShaper(func(uint64, uint8, int) shaping.Shaper { return plan })
	}
	w.init(&b, FramingRecords, wire.MaxRecordSize, budget)
	w.quality, w.qualityOn = s.ack, p
	if padding >= 0 {
		w.sh = s.shapeOf(p)
	}
	if data > 0 {
		payload := make([]byte, data)
		frame := append(wire.AppendStreamHeader(nil, 4, 0, len(payload), false, true), payload...)
		if !w.controlFrame(len(frame), true, false, func(b []byte) []byte { return append(b, frame...) }) {
			t.Fatal("fixture data record did not fit")
		}
	} else if !s.ack.writeSnapshot(&w, true) {
		t.Fatal("fixture ACK did not fit")
	}
	w.end()
	values := h.results[target]
	if values == nil {
		values = make(map[string]any)
		h.results[target] = values
	}
	for _, msg := range b.Messages() {
		var hasACK, hasData, hasQuality bool
		for len(msg) > 0 {
			var f wire.Frame
			n, err := wire.DecodeFrameWith(wire.Parts{Head: msg}, &f, s.syntax())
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
				var ids []uint64
				for e, ok := it.Next(); ok; e, ok = it.Next() {
					if len(ids) == 0 {
						values["entry"] = qualityEntryObject(e)
					}
					ids = append(ids, e.PipeID)
				}
				values["report_pipes"], values["batch_sequence"] = ids, f.Seq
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
	if padding >= 0 {
		values["record_growth_bytes"] = b.Len() - budget
		values["cover_budget_added"] = b.recs[0].own
		values["ack_on_original_schedule"] = s.ack.at == Never
	}
}

func qualityEntryObject(e wire.QualityEntry) map[string]any {
	out := map[string]any{"pipe": e.PipeID, "interval_us": e.Interval, "report_delay_us": e.Delay,
		"delivered": e.Delivered, "load": e.Load, "flags": 0}
	if e.HasLoss {
		out["flags"], out["sent"], out["lost"] = 1, e.Sent, e.Lost
	}
	return out
}

func (h *senderQualityFixture) exclusions(t *testing.T) {
	t.Helper()
	s, p := h.session, h.primary
	s.SetNow(Time(Second))
	p.in.lanes[0].pos = 2
	at := s.ack.at
	var b Batch
	h.offer(t, "baseline", p, 0) // ACK without optional room, keeping the observation
	p.out.sig = &WriteSignal{}
	s.TakePollRequests()
	for _, configure := range []func() func(){
		func() func() { s.state = StateEstablishing; return func() { s.state = StateActive } },
		func() func() { p.mp.firstRecord = true; return func() { p.mp.firstRecord = false } },
		func() func() { s.carrierEarlyIn = true; return func() { s.carrierEarlyIn = false } },
		func() func() { p.mp.keepaliveLocal = true; return func() { p.mp.keepaliveLocal = false } },
	} {
		restore := configure()
		h.offer(t, "excluded", p, -1)
		restore()
	}
	body, _ := s.firstBatch(wire.MaxPipeQualitySize)
	if len(body) != 0 {
		t.Fatal("quality observation generated a Join first batch")
	}
	if s.PollTransmit(p.id, 0, &b, DefaultBatch, s.now) {
		s.WriteDone(&b, b.Len(), nil, s.now)
	}
	changes := 0
	if s.ack.at != at {
		changes++
	}
	h.results["exclusions"] = map[string]any{"ack_schedule_changes": changes, "idle_wakes": len(s.TakePollRequests())}
}
