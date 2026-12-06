package core

import (
	"bytes"
	"io"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go/internal/recordtest"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
	"github.com/zmuxio/zmux-go/varint"
)

type layoutShaper struct {
	nopShaper
	maxLen    int
	flush     bool
	firstOnly bool
}

func (sh layoutShaper) BeginRecords() shaping.RecordCursor { return shaping.RecordFunc(sh.sample) }
func (sh layoutShaper) sample(v shaping.RecordView) (result shaping.RecordPlan) {
	if v.Seq == 0 || !sh.firstOnly {
		result.MaxLen, result.Flush = sh.maxLen, sh.flush
	}
	return result
}

// Queue actual DATAGRAM_ACKs and a trailing DATAGRAM. The two ACKs report
// 30 disjoint ranges on the record and native channels. Each encodes to 69
// bytes. The trailing DATAGRAM elides LEN in both layouts. Return exactly
// the frames the byte-stream reader should receive, without record prefixes.
func queueLayoutFrames(t *testing.T, s *Session, p *Pipe, reports, payload int) []byte {
	t.Helper()
	var frames []byte
	for channel := range reports {
		for i := range 30 {
			s.datagramArrival(p, channel != 0, uint64(64+2*i))
		}
		frames = wire.AppendDatagramAck(frames, wire.DatagramAck{
			PipeID: p.id, Channel: uint8(channel), Largest: 122, RangeCount: 29, Ranges: make([]byte, 2*29),
		})
	}
	if payload != 0 {
		data := bytes.Repeat([]byte{0x5a}, payload)
		if err := s.SendDatagram(nil, 0, data); err != nil {
			t.Fatal(err)
		}
		frames = wire.AppendDatagramHeader(frames, 2+payload, false)
		frames = append(frames, 0, 0) // sequence and session flow
		frames = append(frames, data...)
	}
	return frames
}

// Exercise the whole-layout contract through PollTransmit and WriteDone.
// Each inner slice is one carrier write.
func TestOrdinaryLayout(t *testing.T) {
	for _, tc := range []struct {
		name             string
		maxLen           int
		room             uint64
		flush, firstOnly bool
		reports, payload int
		writes           [][]int
		extra, splits    uint64
	}{
		{name: "ordinary", room: 2, reports: 2, payload: 66, writes: [][]int{{207}}},
		{name: "mandatory", maxLen: 100, reports: 2, payload: wire.RecordFloor - 69 - 3, writes: [][]int{{138, wire.RecordFloor - 69}}},
		{name: "insufficient", maxLen: 100, room: 2, reports: 2, payload: 66, writes: [][]int{{207}}},
		{name: "funded", maxLen: 100, room: 4, reports: 2, payload: 66, writes: [][]int{{69, 69, 69}}, extra: 4, splits: 2},
		{name: "second_plan_uncapped", firstOnly: true, maxLen: 100, room: 2, reports: 2, payload: 66, writes: [][]int{{69, 138}}, extra: 2, splits: 1},
		{name: "exact_terminal", maxLen: 71, room: 2, reports: 1, writes: [][]int{{69}}},
		{name: "flush_at_cut", firstOnly: true, flush: true, maxLen: 71, room: 4, reports: 1, payload: 66, writes: [][]int{{69}, {69}}, extra: 2, splits: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, p := channelSession(t, &testChannel{max: 32}, true) // data goes over the byte stream
			s.peerZmux, s.peerMaxRecord = true, wire.RecordFloor
			s.SetNow(Time(Second))
			sh := layoutShaper{maxLen: tc.maxLen, flush: tc.flush, firstOnly: tc.firstOnly}
			budget := shaping.Budget{Profile: &shaping.ProfileLimits{WindowSeconds: 1, FloorBytes: tc.room}}
			if !s.ConfigureShaper(func(uint64, uint8, int) shaping.Shaper { return sh }, budget) {
				t.Fatal("configure shaper")
			}
			wantFrames := queueLayoutFrames(t, s, p, tc.reports, tc.payload)
			b := GetBatch()
			defer PutBatch(b)
			var frames []byte
			var firstReservation uint64
			var writes [][]int
			for s.PollTransmit(p.id, 0, b, DefaultBatch, s.now) {
				var sizes []int
				for encoded := b.Flat(); len(encoded) > 0; {
					size, n := varint.ConsumeVarint(encoded)
					if n == 0 || size == 0 || size > uint64(len(encoded)-n) {
						t.Fatalf("invalid record size %d in %d bytes", size, len(encoded))
					}
					sizes = append(sizes, int(size))
					frames = append(frames, encoded[n:n+int(size)]...)
					encoded = encoded[n+int(size):]
				}
				if len(sizes) == 0 || len(frames) > len(wantFrames) {
					t.Fatalf("unexpected write %v after %d frame bytes", sizes, len(frames))
				}
				writes = append(writes, sizes)
				reserved := s.ShapeMeters().Profile.ReservedBytes
				if len(writes) == 1 {
					firstReservation = reserved
				}
				t.Logf("write %v, wire %d, profile reserved %d", sizes, b.Len(), reserved)
				s.WriteDone(b, b.Len(), nil, s.now)
			}
			if !bytes.Equal(frames, wantFrames) {
				t.Fatal("ordinary frame bytes or order changed")
			}
			m := s.ShapeMeters().Profile
			splits := s.ShapingStats().RecordSplits
			if !slices.EqualFunc(writes, tc.writes, slices.Equal[[]int]) || firstReservation != tc.extra || m.ConsumedBytes != tc.extra || m.ReservedBytes != 0 || splits != tc.splits {
				t.Errorf("writes %v, reserved %d, consumed %d, outstanding %d, splits %d; want %v, %d, %d, 0, %d",
					writes, firstReservation, m.ConsumedBytes, m.ReservedBytes, splits, tc.writes, tc.extra, tc.extra, tc.splits)
			}
		})
	}
}

type recordFuncShaper struct {
	nopShaper
	draw shaping.RecordFunc
}

func (sh recordFuncShaper) BeginRecords() shaping.RecordCursor { return sh.draw }

func TestFlushBetweenOrdinaryGroups(t *testing.T) {
	const envelope = 7
	for _, tc := range []struct {
		name                     string
		room                     uint64
		hasB, wait               bool
		writes                   [][]int
		splits, refused, unknown uint64
	}{
		{"same_write", envelope, true, false, [][]int{{138}, {8123}}, 1, 0, envelope},
		{"insufficient", envelope - 1, true, false, [][]int{{138, 8123}}, 0, 1, 0},
		{"naturally_delayed", envelope, true, true, [][]int{{138}, {8123}}, 0, 0, 0},
		{"no_successor", envelope, false, false, [][]int{{138}}, 0, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, p := channelSession(t, &testChannel{max: 32}, true)
			s.peerZmux, s.peerMaxRecord = true, wire.RecordFloor
			p.out.lane(0).info.WriteOverhead = envelope
			s.SetNow(Time(Second))
			sh := recordFuncShaper{draw: func(v shaping.RecordView) (pl shaping.RecordPlan) {
				pl.Flush = v.Seq == 0
				if v.Seq == 1 && tc.wait {
					pl.Delay = time.Millisecond
				}
				return pl
			}}
			if !s.ConfigureShaper(func(uint64, uint8, int) shaping.Shaper { return sh }, shaping.Budget{Profile: &shaping.ProfileLimits{WindowSeconds: 1, FloorBytes: tc.room, MaxAddedDelay: time.Millisecond}}) {
				t.Fatal("configure")
			}
			payload := 0
			if tc.hasB {
				payload = wire.RecordFloor - 69 - 3
			}
			queueLayoutFrames(t, s, p, 2, payload)
			for i, want := range tc.writes {
				if i == 1 && tc.wait {
					s.HandleTimeout(s.now.Add(Millisecond))
				}
				got := poll(t, s, p, DefaultBatch, s.now)
				if !slices.Equal(got, want) {
					t.Fatalf("write %d = %v, want %v", i, got, want)
				}
			}
			if got := poll(t, s, p, DefaultBatch, s.now); len(got) > 0 {
				t.Fatalf("unexpected write %v", got)
			}
			m, st := s.ShapeMeters().Profile, s.ShapingStats()
			if m.ConsumedBytes != 0 || m.ReservedBytes != tc.unknown || st.RecordSplits != tc.splits || st.RecordSplitsRejected != tc.refused {
				t.Fatalf("consumed %d reserved %d, boundaries %d/%d", m.ConsumedBytes, m.ReservedBytes, st.RecordSplits, st.RecordSplitsRejected)
			}
		})
	}
}

func TestOrdinaryLayoutGrantTiming(t *testing.T) {
	for _, first := range []bool{false, true} {
		s, p := channelSession(t, &testChannel{max: 32}, true)
		s.peerZmux = true
		sh := recordFuncShaper{draw: func(v shaping.RecordView) (pl shaping.RecordPlan) {
			pl.MaxLen = 100
			if v.Seq == 0 && first || v.Seq == 1 && !first {
				pl.Effects = shaping.Effects{Set: shaping.EffectGrant, Grants: []uint64{4}}
			}
			return pl
		}}
		if !s.ConfigureShaper(func(uint64, uint8, int) shaping.Shaper { return sh }, shaping.Budget{Profile: &shaping.ProfileLimits{WindowSeconds: 1}, Grant: &shaping.Account{Ceiling: 4, Initial: 4}}) {
			t.Fatal("configure")
		}
		queueLayoutFrames(t, s, p, 2, 66)
		b := GetBatch()
		if !s.PollTransmit(p.id, 0, b, DefaultBatch, s.now) {
			t.Fatal("missing write")
		}
		s.WriteDone(b, b.Len(), nil, s.now)
		stats := s.ShapingStats()
		records := len(b.recs)
		PutBatch(b)
		if first && (records != 3 || stats.Grants.Granted != 4 || stats.Grants.Used != 4) || !first && (records != 1 || stats.Grants.Granted != 0 || stats.Grants.Used != 0) {
			t.Fatalf("first %t: records %d grants %+v", first, records, stats.Grants)
		}
	}
}

func TestOrdinaryLayoutReservesBeforeFirstPlanCover(t *testing.T) {
	s, p := channelSession(t, &testChannel{max: 32}, true)
	s.peerZmux = true
	sh := recordFuncShaper{draw: func(v shaping.RecordView) (pl shaping.RecordPlan) {
		pl.MaxLen = 100
		if v.Seq == 0 {
			pl.Effects = shaping.Effects{Set: shaping.EffectInject, Injection: shaping.Injection{
				ID: 1, Place: shaping.PlaceStandalone, PadBytes: 1, NotBefore: v.Now + time.Millisecond,
			}}
		}
		return pl
	}}
	budget := shaping.Budget{
		Profile: &shaping.ProfileLimits{WindowSeconds: 1, FloorBytes: 4},
		Wire:    &shaping.Account{Ceiling: 64, Initial: 64},
	}
	if !s.ConfigureShaper(func(uint64, uint8, int) shaping.Shaper { return sh }, budget) {
		t.Fatal("configure")
	}
	queueLayoutFrames(t, s, p, 2, 66)
	if got := poll(t, s, p, DefaultBatch, s.now); !slices.Equal(got, []int{69, 69, 69}) {
		t.Fatalf("write %v, want three 69-byte records", got)
	}
	if m := s.ShapeMeters().Profile; m.ConsumedBytes != 4 || m.ReservedBytes != 0 || p.sh.req.ID != 1 {
		t.Fatalf("ledger %+v and pending cover %+v", m, p.sh.req)
	}
}

func TestOrdinaryLayoutPartialReceipt(t *testing.T) {
	for _, unknown := range []bool{false, true} {
		s, p := channelSession(t, &testChannel{max: 32}, true)
		s.peerZmux = true
		sh := layoutShaper{maxLen: 100}
		if !s.ConfigureShaper(func(uint64, uint8, int) shaping.Shaper { return sh }, shaping.Budget{Profile: &shaping.ProfileLimits{WindowSeconds: 1, FloorBytes: 4}}) {
			t.Fatal("configure")
		}
		queueLayoutFrames(t, s, p, 2, 66)
		b := GetBatch()
		if !s.PollTransmit(p.id, 0, b, DefaultBatch, s.now) {
			t.Fatal("missing write")
		}
		// Byte 72 is the first byte of the second Size. A retry reports the same prefix.
		s.ShapeWriteProgress(b, 72, s.now)
		s.ShapeWriteProgress(b, 72, s.now)
		if m := s.ShapeMeters().Profile; m.ConsumedBytes != 1 || m.ReservedBytes != 3 {
			t.Fatalf("prefix %+v", m)
		}
		var held uint64
		if unknown {
			s.ShapeWriteUnknown(b, 143)
			held = 2
		} // second Size and first byte of third Size
		s.WriteDone(b, 72, io.ErrShortWrite, s.now)
		PutBatch(b)
		if m := s.ShapeMeters().Profile; m.ConsumedBytes != 1 || m.ReservedBytes != held {
			t.Fatalf("terminal unknown %t: %+v", unknown, m)
		}
	}
}

func TestOrdinaryLayoutCloseReleasesDelayedSuffix(t *testing.T) {
	s, p := channelSession(t, &testChannel{max: 32}, true)
	s.peerZmux = true
	sh := recordFuncShaper{draw: func(v shaping.RecordView) (pl shaping.RecordPlan) {
		pl.MaxLen = 100
		if v.Seq == 1 {
			pl.Delay = time.Millisecond
		}
		return pl
	}}
	budget := shaping.Budget{Profile: &shaping.ProfileLimits{
		WindowSeconds: 1, FloorBytes: 4, MaxAddedDelay: time.Millisecond,
	}}
	if !s.ConfigureShaper(func(uint64, uint8, int) shaping.Shaper { return sh }, budget) {
		t.Fatal("configure")
	}
	queueLayoutFrames(t, s, p, 2, 66)
	if got := poll(t, s, p, DefaultBatch, s.now); !slices.Equal(got, []int{69}) {
		t.Fatalf("first write %v, want one 69-byte record", got)
	}
	if ol := p.out.lane(0); ol == nil || ol.frozen == nil || s.WantsWrite(p.id, 0) || s.ShapeMeters().Profile.ReservedBytes != 4 {
		t.Fatal("delayed suffix must wait with its reservation")
	}
	s.Close(1, []byte("close with a pending write"))
	b := GetBatch()
	defer PutBatch(b)
	if !s.WantsWrite(p.id, 0) || !s.PollTransmit(p.id, 0, b, DefaultBatch, s.now) {
		t.Fatal("close waited for the cancelled suffix")
	}
	want := [][]wire.Kind{{wire.KindClose}}
	if got := batchFrames(t, b); !slices.EqualFunc(got, want, slices.Equal[[]wire.Kind]) {
		t.Fatalf("close write %v, want %v", got, want)
	}
	s.WriteDone(b, b.Len(), nil, s.now)
	if reserved := s.ShapeMeters().Profile.ReservedBytes; reserved != 0 {
		t.Fatalf("cancelled suffix kept %d bytes reserved", reserved)
	}
}

// On a multipath session each part of a frozen layout is retained against its
// pipe: fresh stream frames in a delayed part schedule their prefix
// confirmation there.
func TestOrdinaryLayoutDelayedSuffixMultipath(t *testing.T) {
	s, p := multiSession(t, 65535, 240)
	s.peerZmux = true
	s.feat.Multipath, s.ack, s.mp = true, newAckState(s), &multiPath{}
	p.mp = &attach{out: OutActive, in: InOpen, probOpt: -1, weight: 1}
	sh := recordFuncShaper{draw: func(v shaping.RecordView) (pl shaping.RecordPlan) {
		pl.MaxLen = 100
		if v.Seq == 1 {
			pl.Delay = time.Millisecond
		}
		return pl
	}}
	budget := shaping.Budget{Profile: &shaping.ProfileLimits{WindowSeconds: 1, FloorBytes: 128, MaxAddedDelay: time.Millisecond}}
	if !s.ConfigureShaper(func(uint64, uint8, int) shaping.Shaper { return sh }, budget) {
		t.Fatal("configure")
	}
	now := Time(Second)
	if got := poll(t, s, p, DefaultBatch, now); len(got) != 1 {
		t.Fatalf("first write %v, want the record before the delay", got)
	}
	ol := p.out.lane(0)
	if ol == nil || ol.frozen == nil {
		t.Fatal("delayed suffix not frozen")
	}
	due := now.Add(Millisecond)
	s.HandleTimeout(due)
	if got := poll(t, s, p, DefaultBatch, due); len(got) == 0 {
		t.Fatal("nothing sent after the delay")
	}
	if len(ol.log) < 2 || ol.log[len(ol.log)-1].confirm == 0 {
		t.Fatal("delayed part not retained with a prefix deadline")
	}
}

type layoutCoverShaper struct{ recordFuncShaper }

func (layoutCoverShaper) OnEvent(e *shaping.Event, effects *shaping.Effects) {
	if e.Kind == shaping.EventTimer {
		effects.Set = shaping.EffectInject // withdraw the pending intent
	}
}

const layoutCoverRequestID = 17

func layoutCoverEvents(s *Session) []shaping.Event {
	var events []shaping.Event
	for e, ok := s.PollEvent(); ok; e, ok = s.PollEvent() {
		if e.Shape != nil && e.Shape.RequestID == layoutCoverRequestID {
			events = append(events, *e.Shape)
		}
	}
	return events
}

func TestOrdinaryLayoutDelayedCover(t *testing.T) {
	for _, mode := range []string{"submit", "close", "fail", "disable", "replace", "withdraw", "credit", "unconfirmed"} {
		t.Run(mode, func(t *testing.T) {
			s, p := channelSession(t, &testChannel{max: 32}, true)
			s.peerZmux = true
			s.SetNow(Time(Second - Millisecond))
			const coverBytes = 9
			sh := recordFuncShaper{draw: func(v shaping.RecordView) (pl shaping.RecordPlan) {
				pl.MaxLen = 100
				if v.Seq == 1 {
					pl.Delay = time.Millisecond
					pl.Effects.Set = shaping.EffectInject
					pl.Effects.Injection = shaping.Injection{ID: layoutCoverRequestID, PadBytes: coverBytes, Place: shaping.PlaceMergeNext}
					if mode == "withdraw" {
						pl.Effects.Set |= shaping.EffectWake
						pl.Effects.HasWake, pl.Effects.Wake = true, v.Now+time.Millisecond
					}
				}
				return pl
			}}
			factory := func(uint64, uint8, int) shaping.Shaper { return layoutCoverShaper{sh} }
			budget := shaping.Budget{
				Wire:    &shaping.Account{Ceiling: coverBytes, Initial: coverBytes},
				Profile: &shaping.ProfileLimits{WindowSeconds: 1, FloorBytes: 32, MaxAddedDelay: time.Millisecond},
			}
			if !s.ConfigureShaper(factory, budget) {
				t.Fatal("configure")
			}
			queueLayoutFrames(t, s, p, 2, 66)
			b := GetBatch()
			defer PutBatch(b)
			now := s.now
			if !s.PollTransmit(p.id, 0, b, DefaultBatch, now) || len(b.recs) != 1 || b.recs[0].size != 69 {
				t.Fatal("missing ordinary prefix")
			}
			if m, st := s.ShapeMeters(), s.ShapingStats(); m.WireLeft != 0 || m.WireSpent != 0 ||
				m.Profile.ReservedBytes != 4+coverBytes || st.Injections.Accepted != 0 {
				t.Fatalf("cover was not just reserved at freeze: %+v, %+v", m, st)
			}
			if events := layoutCoverEvents(s); len(events) != 0 {
				t.Fatalf("premature feedback %+v", events)
			}
			if mode == "fail" {
				s.WriteDone(b, b.Len(), io.ErrShortWrite, now)
			} else {
				s.WriteDone(b, b.Len(), nil, now)
			}
			switch mode {
			case "submit":
				q := &Pipe{id: 2, out: &outDir{lanes: []*outLane{{confirmed: true}}}}
				s.pipes = append(s.pipes, q)
				s.shapeOf(q).apply(&shaping.Effects{Set: shaping.EffectInject, Injection: shaping.Injection{
					ID: 19, Place: shaping.PlaceStandalone, PadBytes: coverBytes - 1,
				}}, shaping.EventTimer)
				if s.PollTransmit(q.id, 0, b, DefaultBatch, now) ||
					s.ShapingStats().Injections.InsufficientCoverCredit != 1 {
					t.Fatal("another pipe used the held cover credit")
				}
			case "close":
				s.Close(1, []byte("close with pending cover"))
				if !s.PollTransmit(p.id, 0, b, DefaultBatch, now) || !slices.EqualFunc(batchFrames(t, b), [][]wire.Kind{{wire.KindClose}}, slices.Equal[[]wire.Kind]) {
					t.Fatal("missing urgent CLOSE")
				}
				s.WriteDone(b, b.Len(), nil, now)
			case "disable":
				if !s.SetShapeLimits(shaping.Limits{NoInjection: true}) {
					t.Fatal("disable cover")
				}
			case "replace":
				if !s.ConfigureShaper(factory, budget) {
					t.Fatal("replace shaper")
				}
			case "credit":
				if !s.SetShapeLimits(shaping.Limits{Wire: &shaping.Account{Ceiling: coverBytes - 1}}) {
					t.Fatal("lower cover credit")
				}
			case "unconfirmed":
				p.out.lane(0).confirmed = false
			}
			if mode != "submit" && mode != "withdraw" && mode != "unconfirmed" {
				reason := shaping.ReasonCancelled
				left := uint64(coverBytes)
				switch mode {
				case "disable":
					reason = shaping.ReasonDisabled
				case "replace":
					reason = shaping.ReasonStaleGeneration
				case "credit":
					reason, left = shaping.ReasonInsufficientCoverCredit, coverBytes-1
				}
				held := uint64(4)
				if mode == "close" || mode == "fail" {
					held = 0
				}
				if m, st := s.ShapeMeters(), s.ShapingStats(); m.WireLeft != left || m.WireSpent != 0 ||
					m.Profile.ReservedBytes != held || st.Injections.Accepted != 0 || st.RuntimeReasons[reason] != 1 {
					t.Fatalf("cover did not cancel: %+v, %+v", m, st)
				}
				if events := layoutCoverEvents(s); len(events) != 1 ||
					events[0].Kind != shaping.EventInjectionRejected || events[0].Reason != reason {
					t.Fatalf("cancellation feedback %+v", events)
				}
			}
			if mode == "close" || mode == "fail" {
				return
			}
			if s.PollTransmit(p.id, 0, b, DefaultBatch, now) {
				t.Fatal("suffix submitted before its release")
			}
			if !s.PollTransmit(p.id, 0, b, DefaultBatch, now.Add(Millisecond)) {
				t.Fatal("missing ordinary suffix")
			}
			want := [][]wire.Kind{{wire.KindDatagramAck}, {wire.KindDatagram}}
			spent := uint64(0)
			switch mode {
			case "submit":
				want[0] = append(want[0], wire.KindPadding)
				spent = coverBytes
				if b.cover.req.ID != layoutCoverRequestID {
					t.Fatalf("cover ID %d", b.cover.req.ID)
				}
				if events := layoutCoverEvents(s); len(events) != 1 ||
					events[0].Kind != shaping.EventInjectionAccepted || events[0].WireCost != coverBytes {
					t.Fatalf("handoff feedback %+v", events)
				}
				if b.dispatch.second != 1 || len(b.layouts) != 2 {
					t.Fatalf("suffix dispatch %+v, layout charges %+v", b.dispatch, b.layouts)
				}
				for _, c := range b.layouts {
					if c.dispatch.second != 1 {
						t.Fatalf("layout or cover was charged to the freeze bin: %+v", c.dispatch)
					}
				}
			case "withdraw", "unconfirmed":
				if events := layoutCoverEvents(s); len(events) != 1 ||
					events[0].Kind != shaping.EventInjectionRejected || events[0].Reason != shaping.ReasonCancelled {
					t.Fatalf("timer withdrawal feedback %+v", events)
				}
			}
			if got := batchFrames(t, b); !slices.EqualFunc(got, want, slices.Equal[[]wire.Kind]) {
				t.Fatalf("suffix frames %v, want %v", got, want)
			}
			if m, st := s.ShapeMeters(), s.ShapingStats(); m.WireSpent != spent || st.InjectionAcceptedBytes != spent || st.InjectionSentBytes != 0 {
				t.Fatalf("handoff: %+v, %+v", m, st)
			}
			s.WriteDone(b, b.Len(), nil, s.now)
			if m, st := s.ShapeMeters(), s.ShapingStats(); m.Profile.ReservedBytes != 0 || m.Profile.ConsumedBytes != 4+spent ||
				m.WireSpent != spent || st.InjectionSentBytes != spent {
				t.Fatalf("completion: %+v, %+v", m, st)
			}
			if mode == "submit" {
				bins := s.shapeLedger.bins
				if len(bins) != 2 || bins[0].second != 0 || bins[0].baseline != 71 || bins[0].consumed != 0 ||
					bins[1].second != 1 || bins[1].baseline != 138 || bins[1].consumed != 4+coverBytes {
					t.Fatalf("prefix and suffix settled in the wrong bins: %+v", bins)
				}
			}
		})
	}
}

func TestOrdinaryLayoutDelayedCoverBaselineExpiry(t *testing.T) {
	for _, tc := range []struct {
		name   string
		target bool
		grant  uint64
		spent  uint64
		reason shaping.RuntimeReason
	}{
		{name: "len", reason: shaping.ReasonOverheadLimit},
		{name: "len_with_fresh_grant", grant: 9, spent: 9},
		{name: "target", target: true, spent: 9},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, p := channelSession(t, &testChannel{max: 32}, true)
			s.peerZmux = true
			s.SetNow(Time(Second - Millisecond))
			sh := recordFuncShaper{draw: func(v shaping.RecordView) (pl shaping.RecordPlan) {
				pl.MaxLen = 100
				if v.Seq == 1 {
					pl.Delay = time.Millisecond
					pl.Effects = shaping.Effects{Set: shaping.EffectInject, Injection: shaping.Injection{
						ID: layoutCoverRequestID, Place: shaping.PlaceMergeNext, PadBytes: 9, Target: tc.target, To: 151,
					}}
				}
				return pl
			}}
			budget := shaping.Budget{
				Wire:    &shaping.Account{Ceiling: 9, Initial: 9},
				Profile: &shaping.ProfileLimits{WindowSeconds: 1, FloorBytes: 4, ExtraBytesPPM: 100_000, MaxAddedDelay: time.Millisecond},
			}
			if tc.grant != 0 {
				budget.Grant = &shaping.Account{Ceiling: tc.grant, Initial: tc.grant}
			}
			if !s.ConfigureShaper(func(uint64, uint8, int) shaping.Shaper { return sh }, budget) {
				t.Fatal("configure")
			}
			s.settleShape(s.reserveShape(p, 0), 1000, 0)
			queueLayoutFrames(t, s, p, 2, 66)
			if sizes := poll(t, s, p, DefaultBatch, s.now); !slices.Equal(sizes, []int{69}) {
				t.Fatalf("prefix sizes %v", sizes)
			}
			if m := s.ShapeMeters(); m.Profile.ReservedBytes != 13 || m.WireSpent != 0 {
				t.Fatalf("cover did not establish a reservation: %+v", m)
			}
			if tc.grant != 0 {
				p.sh.takeGrants(&shaping.Effects{Set: shaping.EffectGrant, Grants: []uint64{tc.grant}})
			}
			b := GetBatch()
			defer PutBatch(b)
			if !s.PollTransmit(p.id, 0, b, DefaultBatch, Time(Second)) {
				t.Fatal("ordinary suffix was lost")
			}
			if m := s.ShapeMeters(); m.Profile.AllowanceBytes != 4 || m.WireSpent != tc.spent {
				t.Fatalf("release after baseline expiry: %+v", m)
			}
			if events := layoutCoverEvents(s); len(events) != 1 || events[0].Reason != tc.reason || uint64(events[0].WireCost) != tc.spent {
				t.Fatalf("release feedback %+v", events)
			}
			s.WriteDone(b, b.Len(), nil, s.now)
			if m := s.ShapeMeters(); m.Profile.ReservedBytes != 0 || m.Profile.ConsumedBytes != 4+tc.spent-tc.grant {
				t.Fatalf("completion after baseline expiry: %+v", m)
			}
			if used := s.ShapingStats().Grants.Used; used != tc.grant {
				t.Fatalf("used grants %d, want %d", used, tc.grant)
			}
		})
	}
}

func TestOrdinaryLayoutDelayedCoverSizePrefix(t *testing.T) {
	s, p := channelSession(t, &testChannel{max: 32}, true)
	s.peerZmux = true
	const ordinarySize, pad, cost = 62, 9, 10
	sh := recordFuncShaper{draw: func(v shaping.RecordView) (pl shaping.RecordPlan) {
		pl.MaxLen = 100
		if v.Seq == 2 {
			pl.Delay = time.Millisecond
			pl.Effects = shaping.Effects{Set: shaping.EffectInject, Injection: shaping.Injection{
				ID: 7, PadBytes: pad, Place: shaping.PlaceMergeNext,
			}}
		}
		return pl
	}}
	budget := shaping.Budget{
		Wire:    &shaping.Account{Ceiling: cost, Initial: cost},
		Profile: &shaping.ProfileLimits{WindowSeconds: 1, FloorBytes: 32, MaxAddedDelay: time.Millisecond},
	}
	if !s.ConfigureShaper(func(uint64, uint8, int) shaping.Shaper { return sh }, budget) {
		t.Fatal("configure")
	}
	frames := queueLayoutFrames(t, s, p, 2, ordinarySize-3)
	if got := poll(t, s, p, DefaultBatch, s.now); !slices.Equal(got, []int{69, 69}) {
		t.Fatalf("prefix record sizes %v", got)
	}
	b := GetBatch()
	defer PutBatch(b)
	if !s.PollTransmit(p.id, 0, b, DefaultBatch, s.now.Add(Millisecond)) {
		t.Fatal("missing delayed write")
	}
	record := b.Flat()
	size, width := varint.ConsumeVarint(record)
	if size != ordinarySize+pad || width != 2 || !bytes.Equal(record[width:width+pad], make([]byte, pad)) ||
		!bytes.Equal(record[width+pad:], frames[len(frames)-ordinarySize:]) {
		t.Fatalf("delayed record changed its ordinary bytes: %x", record)
	}
	s.ShapeWriteProgress(b, width-1, s.now)
	baseline := s.ShapeMeters().ConsumedBytes
	s.ShapeWriteProgress(b, width, s.now)
	s.ShapeWriteProgress(b, width+3, s.now)
	if m, st := s.ShapeMeters(), s.ShapingStats(); m.ConsumedBytes != baseline+4 ||
		m.WireSpent != cost || st.InjectionSentBytes != 3 {
		t.Fatalf("partial progress: %+v, %+v", m, st)
	}
	s.WriteDone(b, b.Len(), nil, s.now)
	if m, st := s.ShapeMeters(), s.ShapingStats(); m.ConsumedBytes != cost+3 ||
		m.Profile.ReservedBytes != 0 || st.InjectionSentBytes != pad {
		t.Fatalf("terminal progress: %+v, %+v", m, st)
	}
}

func TestOrdinaryLayoutKeepsFirstCoverID(t *testing.T) {
	s, p := channelSession(t, &testChannel{max: 32}, true)
	s.peerZmux = true
	sh := recordFuncShaper{draw: func(v shaping.RecordView) (pl shaping.RecordPlan) {
		pl.MaxLen = 100
		if v.Seq == 1 {
			pl.Delay = time.Millisecond
		}
		if v.Seq < 2 {
			pl.Effects = shaping.Effects{Set: shaping.EffectInject, Injection: shaping.Injection{
				ID: v.Seq + 1, PadBytes: 8, Place: shaping.PlaceMergeNext,
			}}
		}
		return pl
	}}
	budget := shaping.Budget{
		Wire:    &shaping.Account{Ceiling: 16, Initial: 16},
		Profile: &shaping.ProfileLimits{WindowSeconds: 1, FloorBytes: 32, MaxAddedDelay: time.Millisecond},
	}
	if !s.ConfigureShaper(func(uint64, uint8, int) shaping.Shaper { return sh }, budget) {
		t.Fatal("configure")
	}
	queueLayoutFrames(t, s, p, 2, 66)
	b := GetBatch()
	defer PutBatch(b)
	if !s.PollTransmit(p.id, 0, b, DefaultBatch, s.now) || b.cover.req.ID != 1 || p.sh.req.ID != 2 {
		t.Fatalf("first accepted ID %d, waiting ID %d", b.cover.req.ID, p.sh.req.ID)
	}
	s.WriteDone(b, b.Len(), nil, s.now)
	if !s.PollTransmit(p.id, 0, b, DefaultBatch, s.now.Add(Millisecond)) || b.cover.n != 0 {
		t.Fatal("other intent stamped into the same frozen group")
	}
	s.WriteDone(b, b.Len(), nil, s.now)
	if m, st := s.ShapeMeters(), s.ShapingStats(); m.WireSpent != 8 || st.InjectionSentBytes != 8 {
		t.Fatalf("prefix progress lost: %+v, %+v", m, st)
	}
	if err := s.SendDatagram(nil, 0, bytes.Repeat([]byte{0x5a}, 66)); err != nil {
		t.Fatal(err)
	}
	if !s.PollTransmit(p.id, 0, b, DefaultBatch, s.now) || b.cover.req.ID != 2 {
		t.Fatalf("next group accepted ID %d, waiting %+v, records %+v, stats %+v", b.cover.req.ID, p.sh.req, b.recs, s.ShapingStats())
	}
	s.WriteDone(b, b.Len(), nil, s.now)
	if m, st := s.ShapeMeters(), s.ShapingStats(); m.WireSpent != 16 || st.InjectionSentBytes != 16 {
		t.Fatalf("second progress lost: %+v, %+v", m, st)
	}
}

func TestOrdinaryLayoutStreamReceipt(t *testing.T) {
	s, p := channelSession(t, nil, false)
	s.peerZmux = true
	s.peer.MaxStreamDataBidiRem = 1 << 20
	s.loc[0].limit = 10
	s.conn.sendMax = 1 << 20
	sh := layoutShaper{maxLen: 100}
	if !s.ConfigureShaper(func(uint64, uint8, int) shaping.Shaper { return sh }, shaping.Budget{Profile: &shaping.ProfileLimits{WindowSeconds: 1, FloorBytes: 128}}) {
		t.Fatal("configure")
	}
	st, err := s.OpenStream(true)
	if err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 240)
	for i := range data {
		data[i] = byte(i)
	}
	buf := NewBuf(data)
	var sent, unsent int
	if n, err := s.WriteSpliceChunk(st, data, buf, func(a, b int) { sent += a; unsent += b }); err != nil || n != len(data) {
		t.Fatalf("queue %d: %v", n, err)
	}
	buf.Unref()
	if _, err = s.Write(st, nil, true); err != nil {
		t.Fatal(err)
	}
	b := GetBatch()
	defer PutBatch(b)
	if !s.PollTransmit(p.id, 0, b, DefaultBatch, s.now) || len(b.recs) != 3 {
		t.Fatalf("records %v", b.recs)
	}
	var off int
	for i, r := range b.recs {
		var sg []byte
		for _, part := range b.segs[r.firstSeg:r.endSeg] {
			if part.ext != nil {
				sg = part.ext
				break
			}
		}
		if len(sg) == 0 || &sg[0] != &data[off] {
			t.Fatalf("record %d payload lost its pin at %d", i, off)
		}
		h := wire.AppendStreamHeader(nil, st.id, uint64(off), len(sg), i == 2, false)
		want := varint.AppendVarint(nil, uint64(len(h)+len(sg)))
		want = append(want, h...)
		want = append(want, sg...)
		var body []byte
		for _, part := range b.segs[r.firstSeg:r.endSeg] {
			if part.ext != nil {
				body = append(body, part.ext...)
			} else {
				body = append(body, b.arena[part.a0:part.a1]...)
			}
		}
		if !bytes.Equal(body, want) {
			t.Fatalf("record %d offset/FIN/payload mismatch", i)
		}
		off += len(sg)
	}
	if off != len(data) {
		t.Fatalf("encoded %d", off)
	}
	cost := b.Len() - (len(data) + wire.StreamHeaderLen(st.id, 0, len(data), false) + 2)
	if n := s.ShapeMeters().Profile.ReservedBytes; n != uint64(cost) {
		t.Fatalf("reserved %d actual %d", n, cost)
	}
	first := b.recs[0]
	proved := first.size - wire.StreamHeaderLen(st.id, 0, 0, false)
	s.WriteDone(b, first.size+2+1, io.ErrShortWrite, s.now)
	deliverHandoffTest(s)
	if sent != proved || unsent != len(data)-proved {
		t.Fatalf("handoff %d/%d, expected %d/%d", sent, unsent, proved, len(data)-proved)
	}
}

type orderedLayoutShaper struct {
	trace string
}

func (*orderedLayoutShaper) Capabilities() shaping.Caps { return shaping.CapPlan | shaping.CapStreams }
func (sh *orderedLayoutShaper) OnEvent(e *shaping.Event, _ *shaping.Effects) {
	if e.Kind == shaping.EventStreamOpen {
		sh.trace += "O"
	}
}
func (sh *orderedLayoutShaper) BeginRecords() shaping.RecordCursor {
	return recordtest.Begin(sh, func(work *orderedLayoutShaper, v *shaping.RecordView, pl *shaping.RecordPlan) {
		if v.Seq == 0 {
			work.trace += "A"
			pl.MaxLen = 100
			return
		}
		work.trace += "B"
	})
}

func TestOrdinaryLayoutOwnerEventOrder(t *testing.T) {
	for _, tc := range []struct {
		room  uint64
		trace string
	}{{0, "AO"}, {16, "AOB"}} {
		s, p := channelSession(t, nil, false)
		s.peerZmux = true
		s.peer.MaxStreamDataBidiRem = 1 << 20
		s.loc[0].limit = 10
		s.conn.sendMax = 1 << 20
		sh := &orderedLayoutShaper{}
		if !s.ConfigureShaper(func(uint64, uint8, int) shaping.Shaper { return sh }, shaping.Budget{Profile: &shaping.ProfileLimits{WindowSeconds: 1, FloorBytes: tc.room}}) {
			t.Fatal("configure")
		}
		queueLayoutFrames(t, s, p, 1, 0)
		st, err := s.OpenStream(true)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = s.Write(st, make([]byte, 66), true); err != nil {
			t.Fatal(err)
		}
		b := GetBatch()
		if !s.PollTransmit(p.id, 0, b, DefaultBatch, s.now) {
			t.Fatal("no data")
		}
		s.WriteDone(b, b.Len(), nil, s.now)
		PutBatch(b)
		if sh.trace != tc.trace {
			t.Fatalf("room %d: committed %q want %q", tc.room, sh.trace, tc.trace)
		}
	}
}

// A frozen layout part's completion context is the frozen writer's, but for
// the per-part differences writeCtx.part documents.
func TestFrozenPartWriteCtx(t *testing.T) {
	orig := writeCtx{
		pipe: &Pipe{id: 3}, abandonsSent: []*Pipe{{id: 4}}, descs: []recDesc{{rec: 1}},
		recs: 5, elicEnd: 77, epochAnswer: 9, framing: FramingRecords, delayed: true,
		anyElic: true, activity: true, traffic: true, onlyPing: true, closed: true, laneOnly: true,
		revalPing: true, pingWritten: true, suspPing: true, controlFull: true, capped: true,
		deliveryRestricted: true,
	}
	// Every field is set, so a field the copy dropped would show.
	v := reflect.ValueOf(orig)
	for i := range v.NumField() {
		if v.Field(i).IsZero() {
			t.Fatalf("fixture leaves %s zero", v.Type().Field(i).Name)
		}
	}
	recs := []recMark{{size: 10, eliciting: true, flags: flagEpoch | flagPipePing}, {size: 20}}
	for _, last := range []bool{false, true} {
		got := orig.part(recs, last)
		want := orig
		want.descs, want.abandonsSent = nil, nil
		want.recs, want.anyElic, want.elicEnd = 2, true, wireOf(10, false, 0)
		want.activity, want.traffic, want.onlyPing = false, false, true
		want.delayed = false
		if !last {
			want.closed, want.laneOnly, want.capped, want.controlFull = false, false, false, false
		}
		if !sameValue(reflect.ValueOf(got), reflect.ValueOf(want)) {
			t.Fatalf("last=%v: part ctx %+v, want %+v", last, got, want)
		}
	}
	got := orig.part(recs[1:], true)
	if got.epochAnswer != 0 || got.pingWritten || got.revalPing || got.suspPing || got.anyElic {
		t.Fatalf("part without the frames kept their facts: %+v", got)
	}
}

// sameValue compares field by field, pointers by identity: a pointer the
// copy keeps is the same pointer, not an equal value.
func sameValue(a, b reflect.Value) bool {
	switch a.Kind() {
	case reflect.Slice:
		if a.Len() != b.Len() {
			return false
		}
		for i := range a.Len() {
			if !sameValue(a.Index(i), b.Index(i)) {
				return false
			}
		}
		return true
	case reflect.Struct:
		for i := range a.NumField() {
			if !sameValue(a.Field(i), b.Field(i)) {
				return false
			}
		}
		return true
	default:
		return a.Equal(b)
	}
}
