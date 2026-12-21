package core

import (
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go/internal/recordtest"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
)

// placeShaper publishes req at Start and records feedback and meters.
type placeShaper struct {
	req      shaping.Injection
	maxLen   int
	padTo    int
	events   []shaping.Event
	lastMeta shaping.Meters
}

func (p *placeShaper) Capabilities() shaping.Caps { return shaping.CapPlan | shaping.CapBudget }
func (p *placeShaper) BeginRecords() shaping.RecordCursor {
	return recordtest.Begin(p, (*placeShaper).sample)
}
func (p *placeShaper) sample(v *shaping.RecordView, plan *shaping.RecordPlan) {
	p.lastMeta = v.Meters
	plan.MaxLen, plan.PadTo = p.maxLen, p.padTo
}
func (p *placeShaper) OnEvent(e *shaping.Event, r *shaping.Effects) {
	p.lastMeta = e.Meters
	switch e.Kind {
	case shaping.EventStart:
		r.Set, r.Injection = shaping.EffectInject, p.req
		r.Injection.NotBefore += e.Now
	case shaping.EventInjectionAccepted, shaping.EventInjectionRejected:
		p.events = append(p.events, *e)
	default:
	}
}

func placeSession(t *testing.T, req shaping.Injection) (*Session, *Pipe, *placeShaper, *Stream) {
	t.Helper()
	s, p := channelSession(t, nil, false)
	s.peerZmux = true
	s.feat.Preamble = false
	if !s.SetShapeBudget(withCover(openBudget(), shaping.Account{Ceiling: 1000, Initial: 1000})) {
		t.Fatal("budget refused")
	}
	s.peer.MaxStreamDataBidiRem = 1 << 20
	s.loc[0].limit = 10
	s.conn.sendMax = 1 << 20
	s.SetNow(Time(Second))
	sh := &placeShaper{req: req}
	s.SetShaper(func(uint64, uint8, int) shaping.Shaper { return sh })
	st, err := s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	return s, p, sh, st
}

// placeCoverCap is local limits that make cover also pay from a constant
// local balance "host" of n bytes.
func placeCoverCap(n uint64) shaping.Limits {
	return shaping.Limits{Accounts: map[string]shaping.Account{"host": {Kind: shaping.KindBalance, Ceiling: n, Initial: n}},
		Require: []shaping.Requirement{{Account: "host", Classes: []shaping.UnitClass{shaping.ClassCover}}}}
}

func sendAll(t *testing.T, s *Session, p *Pipe) (recs [][]wire.Kind, bytes int) {
	t.Helper()
	for range 8 {
		b := GetBatch()
		if !s.PollTransmit(p.id, 0, b, DefaultBatch, s.now) {
			PutBatch(b)
			break
		}
		recs = append(recs, batchFrames(t, b)...)
		bytes += b.EncodedLen()
		s.WriteDone(b, b.Len(), nil, s.now)
		PutBatch(b)
	}
	feedbackTurn(s)
	return recs, bytes
}

func paddingRecords(recs [][]wire.Kind) (alone, merged int) {
	for _, r := range recs {
		if !slices.Contains(r, wire.KindPadding) {
			continue
		}
		if slices.Contains(r, wire.KindStream) {
			merged++
		} else {
			alone++
		}
	}
	return alone, merged
}

func TestCoverPlacement(t *testing.T) {
	for _, tc := range []struct {
		place          shaping.Placement
		data           bool
		alone, merged  int
		accepted, left int
	}{
		{shaping.PlaceMergeOpportunistic, true, 0, 1, 1, -1},
		{shaping.PlaceMergeOpportunistic, false, 1, 0, 1, -1},
		{shaping.PlaceStandalone, true, 1, 0, 1, -1},
		{shaping.PlaceMergeNext, true, 0, 1, 1, -1},
		// merge_next waits for a record: no standalone fallback, no result
		{shaping.PlaceMergeNext, false, 0, 0, 0, 1000},
	} {
		s, p, sh, st := placeSession(t, shaping.Injection{ID: 1, PadBytes: 20, Place: tc.place})
		if tc.data {
			if _, err := s.Write(st, make([]byte, 40), false); err != nil {
				t.Fatal(err)
			}
		}
		recs, _ := sendAll(t, s, p)
		alone, merged := paddingRecords(recs)
		if alone != tc.alone || merged != tc.merged || s.ShapingStats().Injections.Accepted != uint64(tc.accepted) {
			t.Errorf("%v data %v: alone %d merged %d stats %+v, records %v", tc.place, tc.data, alone, merged, s.ShapingStats(), recs)
		}
		if left := account(s, "cover").Left; tc.left >= 0 && (left != uint64(tc.left) || len(sh.events) != 0 || p.sh.req.ID != 1) {
			t.Errorf("%v: left %d events %v pending %+v", tc.place, left, sh.events, p.sh.req)
		}
	}
}

func TestMergeCoverRespectsMaxLen(t *testing.T) {
	for _, tc := range []struct {
		name   string
		padTo  int
		length int
		target bool
	}{
		{name: "cover fills remaining space", length: 128},
		{name: "ordinary padding already exceeds MaxLen", padTo: 160, length: 160},
		{name: "target has no merge room and no credit", padTo: 160, length: 160, target: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := shaping.Injection{ID: 1, PadBytes: 64, Place: shaping.PlaceMergeNext}
			if tc.target {
				req.PadBytes, req.Target, req.To = 0, true, 256
			}
			s, p, sh, st := placeSession(t, req)
			if tc.target && !s.SetShapeLimits(placeCoverCap(0)) {
				t.Fatal("disable cover credit")
			}
			sh.maxLen, sh.padTo = 128, tc.padTo
			if _, err := s.Write(st, make([]byte, 100), false); err != nil {
				t.Fatal(err)
			}
			recs, bytes := sendAll(t, s, p)
			alone, merged := paddingRecords(recs)
			if len(recs) != 1 || bytes != tc.length || alone != 0 || merged != 1 {
				t.Fatalf("sent %d bytes in %v, want one %d-byte record", bytes, recs, tc.length)
			}
			stats := s.ShapingStats()
			if tc.padTo > 0 {
				if stats.Injections.Accepted != 0 || stats.Injections.Rejected != 1 || len(sh.events) != 1 ||
					sh.events[0].Kind != shaping.EventInjectionRejected || sh.events[0].Reason != shaping.ReasonClippedRoom {
					t.Fatalf("want one clipped_room refusal: %+v, events %+v", stats.Injections, sh.events)
				}
			} else if stats.Injections.Accepted != 1 || stats.InjectionAcceptedBytes == 0 || stats.InjectionAcceptedBytes >= 64 {
				t.Fatalf("cover did not take the available space: %+v", stats)
			}
		})
	}
}

// NotBefore holds every placement: a merge_next intent does not take a
// record written before it.
func TestCoverNotBefore(t *testing.T) {
	s, p, sh, st := placeSession(t, shaping.Injection{ID: 1, PadBytes: 20, Place: shaping.PlaceMergeNext, NotBefore: 5 * time.Millisecond})
	if _, err := s.Write(st, make([]byte, 40), false); err != nil {
		t.Fatal(err)
	}
	if recs, _ := sendAll(t, s, p); slices.ContainsFunc(recs, func(r []wire.Kind) bool { return slices.Contains(r, wire.KindPadding) }) {
		t.Fatalf("cover before NotBefore: %v", recs)
	}
	s.HandleTimeout(s.now.Add(5 * Millisecond))
	if _, err := s.Write(st, make([]byte, 40), false); err != nil {
		t.Fatal(err)
	}
	recs, _ := sendAll(t, s, p)
	if _, merged := paddingRecords(recs); merged != 1 || len(sh.events) != 1 || sh.events[0].Kind != shaping.EventInjectionAccepted {
		t.Fatalf("records %v events %v", recs, sh.events)
	}
}

// wire_out counts the proved bytes of the pipe; a target the measured window
// already reached is consumed without a write and counted apart.
func TestCoverTargetMet(t *testing.T) {
	s, p, sh, st := placeSession(t, shaping.Injection{ID: 1, Target: true, To: 30, Place: shaping.PlaceMergeNext, NotBefore: time.Millisecond})
	if _, err := s.Write(st, make([]byte, 40), false); err != nil {
		t.Fatal(err)
	}
	_, bytes := sendAll(t, s, p)
	if p.sh.obs.wireOut() != uint64(bytes) || p.sh.obs.window(0).out != uint64(bytes) || bytes < 30 {
		t.Fatalf("wire_out %d window %d, sent %d", p.sh.obs.wireOut(), p.sh.obs.window(0).out, bytes)
	}
	s.HandleTimeout(s.now.Add(Millisecond))
	if !s.shapeWants(p, 0) {
		t.Fatal("a met target asks for no turn")
	}
	if recs, _ := sendAll(t, s, p); len(recs) != 0 {
		t.Fatalf("met target wrote %v", recs)
	}
	st2 := s.ShapingStats()
	if len(sh.events) != 1 || sh.events[0].Reason != shaping.ReasonTargetMet || st2.Injections.TargetMet != 1 ||
		st2.Injections.Rejected != 0 || account(s, "cover").ConsumedBytes != 0 {
		t.Fatalf("events %v stats %+v", sh.events, st2)
	}
	if sh.lastMeta.WireOut != uint64(bytes) || len(sh.lastMeta.WindowOut) != 1 {
		t.Fatalf("meters %+v", sh.lastMeta)
	}
}

// A target fills the gap above its window's volume and the final candidate.
func TestCoverTargetFills(t *testing.T) {
	s, p, sh, st := placeSession(t, shaping.Injection{ID: 1, Target: true, To: 200, Place: shaping.PlaceMergeNext})
	if _, err := s.Write(st, make([]byte, 40), false); err != nil {
		t.Fatal(err)
	}
	_, bytes := sendAll(t, s, p)
	if len(sh.events) != 1 || sh.events[0].Kind != shaping.EventInjectionAccepted || bytes > 200 || bytes < 190 {
		t.Fatalf("sent %d events %v", bytes, sh.events)
	}
}

// Proved handshake bytes open the attachment's first lifetime and count in
// a live one, without touching the cover overhead.
func TestCoverHandshakeWireOut(t *testing.T) {
	s, p := channelSession(t, nil, false)
	s.observeHandshake(p.id, 70)
	sh := &placeShaper{}
	s.SetShaper(func(uint64, uint8, int) shaping.Shaper { return sh })
	ps := s.shapeOf(p)
	if ps == nil {
		t.Fatal("no shaping state")
	}
	readings := s.ShapeReadings()
	s.observeHandshake(p.id, 30)
	if ps.obs.wireOut() != 100 || ps.obs.window(0).out != 100 || p.handshakeOut != 0 || !reflect.DeepEqual(s.ShapeReadings(), readings) {
		t.Fatalf("wire_out %d window %d held %d", ps.obs.wireOut(), ps.obs.window(0).out, p.handshakeOut)
	}
}

// The refusal order is fixed: the first applicable reason wins.
func TestCoverRefusalOrder(t *testing.T) {
	all := refusals(0)
	for i := len(coverRefusalOrder) - 1; i >= 0; i-- {
		all.add(coverRefusalOrder[i], true)
		if got := all.first(); got != coverRefusalOrder[i] {
			t.Fatalf("with %v and later reasons: %v", coverRefusalOrder[i], got)
		}
	}
	var r refusals
	r.add(shaping.ReasonOverheadLimit, true)
	r.add(shaping.ReasonInsufficientCredit, true)
	if r.first() != shaping.ReasonInsufficientCredit {
		t.Fatal(r.first())
	}
}

// A new shaping instance keeps the outbound attachment's wire_out; its
// windows start over.
func TestCoverWireOutOutlivesInstance(t *testing.T) {
	s, p, _, st := placeSession(t, shaping.Injection{})
	if _, err := s.Write(st, make([]byte, 40), false); err != nil {
		t.Fatal(err)
	}
	_, bytes := sendAll(t, s, p)
	s.SetShaper(func(uint64, uint8, int) shaping.Shaper { return &placeShaper{} })
	ps := s.shapeOf(p)
	if ps == nil {
		t.Fatal("no shaping state")
	}
	if bytes == 0 || ps.obs.wireOut() != uint64(bytes) || ps.obs.window(0).out != 0 {
		t.Fatalf("sent %d wire_out %d window %d", bytes, ps.obs.wireOut(), ps.obs.window(0).out)
	}
}

// A first-frame intent ends once when its local stream is reset before the
// frame, and when a Join Hello carries the frame.
func TestCoverFirstFrameEnds(t *testing.T) {
	for _, hello := range []bool{false, true} {
		o := &openInject{pad: 10}
		s, _ := injectOpenSession(t, o, openBudget())
		st, err := s.TryOpen(true, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Write(st, make([]byte, 20), false); err != nil {
			t.Fatal(err)
		}
		if _, err := s.PinID(st); err != nil {
			t.Fatal(err)
		}
		if hello {
			if out, _ := s.firstBatch(1000); len(out) == 0 {
				t.Fatal("no first batch")
			}
		} else {
			s.Reset(st, 1)
		}
		feedbackTurn(s)
		if stats := s.ShapingStats(); o.opened != 1 || o.rejected != 1 || o.reason != shaping.ReasonClippedRoom ||
			stats.Injections.ByReason(shaping.ReasonClippedRoom) != 1 {
			t.Fatalf("hello %v: opened %d rejected %d (%v)", hello, o.opened, o.rejected, o.reason)
		}
	}
}

// Our first frame on one pipe ends at once the first-frame intents other
// pipes bound to the stream; only the carrying pipe can merge.
func TestCoverFirstFrameOtherPipe(t *testing.T) {
	s, active, held := heldPipes(t)
	s.peerZmux = true
	if !s.SetShapeBudget(withCover(openBudget(), shaping.Account{Ceiling: 1000, Initial: 1000})) {
		t.Fatal("budget refused")
	}
	shapers := map[uint64]*openInject{}
	s.SetShaper(func(pipe uint64, _ uint8, _ int) shaping.Shaper {
		o := &openInject{pad: 10}
		shapers[pipe] = o
		return o
	})
	for _, p := range []*Pipe{active, held} {
		s.shapeOf(p)
	}
	hold(t, s, held, true)
	st, err := s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(st, make([]byte, 20), false); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PinID(st); err != nil {
		t.Fatal(err)
	}
	if held.sh.req.ID == 0 || active.sh.req.ID == 0 {
		t.Fatal("StreamOpen bound no intent on both pipes")
	}
	pollAll(t, s, active)
	feedbackTurn(s)
	a, h := shapers[active.id], shapers[held.id]
	if h.rejected != 1 || h.reason != shaping.ReasonClippedRoom || held.sh.req.ID != 0 ||
		held.injections.ClippedRoom != 1 || a.accepted != 1 || active.injections.Accepted != 1 {
		t.Fatalf("held rejected %d (%v) accepted %d; active %+v held %+v", h.rejected, h.reason, a.accepted, active.injections, held.injections)
	}
	if st := s.ShapingStats().Injections; st.Accepted != 1 || st.Rejected != 1 || st.ClippedRoom != 1 {
		t.Fatalf("session %+v", st)
	}
}

// A target reserves its increment at the candidate layout, not while it
// waits; the reservation outlives its baseline's expiry and settles in the
// original window.
func TestCoverTargetReservation(t *testing.T) {
	s, p, _, st := placeSession(t, shaping.Injection{ID: 1, Target: true, To: 60, Place: shaping.PlaceMergeNext})
	light := shaping.Lightweight()
	if !s.SetShapeBudget(withCover(light, shaping.Account{Ceiling: 1000, Initial: 1000})) {
		t.Fatal("budget refused")
	}
	if r := account(s, "ongoing").ReservedBytes; r != 0 {
		t.Fatalf("reserved %d while waiting", r)
	}
	if _, err := s.Write(st, make([]byte, 40), false); err != nil {
		t.Fatal(err)
	}
	b := GetBatch()
	defer PutBatch(b)
	if !s.PollTransmit(p.id, 0, b, DefaultBatch, s.now) || b.cover.n == 0 {
		t.Fatal("no cover laid out")
	}
	reserved, second := account(s, "ongoing").ReservedBytes, b.second
	if c := account(s, "cover"); reserved == 0 || len(b.incs) != 1 || reserved != b.incs[0].pay.Left() || c.ReservedBytes != reserved {
		t.Fatalf("reserved %d, cover %+v, increments %d", reserved, c, len(b.incs))
	}
	// The baseline's window passes; the live reservation stays.
	s.SetNow(s.now.Add(Duration(light.Accounts["ongoing"].WindowSeconds+2) * Second))
	if r := account(s, "ongoing").ReservedBytes; r != reserved {
		t.Fatalf("reservation %d after expiry, want %d", r, reserved)
	}
	s.WriteDone(b, b.Len(), nil, s.now)
	// It settles in its dispatch bin, which has left the window.
	if w := account(s, "ongoing"); w.ReservedBytes != 0 || w.ConsumedBytes != reserved || w.WindowBytes != 0 || b.second != second {
		t.Fatalf("window %+v after settlement, bin %d want %d", w, b.second, second)
	}
}
