package core

import (
	"slices"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
)

// openInject asks for cover when a stream gets its identifier.
type openInject struct {
	pad, accepted, rejected, opened int
	reason                          shaping.RuntimeReason
	acceptedID, rejectedID          uint64
	rejectedCost                    int
}

func (o *openInject) Capabilities() shaping.Caps { return shaping.CapStreams }
func (o *openInject) BeginRecords() shaping.RecordCursor {
	return shaping.RecordFunc(func(shaping.RecordView) shaping.RecordPlan { return shaping.RecordPlan{} })
}
func (o *openInject) OnEvent(e *shaping.Event, r *shaping.Effects) {
	switch e.Kind {
	case shaping.EventStreamOpen:
		o.opened++
		if e.PeerUni {
			return // no first frame of ours
		}
		r.Set = shaping.EffectInject
		r.Injection = shaping.Injection{ID: uint64(o.opened), NotBefore: e.Now, PadBytes: o.pad,
			Place: shaping.PlaceMergeStreamFirstFrame, Stream: e.Stream, HasStream: e.HasStream}
	case shaping.EventInjectionAccepted:
		o.accepted++
		o.acceptedID = e.RequestID
	case shaping.EventInjectionRejected:
		o.rejected++
		o.rejectedID, o.rejectedCost = e.RequestID, e.WireCost
		o.reason = e.Reason
	default:
	}
}

// StreamOpen drives cover on its own, with no timer, in or after the record
// of the stream's first frame; it is charged like timer cover, and a refusal costs nothing.
func TestStreamOpenInjects(t *testing.T) {
	now := Time(Second)
	for _, tc := range []struct {
		ceiling uint64
		ok      bool
	}{{1000, true}, {100, false}} {
		s, p := channelSession(t, nil, false)
		s.peerZmux = true
		s.feat.Preamble = false
		if !s.SetShapeBudget(withCover(openBudget(), shaping.Account{Ceiling: tc.ceiling, Initial: tc.ceiling})) {
			t.Fatal("budget refused")
		}
		s.peer.MaxStreamDataBidiRem = 1 << 40
		s.loc[0].limit = 10
		s.conn.sendMax = 1 << 40
		o := &openInject{pad: 500}
		s.SetShaper(func(uint64, uint8, int) shaping.Shaper { return o })
		s.SetNow(now)
		st, err := s.TryOpen(true, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Write(st, make([]byte, 50), false); err != nil {
			t.Fatal(err)
		}
		if d := s.ShapingDeadline(); d != Never && d <= now {
			t.Fatalf("a wake is due before the stream opens: %d", d)
		}
		b := GetBatch()
		if !s.PollTransmit(p.id, 0, b, DefaultBatch, now) {
			t.Fatal("nothing sent")
		}
		// record indexes: cover never goes in a record before the first frame
		kinds := batchFrames(t, b)
		s.WriteDone(b, b.Len(), nil, now)
		PutBatch(b)
		s.HandleTimeout(now) // feedback runs in a later owner turn
		stream, pad := -1, -1
		for i, rec := range kinds {
			for _, k := range rec {
				if k == wire.KindStream && stream < 0 {
					stream = i
				}
				if k == wire.KindPadding && pad < 0 {
					pad = i
				}
			}
		}
		if stream < 0 {
			t.Fatalf("no STREAM frame: %v", kinds)
		}
		st2, c := s.ShapingStats(), account(s, "cover")
		if tc.ok {
			if o.accepted != 1 || pad < stream || c.Left != 499 || c.ConsumedBytes != 501 || c.ReservedBytes != 0 {
				t.Fatalf("accepted %d frames %v cover %+v", o.accepted, kinds, c)
			}
			continue
		}
		if o.rejected != 1 || o.reason != shaping.ReasonInsufficientCredit || pad >= 0 ||
			c.Left != tc.ceiling || c.ConsumedBytes != 0 || c.ReservedBytes != 0 || st2.Injections.Accepted != 0 {
			t.Fatalf("rejected %d (%v) frames %v cover %+v", o.rejected, o.reason, kinds, c)
		}
	}
}

// injectOpenSession is a confirmed channel session shaped by o with a
// funded cover account added to base, which pays the records.
func injectOpenSession(t *testing.T, o *openInject, base shaping.Budget) (*Session, *Pipe) {
	t.Helper()
	s, p := channelSession(t, nil, false)
	s.peerZmux = true
	s.feat.Preamble = false
	s.role, s.roleKnown = RoleInitiator, true
	if !s.SetShapeBudget(withCover(base, shaping.Account{Ceiling: 1000, Initial: 1000})) {
		t.Fatal("budget refused")
	}
	s.peer.MaxStreamDataBidiRem = 1 << 40
	s.peer.MaxStreamDataBidiLoc = 1 << 40
	s.peer.MaxStreamDataUni = 1 << 40
	s.loc[0].limit = 10
	s.conn.sendMax = 1 << 40
	s.SetShaper(func(uint64, uint8, int) shaping.Shaper { return o })
	s.SetNow(Time(Second))
	return s, p
}

// pollRecords sends what is queued at the session's instant and returns the
// frame kinds of each record.
func pollRecords(t *testing.T, s *Session, p *Pipe) [][]wire.Kind {
	t.Helper()
	var all [][]wire.Kind
	for range 8 {
		b := GetBatch()
		if !s.PollTransmit(p.id, 0, b, DefaultBatch, s.now) {
			PutBatch(b)
			break
		}
		all = append(all, batchFrames(t, b)...)
		s.WriteDone(b, b.Len(), nil, s.now)
		PutBatch(b)
	}
	s.HandleTimeout(s.now) // feedback runs in a later owner turn
	return all
}

func hasKind(rec []wire.Kind, k wire.Kind) bool { return slices.Contains(rec, k) }

// A StreamOpen injection that the first frame's record cannot take (the
// overhead allowance leaves it no room) is rejected once with zero charge,
// and no cover follows.
func TestStreamOpenInjectDoesNotFit(t *testing.T) {
	o := &openInject{pad: 500}
	s, p := injectOpenSession(t, o, windowBudget(10, 1, 1, 2*time.Millisecond))
	st, err := s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(st, make([]byte, 50), false); err != nil {
		t.Fatal(err)
	}
	for _, rec := range pollRecords(t, s, p) {
		if hasKind(rec, wire.KindPadding) {
			t.Fatalf("cover sent: %v", rec)
		}
	}
	st2, c := s.ShapingStats(), account(s, "cover")
	if o.rejected != 1 || o.reason != shaping.ReasonOverheadLimit || o.accepted != 0 ||
		st2.Injections.Rejected != 1 || st2.Injections.ByReason(shaping.ReasonOverheadLimit) != 1 ||
		c.ConsumedBytes != 0 || c.ReservedBytes != 0 || c.Left != 1000 {
		t.Fatalf("rejected %d (%v) accepted %d stats %+v cover %+v", o.rejected, o.reason, o.accepted, st2, c)
	}
}

// A peer-opened bidirectional stream: the cover goes in the record that
// carries our first frame on it, sent later, with no timer.
func TestStreamOpenInjectPeerBidi(t *testing.T) {
	o := &openInject{pad: 100}
	s, p := injectOpenSession(t, o, openBudget())
	if err := onStreamTest(s, &wire.Frame{Kind: wire.KindStream, StreamID: 1, Data: []byte("hi")}); err != nil {
		t.Fatal(err)
	}
	for _, rec := range pollRecords(t, s, p) {
		if hasKind(rec, wire.KindPadding) {
			t.Fatalf("cover before our first frame: %v", rec)
		}
	}
	if o.accepted+o.rejected != 0 {
		t.Fatalf("decided before our first frame: accepted %d rejected %d", o.accepted, o.rejected)
	}
	st, ok := s.TryAccept(true)
	if !ok {
		t.Fatal("no stream")
	}
	if _, err := s.Write(st, []byte("reply"), false); err != nil {
		t.Fatal(err)
	}
	merged := false
	for _, rec := range pollRecords(t, s, p) {
		if hasKind(rec, wire.KindPadding) {
			if !hasKind(rec, wire.KindStream) {
				t.Fatalf("cover in a record of its own: %v", rec)
			}
			merged = true
		}
	}
	if c := account(s, "cover"); !merged || o.accepted != 1 || o.rejected != 0 || c.ConsumedBytes == 0 {
		t.Fatalf("merged %v accepted %d rejected %d cover %+v", merged, o.accepted, o.rejected, c)
	}
}

// A peer-opened unidirectional stream creates no intent: nothing is
// rejected or charged.
func TestStreamOpenInjectPeerUni(t *testing.T) {
	o := &openInject{pad: 100}
	s, p := injectOpenSession(t, o, openBudget())
	if err := onStreamTest(s, &wire.Frame{Kind: wire.KindStream, StreamID: 3, Data: []byte("hi")}); err != nil {
		t.Fatal(err)
	}
	if o.opened != 1 {
		t.Fatalf("StreamOpen delivered %d times", o.opened)
	}
	for _, rec := range pollRecords(t, s, p) {
		if hasKind(rec, wire.KindPadding) {
			t.Fatalf("cover sent: %v", rec)
		}
	}
	st, c := s.ShapingStats(), account(s, "cover")
	if o.accepted+o.rejected != 0 || st.Injections.Rejected != 0 || st.Injections.Accepted != 0 || c.ConsumedBytes != 0 || c.ReservedBytes != 0 || c.Left != 1000 {
		t.Fatalf("accepted %d rejected %d stats %+v cover %+v", o.accepted, o.rejected, st, c)
	}
}

func TestStreamOpenInjectPeerBidiClosedBeforeWrite(t *testing.T) {
	o := &openInject{pad: 100}
	s, p := injectOpenSession(t, o, openBudget())
	if err := onStreamTest(s, &wire.Frame{Kind: wire.KindStream, StreamID: 1, Data: []byte("hi")}); err != nil {
		t.Fatal(err)
	}
	st, ok := s.TryAccept(true)
	if !ok {
		t.Fatal("could not close peer stream")
	}
	s.Release(st)
	for _, rec := range pollRecords(t, s, p) {
		if hasKind(rec, wire.KindPadding) {
			t.Fatalf("cover after close: %v", rec)
		}
	}
	stats, c := s.ShapingStats(), account(s, "cover")
	if o.rejected != 1 || o.rejectedID != 1 || o.rejectedCost != 0 || o.reason != shaping.ReasonClippedRoom ||
		stats.Injections.Rejected != 1 || stats.Injections.Accepted != 0 || c.ConsumedBytes != 0 || c.ReservedBytes != 0 {
		t.Fatalf("rejected %d (%v), stats %+v cover %+v", o.rejected, o.reason, stats, c)
	}
}

func TestStreamOpenInjectReplacementRejectsFirst(t *testing.T) {
	o := &openInject{pad: 100}
	s, p := injectOpenSession(t, o, openBudget())
	for _, id := range []uint64{1, 5} {
		if err := onStreamTest(s, &wire.Frame{Kind: wire.KindStream, StreamID: id, Data: []byte("hi")}); err != nil {
			t.Fatal(err)
		}
	}
	s.HandleTimeout(s.now)
	stats, c := s.ShapingStats(), account(s, "cover")
	if o.rejected != 1 || o.rejectedID != 1 || o.rejectedCost != 0 || o.reason != shaping.ReasonClippedRoom ||
		stats.Injections.Rejected != 1 || stats.Injections.Accepted != 0 || c.ConsumedBytes != 0 || c.ReservedBytes != 0 {
		t.Fatalf("rejected %d (%v), stats %+v cover %+v", o.rejected, o.reason, stats, c)
	}
	for _, wantCover := range []bool{false, true} {
		st, ok := s.TryAccept(true)
		if !ok {
			t.Fatal("no peer stream")
		}
		if _, err := s.Write(st, []byte("reply"), false); err != nil {
			t.Fatal(err)
		}
		recs := pollRecords(t, s, p)
		if got := slices.ContainsFunc(recs, func(rec []wire.Kind) bool { return hasKind(rec, wire.KindPadding) }); got != wantCover {
			t.Fatalf("want cover %v, records %v", wantCover, recs)
		}
	}
	if o.rejected != 1 || o.accepted != 1 || o.acceptedID != 2 {
		t.Fatalf("rejected %d, accepted %d", o.rejected, o.accepted)
	}
}
