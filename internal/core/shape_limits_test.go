package core

import (
	"testing"

	"github.com/zmuxio/zmux-go/shaping"
	"github.com/zmuxio/zmux-go/varint"
)

func TestDisableShapingWithoutShaper(t *testing.T) {
	s, p := channelSession(t, nil, false)
	s.SetShapeBudget(shaping.Budget{})
	s.SetShaper(nil)
	if s.shp != nil || p.sh != nil {
		t.Fatal("disabling shaping allocated shaping state")
	}
}

// injectShaper asks for one injection on its start timer.
type injectShaper struct {
	injected []int
	n        int
}

func (x *injectShaper) Capabilities() shaping.Caps { return 0 }
func (x *injectShaper) BeginRecords() shaping.RecordCursor {
	return shaping.RecordFunc(func(shaping.RecordView) shaping.RecordPlan { return shaping.RecordPlan{} })
}
func (x *injectShaper) OnEvent(e *shaping.Event, r *shaping.Effects) {
	switch e.Kind {
	case shaping.EventStart:
		r.Set, r.HasWake, r.Wake = shaping.EffectWake, true, e.Now+1
	case shaping.EventTimer:
		r.Set = shaping.EffectInject
		r.Injection = shaping.Injection{ID: 1, NotBefore: e.Now, PadBytes: x.n}
	case shaping.EventInjectionAccepted:
		x.injected = append(x.injected, e.Len)
		r.Set = shaping.EffectInject
	case shaping.EventInjectionRejected:
		r.Set = shaping.EffectInject
	default: // the other events need no reply
	}
}

// recordSizes returns the sizes of the records of b.
func recordSizes(b *Batch) []int {
	var all []byte
	for _, x := range b.Bufs() {
		all = append(all, x...)
	}
	var out []int
	for len(all) > 0 {
		size, n := varint.ConsumeVarint(all)
		out = append(out, int(size))
		all = all[n+int(size):]
	}
	return out
}

// injectSession shapes a pipe under the limits lim and a budget whose cover
// pays from a balance of ceiling bytes, full at the start.
func injectSession(t *testing.T, lim shaping.Limits, ceiling uint64, n int) (*Session, *Pipe, *injectShaper) {
	t.Helper()
	s, p := channelSession(t, nil, false)
	s.peerZmux = true
	b := withCover(openBudget(), shaping.Account{Ceiling: ceiling, Initial: ceiling})
	if !s.setShapeLimits(lim, &b) {
		t.Fatal("limits refused")
	}
	sh := &injectShaper{n: n}
	s.SetShaper(func(uint64, uint8, int) shaping.Shaper { return sh })
	return s, p, sh
}

func poll(t *testing.T, s *Session, p *Pipe, limit int, now Time) []int {
	t.Helper()
	b := GetBatch()
	defer PutBatch(b)
	defer feedbackTurn(s)
	if !s.PollTransmit(p.id, 0, b, limit, now) {
		return nil
	}
	sizes := recordSizes(b)
	s.WriteDone(b, b.Len(), nil, now)
	return sizes
}

// feedbackTurn dispatches the queued cover feedback, as the owner's next turn
// does.
func feedbackTurn(s *Session) {
	if s.shp == nil {
		return
	}
	s.dispatchFeedback()
}

// NoInjection and NoPadding allow no injection at all.
func TestShapingNoInjection(t *testing.T) {
	for _, lim := range []shaping.Limits{{NoInjection: true}, {NoPadding: true}} {
		s, p, sh := injectSession(t, lim, 5000, 1000)
		now := Time(Second)
		s.HandleTimeout(now)
		poll(t, s, p, DefaultBatch, now)
		if len(sh.injected) != 0 {
			t.Fatalf("%+v: injected %v", lim, sh.injected)
		}
	}
}

// An injection that does not fit the room left in a batch that already
// holds records waits for the next batch, which it leads at full length.
func TestShapingInjectWaitsForBatchRoom(t *testing.T) {
	s, p, sh := injectSession(t, shaping.Limits{}, 5000, 4000)
	s.peer.MaxStreamDataBidiRem = 1 << 20
	s.loc[0].limit = 10
	s.conn.sendMax = 1 << 20
	st, err := s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(st, make([]byte, 64<<10), false); err != nil {
		t.Fatal(err)
	}
	now := Time(Second)
	s.HandleTimeout(now)
	poll(t, s, p, 6000, now)
	if len(sh.injected) != 0 {
		t.Fatalf("injected %v in a batch without room", sh.injected)
	}
	poll(t, s, p, 6000, now)
	if len(sh.injected) != 1 || sh.injected[0] != 4000 {
		t.Fatalf("injected %v, want [4000]", sh.injected)
	}
	if c := s.ShapingStats().Clamped; c != 0 {
		t.Fatalf("clamped %d", c)
	}
}

// A local account required for cover adds a chain: the cover pays from
// both, and the smaller one refuses it; both carry over a replacement of
// the limits.
func TestShapingLocalLimitAddsChain(t *testing.T) {
	local := shaping.Limits{Accounts: map[string]shaping.Account{"host": {Kind: shaping.KindBalance, Ceiling: 100, Initial: 100}},
		Require: []shaping.Requirement{{Account: "host", Classes: []shaping.UnitClass{shaping.ClassCover}}}}
	s, p, sh := injectSession(t, local, 1000, 500)
	now := Time(Second)
	s.HandleTimeout(now)
	poll(t, s, p, DefaultBatch, now)
	if len(sh.injected) != 0 || s.ShapingStats().Injections.InsufficientCredit != 1 {
		t.Fatalf("injected %v, stats %+v", sh.injected, s.ShapingStats().Injections)
	}
	if r := s.ShapeReadings(); r.Local["host"].Left != 100 || r.Accounts["cover"].Left != 1000 || r.Accounts["cover"].ShortBytes != 0 {
		t.Fatalf("readings %+v", r)
	}
	local.Accounts["host"] = shaping.Account{Kind: shaping.KindBalance, Ceiling: 600, Initial: 600}
	if !s.SetShapeLimits(local) {
		t.Fatal("limits refused")
	}
	// The account continues under its new ceiling: Initial is not given again.
	if r := s.ShapeReadings(); r.Local["host"].Left != 100 || r.Accounts["cover"].Left != 1000 {
		t.Fatalf("readings %+v", r)
	}
}
