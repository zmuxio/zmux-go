package core

import (
	"math"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go/internal/recordtest"
	"github.com/zmuxio/zmux-go/internal/shapeacct"
	"github.com/zmuxio/zmux-go/shaping"
)

// fixedPlan plans the same record every time and counts dropped injections.
type fixedPlan struct {
	plan     shaping.RecordPlan
	inject   int
	dropped  int
	injected int
	caps     shaping.Caps
	meters   shaping.Meters
}

func (f *fixedPlan) Capabilities() shaping.Caps { return shaping.CapPlan | f.caps }
func (f *fixedPlan) BeginRecords() shaping.RecordCursor {
	return recordtest.Begin(f, (*fixedPlan).sample)
}
func (f *fixedPlan) sample(v *shaping.RecordView, p *shaping.RecordPlan) {
	*p = f.plan
	f.meters = v.Meters
}
func (f *fixedPlan) OnEvent(e *shaping.Event, r *shaping.Effects) {
	switch e.Kind {
	case shaping.EventStart:
		if f.inject > 0 {
			r.Set, r.HasWake, r.Wake = shaping.EffectWake, true, e.Now+time.Microsecond
		}
	case shaping.EventTimer:
		if f.inject > 0 {
			r.Set = shaping.EffectInject
			r.Injection = shaping.Injection{ID: 1, NotBefore: e.Now, PadBytes: f.inject}
		}
	case shaping.EventInjectionAccepted:
		f.injected++
		r.Set = shaping.EffectInject
	case shaping.EventInjectionRejected:
		f.dropped++
		r.Set = shaping.EffectInject
	default:
	}
}

// mustShape is the shaper state of p, which a budgetSession pipe has.
func mustShape(t *testing.T, s *Session, p *Pipe) *pipeShape {
	t.Helper()
	ps := s.shapeOf(p)
	if ps == nil {
		t.Fatal("pipe has no shaper")
	}
	return ps
}

func budgetSession(t *testing.T, l shaping.Limits, b shaping.Budget, f *fixedPlan) (*Session, *Pipe, *Stream) {
	t.Helper()
	s, p := channelSession(t, nil, false)
	s.peerZmux = true
	if !s.setShapeLimits(l, &b) {
		t.Fatal("budget refused")
	}
	s.peer.MaxStreamDataBidiRem = 1 << 40
	s.loc[0].limit = 10
	s.conn.sendMax = 1 << 40
	s.SetShaper(func(uint64, uint8, int) shaping.Shaper { return f })
	st, err := s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	return s, p, st
}

// Accompanying padding and splits pay from the record charge alone: an
// empty cover balance neither refuses them nor is drawn on.
func TestAccompanyingNeverRefused(t *testing.T) {
	f := &fixedPlan{plan: shaping.RecordPlan{MaxLen: 200}}
	f.plan.PadTo = 200
	s, p, st := budgetSession(t, shaping.Limits{}, withCover(openBudget(), shaping.Account{Ceiling: 1, Initial: 1}), f)
	if _, err := s.Write(st, make([]byte, 50), false); err != nil {
		t.Fatal(err)
	}
	now := Time(Second)
	s.SetNow(now)
	sizes := poll(t, s, p, DefaultBatch, now)
	if len(sizes) == 0 || sizes[0] < 190 {
		t.Fatalf("sizes %v", sizes)
	}
	if got := s.ShapingStats(); account(s, "open").ConsumedBytes == 0 || got.Injections.Rejected != 0 {
		t.Fatalf("stats %+v", got)
	}
	if c := account(s, "cover"); c.Left != 1 || c.ConsumedBytes != 0 {
		t.Fatalf("cover drawn on by padding: %+v", c)
	}
}

// A len injection over what its charge admits is refused whole, standalone
// or merged, and comes back to the machine; one within it goes and pays.
func TestInjectionCharged(t *testing.T) {
	now := Time(Second)
	cover := func(n uint64) shaping.Budget {
		return withCover(openBudget(), shaping.Account{Ceiling: n, Initial: n})
	}
	// a record of PADDING only
	f := &fixedPlan{inject: 500}
	s, p, _ := budgetSession(t, shaping.Limits{}, cover(100), f)
	s.SetNow(now)
	s.shapeTimeout(now)
	poll(t, s, p, DefaultBatch, now)
	if c := account(s, "cover"); f.dropped != 1 || f.injected != 0 || c.Left != 100 || c.ConsumedBytes != 0 {
		t.Fatalf("dropped %d injected %d cover %+v", f.dropped, f.injected, c)
	}
	f = &fixedPlan{inject: 500}
	s, p, _ = budgetSession(t, shaping.Limits{}, cover(600), f)
	s.SetNow(now)
	s.shapeTimeout(now)
	poll(t, s, p, DefaultBatch, now)
	if c := account(s, "cover"); f.injected != 1 || c.Left >= 600 || c.ConsumedBytes != 600-c.Left || s.ShapingStats().Injections.Accepted != 1 {
		t.Fatalf("injected %d cover %+v", f.injected, c)
	}
	// merged into the open record: refused before anything changes
	f = &fixedPlan{inject: 500}
	s, p, st := budgetSession(t, shaping.Limits{}, cover(100), f)
	if _, err := s.Write(st, make([]byte, 50), false); err != nil {
		t.Fatal(err)
	}
	s.SetNow(now)
	s.shapeTimeout(now)
	sizes := poll(t, s, p, DefaultBatch, now)
	if f.dropped != 1 || len(sizes) != 1 || sizes[0] > 200 {
		t.Fatalf("dropped %d sizes %v", f.dropped, sizes)
	}
	// merged and paid for: its padding and the Size growth, proved once
	f = &fixedPlan{inject: 500}
	s, p, st = budgetSession(t, shaping.Limits{}, cover(1000), f)
	if _, err := s.Write(st, make([]byte, 50), false); err != nil {
		t.Fatal(err)
	}
	s.SetNow(now)
	s.shapeTimeout(now)
	poll(t, s, p, DefaultBatch, now)
	if c := account(s, "cover"); f.injected != 1 || c.Left != 499 || c.ConsumedBytes != 501 || c.ReservedBytes != 0 {
		t.Fatalf("injected %d cover %+v", f.injected, c)
	}
}

// A shaper that keeps a refused injection is not asked again at once.
type keepInject struct{ events int }

func (k *keepInject) Capabilities() shaping.Caps { return 0 }
func (k *keepInject) BeginRecords() shaping.RecordCursor {
	return shaping.RecordFunc(func(shaping.RecordView) shaping.RecordPlan { return shaping.RecordPlan{} })
}
func (k *keepInject) OnEvent(e *shaping.Event, r *shaping.Effects) {
	switch e.Kind {
	case shaping.EventStart:
		r.Set, r.HasWake, r.Wake = shaping.EffectWake, true, e.Now+time.Microsecond
	case shaping.EventTimer:
		r.Set = shaping.EffectInject
		r.Injection = shaping.Injection{ID: 1, NotBefore: e.Now, PadBytes: 100}
	default:
	}
	if e.Kind == shaping.EventInjectionRejected {
		k.events++
	}
}

func TestDroppedInjectionKeptDoesNotSpin(t *testing.T) {
	s, p := channelSession(t, nil, false)
	s.peerZmux = true
	s.cfg.ShapeLimits.NoInjection = true
	k := &keepInject{}
	s.SetShaper(func(uint64, uint8, int) shaping.Shaper { return k })
	now := Time(Second)
	s.SetNow(now)
	s.shapeTimeout(now)
	poll(t, s, p, DefaultBatch, now)
	s.shapeTimeout(now)
	poll(t, s, p, DefaultBatch, now)
	if k.events != 1 {
		t.Fatalf("%d drops at one instant", k.events)
	}
	if d := s.ShapingDeadline(); d <= now {
		t.Fatalf("deadline %d at %d", d, now)
	}
}

// Extreme answers from a Shaper bound what they ask and never panic.
func TestShapeExtremes(t *testing.T) {
	for _, md := range []time.Duration{0, 1, time.Second} {
		f := &fixedPlan{caps: shaping.CapBudget}
		f.plan.Delay = math.MaxInt64
		f.plan.Pad, f.plan.PadTo, f.plan.PadMultiple, f.plan.MaxLen = math.MaxInt32, math.MaxInt32, math.MaxInt32, 1
		f.plan.Effects = shaping.Effects{Set: shaping.EffectGate, PauseUntil: math.MaxInt64, Rate: 1, Burst: math.MaxUint64}
		lim := shaping.Limits{MaxAddedDelay: md}
		if md == 0 {
			lim.MaxAddedDelay = -1
		}
		big := shaping.Account{Ceiling: shaping.MaxAccountInitial, Initial: shaping.MaxAccountInitial, PerSec: shaping.MaxAccountRate}
		s, p, st := budgetSession(t, lim, withCover(windowBudget(10, 1_000_000, shaping.MaxAccountInitial, time.Hour), big), f)
		if _, err := s.Write(st, make([]byte, 5000), false); err != nil {
			t.Fatal(err)
		}
		for i := range 50 {
			now := Time(i) * Time(100*time.Millisecond)
			s.SetNow(now)
			s.shapeTimeout(now)
			poll(t, s, p, DefaultBatch, now)
			_ = s.ShapingDeadline()
		}
		s.shp.stats.StallSpent = math.MaxInt64
		s.shp.addStall(time.Hour)
		if s.shp.stats.StallSpent != math.MaxInt64 {
			t.Fatal("stall wrapped")
		}
		s.SetShapeLimits(shaping.Limits{Accounts: map[string]shaping.Account{"zero": {Kind: shaping.KindBalance, PerSec: shaping.MaxAccountRate}},
			Require: []shaping.Requirement{{Account: "zero"}}})
	}
	b := tokenBucket{rate: 1, burst: 1 << 53}
	b.reset(0)
	b.tokens = -(1 << 62)
	if _, ok := b.release(); ok {
		t.Log("release in range")
	}
}

// A shaped pipe reads its meters, and an increment is paid and settled,
// without allocating.
func TestMetersNoAllocs(t *testing.T) {
	f := &fixedPlan{caps: shaping.CapBudget}
	f.plan.Pad = 10
	s, p, _ := budgetSession(t, shaping.Limits{}, shaping.Budget{}, f)
	ps := mustShape(t, s, p)
	ps.meters()
	var sink shaping.Meters
	n := testing.AllocsPerRun(100, func() {
		sink = ps.meters()
		var pm shapeacct.Payment
		b := s.book()
		b.Pay(&pm, scopeOf(p), s.payCharge(shaping.ClassRecord, 0), 1)
		b.Commit(&pm)
		b.Prove(&pm, 1)
		b.Settle(&pm)
	})
	if n != 0 {
		t.Fatalf("%v allocations", n)
	}
	if len(sink.Accounts) != 2 || sink.StallLeft != math.MaxUint64 {
		t.Fatalf("%+v", sink)
	}
}

// A first batch's new bytes are sent bytes: session credit and the retention count
// them once, and what the batch carried goes again as reinjected information.
func TestFirstBatchChargesCreditOnce(t *testing.T) {
	s := capacityMP()
	s.peer.MaxStreamDataBidiRem = 1 << 20
	s.loc[0].limit = 10
	s.conn.sendMax = 10000
	st, err := s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(st, make([]byte, 6000), false); err != nil {
		t.Fatal(err)
	}
	out, own := s.firstBatch(4000)
	carried := st.snd.sent
	if len(out) == 0 || own != carried || carried == 0 || s.conn.sent != carried || s.mp.retained != carried {
		t.Fatalf("batch %d: sent %d, session %d, retained %d", len(out), carried, s.conn.sent, s.mp.retained)
	}
	if m := st.snd.mps; m == nil || m.resend.len() != 1 || m.resend.first().lo != 0 || m.resend.first().hi != carried {
		t.Fatalf("not owed again: %+v", st.snd.mps)
	}
	// A later batch carries the same bytes: only what is new counts.
	s.firstBatch(4000)
	if s.conn.sent != st.snd.sent || st.snd.sent != carried {
		t.Fatalf("charged again: session %d, sent %d, was %d", s.conn.sent, st.snd.sent, carried)
	}
	// New bytes stay within the session's credit.
	s.conn.sendMax = carried + 10
	s.firstBatch(8000)
	if s.conn.sent != carried+10 {
		t.Fatalf("beyond the credit: %d, limit %d", s.conn.sent, carried+10)
	}
}
