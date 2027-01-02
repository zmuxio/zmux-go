package core

import (
	"errors"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go/shaping"
)

// waitModel charges every queued datagram on its own, by examining the
// whole queue whenever a hold begins.
type waitModel struct {
	spent   map[uint64]Duration
	charged map[uint64]bool
	stall   Duration
	at      Time
}

// advance charges the interval up to now under the hold of the last turn.
func (m *waitModel) advance(f *datagramFlow, now Time) {
	if f != nil && f.delay.pipe != nil {
		for i := range f.queue {
			if o := &f.queue[i]; m.charged[o.admission] {
				d := Duration(heldDelay(m.at, min(f.delay.end(), o.deadline), now))
				m.spent[o.admission] += d
				m.stall += d
			}
		}
	}
	m.at = now
}

func (m *waitModel) observe(s *Session, f *datagramFlow) {
	clear(m.charged)
	if f == nil || f.delay.pipe == nil {
		return
	}
	for i := range f.queue {
		if o := &f.queue[i]; s.holdable(o, i == 0) {
			m.charged[o.admission] = true
		}
	}
}

func (m *waitModel) check(t *testing.T, s *Session, f *datagramFlow) {
	t.Helper()
	stall := Duration(s.shp.stats.StallSpent)
	longest := Duration(s.shp.stats.MaxAddedDelay)
	if f != nil {
		want := emptyWaits()
		waiting := 0
		for i := range f.queue {
			o := &f.queue[i]
			want = want.join(o.waitSummary())
			if o.wait.waiting {
				waiting++
			}
			if got := f.waited(o, s.now); got != m.spent[o.admission] {
				t.Fatalf("member %d of %d waited %v, want %v", i, len(f.queue), got, m.spent[o.admission])
			}
			longest = max(longest, m.spent[o.admission])
		}
		if f.waits() != want || f.waiting != waiting || f.sampled > len(f.queue) || f.front > len(f.queue) {
			t.Fatalf("summary %+v, want %+v; waiting %d, want %d", f.waits(), want, f.waiting, waiting)
		}
		stall += f.holding(s.now) * Duration(f.waiting)
	}
	if stall != m.stall || longest > s.delayLimit() {
		t.Fatalf("stall %v, want %v; longest %v of %v", stall, m.stall, longest, s.delayLimit())
	}
}

// The constant-time accounts agree with charging every member on its own,
// whatever arrives, leaves, expires or stops fitting its path.
func TestDatagramWaitsMatchEachMember(t *testing.T) {
	deepest, held := 0, Duration(0)
	for seed := range uint64(40) {
		r := rand.New(rand.NewPCG(seed, 1))
		s, p := channelSession(t, &testChannel{max: 1200}, true)
		s.cfg.DgramTarget = 0
		sh := &completionShaper{caps: shaping.CapDatagramPlan}
		sh.prepare = func(_ *shaping.DatagramView, plan *shaping.DatagramPlan) {
			plan.Delay = time.Duration(r.IntN(3)) * 300 * time.Microsecond
		}
		if !s.ConfigureShaper(func(uint64, uint8, int) shaping.Shaper { return sh }, new(windowBudget(1, 0, 0, 2*time.Millisecond))) {
			t.Fatal("budget refused")
		}
		flow := func() *datagramFlow {
			if s.dg == nil {
				return nil
			}
			return s.dg.flows[nil]
		}
		m := &waitModel{spent: make(map[uint64]Duration), charged: make(map[uint64]bool), at: s.now}
		for range 400 {
			if r.IntN(2) == 0 {
				now := s.now.Add(Duration(r.IntN(200)) * Microsecond)
				m.advance(flow(), now)
				s.SetNow(now)
			}
			use := p.chUse
			switch op := r.IntN(12); {
			case op < 6:
				o := DatagramOptions{Carrier: uint8(r.IntN(2)) * DatagramRequireNative}
				if r.IntN(3) == 0 {
					o.TTL, o.DeadlineMode = Duration(1+r.IntN(3000))*Microsecond, DatagramDeadlineAfter
				}
				if err := s.TrySendDatagram(nil, 0, make([]byte, r.IntN(1000)), o, s.now); err != nil &&
					!errors.As(err, new(DatagramDroppedError)) && !errors.As(err, new(*DatagramTooLargeError)) {
					t.Fatal(err)
				}
			case op < 10:
				if r.IntN(4) == 0 {
					use.Room = []int{0, 500, 1200}[r.IntN(3)]
				}
				out, _ := s.PollChannel(p.id, use, nil, s.now)
				s.ChannelDone(out, s.now)
			case op == 10:
				s.expireDatagramSends(s.now)
			default:
				if f := flow(); f != nil {
					s.dropDatagrams(f, func(*outDgram) (DatagramDropReason, bool) { return "", r.IntN(4) == 0 })
				}
			}
			m.observe(s, flow())
			m.check(t, s, flow())
			if f := flow(); f != nil {
				deepest = max(deepest, f.waiting)
			}
		}
		held += m.stall
		s.finishClose()
	}
	if deepest < 10 || held < Second {
		t.Fatalf("at most %d members waited together, %v in all", deepest, held)
	}
}

func TestFIFOFilter(t *testing.T) {
	var q fifo[int]
	for i := range 100 {
		q.push(i)
	}
	q.drop(20)
	if n := q.filter(func(i int, v *int) bool { return i != 0 && *v%3 != 0 }); n != 28 || q.n != 52 {
		t.Fatalf("took out %d, left %d", n, q.n)
	}
	var got, want []int
	for q.n != 0 {
		got = append(got, q.pop())
	}
	for i := 21; i < 100; i++ {
		if i%3 != 0 {
			want = append(want, i)
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("left %v", got)
	}
}
