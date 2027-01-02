package core

import (
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// windowSession receives streams with plain reads, as an acceptor whose
// peer opened them.
type windowSession struct {
	*Session
	t   *testing.T
	buf []byte
}

func newWindowSession(t *testing.T, change func(*Config)) *windowSession {
	t.Helper()
	cfg := DefaultConfig()
	if change != nil {
		change(&cfg)
	}
	s := admitBudgetSession(t, cfg)
	s.exchange = awaitingLocal
	s.SetNow(Time(Second))
	return &windowSession{s, t, make([]byte, 1<<20)}
}

func (s *windowSession) feed(id, n uint64, fin bool) *Stream {
	s.t.Helper()
	off := uint64(0)
	if st := s.streams[id]; st != nil {
		off = st.rcv.highest
	}
	f := wire.Frame{Kind: wire.KindStream, StreamID: id, Offset: off, Data: s.buf[:n], Fin: fin}
	if err := onStreamTest(s.Session, &f); err != nil {
		s.t.Fatal(err)
	}
	return s.streams[id]
}

func (s *windowSession) take(st *Stream, n uint64) {
	s.t.Helper()
	if got, _, err := s.Read(st, s.buf[:n]); uint64(got) != n || err != nil {
		s.t.Fatalf("read %d of %d: %v", got, n, err)
	}
	publishReceiveCredit(s.Session)
}

func (s *windowSession) want(st *Stream, stream, conn uint64) {
	s.t.Helper()
	if st.rcv.window != stream || s.conn.win != conn {
		s.t.Fatalf("windows %d/%d, want %d/%d", st.rcv.window, s.conn.win, stream, conn)
	}
}

const testWindow, testConnWindow = 256 << 10, 1 << 20 // the defaults

func TestWindowGrowth(t *testing.T) {
	s := newWindowSession(t, nil)
	st := s.feed(1, testWindow/4, false)
	s.take(st, testWindow/4-1)
	s.want(st, testWindow, testConnWindow)
	s.take(st, 1)
	s.want(st, 2*testWindow, testConnWindow)
	// Each window grows after a quarter of itself.
	s.feed(1, testWindow/2, false)
	s.take(st, testWindow/2-1)
	s.want(st, 2*testWindow, testConnWindow)
	s.take(st, 1)
	s.want(st, 4*testWindow, testConnWindow)
	for range 4 {
		s.feed(1, testWindow/4, false)
		s.take(st, testWindow/4)
	}
	s.want(st, 8*testWindow, 2*testConnWindow)
}

func TestWindowGrowthBehind(t *testing.T) {
	s := newWindowSession(t, nil)
	st := s.feed(1, testWindow/2+1, false)
	s.take(st, testWindow/2)
	for range 20 {
		s.feed(1, testWindow/2, false)
		s.take(st, testWindow/2)
	}
	s.want(st, testWindow, testConnWindow)
	s.take(st, 1)
	s.want(st, 2*testWindow, 2*testConnWindow)
}

// A quarter read in more than growthTrips round trips does not grow a
// window. The round trip is the one known when the period begins.
func TestWindowGrowthSpan(t *testing.T) {
	s := newWindowSession(t, nil)
	var st *Stream
	eighths := func(n int, step Duration) {
		for range n {
			s.SetNow(s.now.Add(step))
			st = s.feed(1, testWindow/8, false)
			s.take(st, testWindow/8)
		}
	}
	for _, rtt := range []Duration{Millisecond, 100 * Millisecond, 10 * Millisecond} {
		s.SetCarrierMinRTT(rtt)
		// A pause does not count: the first quarter after it is in time.
		s.SetNow(s.now.Add(60 * Second))
		w := testWindow
		if st != nil {
			w = int(st.rcv.window)
		}
		eighths(100, growthTrips*rtt+1)
		s.want(st, uint64(w), testConnWindow)
	}
	s.SetNow(s.now.Add(60 * Second))
	eighths(2, 10*Millisecond)
	s.want(st, 2*testWindow, testConnWindow)
}

// The peer's report that it ran out of credit lets a window grow at any
// pace, once.
func TestWindowGrowthRanOut(t *testing.T) {
	s := newWindowSession(t, nil)
	st := s.feed(1, 1, false)
	s.take(st, 1)
	slow := func() {
		for range 8 {
			s.SetNow(s.now.Add(Second))
			s.feed(1, testWindow/8, false)
			s.take(st, testWindow/8)
		}
	}
	slow()
	s.want(st, testWindow, testConnWindow)
	for w := uint64(testWindow); w <= 2*testWindow; w *= 2 {
		f := wire.Frame{Kind: wire.KindStreamDataBlocked, StreamID: 1, Value: st.rcv.adv}
		if err := s.dispatch(new(Pipe), &f, Input{}); err != nil {
			t.Fatal(err)
		}
		slow()
		slow()
		s.want(st, 2*w, testConnWindow)
	}
}

func TestWindowGrowthLimits(t *testing.T) {
	s := newWindowSession(t, func(c *Config) {
		c.StreamWindowCap, c.ConnWindowCap = 3*testWindow, testConnWindow+1
	})
	a, b := s.feed(1, 1, false), s.feed(5, 1, false)
	s.take(a, 1)
	s.take(b, 1)
	if err := s.SetReceiveWindow(b, testWindow, 0); err != nil {
		t.Fatal(err)
	}
	for range 40 {
		for _, st := range []*Stream{a, b} {
			s.feed(st.id, testWindow/4, false)
			s.take(st, testWindow/4)
		}
	}
	s.want(a, 3*testWindow, testConnWindow+1)
	s.want(b, testConnWindow+1, testConnWindow+1) // its own setting has no cap
	// A stream without more data to come keeps its window.
	c := s.feed(9, testWindow, true)
	s.take(c, testWindow)
	if c.rcv.window != testWindow {
		t.Fatal("window grew after FIN", c.rcv.window)
	}
}

// An unread stream neither stops the others nor the session.
func TestWindowGrowthUnreadStream(t *testing.T) {
	s := newWindowSession(t, nil)
	idle := s.feed(1, testWindow, false)
	st := s.feed(5, 1, false)
	s.take(st, 1)
	for range 64 {
		s.feed(5, testWindow/4, false)
		s.take(st, testWindow/4)
	}
	if idle.rcv.window != testWindow || st.rcv.window < 32*testWindow || s.conn.win < 8*testConnWindow {
		t.Fatal("windows", idle.rcv.window, st.rcv.window, s.conn.win)
	}
}

// Short streams fit their windows. Together they need a larger session
// window only once the peer runs out of it.
func TestWindowGrowthShortStreams(t *testing.T) {
	s := newWindowSession(t, func(c *Config) { c.Local.MaxStreamsBidi = 1 << 12 })
	const size = 4 << 10
	id := uint64(1)
	run := func() {
		for range testConnWindow / 4 / size {
			s.take(s.feed(id, size, true), size)
			id += 4
		}
	}
	for range 4 {
		run()
	}
	if s.conn.win != testConnWindow {
		t.Fatal("short streams grew the session window", s.conn.win)
	}
	for range 2 {
		f := wire.Frame{Kind: wire.KindDataBlocked, Value: s.conn.adv}
		if err := s.dispatch(new(Pipe), &f, Input{}); err != nil {
			t.Fatal(err)
		}
		win := s.conn.win
		run()
		run()
		if s.conn.win != 2*win {
			t.Fatalf("session window %d after a report at %d", s.conn.win, win)
		}
	}
}

// Multipath delivers out of order. What lies behind a gap cannot be read,
// so it says nothing about the reader.
func TestWindowGrowthGap(t *testing.T) {
	s := newWindowSession(t, func(c *Config) { c.Local.Has |= wire.HasMultipath })
	s.feat.Multipath = true
	st := s.feed(1, testWindow/4, false)
	f := wire.Frame{Kind: wire.KindStream, StreamID: 1, Offset: testWindow / 2, Data: s.buf[:testWindow/4]}
	if err := onStreamTest(s.Session, &f); err != nil {
		t.Fatal(err)
	}
	s.take(st, testWindow/4)
	s.want(st, 2*testWindow, testConnWindow)
}

// Growth pauses from the buffer cap until half of it was read.
func TestWindowGrowthPause(t *testing.T) {
	s := newWindowSession(t, func(c *Config) {
		c.Local.MaxStreamsBidi, c.Local.MaxStreamsUni = 8, 0
		c.StagedUni = false
		c.ConnWindowCap = 2 << 20
	})
	half := s.bufferCap() / 2
	s.bufAdd(2 * half)
	if s.mayGrow() {
		t.Fatal("growth at the cap")
	}
	s.bufSub(half)
	if s.mayGrow() {
		t.Fatal("growth at half the cap")
	}
	s.bufSub(1)
	if !s.mayGrow() {
		t.Fatal("no growth below half the cap")
	}
	s.bufAdd(half)
	if !s.mayGrow() {
		t.Fatal("paused below the cap")
	}
	s.bufSub(2*half - 1)
}

// A listener's sessions keep what they were granted. Sessions that come
// later still get in.
func TestWindowGrowthListener(t *testing.T) {
	const limit = 64 << 20
	b := NewBudget(limit)
	shared := func(c *Config) { c.Budget = c.RegisterListener(b, 0) }
	var all []*windowSession
	for range 6 {
		all = append(all, newWindowSession(t, shared))
	}
	before := b.Used()
	for _, s := range all {
		for range 512 {
			s.take(s.feed(1, testWindow/4, false), testWindow/4)
		}
	}
	// Turnover of a record per session may come on top of the windows.
	if used := b.Used(); used < 2*before || used > limit*3/4+6*receiveCreditCost*wire.MaxRecordSize {
		t.Fatal("used", before, used)
	}
	newWindowSession(t, shared)
}

func TestTunePredicateReplacement(t *testing.T) {
	s := &Session{}
	s.cfg.WindowPredicate = true
	s.conn.win = 1 << 20
	s.growConnWindow(2 << 20)
	w, _, ok := s.WindowProposal()
	if !ok {
		t.Fatal("missing proposal")
	}
	s.cancelGrowth()
	s.growConnWindow(w)
	s.ApplyWindowProposal(w, true)
	if s.conn.win != 1<<20 || !s.HasWindowProposal() {
		t.Fatal("stale approval", s.conn.win)
	}
	// The replacement can ask for the same size at the same instant.
	// Only its own approval should consume the proposal and grow credit.
	fresh, delta, ok := s.WindowProposal()
	if !ok || fresh != w || delta != w-s.conn.win {
		t.Fatal("replacement proposal", fresh, delta, ok)
	}
	s.ApplyWindowProposal(fresh, true)
	if s.conn.win != w || s.HasWindowProposal() {
		t.Fatal("fresh approval", s.conn.win)
	}
}

// After a refusal another quarter of the window asks again.
func TestWindowGrowthRefusal(t *testing.T) {
	s := newWindowSession(t, func(c *Config) { c.WindowPredicate = true })
	for round := range 3 {
		for range 4 {
			s.take(s.feed(1, testWindow/4, false), testWindow/4)
		}
		w, delta, ok := s.WindowProposal()
		if !ok || w != 2*testConnWindow || delta != testConnWindow {
			t.Fatal("proposal", round, w, delta, ok)
		}
		s.ApplyWindowProposal(w, round == 2)
	}
	if s.conn.win != 2*testConnWindow || s.HasWindowProposal() {
		t.Fatal("window", s.conn.win)
	}
}

func TestWindowGrowthAllocations(t *testing.T) {
	var s Session
	var st Stream
	st.rcv.window, s.conn.win = testWindow, testConnWindow
	s.cfg.Local.MaxStreamDataUni = testWindow
	n := testing.AllocsPerRun(1000, func() {
		s.now = s.now.Add(Millisecond)
		st.rcv.readOff += testWindow
		s.tuneRead(&st, testWindow)
	})
	if n != 0 || st.rcv.window == testWindow {
		t.Fatal("allocations", n, "window", st.rcv.window)
	}
}
