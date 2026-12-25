package core

import (
	"errors"
	"testing"
)

// openFundingSession returns a session on a budget of limit bytes whose
// working spaces are in use, so a write or an open needs the ledger.
func openFundingSession(t *testing.T, limit uint64) (*Session, *Budget) {
	t.Helper()
	cfg := DefaultConfig()
	cfg.Budget = NewBudget(limit)
	if err := cfg.ReserveReceive(); err != nil {
		t.Fatal(err)
	}
	s := New(cfg, 0)
	if !s.sendMemory.adjust(sendWorkingSpace) || !s.openMemory.adjust(openWorkingSpace) {
		t.Fatal("could not take the working spaces")
	}
	t.Cleanup(func() {
		s.sendMemory.adjust(-sendWorkingSpace)
		s.openMemory.adjust(-openWorkingSpace)
		s.finishClose()
	})
	return s, cfg.Budget
}

// creditStream returns an identified stream that the peer lets send max bytes.
func creditStream(s *Session, credit uint64) *Stream {
	st := s.newStream(true, true)
	st.idSet, st.snd.maxData = true, credit
	return st
}

// Window growth leaves the next local stream funded: auto-tuning never
// takes the budget an open needs.
func TestWindowGrowthLeavesTheNextLocalStreamFunded(t *testing.T) {
	s, budget := openFundingSession(t, 64<<20)
	before := s.conn.win
	s.applyConnWindow(1 << 40) // auto-tuning asks for more than the budget backs
	if s.conn.win <= before {
		t.Fatal("the window did not grow")
	}
	if room := budget.room(); room < s.openFunding() {
		t.Fatalf("growth left %d bytes, an open needs %d", room, s.openFunding())
	}
	st, err := s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatalf("open after growth: %v", err)
	}
	if !st.reservePreamble(int(s.preambleMax())) {
		t.Fatal("the preamble is not funded")
	}
}

// An opener meets a transient shortage at
// once (the try form) and the next release wakes a waiting one.
func TestABidirectionalOpenerRetriesAfterTheBudgetReleases(t *testing.T) {
	s, budget := openFundingSession(t, 64<<20)
	other := budget.room()
	if !budget.TryCharge(other) {
		t.Fatal("could not take the rest of the budget")
	}
	if _, err := s.TryOpen(true, nil, nil); !errors.Is(err, ErrMemoryBudget) {
		t.Fatalf("open during the shortage: %v", err)
	}
	wait := waitOpen(t, s)
	defer wait.Cancel()
	released := wait.Done()
	select {
	case <-released:
		t.Fatal("woken before a release")
	default:
	}
	budget.Release(openMinimum)
	defer budget.Release(other - openMinimum)
	select {
	case <-released:
	default:
		t.Fatal("the release did not wake the opener")
	}
	if budget.TryCharge(1) || !wait.Claim() {
		t.Fatal("open grant was not locked")
	}
	if _, err := s.TryOpen(true, nil, nil); err != nil {
		t.Fatalf("open after the release: %v", err)
	}
}

func TestOpenFundingSurvivesFullBudget(t *testing.T) {
	s, b := openFundingSession(t, 8<<20)
	s.feat.Preamble = true
	s.exchange = awaitingLocal
	s.loc[0].limit = 1
	st, err := s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	extra := b.room()
	if !b.TryCharge(extra) {
		t.Fatal("failed to exhaust budget")
	}
	defer b.Release(extra)
	if !s.allocID(st) || st.snd.preLen != 1 {
		t.Fatal("a funded stream could not open")
	}
}

func TestFixedSendIndexLifecycle(t *testing.T) {
	cfg := DefaultConfig()
	b := NewBudget(16 << 20)
	cfg.Budget = b
	s := admitBudgetSession(t, cfg)
	before := b.Snapshot()
	st, err := s.TryOpen(true, nil, nil)
	if err != nil || b.Snapshot().LiveUniqueBacking != before.LiveUniqueBacking+openMinimum {
		t.Fatal("local open", err, b.Snapshot())
	}
	s.cancelUnopened(st)
	if b.Snapshot().LiveUniqueBacking != before.LiveUniqueBacking {
		t.Fatal("unused local index")
	}
	s.rem[0].limit = 1
	if _, err := s.lookupStream(1, true); err != nil {
		t.Fatal(err)
	}
	v := b.Snapshot()
	if v.Committed != before.Committed || v.LiveUniqueBacking != before.LiveUniqueBacking+directionIndexCost ||
		v.MetadataReserve+directionIndexCost != before.MetadataReserve || v.LiveUniqueBacking != s.Memory().LiveUniqueBacking {
		t.Fatal("implicit open did not use its slot", before, v)
	}
	s.finishClose()
	if b.Used() != 0 || b.Snapshot().LiveUniqueBacking != 0 {
		t.Fatal("index survived close", b.Snapshot())
	}
}
