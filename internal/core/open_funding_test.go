package core

import (
	"errors"
	"testing"
)

// openFundingSession returns a session on a budget of limit bytes whose
// send working space is in use, so an open's preamble needs the ledger.
func openFundingSession(t *testing.T, limit uint64) (*Session, *Budget) {
	t.Helper()
	cfg := DefaultConfig()
	cfg.Budget = NewBudget(limit)
	if err := cfg.ReserveReceive(); err != nil {
		t.Fatal(err)
	}
	s := New(cfg, 0)
	if !s.sendMemory.adjust(s.sendMemory.available.Load()) {
		t.Fatal("could not take the send working space")
	}
	t.Cleanup(func() { s.finishClose() })
	return s, cfg.Budget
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
	if _, err := s.OpenStream(true); err != nil {
		t.Fatalf("open after growth: %v", err)
	}
	if b := newBacking(s.sendMemory, int(s.openFunding())); b == nil {
		t.Fatal("the preamble is not funded")
	} else {
		b.Unref()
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
	if _, err := s.OpenStream(true); !errors.Is(err, ErrMemoryBudget) {
		t.Fatalf("open during the shortage: %v", err)
	}
	released := s.MemoryReleased()
	select {
	case <-released:
		t.Fatal("woken before a release")
	default:
	}
	budget.Release(other)
	select {
	case <-released:
	default:
		t.Fatal("the release did not wake the opener")
	}
	if _, err := s.OpenStream(true); err != nil {
		t.Fatalf("open after the release: %v", err)
	}
}
