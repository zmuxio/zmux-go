package core

import (
	"sync"
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

func TestReaderFlightTransfers(t *testing.T) {
	shared := NewBudget(UnlimitedBudget)
	cfg := DefaultConfig()
	cfg.Local.Has |= wire.HasMultipath
	view := cfg.RegisterListener(shared, 0)
	other := cfg.RegisterListener(shared, 0)
	session := func() *Session {
		t.Helper()
		c := cfg
		c.Budget = view
		if err := c.ReserveReceive(); err != nil {
			t.Fatal(err)
		}
		return New(c, 0)
	}
	s, peer := session(), session()
	base := shared.Used()
	if !shared.SetLimit(base) {
		t.Fatal("setting funding limit")
	}
	check := func(used, live, working uint64) {
		t.Helper()
		m := shared.Snapshot()
		if m.Committed != used || m.WorkspaceInUse != working || m.CarrierCommitted != live ||
			m.LiveUniqueBacking+m.UnfulfilledCreditReserve+m.MetadataReserve+m.UnspentProgressWorkspace != used {
			t.Fatalf("want used %d, live %d, workspace in use %d, got %+v", used, live, working, m)
		}
	}
	var a, b, x ReaderFlight
	const pre = 2 * RecvBlockSize
	if !a.Classify(view, pre) || !b.Classify(view, pre) || x.Classify(other, 1) {
		t.Fatal("classifier did not respect listener floors")
	}
	check(base, 2*pre, 2*pre)
	if a.Bootstrap(view, pre) || a.Attach(s, 2*joinFlightSpace) {
		t.Fatal("unfunded promotion")
	}
	check(base, 2*pre, 2*pre)
	if !a.Attach(s, joinFlightSpace) || b.Attach(s, joinFlightSpace) || !b.Attach(peer, joinFlightSpace) {
		t.Fatal("an identified carrier can only use its own session's floor")
	}
	check(base, 2*joinFlightSpace, 2*joinFlightSpace)
	if m := s.Memory(); m.CarrierCommitted != joinFlightSpace || m.WorkspaceInUse != joinFlightSpace {
		t.Fatalf("session attribution: %+v", m)
	}
	reader := a.Take()
	a.Release()
	s.finishClose()
	// Closing cannot release storage still in use by the reader.
	check(base/2+joinFlightSpace, 2*joinFlightSpace, joinFlightSpace)
	reader.Release()
	reader.Release()
	b.Release()
	check(base/2, 0, 0)
	if !b.Classify(view, pre) {
		t.Fatal("released reader did not return the grant")
	}
	if m := peer.Memory(); m.NetReleasable != base/2-pre {
		t.Fatalf("classifier must remain funded after close: %+v", m)
	}
	peer.finishClose()
	check(pre, pre, 0)
	b.Release()
	check(0, 0, 0)
}

// A session may retire while new carriers are being classified, and
// readers can complete outside its lock.
func TestReaderFlightRetirement(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Local.Has |= wire.HasMultipath
	cfg.Budget = NewBudget(UnlimitedBudget)
	if err := cfg.ReserveReceive(); err != nil {
		t.Fatal(err)
	}
	s := New(cfg, 0)
	var bootstrap ReaderFlight
	if !bootstrap.Classify(cfg.Budget, 1) || !bootstrap.Bootstrap(cfg.Budget, 2) {
		t.Fatal("bootstrap promotion")
	}
	bootstrap.BindBootstrap(s)
	bootstrap.BindBootstrap(s)
	if m := s.Memory(); m.CarrierCommitted != 2 {
		t.Fatalf("bootstrap counted more than once: %+v", m)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			var reader ReaderFlight
			for range 16 {
				if !reader.Classify(cfg.Budget, RecvBlockSize) || !reader.Attach(s, joinFlightSpace) {
					t.Error("unlimited reader unexpectedly refused")
					return
				}
				reader.Release()
			}
		})
	}
	s.finishClose()
	wg.Wait()
	if m := cfg.Budget.Snapshot(); m.Committed != 2 || m.CarrierCommitted != 2 || m.WorkspaceInUse != 0 {
		t.Fatalf("remaining bootstrap %+v", m)
	}
	bootstrap.Release()
	if used := cfg.Budget.Used(); used != 0 {
		t.Fatalf("retired readers retained %d", used)
	}
}
