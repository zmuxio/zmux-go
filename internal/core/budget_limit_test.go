package core

import (
	"errors"
	"testing"
)

func TestLimitBelowCommitments(t *testing.T) {
	b := NewBudget(UnlimitedBudget)
	b.TryCharge(1000)
	a := newBudgetAllowance(b, 0)
	b.SetLimit(100)
	first := b.Snapshot()
	if first.Committed != 1000 || first.Limit != 100 || !first.Pressure || first.Sequence != 1 || first.ProtectedBytes != 0 || b.room() != 0 || b.TryCharge(1) || a.adjust(1) {
		t.Fatalf("over the limit: %+v", first)
	}
	w := a.waitFor(40)
	defer w.Cancel()
	b.SetLimit(80) // still over: no transition and no new grant
	b.Release(900)
	if v := b.Snapshot(); v.Committed != 100 || !v.Pressure || v.Sequence != 1 || w.Ready() || b.TryCharge(1) {
		t.Fatalf("partly released: %+v", v)
	}
	b.Release(59) // 41 used, 39 free
	if w.Ready() || b.Pressure() {
		t.Fatalf("early grant: %+v", b.Snapshot())
	}
	b.Release(1)
	if v := b.Snapshot(); !w.Claim() || v.Committed != 80 || v.OfferedBytes != 40 || v.Sequence != 3 {
		t.Fatalf("queued consumer after release: %+v", v)
	}
	w.Cancel()
	b.Release(40)
	if b.Used() != 0 || b.Pressure() {
		t.Fatalf("left %+v", b.Snapshot())
	}
}

// The writer's own workspace is paid. Its use must stay a temporary
// shortage however far the limit falls.
func TestOverLimitWriterWaitsForItsOwnSpace(t *testing.T) {
	for _, limit := range []uint64{0, 1, sendBlockCharge} {
		s, b := openFundingSession(t, 16<<20) // the workspace is in use
		b.SetLimit(limit)
		st := creditStream(s, 1<<20)
		if room, err := s.WritableRoom(st); room != 0 || err != nil {
			t.Fatalf("limit %d: room %d, %v", limit, room, err)
		}
		w := waitCopy(s, st)
		if w == nil || w.Ready() {
			t.Fatalf("limit %d: writer not queued", limit)
		}
		used := b.Used()
		s.sendMemory.adjust(-sendBlockCharge)
		if !w.Claim() || !s.sendMemory.adjust(sendBlockCharge) || b.Used() != used {
			t.Fatalf("limit %d: returned workspace not granted, %+v", limit, b.Snapshot())
		}
		w.Recycle()
		// More than the workspace can never fit beside the session.
		if err := s.short(s.sendMemory, nil, sendWorkingSpace+1, sendWorkingSpace+1); !errors.Is(err, ErrMemoryBudget) {
			t.Fatalf("limit %d: impossible unit: %v", limit, err)
		}
	}
}

// Every reduction makes an idle session give back the optional window that
// the limit does not cover, down to its initial grant.
func TestLoweredLimitReclaimsIdleWindow(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Budget = NewBudget(64 << 20)
	s := admitBudgetSession(t, cfg)
	b := cfg.Budget
	least := b.Used()
	s.applyConnWindow(s.initConnWin + 8<<20)
	for _, limit := range []uint64{b.Used(), b.Used() / 2, 1} {
		wait := s.MemoryWait().Pressure
		if b.Pressure() || wait == nil {
			t.Fatalf("limit %d: %+v", limit, b.Snapshot())
		}
		b.SetLimit(limit)
		select {
		case <-wait:
		default:
			t.Fatal("the session does not learn of the lower limit")
		}
		s.MemoryWait()
		if want := max(least, limit-limit/4); b.Used() > want+receiveCreditCost || b.Used() < least {
			t.Fatalf("limit %d: used %d, want %d", limit, b.Used(), want)
		}
	}
	if b.Used() != least || !b.Pressure() {
		t.Fatalf("used %d, initial %d", b.Used(), least)
	}
}

func TestOffersLeaveAsMuchRoomAsTheyHold(t *testing.T) {
	const limit = 32 << 20
	base := DefaultConfig()
	b := NewBudget(limit)
	base.Budget = b
	var offers []*Config
	for {
		c := base
		if err := c.ReserveOffer(); err != nil {
			if c.receiveHold != 0 || !errors.Is(err, ErrMemoryBudget) {
				t.Fatal(err)
			}
			break
		}
		offers = append(offers, &c)
		if b.offers != b.Used() || b.offers > b.room() || b.Pressure() {
			t.Fatalf("offer %d: hold %d, room %d", len(offers), b.offers, b.room())
		}
	}
	// Identified work is not bound by the share.
	session := base
	if err := session.ReserveReceive(); err != nil || session.Local.InitialMaxData != base.Local.InitialMaxData {
		t.Fatalf("%d offers block a session: %v", len(offers), err)
	}
	session.ReleaseReserved()
	offers[0].ConfirmOffer()
	held := offers[0].receiveHold
	if b.offers >= b.Used() || b.Used()-b.offers < held {
		t.Fatalf("confirmed offer still counted: %d of %d", b.offers, b.Used())
	}
	for _, c := range offers {
		c.ReleaseReserved()
		c.ReleaseReserved()
	}
	if b.offers != 0 || b.Used() != 0 {
		t.Fatalf("offers %d, used %d", b.offers, b.Used())
	}
}
