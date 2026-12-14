package core

import (
	"errors"
	"math"
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

var receiveSlotBatch = slotBatch(defaultStreamWindow, 0)

func publishReceiveCredit(s *Session) {
	var b Batch
	var w recWriter
	w.init(&b, FramingRecords, 1024, 4096)
	s.writeControl(&w)
	w.end()
}

func TestFundedPeerSlotsRetryAfterBudgetRelease(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Role = RoleResponder
	cfg.Local.InitialMaxData = 2 * MinConnWindow
	cfg.Local.MaxStreamsBidi, cfg.Local.MaxStreamsUni = 4*receiveSlotBatch, 0
	cfg.StagedUni = false
	b := cfg.RegisterListener(NewBudget(UnlimitedBudget), 0)
	cfg.Budget = b
	entry := b.receiveAdmission
	if !b.SetLimit(entry+receiveSlotCost) || !b.TryCharge(receiveSlotCost) {
		t.Fatal("could not set up the shared budget")
	}
	if err := cfg.ReserveReceive(); err != nil {
		t.Fatal(err)
	}
	s := New(cfg, 0)
	t.Cleanup(s.finishClose)
	p := s.LocalParams()
	if p.InitialMaxData != MinConnWindow || p.MaxStreamsBidi != receiveSlotBatch {
		t.Fatalf("bootstrap published window %d, bidi slots %d", p.InitialMaxData, p.MaxStreamsBidi)
	}
	for i := range (receiveSlotBatch + 1) / 2 {
		if s.peerStreamGrowthReady(0) {
			t.Fatal("tried buying slots before half the credit was used")
		}
		if _, err := s.lookupStream(streamID(i, true, false), true); err != nil {
			t.Fatal(err)
		}
	}
	if !s.peerStreamGrowthReady(0) {
		t.Fatal("the next batch was not considered")
	}
	publishReceiveCredit(s)
	if s.rem[0].limit != receiveSlotBatch || s.peerStreamGrowthReady(0) {
		t.Fatalf("credit advanced or kept polling without budget: %+v", s.rem[0])
	}
	wait := s.MemoryWait().Slots[0]
	if wait == nil || !b.Release(receiveSlotCost) {
		t.Fatal("missing release waiter or charge")
	}
	select {
	case <-wait:
	default:
		t.Fatal("returning budget did not wake the session")
	}
	publishReceiveCredit(s)
	if r := &s.rem[0]; r.limit != receiveSlotBatch+1 || r.slots != r.limit || b.Used() != entry+receiveSlotCost {
		t.Fatalf("published %+v, charged %d", r, b.Used())
	}
	st := s.streams[streamID(0, true, false)]
	st.hasR, st.hasS, st.releasedR, st.releasedS = false, false, true, true
	s.maybeDiscard(st)
	if s.rem[0].limit != receiveSlotBatch+1 || s.rem[0].slots != receiveSlotBatch || b.Used() != entry {
		t.Fatalf("drain did not return the paid slot: %+v, charged %d", s.rem[0], b.Used())
	}
	s.finishClose()
	if b.Used() != 0 {
		t.Fatalf("close retained %d bytes", b.Used())
	}
}

func TestFundedStagedUniFirstAcceptPublishesPartialCredit(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Local.InitialMaxData, cfg.Local.MaxStreamsBidi = MinConnWindow, 0
	b := cfg.RegisterListener(NewBudget(UnlimitedBudget), 0)
	cfg.Budget = b
	entry := b.receiveAdmission
	initial, target := cfg.Local.MaxStreamsUni, cfg.UniTarget
	held := (target - initial - 1) * receiveSlotCost
	if !b.SetLimit(entry+held+receiveSlotCost) || !b.TryCharge(held) {
		t.Fatal("could not set up a one-slot remainder")
	}
	if err := cfg.ReserveReceive(); err != nil {
		t.Fatal(err)
	}
	s := New(cfg, 0)
	t.Cleanup(s.finishClose)
	if s.peerStreamGrowthReady(1) || s.rem[1].limit != initial {
		t.Fatalf("uni credit grew before first accept: %+v", s.rem[1])
	}
	if s.RaiseIncomingStreams(1, target+1) || s.rem[0].target != 0 || s.rem[1].target != target {
		t.Fatal("unaffordable explicit raise changed a target")
	}
	s.AcceptStream(false)
	publishReceiveCredit(s)
	if r := &s.rem[1]; r.limit != initial+1 || r.slots != initial+1 || !r.activating {
		t.Fatalf("first accept failed to publish just the affordable slot: %+v", r)
	}
	publishReceiveCredit(s)
	if s.MemoryWait().Slots[1] == nil || !b.Release(held) {
		t.Fatal("partial grant did not wait for the remaining slots")
	}
	for next := initial + 1; next < target; {
		next = min(next+slotBatch(defaultStreamWindow, 1), target)
		if !s.peerStreamGrowthReady(1) {
			t.Fatal("stalled between funded batches")
		}
		publishReceiveCredit(s)
		if r := &s.rem[1]; r.limit != next || r.slots != next {
			t.Fatalf("after release: %+v, want %d funded", r, next)
		}
	}
	if r := &s.rem[1]; r.limit != target || r.slots != target || r.activating {
		t.Fatalf("release did not finish funding: %+v", r)
	}
}

func TestListenerReceiveGrowthLimit(t *testing.T) {
	const limit = 16 << 20
	cfg := DefaultConfig()
	cfg.Budget = cfg.RegisterListener(NewBudget(limit), 0)
	b := cfg.Budget
	if err := cfg.ReserveReceive(); err != nil {
		t.Fatal(err)
	}
	s := New(cfg, 0)
	t.Cleanup(s.finishClose)
	initial := s.conn.win
	s.applyConnWindow(1 << 30)
	quarter := initial + limit/4/receiveCreditCost - cfg.Local.MaxRecordSize
	if s.conn.win != quarter {
		t.Fatalf("zero growth limit: window %d, want %d", s.conn.win, quarter)
	}
	publishReceiveCredit(s)
	used := b.Used()
	if b.SetLimit(used - 1) {
		t.Fatal("accepted a budget below existing reservations")
	}
	s.applyConnWindow(1 << 30)
	if s.conn.win != quarter {
		t.Fatal("rejected update changed the growth cap")
	}
	b.SetGrowthLimit(100)
	s.applyConnWindow(1 << 30)
	publishReceiveCredit(s)
	if s.conn.win != quarter || s.conn.adv != quarter || b.Used() != used {
		t.Fatalf("lowered cap changed existing credit or backing: window %d, advertised %d, used %d", s.conn.win, s.conn.adv, b.Used())
	}
	b.SetGrowthLimit(limit/4 + 5)
	s.applyConnWindow(1 << 30)
	if s.conn.win != quarter+5/receiveCreditCost || b.Used() != used+4 {
		t.Fatalf("positive cap was not measured in whole physical bytes: window %d, used %d", s.conn.win, b.Used())
	}
	b.SetGrowthLimit(-1)
	s.applyConnWindow(1 << 30)
	if want := limit - cfg.Local.MaxRecordSize*receiveCreditCost - 2; b.Used() != want || s.conn.win <= quarter {
		t.Fatalf("negative cap: window %d, used %d, want %d", s.conn.win, b.Used(), want)
	}
	const largerBudget = limit * 8
	b.SetGrowthLimit(0)
	if !b.SetLimit(largerBudget) {
		t.Fatal("could not restore the budget-relative cap")
	}
	publishReceiveCredit(s)
	if want := initial + largerBudget/4/receiveCreditCost - cfg.Local.MaxRecordSize; s.conn.win != want {
		t.Fatalf("default cap after increasing the budget: window %d, want %d", s.conn.win, want)
	}
}

func TestUnlimitedListenerReceiveGrowth(t *testing.T) {
	for _, growthLimit := range []int64{0, -1, 101} {
		cfg := DefaultConfig()
		cfg.Budget = cfg.RegisterListener(NewBudget(UnlimitedBudget), growthLimit)
		if err := cfg.ReserveReceive(); err != nil {
			t.Fatal(err)
		}
		s := New(cfg, 0)
		initial := s.conn.win
		grow := uint64(16 << 20)
		s.applyConnWindow(initial + grow)
		if growthLimit > 0 {
			grow = 0 // even the next turnover exceeds this allowance
		}
		if s.conn.win != initial+grow || s.rem[0].limit != cfg.receiveSlots[0] {
			t.Errorf("cap %d: window %d, want %d, bidi slots %d", growthLimit, s.conn.win, initial+grow, s.rem[0].limit)
		}
		s.finishClose()
		if cfg.Budget.Used() != 0 {
			t.Fatalf("close retained %d bytes", cfg.Budget.Used())
		}
	}
}

func TestFundedReceiveWindowRetriesAndRetainsAdvertisedBacking(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Local.InitialMaxData = MinConnWindow
	cfg.Budget = cfg.RegisterListener(NewBudget(4<<20), -1)
	b := cfg.Budget
	if err := cfg.ReserveReceive(); err != nil {
		t.Fatal(err)
	}
	s := New(cfg, 0)
	t.Cleanup(s.finishClose)
	used := b.Used()
	initial := s.conn.win
	const grow = MinConnWindow
	held := b.roomWithSpare(cfg.Local.MaxRecordSize*receiveCreditCost+1) - grow*receiveCreditCost/2
	if !b.TryCharge(held) {
		t.Fatal("could not take the competing reservation")
	}
	s.applyConnWindow(initial + grow)
	publishReceiveCredit(s)
	if s.conn.adv != initial+grow/2 || s.MemoryWait().Window == nil {
		t.Fatalf("partial MAX_DATA %d, waiter %v", s.conn.adv, s.MemoryWait().Window)
	}
	b.Release(held)
	publishReceiveCredit(s)
	if s.conn.adv != initial+grow || s.MemoryWait().Window != nil {
		t.Fatalf("MAX_DATA after release %d, waiter %v", s.conn.adv, s.MemoryWait().Window)
	}
	if !b.SetLimit(b.Used()) || !b.Pressure() {
		t.Fatal("could not induce pressure")
	}
	s.connCreditChanged()
	if s.conn.adv != initial+grow || s.conn.funded != initial+grow {
		t.Fatalf("pressure withdrew an outstanding grant: %+v", s.conn)
	}
	s.releaseUnbuffered(grow)
	if s.conn.adv != initial+grow || s.conn.funded != initial || b.Used() != used {
		t.Fatalf("settled credit still charged: window %d, advertised %d, total %d", s.conn.funded, s.conn.adv, b.Used())
	}
}

func admitBudgetSession(t *testing.T, base Config) *Session {
	t.Helper()
	if err := base.ReserveReceive(); err != nil {
		t.Fatal(err)
	}
	s := New(base, 0)
	t.Cleanup(s.finishClose)
	return s
}

func TestListenerAdmissionIndependentOfPressure(t *testing.T) {
	b := NewBudget(3 << 20)
	cfg := DefaultConfig()
	cfg.Local.InitialMaxData = MinConnWindow
	big := cfg
	big.Local.Has |= wire.HasMultipath
	big.Budget = big.RegisterListener(b, 0)
	cfg.Budget = cfg.RegisterListener(b, 0)
	if !b.SetLimit(cfg.Budget.receiveAdmission) || b.Pressure() {
		t.Fatal("registration changed pressure")
	}
	if !b.TryCharge(b.Limit() - cfg.receiveOverhead() - MinConnWindow*receiveCreditCost - 2*receiveSlotCost) {
		t.Fatal("setup")
	}
	if !errors.Is(big.ReserveReceive(), ErrMemoryBudget) || b.Pressure() {
		t.Fatal("single refusal signalled pressure")
	}
	a := admitBudgetSession(t, cfg)
	if a.rem[0].limit != 1 || a.rem[1].limit != 1 || !b.Pressure() {
		t.Fatal("minimum affordable plan")
	}
}

func TestUnlimitedWideCommitment(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Local.MaxStreamsBidi, cfg.Local.MaxStreamsUni = maxStreamCount, maxStreamCount
	cfg.StagedUni = false
	cfg.Budget = NewBudget(UnlimitedBudget)
	s := admitBudgetSession(t, cfg)
	if s.rem[0].slots != 128 || s.rem[1].slots != 256 {
		t.Fatal("batch")
	}
	cfg.Local.MaxStreamsBidi, cfg.Local.MaxStreamsUni = 1, 1
	r := admitBudgetSession(t, cfg)
	if !r.RaiseIncomingStreams(maxStreamCount, maxStreamCount) || cfg.Budget.Used() != math.MaxInt64 || cfg.Budget.SetLimit(math.MaxInt64) {
		t.Fatal("wide slot commitment lost")
	}
	r.finishClose()
	if cfg.Budget.Used() != s.Charged() {
		t.Fatal("wide refund")
	}
}

func TestAdmissionVectors(t *testing.T) {
	for _, x := range []struct{ c, w, m, b, u, batchB, batchU, total uint64 }{
		{1048576, 262144, 65535, 256, 16, 128, 16, 1380348},
		{262144, 32768, 65535, 256, 0, 16, 0, 532476},
		{1, 1, 16382, 1, 1, 1, 1, 66297},
		{16384, 262144, 65535, 0, 0, 0, 0, 278524},
		{1048576, 262144, 65535, 1 << 60, 1 << 60, 128, 256, 1441788},
	} {
		cfg := DefaultConfig()
		l := &cfg.Local
		l.InitialMaxData, l.MaxStreamDataBidiRem, l.MaxStreamDataUni, l.MaxRecordSize, l.MaxStreamsBidi, l.MaxStreamsUni = x.c, x.w, x.w, x.m, x.b, x.u
		v := cfg.requestedAdmission()
		if v.Logical() != x.total || v.Bidi != x.batchB || v.Uni != x.batchU {
			t.Fatal(v)
		}
		t.Log(v, v.Logical())
	}
	cfg := DefaultConfig()
	cfg.Budget = NewBudget(cfg.receiveOverhead() + MinConnWindow*receiveCreditCost + 71*receiveSlotCost)
	s := admitBudgetSession(t, cfg)
	if s.rem[0].limit != 63 || s.rem[1].limit != 8 || s.conn.win != MinConnWindow {
		t.Fatal(s.rem)
	}
}

func TestClosingDropsPendingWindowGrowth(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Role = RoleResponder
	cfg.Local.InitialMaxData = MinConnWindow
	entry := cfg.RegisterListener(NewBudget(UnlimitedBudget), 0).receiveAdmission
	b := cfg.RegisterListener(NewBudget(2*entry), -1)
	cfg.Budget = b
	s := admitBudgetSession(t, cfg)
	s.applyConnWindow(s.conn.win + 1<<30)
	publishReceiveCredit(s)
	wait := s.MemoryWait().Window
	if wait == nil || !b.TryCharge(1) || !b.Release(1) {
		t.Fatal("growth is not waiting for the budget")
	}
	if budgetReleased(wait) || s.creditPending() {
		t.Fatal("a refund without growth room woke the window")
	}
	if !b.SetLimit(b.Used()+cfg.Local.MaxRecordSize*receiveCreditCost+1+receiveCreditCost) || !budgetReleased(wait) || !s.creditPending() {
		t.Fatal("funding another byte did not wake the waiting growth")
	}
	s.closeSilently(&SessionError{}, false)
	if s.conn.growWait != nil || s.creditPending() {
		t.Fatal("a closing session still waits to grow its window")
	}
}

func TestUnlimitedToFiniteIncludesUnusedSlots(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Local.MaxStreamsBidi, cfg.Local.MaxStreamsUni = 4, 4
	cfg.StagedUni = false
	b := cfg.RegisterListener(NewBudget(UnlimitedBudget), 0)
	cfg.Budget = b
	s := admitBudgetSession(t, cfg)
	used := b.Used()
	if want := cfg.receiveOverhead() + cfg.Local.InitialMaxData*receiveCreditCost + 8*receiveSlotCost; used != want {
		t.Fatalf("unlimited use %d, want %d", used, want)
	}
	if b.SetLimit(used-1) || b.Limit() != UnlimitedBudget || !b.SetLimit(used) {
		t.Fatal("limit transition did not respect existing commitments")
	}
	if s.RaiseIncomingStreams(5, 5) || s.rem[0].limit != 4 || s.rem[1].limit != 4 || b.Used() != used {
		t.Fatal("unfunded raise changed credit or commitments")
	}
	if !b.SetLimit(used+receiveSlotCost) || s.RaiseIncomingStreams(5, 5) || b.Used() != used {
		t.Fatal("partial funding of an explicit raise")
	}
	if !b.SetLimit(used+2*receiveSlotCost) || !s.RaiseIncomingStreams(5, 5) {
		t.Fatal("old credit charged a second time")
	}
	publishReceiveCredit(s)
	for i, r := range s.rem {
		if r.limit != 5 || r.slots != 5 {
			t.Fatalf("direction %d: %+v", i, r)
		}
	}
	if b.Used() != used+2*receiveSlotCost || s.Charged() != b.Used() {
		t.Fatalf("wrong increment %d", b.Used()-used)
	}
	s.finishClose()
	if b.Used() != 0 {
		t.Fatalf("leaked %d", b.Used())
	}
}

func TestUnlimitedToFiniteReplacesExpiredCredit(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Role = RoleResponder
	cfg.Local.MaxStreamsBidi = 2
	b := NewBudget(UnlimitedBudget)
	cfg.Budget = b
	s := admitBudgetSession(t, cfg)
	used := b.Used()
	if !b.SetLimit(used) {
		t.Fatal("failed to set exact limit")
	}
	st, err := s.lookupStream(streamID(1, true, false), true)
	if err != nil || st == nil || b.Used() != used {
		t.Fatalf("existing grant withdrawn or charged: %v", err)
	}
	st.hasR, st.hasS, st.releasedR, st.releasedS = false, false, true, true
	s.maybeDiscard(st)
	publishReceiveCredit(s)
	if r := s.rem[0]; r.limit != 3 || r.slots != 2 || b.Used() != used {
		t.Fatalf("replacement grant %+v, used %d", r, b.Used())
	}
}

func TestUnlimitedToFiniteStagedTargetNeedsFunding(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Budget = cfg.RegisterListener(NewBudget(UnlimitedBudget), 0)
	b := cfg.Budget
	s := admitBudgetSession(t, cfg)
	initial, used := s.rem[1].limit, b.Used()
	if !b.SetLimit(used + 2*receiveSlotCost) {
		t.Fatal("limit")
	}
	s.AcceptStream(false)
	publishReceiveCredit(s)
	if r := s.rem[1]; r.limit != initial+2 || r.slots != initial+2 || !r.activating || b.Used() != used+2*receiveSlotCost {
		t.Fatalf("staged grant %+v, charged %d", r, b.Used()-used)
	}
	publishReceiveCredit(s)
	if s.MemoryWait().Slots[1] == nil || !b.SetLimit(UnlimitedBudget) {
		t.Fatal("missing grant waiter")
	}
	publishReceiveCredit(s)
	if r := s.rem[1]; r.limit != cfg.UniTarget || r.slots != cfg.UniTarget || r.activating || b.Used() != used+(cfg.UniTarget-initial)*receiveSlotCost {
		t.Fatalf("remaining credit %+v, charged %d", r, b.Used()-used)
	}
}

func TestUnlimitedToFiniteBatchesStagedCredit(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Budget = NewBudget(UnlimitedBudget)
	cfg.UniTarget = cfg.Local.MaxStreamsUni + 3*receiveSlotBatch
	s := admitBudgetSession(t, cfg)
	used := cfg.Budget.Used()
	if !cfg.Budget.SetLimit(used + 4*receiveSlotBatch*receiveSlotCost) {
		t.Fatal("could not restore finite limit")
	}
	s.AcceptStream(false)
	publishReceiveCredit(s)
	if r := s.rem[1]; r.limit != cfg.Local.MaxStreamsUni+2*receiveSlotBatch || r.slots != r.limit {
		t.Fatalf("first grant exceeded a batch: %+v", r)
	}
}

// The first advertisement has the same cost on a dialer and a listener.
// A staged uni target and the per-stream windows do not reserve payload.
func TestInitialReceiveReservation(t *testing.T) {
	for _, mode := range []string{"private", "shared", "listener", "unlimited"} {
		t.Run(mode, func(t *testing.T) {
			cfg := DefaultConfig()
			switch mode {
			case "shared":
				cfg.Budget = NewBudget(24 << 20)
			case "listener":
				cfg.Budget = cfg.RegisterListener(NewBudget(24<<20), 0)
			case "unlimited":
				cfg.Budget = NewBudget(UnlimitedBudget)
			}
			bidi, uni := cfg.Local.MaxStreamsBidi, cfg.Local.MaxStreamsUni
			if err := cfg.ReserveReceive(); err != nil {
				t.Fatal(err)
			}
			defer cfg.ReleaseReserved()
			credit := cfg.Local.InitialMaxData * receiveCreditCost
			bidi, uni = min(bidi, receiveSlotBatch), min(uni, receiveSlotBatch)
			paid := (bidi + uni) * receiveSlotCost
			if cfg.Local.MaxStreamsBidi != bidi || cfg.Local.MaxStreamsUni != uni ||
				cfg.receiveSlots[0]+cfg.receiveSlots[1] != paid/receiveSlotCost {
				t.Fatalf("initial credit %d/%d, paid slots %v", cfg.Local.MaxStreamsBidi, cfg.Local.MaxStreamsUni, cfg.receiveSlots)
			}
			want := credit + receiveWorkingSpace + receiveLoanFloor + sendWorkingSpace + paid
			if err := cfg.ReserveReceive(); err != nil || cfg.Budget.Used() != want {
				t.Fatalf("admission %v, used %d, want %d", err, cfg.Budget.Used(), want)
			}
			t.Logf("window=%d credit=%d workspace=%d loan=%d send=%d slots=%d/%d unit=%d paid=%d total=%d",
				cfg.Local.InitialMaxData, credit, receiveWorkingSpace, receiveLoanFloor, sendWorkingSpace,
				bidi, uni, receiveSlotCost, paid, want)
		})
	}
}

func TestStandaloneSlotGrantAtLimit(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Role = RoleResponder
	cfg.StagedUni = false
	cfg.Local.MaxStreamsBidi, cfg.Local.MaxStreamsUni = maxStreamCount, maxStreamCount
	cfg.Local.MaxStreamDataUni = defaultStreamWindow / 2
	slots := 2 * receiveSlotBatch * receiveSlotCost
	limit := cfg.receiveOverhead() + slots + receiveCreditCost*cfg.Local.InitialMaxData
	b := NewBudget(limit)
	cfg.Budget = b
	s := admitBudgetSession(t, cfg)
	if b.Used() != limit || s.Charged() != limit {
		t.Fatalf("charged %d of %d", b.Used(), limit)
	}
	for i := range s.rem {
		if _, err := s.lookupStream(streamID(receiveSlotBatch-1, i == 0, false), true); err != nil {
			t.Fatal(err)
		}
	}
	publishReceiveCredit(s)
	if s.MemoryWait().Slots[0] == nil || s.rem[0].limit != receiveSlotBatch || s.rem[1].limit != receiveSlotBatch {
		t.Fatalf("unfunded credit: %+v", s.rem)
	}
	if !b.SetLimit(limit + receiveSlotCost) {
		t.Fatal("failed to fund next slot")
	}
	publishReceiveCredit(s)
	if s.rem[0].limit+s.rem[1].limit != 2*receiveSlotBatch+1 || b.Used() != limit+receiveSlotCost {
		t.Fatalf("additional grant %+v, charged %d", s.rem, b.Used())
	}
	s.finishClose()
	if b.Used() != 0 {
		t.Fatalf("leaked %d", b.Used())
	}
}

func TestFundBeforeRenewal(t *testing.T) {
	for _, shared := range []bool{false, true} {
		cfg := DefaultConfig()
		b := NewBudget(16 << 20)
		cfg.Budget = b
		if shared {
			cfg.Budget = cfg.RegisterListener(b, 0)
		}
		s := admitBudgetSession(t, cfg)
		base := b.Used()
		if !b.SetLimit(base + 1) {
			t.Fatal("limit")
		}
		s.bufAdd(2048)
		wait := s.MemoryWait().Turnover
		if wait == nil || s.conn.rel != 0 || b.Used() != base {
			t.Fatal("unfunded turnover")
		}
		s.bufSub(256)
		if s.conn.rel != 256 || s.nextReceiveCredit() != s.initConnWin+256 {
			t.Fatal("consumption blocked")
		}
		wait = s.MemoryWait().Turnover
		if !b.SetLimit(base+8192) || !budgetReleased(wait) {
			t.Fatal("missing retry")
		}
		s.WakeReceiveCredit()
		if s.conn.rel != 2048 || s.conn.held != 0 || b.Used() != base+1792*receiveCreditCost {
			t.Fatal("bad turnover grant")
		}
		if !b.SetLimit(b.Used()) || s.nextReceiveCredit() != s.initConnWin+2048 {
			t.Fatal("credit revoked")
		}
		s.bufSub(1792)
		if b.Used() != base || s.conn.rel != 2048 {
			t.Fatal("duplicate settlement")
		}
	}
}

func TestPhysicalAdmission24MiB(t *testing.T) {
	for _, layer := range []struct {
		name    string
		ends    int
		carrier int64
	}{
		{"core", 1, 0}, {"reader", 1, 3 * RecvBlockSize}, {"pair", 2, 3 * RecvBlockSize},
	} {
		b := NewBudget(24 << 20)
		var full int
		var last uint64
		var sessions []*Session
		for {
			first := len(sessions)
			window := uint64(1 << 20)
			for range layer.ends {
				cfg := DefaultConfig()
				cfg.Budget = b
				if !b.AdjustCarrier(layer.carrier) {
					break
				}
				if cfg.ReserveReceive() != nil {
					b.AdjustCarrier(-layer.carrier)
					break
				}
				window = min(window, cfg.Local.InitialMaxData)
				sessions = append(sessions, New(cfg, 0))
			}
			if len(sessions)-first != layer.ends {
				for _, s := range sessions[first:] {
					s.finishClose()
					b.AdjustCarrier(-layer.carrier)
				}
				sessions = sessions[:first]
				break
			}
			if window < 1<<20 {
				last = window
				break
			}
			full++
		}
		t.Logf("%s full=%d last partial=%d remaining=%d", layer.name, full, last, b.Limit()-b.Used())
		if full == 0 || b.Used() > b.Limit() {
			t.Fatal("admission")
		}
		for _, s := range sessions {
			s.finishClose()
			b.AdjustCarrier(-layer.carrier)
		}
		if b.Used() != 0 {
			t.Fatal("leak")
		}
	}
}
