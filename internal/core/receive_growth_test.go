package core

import (
	"bytes"
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

func TestGrowthFullBudget(t *testing.T) {
	const m, rounds = wire.MaxRecordSize, 71
	const window = 2 * m
	type tick struct {
		when              Time
		credit, delivered uint64
	}
	run := func(grow bool) (trace [rounds]tick) {
		cfg := DefaultConfig()
		cfg.Local.MaxRecordSize = m
		cfg.Local.InitialMaxData = window
		cfg.Local.MaxStreamDataBidiRem = window
		if !grow {
			cfg.StreamWindowCap, cfg.ConnWindowCap = window, window
		}
		if grow {
			cfg.Local.InitialMaxData = m
		}
		b := NewBudget(UnlimitedBudget)
		cfg.Budget = b
		s := admitBudgetSession(t, cfg)
		s.exchange = awaitingLocal
		extra := uint64(window) - s.conn.win
		b.SetLimit(b.Used() + (extra+m)*receiveCreditCost + 1)
		if s.connAllowance() != window {
			t.Fatal("last quote", s.connAllowance())
		}
		if grow {
			s.growConnWindow(window, nil)
			publishReceiveCredit(s)
		}
		if s.conn.adv != window || b.room() != receiveCreditCost*m+1 {
			t.Fatalf("initial advertised %d room %d", s.conn.adv, b.room())
		}
		data, read := make([]byte, m), make([]byte, m)
		var delivered uint64
		for i := range rounds {
			s.SetNow(Time(Duration(i+1) * 100 * Millisecond))
			if grow {
				s.growConnWindow(window+1, nil)
				if s.conn.win != window || s.connAllowance() != window {
					t.Fatal("extra position", i)
				}
			}
			// Feed the full M positions at the frame boundary, with
			// originals still live when writing MAX_DATA.
			data[0] = byte(i)
			f := wire.Frame{Kind: wire.KindStream, StreamID: 1, Offset: delivered, Data: data}
			if err := onStreamTest(s, &f); err != nil {
				t.Fatal(i, err)
			}
			if b.room() != 1 || s.conn.held != 0 || !s.pend.maxData {
				t.Fatalf("tick %d room=%d held=%d due=%t", i, b.room(), s.conn.held, s.pend.maxData)
			}
			publishReceiveCredit(s)
			if s.conn.adv != delivered+m+window || b.room() != 1 {
				t.Fatal("late credit or growth", i, s.conn.adv, b.room())
			}
			trace[i] = tick{when: s.now, credit: s.conn.adv}
			n, _, err := s.Read(s.streams[1], read)
			if err != nil || n != m || !bytes.Equal(data, read) {
				t.Fatal(i, n, err)
			}
			delivered += uint64(n)
			trace[i].delivered = delivered
			publishReceiveCredit(s)
			if b.room() != receiveCreditCost*m+1 || b.sequence.Load() != 0 {
				t.Fatal(i, b.room(), b.sequence.Load())
			}
		}
		t.Logf("growth=%t rounds=%d delivered=%d credit=%d peak=%d limit=%d transitions=%d", grow, rounds, delivered, s.conn.adv, b.peak, b.Limit(), b.sequence.Load())
		// Required work can spend all headroom. Give it enough space
		// that its refund crosses the recovery threshold.
		used := b.Used()
		b.SetLimit(2 * used)
		if !b.TryCharge(used) || !b.Pressure() || b.sequence.Load() != 1 ||
			!b.Release(used) || b.Pressure() || b.sequence.Load() != 2 {
			t.Fatal("required pressure cycle")
		}
		return trace
	}
	fixed, auto := run(false), run(true)
	for i := range fixed {
		if fixed[i] != auto[i] {
			t.Fatal(i, fixed[i], auto[i])
		}
	}
}

func TestGrowthSharedTurn(t *testing.T) {
	const small, large = wire.DefaultMaxRecordSize, wire.MaxRecordSize
	cfg := DefaultConfig()
	b := NewBudget(UnlimitedBudget)
	cfg.Local.MaxRecordSize = small
	cfg.Budget = cfg.RegisterListener(b, -1)
	a := admitBudgetSession(t, cfg)
	cfg.Local.MaxRecordSize = large
	cfg.ConnWindowCap = large
	cfg.Local.MaxStreamsBidi, cfg.Local.MaxStreamsUni = 0, 0
	cfg.StagedUni = false
	cfg.Budget = cfg.RegisterListener(b, -1)
	peer := admitBudgetSession(t, cfg)
	initial := a.conn.win
	base := b.Used()
	b.SetLimit(base + large*receiveCreditCost + 1)
	if a.connAllowance() != initial {
		t.Fatal("maximum must include other listener views")
	}
	a.applyConnWindow(initial + 1)
	wait := a.MemoryWait().Window
	if wait == nil || budgetReleased(wait) {
		t.Fatal("unfunded retry")
	}
	peer.bufAdd(large - 3)
	if b.turns.peak() != small*receiveCreditCost || peer.conn.rx.account.turn != 3*receiveCreditCost || budgetReleased(wait) {
		t.Fatal("partial turnover", b.turns.peak(), peer.conn.rx.account.turn)
	}
	// With three positions left, the smaller receiver sets the maximum.
	b.SetLimit(b.Used() + small*receiveCreditCost + 2)
	if budgetReleased(wait) {
		t.Fatal("missing strict byte")
	}
	b.SetLimit(b.Limit() + 1)
	if !budgetReleased(wait) {
		t.Fatal("missed price change")
	}
	publishReceiveCredit(a)
	if a.conn.win != initial+1 || b.room() != small*receiveCreditCost+1 {
		t.Fatal("retry", a.conn.win, b.room())
	}
	peer.bufSub(large - 3)
	if b.turns.peak() != large*receiveCreditCost {
		t.Fatal("consumption did not restore turn")
	}
	b.SetLimit(b.Used() + large*receiveCreditCost + 1)
	a.applyConnWindow(initial + 2)
	wait = a.MemoryWait().Window
	peer.finishClose()
	if b.turns.peak() != small*receiveCreditCost || !budgetReleased(wait) {
		t.Fatal("receiver retirement")
	}
	publishReceiveCredit(a)
	if a.conn.win != initial+2 || b.sequence.Load() != 0 {
		t.Fatal("retry after close")
	}
}

func TestGrowthHeldAndListener(t *testing.T) {
	const m = wire.DefaultMaxRecordSize
	cfg := DefaultConfig()
	cfg.Local.MaxRecordSize = m
	cfg.Local.MaxStreamsBidi, cfg.Local.MaxStreamsUni = 0, 0
	cfg.StagedUni = false
	cfg.ConnWindowCap = 2 * m
	b := cfg.RegisterListener(NewBudget(UnlimitedBudget), receiveCreditCost*(m+1)+1)
	cfg.Budget = b
	s := admitBudgetSession(t, cfg)
	w := s.conn.win
	// An odd allowance cannot buy a fractional replacement.
	if s.connAllowance() != w+1 {
		t.Fatal(s.connAllowance())
	}
	s.applyConnWindow(w + 1)
	s.bufAdd(m)
	s.bufAdd(m / 2)
	if s.conn.held != m/2 || s.conn.rx.account.turn != m*receiveCreditCost {
		t.Fatal("held counted as paid")
	}
	wait := s.MemoryWait().Turnover
	if wait == nil {
		t.Fatal("listener wait")
	}
	b.SetGrowthLimit(receiveCreditCost * (2*m + 1))
	if !budgetReleased(wait) {
		t.Fatal("listener relief missed")
	}
	// A quote must settle the eligible held half before pricing growth.
	if s.connAllowance() != w+1 || s.conn.held != 0 || s.conn.rel != 3*m/2 || s.conn.rx.account.turn != m/2*receiveCreditCost {
		t.Fatal("held, paid or remaining cap", s.conn.held, s.conn.rel, s.conn.rx.account.turn)
	}
	b.SetGrowthLimit(receiveCreditCost * (2*m + 2))
	if s.connAllowance() != w+2 {
		t.Fatal("listener partial turn")
	}
	s.bufSub(3 * m / 2)
}

func TestGrowthRevalidatePredicate(t *testing.T) {
	cfg := DefaultConfig()
	cfg.WindowPredicate = true
	b := NewBudget(UnlimitedBudget)
	cfg.Budget = b
	s := admitBudgetSession(t, cfg)
	before := s.conn.win
	s.growConnWindow(before+1, nil)
	w, _, ok := s.WindowProposal()
	b.SetLimit(b.Used() + receiveCreditCost*cfg.Local.MaxRecordSize + 2)
	if !ok {
		t.Fatal("quote")
	}
	s.ApplyWindowProposal(w, true)
	wait := s.MemoryWait().Window
	if s.conn.win != before || wait == nil || budgetReleased(wait) || b.sequence.Load() != 0 {
		t.Fatal("stale grant")
	}
	b.SetLimit(b.Limit() + 1)
	if !budgetReleased(wait) {
		t.Fatal("retry")
	}
	publishReceiveCredit(s)
	if s.conn.win != w || b.sequence.Load() != 0 {
		t.Fatal("approved retry", s.conn.win)
	}
}

func TestGrowthDispatchHeadroom(t *testing.T) {
	s, b := openFundingSession(t, 16<<20)
	w := s.conn.win
	keep := s.openFunding()
	b.SetLimit(b.Used() + keep + s.cfg.Local.MaxRecordSize*receiveCreditCost + 1)
	if s.connAllowance() != w {
		t.Fatal("unfunded dispatch")
	}
	s.applyConnWindow(w + 1)
	wait := s.MemoryWait().Window
	s.openMemory.adjust(-int64(keep))
	defer s.openMemory.adjust(int64(keep))
	if !budgetReleased(wait) || s.connAllowance() != w+keep/receiveCreditCost {
		t.Fatal("private capacity release")
	}
	publishReceiveCredit(s)
	if s.conn.win != w+1 {
		t.Fatal("retry")
	}
}

func TestGrowthTurnCapChanges(t *testing.T) {
	const m = wire.MaxRecordSize
	cfg := DefaultConfig()
	cfg.Local.MaxStreamsBidi, cfg.Local.MaxStreamsUni = 0, 0
	cfg.StagedUni = false
	cfg.ConnWindowCap = 16384
	cfg.Local.MaxStreamDataBidiLoc = 16384
	cfg.Local.MaxStreamDataBidiRem = m
	b := NewBudget(16 << 20)
	cfg.Budget = b
	s := admitBudgetSession(t, cfg)
	s.exchange = awaitingLocal
	s.loc[0].limit = 1
	st, err := s.TryOpen(true, nil, nil)
	if err != nil || !s.allocID(st) {
		t.Fatal(err)
	}
	s.bufAdd(24576)
	if s.conn.held != 8192 || b.turns.peak() != 0 || s.connAllowance() != s.conn.win {
		t.Fatal("limited capacity")
	}
	if err := s.SetReceiveWindow(st, 32768, 0); err != nil || s.conn.held != 0 || b.turns.peak() != 8192*receiveCreditCost {
		t.Fatal("current local window", err, s.conn.held, b.turns.peak())
	}
	s.bufSub(24576)
	if b.turns.peak() != 32768*receiveCreditCost {
		t.Fatal("paid refund")
	}
	if !s.RaiseIncomingStreams(1, 0) || b.turns.peak() != m*receiveCreditCost {
		t.Fatal("peer grant", b.turns.peak())
	}
}

func TestGrowthCoveredIncrement(t *testing.T) {
	// P(n) = max(live, floor + 2*n). Three bytes of already charged
	// backing cover the first position and half the next one.
	cfg := DefaultConfig()
	b := NewBudget(UnlimitedBudget)
	cfg.Budget = b
	s := admitBudgetSession(t, cfg)
	a := s.conn.rx.account.memory
	live := a.floor + 3
	if !a.adjust(live) {
		t.Fatal("live backing")
	}
	defer a.adjust(-live)
	w, base := s.conn.win, b.Used()
	b.SetLimit(base + cfg.Local.MaxRecordSize*receiveCreditCost + 1)
	if s.connAllowance() != w+1 {
		t.Fatal("zero increment")
	}
	s.applyConnWindow(w + 2)
	if s.conn.win != w+1 || b.Used() != base {
		t.Fatal("double counted live storage")
	}
	b.SetLimit(b.Limit() + 1)
	if !budgetReleased(s.MemoryWait().Window) {
		t.Fatal("one byte increment")
	}
	publishReceiveCredit(s)
	if s.conn.win != w+2 || b.Used() != base+1 {
		t.Fatal("wrong net grant")
	}
}

func TestGrowthTurnAllocations(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Budget = NewBudget(16 << 20)
	cfg.Local.MaxStreamsBidi, cfg.Local.MaxStreamsUni = 0, 0
	cfg.StagedUni = false
	cfg.ConnWindowCap = wire.MaxRecordSize
	s := admitBudgetSession(t, cfg)
	allocs := testing.AllocsPerRun(100, func() {
		s.bufAdd(1024)
		s.connAllowance()
		s.bufSub(1024)
	})
	if allocs != 0 {
		t.Fatal("allocations per funded turnover", allocs)
	}
}

// Growth protects one turnover. A second record arriving before the
// first is consumed can legitimately use up the rest of the budget.
func TestGrowthSecondUnreadTurn(t *testing.T) {
	const m = wire.DefaultMaxRecordSize
	cfg := DefaultConfig()
	cfg.Local.MaxRecordSize = m
	cfg.ConnWindowCap = 4 * m
	b := NewBudget(UnlimitedBudget)
	cfg.Budget = b
	s := admitBudgetSession(t, cfg)
	w, base := s.conn.win, b.Used()
	const partial = m / 2
	b.SetLimit(b.Used() + (1+m+partial)*receiveCreditCost)
	s.applyConnWindow(w + 1)
	publishReceiveCredit(s)

	if s.conn.win != w+1 || b.room() != (m+partial)*receiveCreditCost {
		t.Fatal("growth", s.conn.win, b.room())
	}
	s.bufAdd(m)
	if s.conn.held != 0 || b.room() != partial*receiveCreditCost || b.sequence.Load() != 0 {
		t.Fatal("first turnover", s.conn.held, b.Snapshot())
	}
	s.bufAdd(m)
	// Pressure retires the unused optional position at once.
	held, used := s.conn.held, b.Used()
	if held != m-partial || s.conn.funded != w || used != b.Limit()-receiveCreditCost || b.peak != b.Limit() || b.sequence.Load() != 1 {
		t.Fatal("partial second turnover", held, s.conn.funded, b.Snapshot())
	}
	s.bufSub(held)
	if s.conn.held != 0 || b.Used() != used {
		t.Fatal("unpaid positions refunded")
	}
	s.bufSub(2*m - held)
	b.SetLimit(2 * base)
	if s.conn.funded != w || b.Used() != base || b.sequence.Load() != 2 {
		t.Fatal("replacement did not settle", b.Snapshot())
	}
}

func TestGrowthAfterConsumerCancellation(t *testing.T) {
	s, b := openFundingSession(t, 16<<20)
	if n, _ := s.receiveGrowth(1, false); n != 1 {
		t.Fatal(n)
	}
	w := s.sendMemory.register(b.room()+1, 1, 0, false)
	if w.Ready() {
		t.Fatal("consumer already ready")
	}
	n, obs := s.receiveGrowth(1, true)
	defer obs.Cancel()
	if n != 0 || obs == nil || obs.Ready() {
		t.Fatal("growth during shortage")
	}
	before := b.Used()
	w.Cancel()
	if b.Used() != before || !obs.Ready() {
		t.Fatal("missing eligibility wake", b.Snapshot())
	}
	if n, _ := s.receiveGrowth(1, false); n != 1 {
		t.Fatal(n)
	}
}
