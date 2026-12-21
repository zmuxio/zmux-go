package core

import (
	"container/heap"
	"math"
)

// The credit floor buys both payload and packing slack per position.
// The fixed receive workspace already covers relocation overlap. So the
// peak for every prefix up to q is exactly q * receiveCreditCost, even
// with the originals live. Index that peak across all policy views.
type turnHeap []*recvAccount

func (h *turnHeap) Len() int           { return len(*h) }
func (h *turnHeap) Less(i, j int) bool { return (*h)[i].turn > (*h)[j].turn }
func (h *turnHeap) Swap(i, j int) {
	(*h)[i], (*h)[j] = (*h)[j], (*h)[i]
	(*h)[i].turnIndex, (*h)[j].turnIndex = i, j
}
func (h *turnHeap) Push(x any) {
	r := x.(*recvAccount)
	r.turnIndex = len(*h)
	*h = append(*h, r)
}
func (h *turnHeap) Pop() any {
	i := len(*h) - 1
	r := (*h)[i]
	(*h)[i] = nil
	*h = (*h)[:i]
	r.turnIndex = -1
	return r
}
func (h *turnHeap) peak() uint64 {
	if len(*h) == 0 {
		return 0
	}
	return (*h)[0].turn
}

func (s *Session) unpaidCapacity() uint64 {
	limit := s.bufferCap()
	return limit - min(limit, s.conn.buffered-s.conn.held)
}

func (s *Session) turnCost(room uint64) uint64 {
	return min(room, s.cfg.Local.MaxRecordSize) * receiveCreditCost
}

// The caller publishes the initial credit in the same transaction.
func (s *Session) registerReceiver() {
	r := s.conn.rx.account
	r.turn = s.turnCost(s.unpaidCapacity())
	heap.Push(&s.cfg.Budget.turns, r)
}

func (s *Session) unregisterReceiver() {
	r := s.conn.rx.account
	if r.memory == nil {
		return
	}
	b := r.memory.b
	b.mu.Lock()
	b.bootstrap -= s.cfg.receiveHold
	old := b.turns.peak()
	heap.Remove(&b.turns, r.turnIndex)
	if len(b.turns) == 0 {
		b.turns = nil
	}
	if b.turns.peak() < old {
		b.retryWindows()
	}
	b.unlock()
}

// Called under the ledger lock at the same cut as the paid count change.
// Most turns never reach the cap and need no heap operation.
func (a *recvAccount) setTurn(cost uint64) {
	if cost == a.turn {
		return
	}
	b := a.memory.b
	old := b.turns.peak()
	a.turn = cost
	heap.Fix(&b.turns, a.turnIndex)
	// Increases are rechecked lazily before a wake. A lower shared
	// maximum can unblock another receiver without a host refund.
	if b.turns.peak() < old {
		b.retryWindows()
	} else if a.memory.writerGrants != nil && len(a.memory.local) != 0 {
		a.memory.repriceLocked()
		b.signalRelease()
	}
}

func (s *Session) receiveCapacityChanged() {
	if s.cfg.receiveHold == 0 || s.state >= StateClosing {
		return
	}
	b := s.cfg.Budget
	b.mu.Lock()
	s.conn.rx.account.setTurn(s.turnCost(s.unpaidCapacity()))
	b.unlock()
	s.settleHeld()
}

func (s *Session) settleHeld() {
	if s.conn.held != 0 && s.unpaidCapacity() != 0 {
		s.releaseOnReceipt()
		s.connCreditChanged()
	}
}

// windowWait is a live quotation. It retains no session and reads only
// fields published under the ledger lock. A nil dispatch denotes actual
// replacement of unread positions, which can spend optional headroom.
type windowWait struct {
	rx            *recvAccount
	dispatch      *budgetAllowance
	initial, open uint64
}

// bounds returns the position ceiling, the mandatory host headroom and
// coverage already charged outside the credit floor. Quote, retry and
// final grant all use these same bounds.
func (g windowWait) bounds() (units, spare, covered uint64) {
	a := g.rx.memory
	b := a.b
	if b.over.Load() || (g.dispatch != nil && (g.rx.turn == 0 || b.waiters != nil)) {
		return 0, 0, 0
	}
	units = uint64(math.MaxInt64-a.floor) / receiveCreditCost
	if b.receiveAdmission != 0 {
		// credit includes the window and paid unread positions. Held
		// positions have yet to buy a replacement.
		room := b.receiveGrowthRoom(g.initial, uint64(a.credit)/receiveCreditCost)
		if g.dispatch != nil {
			turn := g.rx.turn / receiveCreditCost
			room -= min(room, turn)
		}
		units = min(units, room)
	}
	if g.dispatch != nil && b.Limit() != UnlimitedBudget {
		private := g.dispatch.availableTo(g.dispatch.available.Load(), nil)
		keep := g.open - min(g.open, private)
		// M is at most 65535. Saturate even for a maximal writer.
		extra := b.turns.peak() + 1
		spare = satAdd(keep, extra)
	}
	return units, spare, uint64(debt(a.available.Load()))
}

func (g windowWait) price() uint64 {
	units, spare, covered := g.bounds()
	if units == 0 {
		return math.MaxUint64
	}
	if covered >= receiveCreditCost || g.rx.memory.b.Limit() == UnlimitedBudget {
		return 0
	}
	need := receiveCreditCost - covered
	return satAdd(spare, need)
}

// A cap, private floor or eligibility change can make an indexed price
// cheaper without refunding anything to the host.
func (w *BudgetWait) refreshWindows() {
	if w == nil || !w.windows {
		return
	}
	w.left.refreshWindows()
	w.right.refreshWindows()
	if w.growth != nil {
		w.price = w.quote()
	}
	w.update()
}

func (b *Budget) retryWindows() {
	if b.observers != nil && b.observers.windows {
		b.observers.refreshWindows()
		b.signalRelease()
	}
}

func (s *Session) receiveGrowth(want uint64, commit bool) (uint64, *BudgetWait) {
	return s.fundPositions(windowWait{
		rx: s.conn.rx.account, dispatch: s.sendMemory,
		initial: s.initConnWin, open: s.openFunding(),
	}, want, commit)
}

// Only actual turnover changes the distance to the cap. Publish its
// new price before releasing the ledger lock.
func (s *Session) fundPositions(g windowWait, want uint64, commit bool) (uint64, *BudgetWait) {
	a := g.rx.memory
	n := a.lock()
	defer a.mu.Unlock()
	b := a.b
	b.mu.Lock()
	defer b.unlock()
	ceiling, spare, covered := g.bounds()
	room := b.roomWithSpare(spare)
	// Saturate before addition. The floor itself is signed.
	units := min(want, ceiling, satAdd(room, covered)/receiveCreditCost)
	if !commit {
		return units, nil
	}
	if units != 0 {
		d := int64(units * receiveCreditCost)
		a.replace(n, n+d, a.floor+d, a.credit+d)
		if g.dispatch == nil {
			g.rx.setTurn(s.turnCost(s.unpaidCapacity() - units))
		}
	}
	if units == want || b.over.Load() || math.MaxInt64-a.floor < receiveCreditCost {
		return units, nil
	}
	pending := g
	return units, b.subscribeLocked(&BudgetWait{growth: &pending})
}
