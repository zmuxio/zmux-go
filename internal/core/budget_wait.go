package core

import "math"

// BudgetWait belongs to an age-ordered treap. Each subtree caches its
// cheapest request. A refund visits only paths to plausible candidates.
type BudgetWait struct {
	nextWake                             *BudgetWait
	fixed                                uint64
	oldestWriter                         *BudgetWait
	offer, private                       uint64
	b                                    *Budget
	done                                 chan struct{}
	send                                 *budgetAllowance
	growth                               *windowWait
	left, right                          *BudgetWait
	need, price, cheapest, age, priority uint64
	delivering, recyclable, windows      bool
	linked, cancelled                    bool
}

func (w *BudgetWait) Ready() bool {
	if w == nil {
		return false
	}
	w.b.mu.Lock()
	defer w.b.mu.Unlock()
	return !w.linked && !w.cancelled
}

// Recycle gives up the last driver reference, including its select arm.
// A simultaneous dispatcher keeps the ticket until it has sent the token.
// Non-exclusive observers use Cancel and never recycle their tickets.
func (w *BudgetWait) Recycle() {
	if w == nil {
		return
	}
	w.Cancel()
	b := w.b
	b.mu.Lock()
	w.recyclable = true
	if !w.delivering {
		b.saveTicket(w)
	}
	b.mu.Unlock()
}

func (b *Budget) saveTicket(w *BudgetWait) {
	if b.spare != nil {
		return
	}
	select {
	case <-w.done:
	default:
	}
	*w = BudgetWait{done: w.done}
	b.spare = w
}
func (w *BudgetWait) Done() <-chan struct{} {
	if w == nil {
		return nil
	}
	return w.done
}

// Claim binds an offered grant to one attempt under the destination
// session lock. It must be paired with Cancel before releasing that lock.
// A terminal, stale or losing attempt returns every unused byte there.
func (w *BudgetWait) Claim() bool {
	if w == nil || w.send == nil {
		return false
	}
	b := w.b
	b.mu.Lock()
	defer b.unlock()
	if w.linked || w.cancelled || w.send.claim != nil {
		return false
	}
	w.send.claim = w
	return true
}

// Unclaim ends a read-only quote without releasing its offered backing.
// The caller holds the same session lock as Claim.
func (w *BudgetWait) Unclaim() {
	w.b.mu.Lock()
	defer w.b.mu.Unlock()
	if w.send.claim == w {
		w.send.claim = nil
	}
}

func (w *BudgetWait) Cancel() {
	if w == nil {
		return
	}
	b, a := w.b, w.send
	var avail int64
	if a != nil {
		avail = a.lock()
		defer a.mu.Unlock()
	}
	b.mu.Lock()
	defer b.unlock()
	if w.cancelled {
		return
	}
	w.cancelled = true
	if w.linked {
		keep := b.writerReserve()
		w.remove()
		if b.writerReserve() < keep {
			b.waiters.refreshWindows()
		}
	}
	if a != nil {
		if a.claim == w {
			a.claim = nil
		}
		if w.private != 0 || w.offer != 0 {
			shared, private := w.offer, w.private
			w.spend(shared)
			w.private = 0
			a.replaceGrant(avail, avail, a.floor, a.credit, int64(shared), private)
		}
	}
	b.signalRelease()
}

// spend converts the already committed portion. The caller settles the
// adjustment or refund in the same ledger transaction.
func (w *BudgetWait) spend(n uint64) {
	w.offer -= n
	w.send.granted -= n
	w.b.reserves.workspace -= n
	w.b.offered -= n
}

// availableTo reports the private workspace this request can actually
// spend. Sibling operations cannot borrow a granted reservation.
func (a *budgetAllowance) availableTo(n int64, w *BudgetWait) uint64 {
	free := uint64(max(n, 0))
	free -= min(free, a.heldBytes())
	if w != nil {
		free += w.private
	}
	return free
}

// A grant contains a private floor portion and a budget portion.
// A sibling can use the remaining floor or fund its own excess.
func (a *budgetAllowance) spendGrant(avail, n int64) (shared int64, private uint64, ok bool) {
	if n <= 0 {
		return 0, 0, true
	}
	w := a.claimed()
	if w != nil {
		private = min(uint64(n), w.private)
	}
	held := int64(a.heldBytes())
	if avail-n < math.MinInt64+held-int64(private)+1 {
		return 0, 0, false
	}
	delta := debt(avail-n-held+int64(private)) - debt(avail-held)
	if w != nil {
		shared = min(delta, int64(w.offer))
	}
	if uint64(delta-shared) > a.b.room() {
		return 0, 0, false
	}
	if w != nil {
		w.private -= private
		w.spend(uint64(shared))
	}
	return shared, private, true
}

func (w *BudgetWait) update() {
	w.windows = w.growth != nil || w.left != nil && w.left.windows || w.right != nil && w.right.windows
	w.oldestWriter = nil
	switch {
	case w.left != nil && w.left.oldestWriter != nil:
		w.oldestWriter = w.left.oldestWriter
	case w.send != nil:
		w.oldestWriter = w
	case w.right != nil:
		w.oldestWriter = w.right.oldestWriter
	}
	w.cheapest = w.price
	if w.left != nil {
		w.cheapest = min(w.cheapest, w.left.cheapest)
	}
	if w.right != nil {
		w.cheapest = min(w.cheapest, w.right.cheapest)
	}
}

func joinWait(a, b *BudgetWait) *BudgetWait {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	if a.priority < b.priority {
		a.right = joinWait(a.right, b)
		a.update()
		return a
	}
	b.left = joinWait(a, b.left)
	b.update()
	return b
}

func changeWait(root, w *BudgetWait, remove bool) *BudgetWait {
	switch {
	case root.age < w.age:
		root.right = changeWait(root.right, w, remove)
	case root.age > w.age:
		root.left = changeWait(root.left, w, remove)
	case remove:
		return joinWait(root.left, root.right)
	}
	root.update()
	return root
}

func (w *BudgetWait) remove() {
	b := w.b
	b.waiters = changeWait(b.waiters, w, true)
	w.left, w.right, w.oldestWriter, w.linked = nil, nil, nil, false
	if a := w.send; a != nil {
		delete(a.local, w)
	} else if g := w.growth; g != nil {
		delete(g.rx.memory.local, w)
		if g.dispatch != nil {
			delete(g.dispatch.local, w)
		}
	}
}

func (w *BudgetWait) quote() uint64 {
	b := w.b
	if a := w.send; a != nil {
		// Retry immediately to report an impossible unit after a shrink.
		if impossible(w.need, w.fixed, b.Limit()) {
			return 0
		}
		left := w.need - min(w.need, a.availableTo(a.available.Load(), nil))
		if left == 0 || b.Limit() == UnlimitedBudget {
			return 0
		}
		return left
	}
	if g := w.growth; g != nil {
		return g.price()
	}
	return w.need
}

// waitPriority mixes the monotonically increasing insertion age with
// SplitMix64 so adjacent ages do not form a chain in the treap.
func waitPriority(age uint64) uint64 {
	x := age + 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func (b *Budget) subscribeLocked(w *BudgetWait) *BudgetWait {
	b.age++
	w.b, w.age, w.priority, w.linked = b, b.age, waitPriority(b.age), true
	if w.done == nil {
		w.done = make(chan struct{}, 1)
	}
	if a := w.send; a != nil {
		a.watch(w)
	} else if g := w.growth; g != nil {
		g.rx.memory.watch(w)
		if g.dispatch != nil {
			g.dispatch.watch(w)
		}
	}
	w.price = w.quote()
	w.update()
	b.waiters = joinWait(b.waiters, w)
	return w
}

func (a *budgetAllowance) watch(w *BudgetWait) {
	if a.writerGrants == nil {
		a.writerGrants = &writerGrants{local: make(map[*BudgetWait]struct{})}
	}
	a.local[w] = struct{}{}
}

// Reprice on policy changes only. Private workspace returns reprice
// just the requests on that workspace.
func (w *BudgetWait) refresh() {
	if w == nil {
		return
	}
	w.left.refresh()
	w.right.refresh()
	w.price = w.quote()
	w.update()
}

func (b *Budget) writerReserve() uint64 {
	var n uint64
	if b.waiters != nil && b.waiters.oldestWriter != nil {
		n += b.waiters.oldestWriter.price
	}
	return n
}

func (b *Budget) signalRelease() {
	room := b.room()
	for b.waiters != nil && b.waiters.cheapest <= room {
		w := b.waiters
		for {
			if w.left != nil && w.left.cheapest <= room {
				w = w.left
				continue
			}
			if w.price <= room {
				break
			}
			w = w.right
		}
		if price := w.quote(); price != w.price {
			w.price = price
			changeWait(b.waiters, w, false)
			continue
		}
		// Headroom is a condition, not a grant. It remains spendable
		// by mandatory work, including the next turnover itself.
		if w.growth == nil {
			room -= w.price
		} else {
			room -= min(w.price, receiveCreditCost)
		}
		keep := b.writerReserve()
		w.remove()
		if a := w.send; a != nil && b.Limit() != UnlimitedBudget && !impossible(w.need, w.fixed, b.Limit()) {
			w.offer, w.private = w.price, w.need-w.price
			a.held += w.private
			a.granted += w.offer
			b.offered += w.offer
			b.reserves.workspace += w.offer
			if w.private != 0 {
				a.repriceLocked()
			}
			if w.offer != 0 {
				b.chargeLocked(w.offer)
			}
		}
		if b.writerReserve() < keep {
			b.waiters.refreshWindows()
		}
		w.nextWake, b.dispatch, w.delivering = b.dispatch, w, true
	}
}

func (a *budgetAllowance) repriceLocked() {
	b := a.b
	keep := b.writerReserve()
	for w := range a.local {
		w.price = w.quote()
		changeWait(b.waiters, w, false)
	}
	if b.writerReserve() < keep {
		b.waiters.refreshWindows()
	}
}

func (a *budgetAllowance) waitFor(need uint64) *BudgetWait { return a.subscribe(need, 0) }
func (a *budgetAllowance) subscribe(need, fixed uint64) *BudgetWait {
	b := a.b
	b.mu.Lock()
	defer b.unlock()
	w := b.spare
	if w == nil {
		w = new(BudgetWait)
	} else {
		b.spare = nil
	}
	w.send, w.need, w.fixed = a, need, fixed
	b.subscribeLocked(w)
	b.signalRelease()
	return w
}

func (a *budgetAllowance) room() uint64 {
	b := a.b
	b.mu.Lock()
	defer b.unlock()
	return a.roomLocked(a.available.Load())
}

func (a *budgetAllowance) roomLocked(available int64) uint64 {
	claimed := a.claimed()
	n := a.b.room() + a.availableTo(available, claimed)
	if claimed != nil {
		n += claimed.offer
	}
	return n
}
