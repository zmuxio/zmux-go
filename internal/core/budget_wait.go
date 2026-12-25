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
	linked, cancelled, observe, bypassed bool
	minimum                              uint64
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
	if w == nil || w.send == nil || w.observe {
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
		w.remove()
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
	if free != 0 && a.b.waiters != nil {
		head := a.b.waiters.oldestWriter
		if head.send == a && head != w && a.b.protected() != 0 {
			free = 0
		}
	}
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
	// Private space may have returned since selection. Settle the full
	// offered portion and refund any overlap in replaceGrant.
	if w != nil {
		shared = min(n-int64(private), int64(w.offer))
	}
	if delta > shared && uint64(delta-shared) > a.b.room() {
		return 0, 0, false
	}
	if a.b.waiters != nil && a.b.waiters.oldestWriter.send == a && uint64(n) > private+uint64(shared) {
		if a.b.protected() != 0 {
			return 0, 0, false
		}
		a.b.bypass()
	}
	if w != nil {
		w.private -= private
		w.spend(uint64(shared))
	}
	return shared, private, true
}

func (w *BudgetWait) update() {
	w.windows = w.growth != nil || w.left != nil && w.left.windows || w.right != nil && w.right.windows
	w.oldestWriter = w
	if w.left != nil {
		w.oldestWriter = w.left.oldestWriter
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

func (w *BudgetWait) index() **BudgetWait {
	if w.observe {
		return &w.b.observers
	}
	return &w.b.waiters
}

func (w *BudgetWait) remove() {
	b := w.b
	root := w.index()
	*root = changeWait(*root, w, true)
	if w.observe {
		b.watching--
	} else {
		b.consumers--
		if b.waiters == nil {
			b.observers.refreshWindows()
		}
	}
	w.left, w.right, w.oldestWriter, w.linked = nil, nil, nil, false
	if a := w.send; a != nil {
		delete(a.local, w)
		if w.bypassed {
			a.repriceLocked()
		}
	} else if g := w.growth; g != nil {
		delete(g.rx.memory.local, w)
		if g.dispatch != nil {
			delete(g.dispatch.local, w)
		}
	}
}

func (w *BudgetWait) quote() uint64 {
	if a := w.send; a != nil {
		// Retry immediately to report an impossible unit after a shrink.
		if a.impossible(w.minimum, w.fixed) {
			return 0
		}
		return w.need - min(w.need, a.availableTo(a.available.Load(), w))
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
	if w.send == nil {
		w.observe = true
	}
	if w.observe {
		b.watching++
	} else {
		b.consumers++
	}
	root := w.index()
	*root = joinWait(*root, w)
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

// A head dependent on another session closing must not freeze the pool.
func (b *Budget) protected() uint64 {
	if b.waiters == nil {
		return 0
	}
	w := b.waiters.oldestWriter
	fixed := uint64(math.MaxUint64)
	if b.reserves.slotBytesHigh == 0 {
		fixed = satAdd(b.bootstrap, b.reserves.slotBytes)
		fixed -= min(uint64(w.send.floor), b.bootstrap)
	}
	if !w.bypassed || w.send.impossible(w.need, fixed) {
		return 0
	}
	return w.price
}

func (b *Budget) bypass() {
	if b.waiters != nil && !b.waiters.oldestWriter.bypassed {
		head := b.waiters.oldestWriter
		head.bypassed = true
		head.send.repriceLocked()
	}
}

// firstFit uses the cached subtree bound, including zero-cost local changes.
func firstFit(root *BudgetWait, room uint64) *BudgetWait {
	for root != nil && root.cheapest <= room {
		switch {
		case root.left != nil && root.left.cheapest <= room:
			root = root.left
		case root.price <= room:
			return root
		default:
			root = root.right
		}
	}
	return nil
}

func (w *BudgetWait) notify() {
	w.nextWake, w.b.dispatch, w.delivering = w.b.dispatch, w, true
}

func (b *Budget) signalRelease() {
	for b.waiters != nil {
		head := b.waiters.oldestWriter
		w := head
		if head.price > b.free() {
			w = firstFit(b.waiters, b.room())
			if w == nil {
				break
			}
		}
		w.remove()
		if !w.send.impossible(w.minimum, w.fixed) {
			if head != w && (w.price > 0 || head.send == w.send) {
				b.bypass()
			}
			a := w.send
			w.offer, w.private = w.price, w.need-w.price
			a.held += w.private
			a.granted += w.offer
			b.offered += w.offer
			b.reserves.workspace += w.offer
			if w.private != 0 {
				a.repriceLocked()
			}
			if w.offer != 0 {
				b.account(0, w.offer, false)
			}
		}
		w.notify()
	}
	for b.observers != nil {
		w := firstFit(b.observers, b.room())
		if w == nil {
			break
		}
		if price := w.quote(); price != w.price {
			w.price = price
			changeWait(b.observers, w, false)
			continue
		}
		w.remove()
		w.notify()
	}
}

func (a *budgetAllowance) repriceLocked() {
	for w := range a.local {
		w.price = w.quote()
		changeWait(*w.index(), w, false)
	}
}

func (a *budgetAllowance) register(need, minimum, fixed uint64, observe bool) *BudgetWait {
	b := a.b
	b.mu.Lock()
	defer b.unlock()
	w := b.spare
	if w == nil {
		w = new(BudgetWait)
	} else {
		b.spare = nil
	}
	// Bytes beyond the credit take no turn from work that can finish.
	w.send, w.need, w.minimum, w.fixed, w.observe = a, need, minimum, fixed, observe || a.kind == beyondCredit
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

// A local price change does not end a consumer's turn.
func (w *BudgetWait) reprice(next *WriteWait) bool {
	b := w.b
	b.mu.Lock()
	defer b.unlock()
	if !w.linked {
		// The local signal won select, then the offer arrived after
		// Claim. Its delivery still belongs to this operation.
		return !w.observe && !w.cancelled && w.send.claim != w
	}
	if w.need == next.need && w.minimum == next.minimum && w.fixed == next.fixed {
		return true
	}
	w.need, w.minimum, w.fixed = next.need, next.minimum, next.fixed
	w.send.repriceLocked()
	b.signalRelease()
	return true
}
