package core

import (
	"math"
	"sync"
	"sync/atomic"
)

// A move temporarily delegates the source ledger to the transfer token.
// Other mutations and snapshots wait outside the leaf mutex. A reverse
// transfer that cannot acquire the second ledger falls back to copying.
type ledgerMutex struct {
	sync.Mutex
	move atomic.Pointer[transferToken]
}
type transferToken struct{ done chan struct{} }

func (m *ledgerMutex) Lock() {
	for {
		m.Mutex.Lock()
		t := m.move.Load()
		if t == nil {
			return
		}
		m.Unlock()
		<-t.done
	}
}

func (m *ledgerMutex) delegate() *transferToken {
	t := &transferToken{make(chan struct{})}
	m.Lock()
	m.move.Store(t)
	m.Unlock()
	return t
}

func (m *ledgerMutex) resume(t *transferToken) {
	m.Mutex.Lock()
	m.move.Store(nil)
	close(t.done)
}

func (b *Buf) movable(src, dst *budgetAllowance) bool {
	return src != nil && dst != nil && !sameDomain(src, dst) &&
		atomic.LoadUint64(&b.refs) == 1 && b.account.Load() == nil && b.descriptor == 0
}

// Only an exclusive, non-loaned backing can move. Restoring the source
// allowance also restores any credit that paid for the allocation.
// No release, pressure event or waiter is published on an aborted move.
func (b *Buf) move(dst *budgetAllowance, index int64) bool {
	src := b.memory.Load()
	if !b.movable(src, dst) {
		return false
	}
	d := dst.lock()
	defer dst.mu.Unlock()
	if !src.mu.TryLock() {
		return false
	}
	a := src.available.Load()
	defer src.mu.Unlock()
	from, to := src.b, dst.b
	n := int64(cap(b.B))
	if d < n+index-math.MaxInt64 {
		return false
	}
	token := from.mu.delegate()
	defer func() {
		from.mu.resume(token)
		from.unlock()
	}()
	// Never wait on a delegated ledger in the opposite direction.
	to.mu.Mutex.Lock()
	if to.mu.move.Load() != nil {
		to.mu.Unlock()
		return false
	}
	defer to.unlock()

	if !b.movable(src, dst) || b.memory.Load() != src {
		return false
	}
	prepaid, private, ok := dst.spendGrant(d, n+index)
	if !ok {
		return false
	}
	b.memory.Store(dst)
	to.mu.move.Store(token)
	defer to.mu.move.Store(nil)
	src.replace(a, a+n, src.floor, src.credit)
	dst.replaceGrant(d, d-n-index, dst.floor, dst.credit, prepaid, private)
	return true
}
