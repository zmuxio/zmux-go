package helpers

import (
	"context"
	"slices"
	"sync"
	"testing"
)

// observingLimiter grants its request once gate opens and records, at
// each refund, how many slots of slots were free.
type observingLimiter struct {
	slots *spliceSlots
	gate  chan struct{}
	mu    sync.Mutex
	free  []int
}

func (l *observingLimiter) Acquire(_ context.Context, minBytes, maxBytes int64) (int64, error) {
	return l.TryAcquire(minBytes, maxBytes)
}

func (l *observingLimiter) TryAcquire(_, maxBytes int64) (int64, error) {
	<-l.gate
	return maxBytes, nil
}

func (l *observingLimiter) Refund(n int64) {
	if n <= 0 {
		return
	}
	l.mu.Lock()
	l.free = append(l.free, cap(l.slots.used)-len(l.slots.used))
	l.mu.Unlock()
}

func newObservingLimiter(open bool) (*spliceSlots, *observingLimiter) {
	slots := newSpliceSlots(1)
	l := &observingLimiter{slots: slots, gate: make(chan struct{})}
	if open {
		close(l.gate)
	}
	return slots, l
}

// A refund is visible only once the request's slot is free: whether the
// grant returns unclaimed (revoked before or after it completed) or the
// direction adopted it and refunds what it did not use.
func TestSpliceRefundVisibleOnlyAfterSlotFree(t *testing.T) {
	check := func(name string, l *observingLimiter) {
		t.Helper()
		l.mu.Lock()
		defer l.mu.Unlock()
		if !slices.Equal(l.free, []int{1}) {
			t.Errorf("%s: free slots at refund %v, want [1]", name, l.free)
		}
	}

	// Unclaimed, completed first: revoke returns the grant.
	slots, l := newObservingLimiter(true)
	p := slots.request(t.Context(), l, 3, 3, true)
	<-p.done
	p.revoke()
	check("revoked after completion", l)

	// Unclaimed, revoked first: completion returns the grant.
	slots, l = newObservingLimiter(false)
	p = slots.request(t.Context(), l, 3, 3, true)
	p.revoke()
	close(l.gate)
	<-p.done
	check("revoked before completion", l)

	// Adopted: the direction refunds the unused grant after take.
	slots, l = newObservingLimiter(true)
	p = slots.request(t.Context(), l, 3, 3, true)
	<-p.done
	grant, err := p.take()
	if err != nil || grant != 3 {
		t.Fatalf("take: %d, %v", grant, err)
	}
	l.Refund(grant)
	check("adopted", l)
}
