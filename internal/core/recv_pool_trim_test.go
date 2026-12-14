package core

import "testing"

// Holds the trim timer off so the test runs the passes itself.
func pauseRecvTrim(t *testing.T) {
	t.Helper()
	recvTrimArmed.Store(true)
	recvTrimTimer.Stop()
	t.Cleanup(func() {
		recvTrimArmed.Store(false)
		armRecvTrim()
	})
}

func TestRecvPoolTrimReleasesIdleBlocks(t *testing.T) {
	pauseRecvTrim(t)
	trimRecvPool()
	trimRecvPool() // start from lists that hold only blocks returned below
	const n = 6
	bin := recvClass(4096)
	held := make([]*Buf, n+1)
	for i := range held {
		held[i] = GetRecvBuf(4096)
	}
	for _, b := range held {
		b.Unref()
	}
	listed := func() int {
		bin.mu.Lock()
		defer bin.mu.Unlock()
		return bin.nfree
	}
	if got := listed(); got != n {
		t.Fatalf("listed %d, want %d (one block in the hot slot)", got, n)
	}
	trimRecvPool() // the blocks have not stayed listed for a whole period
	if got := listed(); got != n {
		t.Fatalf("first pass released blocks: %d left", got)
	}
	// Two blocks in use during the period keep two blocks listed.
	a, b, c := GetRecvBuf(4096), GetRecvBuf(4096), GetRecvBuf(4096)
	a.Unref()
	b.Unref()
	c.Unref()
	trimRecvPool()
	if got := listed(); got != 2 {
		t.Fatalf("after a period with two blocks in use: %d listed, want 2", got)
	}
	trimRecvPool()
	if got := listed(); got != 0 {
		t.Fatalf("idle lists not released: %d listed", got)
	}
	if bin.hot.Load() == nil {
		t.Fatal("hot slot released")
	}
}

func TestRecvPoolSteadyReuseAllocatesNothing(t *testing.T) {
	bufs := make([]*Buf, 4)
	allocs := testing.AllocsPerRun(1000, func() {
		for i := range bufs {
			bufs[i] = GetRecvBuf(1 << 14)
		}
		for _, b := range bufs {
			b.Unref()
		}
	})
	if allocs != 0 {
		t.Fatalf("steady reuse allocates %.1f per run", allocs)
	}
}

func TestRecvPoolPressure(t *testing.T) {
	pauseRecvTrim(t)
	b := NewBudget(8 << 20)
	defer b.SetLimit(UnlimitedBudget)
	owner := newBudgetAllowance(b, 2*4096)
	fill := func() {
		a, c := GetRecvBuf(4096), GetRecvBuf(4096)
		a.charge(owner)
		c.charge(owner)
		a.Unref()
		c.Unref()
	}
	fill()
	if !b.TryCharge(b.Limit()) || !b.Pressure() || recvFreeBytes.Load() != 0 {
		t.Fatal("pressure failed to trim")
	}
	fill()
	if recvFreeBytes.Load() != 0 {
		t.Fatal("refilled during pressure")
	}
	healthy := NewBudget(1 << 20)
	h := GetRecvBuf(4096)
	h.charge(newBudgetAllowance(healthy, 4096))
	h.Unref()
	if healthy.Snapshot().IdleCache != 4096 || b.Snapshot().IdleCache != 0 {
		t.Fatal("cache ownership")
	}
	old := healthy.Snapshot()
	h = GetRecvBuf(4096)
	if v := healthy.Snapshot(); v.IdleCache != 0 || v.Generation <= old.Generation || v.Committed != old.Committed {
		t.Fatalf("cache checkout: %+v", v)
	}
	h.Unref()
	b.Release(b.Used())
	fill()
	if recvFreeBytes.Load() == 0 {
		t.Fatal("pool did not recover")
	}
}

func TestOwnedHotReturnDuringTrimHandoff(t *testing.T) {
	pauseRecvTrim(t)
	trimReceive(true)
	recvHotPending.Store(false)
	b := NewBudget(1 << 20)
	h := GetRecvBuf(4096)
	h.charge(newBudgetAllowance(b, 4096))
	// Last empty scan completed; the timer still owns the armed bit.
	if trimRecvPool() != 0 {
		t.Fatal("unexpected spare")
	}
	h.Unref()
	finishRecvTrim()
	if !recvTrimArmed.Load() || b.Snapshot().IdleCache != 4096 {
		t.Fatal("hot return stranded on exit")
	}
	recvTrimTimer.Stop()
	recvTrimTick()
	if b.Snapshot().IdleCache != 0 || recvTrimArmed.Load() {
		t.Fatal("idle charge survived trim")
	}
}
