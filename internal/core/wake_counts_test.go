package core

import (
	"errors"
	"math/bits"
	"sync"
	"testing"
	"testing/synctest"
)

// Repeated changes before the reader can run need one delivery. After
// it leaves, even a previously populated slot must cost no deliveries.
func TestSignalWaitCycle(t *testing.T) {
	s, st := new(Session), new(Stream)
	var sig Signal
	st.SetSignals(&sig, nil, nil)
	var wakes []*Signal
	deliver := func() int {
		n := 0
		for range 64 {
			s.recvChanged(st)
			s.recvChanged(st)
			wakes = s.TakeWakes(wakes[:0])
			for _, w := range wakes {
				w.Fire()
				n++
			}
		}
		return n
	}
	sig.Arm()
	active := deliver()
	if active != 1 || len(sig.C) != 1 {
		t.Fatalf("queued %d, tokens %d", active, len(sig.C))
	}
	<-sig.C
	sig.Leave()
	idle := deliver()
	if idle != 0 || len(sig.C) != 0 {
		t.Fatalf("idle deliveries %d", idle)
	}
	allocs := testing.AllocsPerRun(64, func() {
		sig.Arm()
		s.recvChanged(st)
		wakes = s.TakeWakes(wakes[:0])
		wakes[0].Fire()
		<-sig.C
		sig.Leave()
	})
	t.Logf("64 turns: pending %d, idle %d, rearm %.0f allocs/op", active, idle, allocs)
	if allocs != 0 {
		t.Fatal("rearming allocated")
	}

	// A delayed delivery can cross cancellation and the next Arm.
	sig.Arm()
	s.recvChanged(st)
	old := s.TakeWakes(nil)
	sig.Leave()
	old[0].Fire()
	if len(sig.C) != 0 {
		t.Fatal("cancelled select got a stale token")
	}
	sig.Arm()
	s.recvChanged(st)
	fresh := s.TakeWakes(nil)
	if len(fresh) != 1 {
		t.Fatal("rearm lost a change")
	}
	fresh[0].Fire()
	if len(sig.C) != 1 {
		t.Fatal("new waiter missed its token")
	}
	sig.Leave()
}

func TestWriterParkToken(t *testing.T) {
	var sig Signal
	sig.Drain()
	sig.FireLocked()
	<-sig.C
	// Still waiting to reacquire the session lock.
	sig.FireLocked()
	if len(sig.C) != 0 {
		t.Fatal("duplicate wake before the next park")
	}
	sig.Drain()
	sig.FireLocked()
	if len(sig.C) != 1 {
		t.Fatal("next park missed its wake")
	}
}

func TestWriteLocalWaitCounts(t *testing.T) {
	s, b := openFundingSession(t, 64<<20)
	st := s.newStream(true, true)
	s.SetSendBuffer(st, blockSize)
	st.snd.q.end = blockSize
	s.syncUnsent(st)
	allocs := testing.AllocsPerRun(64, func() {
		b.TryCharge(1)
		if w := waitCopy(s, st); w != nil || b.waiters != nil {
			t.Fatal("local wait subscribed to the ledger")
		}
		b.Release(1)
		s.EndWaitWrite(st)
	})
	t.Logf("local wait %.0f allocs/op", allocs)
	if allocs != 0 {
		t.Fatal("local wait allocated")
	}

	// Two equal competitors, then a transfer into flight. No ledger
	// change is needed to unblock the other stream.
	s.cfg.SendBuffer = 4 * smallHeld
	s.SetSendBuffer(st, s.cfg.SendBuffer)
	other := s.newStream(true, true)
	st.snd.q.end, other.snd.q.end = 2*smallHeld, 2*smallHeld
	s.syncUnsent(st)
	s.syncUnsent(other)
	sig := NewSignal()
	st.SetSignals(nil, sig, nil)
	if waitCopy(s, st) != nil {
		t.Fatal("share wait subscribed to the ledger")
	}
	s.EndWaitWrite(st)
	waitCopy(s, st)
	// A plain write needs one byte: it never queues for a turn.
	if s.streamQueues != nil && len(s.roomWaiters) != 0 {
		t.Fatal("a plain write queued for room")
	}
	other.snd.sent = smallHeld - 1
	s.syncUnsent(other)
	if sig.queued {
		t.Fatal("share has not increased yet")
	}
	other.snd.sent++
	s.syncUnsent(other)
	if !sig.queued || s.SendRoom(st) == 0 {
		t.Fatal("transfer did not wake the other stream")
	}
	s.EndWaitWrite(st)
}

// Insertions always arrive in age order. Mixing the age must keep the
// tree shallow and give the same priorities on a second budget.
func TestBudgetWaitSequentialDepth(t *testing.T) {
	const count = 1 << 14
	b, other := NewBudget(0), NewBudget(0)
	for i := range count {
		w := b.subscribeLocked(&BudgetWait{need: 1})
		next := other.subscribeLocked(&BudgetWait{need: 1})
		if w.priority != next.priority {
			t.Fatalf("different priorities at insertion %d", i)
		}
	}
	var depth func(*BudgetWait) int
	depth = func(w *BudgetWait) int {
		if w == nil {
			return 0
		}
		return 1 + max(depth(w.left), depth(w.right))
	}
	got, limit := depth(b.observers), 4*bits.Len(count)
	t.Logf("%d sequential waits: depth %d (limit %d)", count, got, limit)
	if got > limit {
		t.Fatalf("sequential insertion depth %d exceeds %d", got, limit)
	}
}

func TestBudgetOldestFitting(t *testing.T) {
	s, b := openFundingSession(t, 64<<20)
	cfg := DefaultConfig()
	cfg.Budget = b
	peer := admitBudgetSession(t, cfg)
	peer.sendMemory.adjust(sendWorkingSpace)
	defer peer.sendMemory.adjust(-sendWorkingSpace)
	held := b.room()
	if !b.TryCharge(held) {
		t.Fatal("could not exhaust shared budget")
	}
	defer b.Release(held - sendBlockCharge)
	st, other := creditStream(s, 1<<20), creditStream(peer, 1<<20)
	wait := waitCopy(s, st)
	also := waitCopy(peer, other)
	open := waitOpen(t, s)
	cancelled := waitOpen(t, s)
	cancelled.Cancel()
	root := NewBuf(make([]byte, sendBlockCharge+1))
	defer root.Unref()
	target := creditStream(peer, 1<<20)
	var pending WriteWait
	if n, err := pending.Write(peer, target, root.B[:1], root, nil); n != 0 || err != nil || pending.need != sendBlockCharge {
		t.Fatalf("one byte copy fallback: wrote %d, need %d, err %v", n, pending.need, err)
	}
	larger := pending.Register(peer, target, nil, false)
	defer larger.Cancel()
	wakes := 0
	const installment = sendBlockCharge / 64
	const firstOpen = (openMinimum + installment - 1) / installment
	for i := 1; i <= 64; i++ {
		b.Release(sendBlockCharge / 64)
		if wait.Ready() {
			wakes++
		}
		if uint64(i) <= firstOpen && open.Ready() != (uint64(i) == firstOpen) || budgetReleased(cancelled.Done()) || budgetReleased(larger.Done()) {
			t.Fatalf("wrong threshold or cancelled subscription at refund %d", i)
		}
		if uint64(i) == firstOpen {
			open.Cancel()
		}
		if budgetReleased(also.Done()) {
			t.Fatalf("peer wake at refund %d", i)
		}
	}
	if wakes != 1 || s.SendRoom(st) != 0 || peer.SendRoom(other) != 0 || b.TryCharge(1) || !wait.Claim() || s.SendRoom(st) != blockSize {
		t.Fatalf("block wakes %d, wrong admission", wakes)
	}
	t.Logf("64 refunds: %d block wake, no broadcast", wakes)
	if !s.sendMemory.adjust(sendBlockCharge) {
		t.Fatal("first grant failed")
	}
	wait.Cancel()
	// The first release belongs to the older of the remaining waits.
	s.sendMemory.adjust(-sendBlockCharge)
	if !budgetReleased(also.Done()) || budgetReleased(larger.Done()) {
		t.Fatal("oldest fitting order")
	}
	also.Cancel()
	if !budgetReleased(larger.Done()) {
		t.Fatal("cancel lost the prefix opportunity")
	}
	larger.Cancel()
	allocs := testing.AllocsPerRun(64, func() {
		b.TryCharge(sendBlockCharge)
		w := waitCopy(s, st)
		for range 64 {
			b.Release(sendBlockCharge / 64)
		}
		if !budgetReleased(w.Done()) {
			t.Fatal("missed last refund")
		}
		w.Recycle()
	})
	if allocs != 0 {
		t.Fatal(allocs)
	}
	t.Logf("oldest fitting wait through 64 refunds: %.0f allocations", allocs)
}

func TestBudgetRegistrationRefund(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, b := openFundingSession(t, 64<<20)
		held := b.room()
		b.TryCharge(held)
		defer b.Release(held)
		a := s.sendMemory
		st := creditStream(s, 1<<20)
		for _, order := range []string{"before", "during", "after"} {
			var wait WriteWait
			if n, _ := wait.Write(s, st, []byte{1}, nil, nil); n != 0 {
				t.Fatal("writer was not blocked")
			}
			start, done := make(chan struct{}), make(chan struct{})
			go func() { <-start; a.adjust(-sendBlockCharge); close(done) }()
			if order != "after" {
				close(start)
			}
			if order == "before" {
				<-done
			}
			w := wait.Register(s, st, nil, false)
			if order == "after" {
				close(start)
			}
			<-done
			if !budgetReleased(w.Done()) || b.waiters != nil || len(a.local) != 0 {
				t.Fatalf("%s: missed refund or retained wait", order)
			}
			if n, _ := s.WritableRoom(st); n != 0 || !w.Claim() || s.SendRoom(st) != blockSize {
				t.Fatalf("%s: room %d", order, n)
			}
			a.adjust(sendBlockCharge)
			w.Cancel()
		}
		// Hold the workspace frozen across a shared refund that only
		// suffices when combined with the private reservation.
		a.adjust(-1)
		w := waitCopy(s, st)
		a.mu.Lock()
		b.Release(sendBlockCharge - 1)
		a.mu.Unlock()
		if !budgetReleased(w.Done()) {
			t.Fatal("thaw lost the shared refund")
		}
		w.Cancel()
		b.TryCharge(sendBlockCharge - 1)
		a.adjust(1)
	})
}

func TestGrantHeldThroughRetry(t *testing.T) {
	s, b := openFundingSession(t, 16<<20)
	spare := b.room()
	b.TryCharge(spare)
	first := s.sendMemory.waitFor(sendBlockCharge)
	second := s.sendMemory.waitFor(sendBlockCharge)
	b.Release(sendBlockCharge - 1)
	if s.connAllowance() != s.conn.win {
		t.Fatal("optional growth consumed accumulated room")
	}
	b.Release(1)
	if !budgetReleased(first.Done()) || budgetReleased(second.Done()) {
		t.Fatal("first opportunity")
	}
	b.SetLimit(b.Limit() + 1)
	if budgetReleased(second.Done()) {
		t.Fatal("same refund offered twice")
	}
	first.Cancel()
	first.Cancel()
	if !budgetReleased(second.Done()) {
		t.Fatal("refund not passed on")
	}
	second.Cancel()
	b.Release(spare - sendBlockCharge)
	if b.offered != 0 || b.waiters != nil {
		t.Fatal("leaked opportunity")
	}
}

// One shared byte and one private byte form one indivisible offer. The
// losing sibling cannot spend either byte, even after an unrelated refund.
func TestGrantSplitCancelAndClaim(t *testing.T) {
	for _, order := range []string{"cancel-first", "claim-first", "partial", "spent"} {
		t.Run(order, func(t *testing.T) {
			s, b := openFundingSession(t, 16<<20)
			a := s.sendMemory
			held := b.room()
			if !b.TryCharge(held) || !a.adjust(-1) {
				t.Fatal("setup")
			}
			first, next := a.waitFor(2), a.waitFor(2)
			b.Release(1)
			if first.offer != 1 || first.private != 1 || !first.Ready() || next.Ready() || a.room() != 0 || b.TryCharge(1) || a.adjust(1) {
				t.Fatal("unowned grant")
			}
			if order != "cancel-first" && !first.Claim() {
				t.Fatal("claim")
			}
			switch order {
			case "partial":
				if !a.adjust(1) {
					t.Fatal("private")
				}
			case "spent":
				if !a.adjust(2) {
					t.Fatal("both")
				}
			}
			first.Cancel()
			if first.Claim() {
				t.Fatal("stale claim")
			}
			if order == "spent" || order == "partial" {
				if next.Ready() {
					t.Fatal("double grant")
				}
				if order == "spent" {
					a.adjust(-1)
				}
				a.adjust(-1)
			}
			if !next.Ready() || !next.Claim() || !a.adjust(2) {
				t.Fatal("successor lost")
			}
			next.Cancel()
			if a.held != 0 || a.granted != 0 || b.offered != 0 || b.waiters != nil || b.room() != 0 {
				t.Fatal("leaked grant", b.Snapshot())
			}
			a.adjust(-1)
			b.Release(held - 1)
		})
	}
}

// The shared and private halves of a cancelled offer must return at the
// same cut, before a younger request for just the shared half can win.
func TestGrantMixedBeforeYounger(t *testing.T) {
	s, b := openFundingSession(t, 16<<20)
	a := s.sendMemory
	held := b.room()
	if !b.TryCharge(held) || !a.adjust(-1) {
		t.Fatal("setup")
	}
	first, next := a.waitFor(2), a.waitFor(2)
	b.Release(1)
	other := newBudgetAllowance(b, 0)
	young := other.waitFor(1)
	first.Cancel()
	if !next.Ready() || young.Ready() || b.TryCharge(1) {
		t.Fatal("mixed request overtaken")
	}
	next.Cancel()
	if !young.Ready() {
		t.Fatal("lost successor")
	}
	young.Cancel()
	a.adjust(1)
	b.Release(held - 1)
}

func TestGrantCancellationRace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, b := openFundingSession(t, 16<<20)
		held := b.room()
		if !b.TryCharge(held) {
			t.Fatal("setup")
		}
		defer b.Release(held)
		for range 32 {
			first := s.sendMemory.waitFor(1)
			second := s.sendMemory.waitFor(1)
			gate := make(chan struct{})
			go func() { <-gate; first.Cancel() }()
			go func() { <-gate; b.Release(1); first.Claim() }()
			close(gate)
			synctest.Wait()
			if first.Claim() || !second.Claim() || !s.sendMemory.adjust(1) || b.TryCharge(1) {
				t.Fatal("stale claim or lost successor")
			}
			second.Recycle()
			s.sendMemory.adjust(-1)
			if !b.TryCharge(1) || b.offered != 0 || b.waiters != nil {
				t.Fatal("lost refund")
			}
		}
	})
}

func waitCopy(s *Session, st *Stream) *BudgetWait {
	var w WriteWait
	if _, err := w.Writable(s, st); err != nil {
		return nil
	}
	return w.Register(s, st, nil, false)
}

func TestMixedProtectionAndLimit(t *testing.T) {
	s, b := openFundingSession(t, 16<<20)
	a := s.sendMemory
	spare := b.room()
	if !b.TryCharge(spare) {
		t.Fatal("hold")
	}
	defer b.Release(spare - 2)
	head := a.waitFor(4)
	defer head.Cancel()
	other := a.waitFor(1)
	a.adjust(-1)
	if !other.Claim() || !a.adjust(1) {
		t.Fatal("private bypass")
	}
	other.Recycle()
	a.adjust(-2)
	defer a.adjust(2)
	b.Release(1)
	if v := b.Snapshot(); v.ProtectedBytes != 1 || v.OfferedBytes != 0 || b.Used() != b.Limit()-1 || a.adjust(1) || b.TryCharge(1) {
		t.Fatal("protected portions spent or charged", v)
	}
	if !head.reprice(&WriteWait{need: 4, minimum: 4}) || head.Ready() {
		t.Fatal("lost queue position")
	}
	b.Release(1)
	if !head.Ready() || head.private != 2 || head.offer != 2 {
		t.Fatal("split grant", b.Snapshot())
	}
	b.SetLimit(b.Used())
	head.Cancel()
	if a.held != 0 || b.offered != 0 || b.room() != 2 {
		t.Fatal("cancelled grant", b.Snapshot())
	}
}

func TestUnlimitedOfferedMinimum(t *testing.T) {
	b := NewBudget(8)
	b.TryCharge(8)
	a := newBudgetAllowance(b, 0)
	w := a.waitFor(7)
	b.SetLimit(UnlimitedBudget)
	if !w.Ready() {
		t.Fatal("missing offer")
	}
	b.SetLimit(14)
	// The offer is committed already and outlives the lower limit.
	if b.Used() != 15 || !w.Claim() || !a.adjust(7) {
		t.Fatal(b.Snapshot())
	}
	w.Recycle()
	a.adjust(-7)
	b.Release(8)
	if b.Used() != 0 {
		t.Fatal("unsettled offer")
	}
}

func TestPrivateRefundAfterBypass(t *testing.T) {
	s, b := openFundingSession(t, 16<<20)
	a := s.sendMemory
	held := b.room()
	b.TryCharge(held)
	defer b.Release(held - 1)
	old, young := a.waitFor(4), a.waitFor(1)
	defer old.Cancel()
	defer young.Cancel()
	b.Release(1)
	a.adjust(-1)
	if !young.Claim() || !a.adjust(1) {
		t.Fatal("a private refund invalidated an existing offer")
	}
	if v := b.Snapshot(); v.ProtectedBytes != 1 || v.OfferedBytes != 0 || b.TryCharge(1) {
		t.Fatal("overlap was not returned to the protected head", v)
	}
}

func TestFixedCommitmentDoesNotFreezeRefunds(t *testing.T) {
	cfg := DefaultConfig()
	b := NewBudget(32 << 20)
	cfg.Budget = b
	peer := admitBudgetSession(t, cfg)
	b.SetLimit(b.Used() + 2)
	if !b.TryCharge(2) {
		t.Fatal("hold")
	}
	w := newBudgetAllowance(b, 0).waitFor(4)
	defer w.Cancel()
	b.Release(1)
	if !b.TryCharge(1) {
		t.Fatal("first bypass")
	}
	b.Release(2)
	if v := b.Snapshot(); v.ProtectedBytes != 0 || !b.TryCharge(2) {
		t.Fatal("idle peer froze budget", v)
	}
	b.Release(2)
	peer.finishClose()
	if !w.Ready() {
		t.Fatal("fixed commitment release")
	}
}

func TestWaitDeliveryGeneration(t *testing.T) {
	b := NewBudget(1)
	a := newBudgetAllowance(b, 0)
	b.TryCharge(1)
	old := a.waitFor(1)
	b.mu.Lock()
	b.releaseLocked(1)
	// Pause the detached batch after selection and before delivery.
	batch := b.dispatch
	b.dispatch = nil
	b.mu.Unlock()
	old.Recycle()
	if !b.TryCharge(1) {
		t.Fatal("offer survived cancellation")
	}
	next := a.waitFor(1)
	if next == old {
		t.Fatal("reused an in-flight token")
	}
	b.mu.Lock()
	b.dispatch = batch
	b.unlock()
	if budgetReleased(next.Done()) || next.Claim() {
		t.Fatal("stale delivery")
	}
	b.Release(1)
	if !budgetReleased(next.Done()) || !next.Claim() {
		t.Fatal("lost next delivery")
	}
	next.Recycle()
	if b.Used() != 0 {
		t.Fatal("leaked grant")
	}
}

func TestWriteObserverClose(t *testing.T) {
	s, b := openFundingSession(t, 16<<20)
	st, err := s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	st.idSet, st.snd.maxData = true, 1<<20
	st.SetSignals(nil, NewSignal(), nil)
	held := b.room()
	b.TryCharge(held)
	defer b.Release(held - sendBlockCharge)
	observer := st.WatchWrite()
	var wait WriteWait
	if n, err := wait.Writable(s, st); n != 0 || err != nil {
		t.Fatal(n, err)
	}
	observer.Funding = wait.Register(s, st, nil, true)
	st.wsig.Funding = wait.Register(s, st, nil, false)
	b.Release(sendBlockCharge)
	if b.offered == 0 || observer.Funding.Ready() {
		t.Fatal("wrong offer")
	}
	if err := s.Finish(st); err != nil {
		t.Fatal(err)
	}
	if b.offered != 0 || b.observers != nil || b.waiters != nil || st.wsig.Funding.Claim() || !observer.queued {
		t.Fatal("terminal wait", b.Snapshot())
	}
	s.UnwatchWrite(st, observer)
	observer.Funding.Recycle()
	st.wsig.Funding.Recycle()
	st.wsig.Funding = nil
}

func TestPressureReentry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, b := openFundingSession(t, 16<<20)
		old := b.Limit()
		var owner sync.Mutex
		result := make(chan bool, 2)
		b.OnPressure(func(ev PressureEvent) {
			free := owner.TryLock()
			if free {
				owner.Unlock()
			}
			v := b.Snapshot()
			if ev.Pressure {
				b.SetLimit(old)
			}
			result <- free && v.Sequence == ev.Sequence
		})
		owner.Lock()
		s.BeginMemory()
		b.SetLimit(b.Used())
		s.CommitMemory(&owner)
		for range 2 {
			if !<-result {
				t.Fatal("hook crossed the wrong cut")
			}
		}
		synctest.Wait()
		b.OnPressure(nil)
	})
}

func (a *budgetAllowance) waitFor(need uint64) *BudgetWait { return a.register(need, need, 0, false) }
func waitOpen(t *testing.T, s *Session) *BudgetWait {
	t.Helper()
	var w *BudgetWait
	if st, err := s.TryOpen(true, nil, &w); !errors.Is(err, ErrMemoryBudget) || st != nil || w == nil {
		t.Fatal(st, err, w)
	}
	return w
}

func TestCreditThresholdWakes(t *testing.T) {
	s := capacitySession()
	st := s.newStream(true, true)
	st.idSet = true
	st.snd.maxData = 128
	st.snd.q.end = 1
	st.SetSignals(nil, NewSignal(), nil)
	a, z := st.WatchWrite(), st.WatchWrite()
	s.WatchSendCredit(st, a, 10)
	s.WatchSendCredit(st, z, 50)
	s.conn.sendMax = 10
	s.wakeCapacityWaiters()
	s.sendChanged(st)
	if a.queued || z.queued {
		t.Fatal("early wake")
	}
	s.conn.sendMax = 11
	s.wakeCapacityWaiters()
	if !a.queued || z.queued {
		t.Fatal("threshold wake")
	}
	s.CancelCapacityWait(a)
	s.UnwatchWrite(st, a)
	s.TakeWakes(nil)
	st.snd.sent = 1
	s.sendChanged(st)
	if !z.queued || a.queued {
		t.Fatal("empty queue wake")
	}
	s.CancelCapacityWait(z)
	s.UnwatchWrite(st, z)
	if len(s.capWaiters) != 0 || st.observed() {
		t.Fatal("stale credit observer")
	}
}
