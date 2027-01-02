package core

import (
	"errors"
	"testing"
)

func highBDPSendSession() *Session {
	s := capacityMP()
	measuredRate(s.pipes[0], 512*(1<<20))
	s.pipes[0].mp.rtt.smoothed = Second
	return s
}
func TestSendBufferIndependentOfFlight(t *testing.T) {
	s := highBDPSendSession()
	if room := s.sendRoom(&Stream{}); room != s.cfg.SendBuffer || s.retransmitTarget() <= room {
		t.Fatalf("room %d, flight %d", room, s.retransmitTarget())
	}
	s.cfg.Budget = NewBudget(1)
	defer s.cfg.Budget.SetLimit(UnlimitedBudget)
	s.cfg.Budget.TryCharge(1)
	s.unsent = 32 << 20
	s.mp.retained = 8 << 20
	if n := s.capRetained(s.pipes[0], s.unsent); n != s.unsent || s.retransmitTarget() <= s.mp.retained+s.unsent {
		t.Fatalf("transfer at full budget: %d", n)
	}
}
func TestSendBufferTotalKeepsOnlyTheSmallDirectionException(t *testing.T) {
	s := capacitySession()
	bulk := &Stream{hasS: true}
	bulk.snd.q.end = s.cfg.SendBuffer
	s.syncUnsent(bulk)
	small := &Stream{}
	if n := s.sendRoom(small); n != smallHeld {
		t.Fatalf("new writer exceeded its full-buffer floor: %d", n)
	}
}
func TestSendBufferHonorsExplicitSmallStreamLimit(t *testing.T) {
	s := capacitySession()
	st := &Stream{}
	s.SetSendBuffer(st, 32<<10)
	if n := s.sendRoom(st); n != 32<<10 {
		t.Fatalf("explicit limit ignored: %d", n)
	}
}

func TestSendDemandAndAckGap(t *testing.T) {
	s := capacityMP()
	st := s.newStream(true, true)
	st.idSet = true
	s.streams[st.id] = st
	st.snd.maxData = 8 * blockSize
	s.SetSendBuffer(st, 2*blockSize)
	if n, err := s.Write(st, make([]byte, 4*blockSize), false); n != 2*blockSize || err != nil {
		t.Fatalf("accepted %d, %v", n, err)
	}
	if s.expectedBytes(st) != 2*blockSize {
		t.Fatal("short write inferred demand")
	}
	s.WaitWrite(st)
	if s.readyBytes(st) != 4*blockSize {
		t.Fatal("blocked demand missing")
	}
	st.snd.sent = 2 * blockSize
	s.mp.retain(st.snd.sent)
	s.syncUnsent(st)
	s.EndWaitWrite(st)
	if s.unsent != 0 || s.expectedBytes(st) != 0 || st.retained() != 2*blockSize {
		t.Fatal("flight counted as unsent")
	}
	d := frameDesc{kind: dStream, id: st.id, off: blockSize, n: blockSize}
	s.acked(&d)
	s.acked(&d)
	if s.Memory().GapPinned != blockSize || s.mp.retained != blockSize || st.retained() != blockSize || s.mp.gap != blockSize || st.snd.q.base != 0 {
		t.Fatal("duplicate or non-prefix ACK miscounted")
	}
	d.off = 0
	s.acked(&d)
	if s.Memory().GapPinned != 0 || s.mp.retained != 0 || s.mp.gap != 0 || st.snd.q.base != 2*blockSize {
		t.Fatal("prefix did not release backing")
	}
}

func TestLeaseAdmission(t *testing.T) {
	s := capacitySession()
	s.cfg.SendBuffer = blockSize
	a, b := s.newStream(true, true), s.newStream(true, true)
	for _, st := range []*Stream{a, b} {
		v, err := s.WriteSpace(st, blockSize*2)
		if err != nil || len(v) != blockSize || s.queueRoom(st) != 0 {
			t.Fatal("lease exceeded the direction limit")
		}
	}
	if s.Gauges().BytesUnsent != 0 || s.conn.leased != 2*blockSize {
		t.Fatal("reservation counted as payload")
	}
	if s.CommitWrite(a, 17) != nil || s.CommitWrite(b, 0) != nil || s.conn.leased != 0 || s.Gauges().BytesUnsent != 17 {
		t.Fatal("partial commit")
	}
	a.snd.q.drop()
}

func TestForeignWriteCopiesFundedPrefix(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Budget = NewBudget(24 << 20)
	s := admitBudgetSession(t, cfg)
	other := NewBudget(24 << 20)
	buf := newBacking(newBudgetAllowance(other, 0), 20<<20)
	if buf == nil {
		t.Fatal("missing backing")
	}
	defer buf.Unref()
	st := creditStream(s, 1<<20)
	defer st.snd.q.drop()
	cfg.Budget.SetLimit(cfg.Budget.Used())
	n, err := s.WriteChunk(st, buf.B, buf, false)
	if err != nil || n != smallHeld || buf.Refs() != 1 || other.Used() != 20<<20 {
		t.Fatalf("copy %d refs %d error %v", n, buf.Refs(), err)
	}
}

func TestMinimumCopyReclassified(t *testing.T) {
	s := capacitySession()
	b := NewBudget(sendBlockCharge)
	s.cfg.Budget = b
	s.sendMemory = newBudgetAllowance(b, 0)
	st := s.newStream(true, true)
	if !b.TryCharge(1) {
		t.Fatal("competitor")
	}
	if room, err := s.WritableRoom(st); room != 0 || err != nil {
		t.Fatal("not temporary", room, err)
	}
	w := waitCopy(s, st)
	if w == nil {
		t.Fatal("missing registration")
	}
	b.SetLimit(1)
	if !budgetReleased(w.Done()) {
		t.Fatal("missing reclassification")
	}
	if n, err := s.Write(st, []byte{1}, false); n != 0 || !errors.Is(err, ErrMemoryBudget) {
		t.Fatal("impossible", n, err)
	}
	if _, err := s.WritableRoom(st); !errors.Is(err, ErrMemoryBudget) {
		t.Fatal(err)
	}
	if waitCopy(s, st) != nil || b.waiters != nil {
		t.Fatal("impossible registered")
	}
	b.Release(1)
}

func TestExclusiveTransfer(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Budget = NewBudget(24 << 20)
	s := admitBudgetSession(t, cfg)
	st := creditStream(s, 1<<20)
	defer st.snd.q.drop()
	other := NewBudget(2048)
	src := newBudgetAllowance(other, 0)
	buf := newBacking(src, 2048)
	if buf == nil {
		t.Fatal("missing backing")
	}
	defer buf.Unref()
	dst := cfg.Budget
	before := dst.Used()
	buf.Ref()
	if buf.move(s.sendMemory, 0) {
		t.Fatal("moved aliased root")
	}
	buf.Unref()
	failed := NewBudget(2047)
	if buf.move(newBudgetAllowance(failed, 0), 0) || failed.Used() != 0 || other.Used() != 2048 || buf.memory.Load() != src {
		t.Fatal("failed grant changed owners")
	}
	// The new owner pays outside the workspace, even within the credit.
	dst.SetLimit(before + 2048)
	n, err := s.WriteChunk(st, buf.B, buf, false)
	if n != 2048 || err != nil || buf.Refs() != 2 || other.Used() != 0 || buf.memory.Load() != s.sendMemory.beyond || dst.Used() != before+2048 || s.Memory().LiveUniqueBacking != 2048 {
		t.Fatal(n, err, buf.Refs(), other.Snapshot(), s.Memory())
	}
	st.snd.q.drop()
	if !buf.move(src, 0) || other.Used() != 2048 || s.Memory().LiveUniqueBacking != 0 {
		t.Fatal("reverse transfer")
	}
}

func TestTransferWaitQuotesRemainingView(t *testing.T) {
	s := capacitySession()
	b := NewBudget(sendBlockCharge)
	s.cfg.Budget, s.cfg.SendBuffer = b, 1
	s.sendMemory = newBudgetAllowance(b, 0)
	st := s.newStream(true, true)
	other := NewBudget(2048)
	buf := newBacking(newBudgetAllowance(other, 0), 2048)
	if buf == nil {
		t.Fatal("missing backing")
	}
	defer buf.Unref()
	defer st.snd.q.drop()
	if !b.TryCharge(sendBlockCharge - 2048) {
		t.Fatal("competitor")
	}
	var wait WriteWait
	if n, err := wait.Write(s, st, buf.B, buf, nil); n != 0 || err != nil {
		t.Fatal(n, err)
	}
	w := wait.Register(s, st, nil, false)
	if w == nil {
		t.Fatal("missing transfer wait")
	}
	defer w.Cancel()
	if budgetReleased(w.Done()) {
		t.Fatal("false wake for a partial move")
	}
	b.Release(sendBlockCharge - 2048)
	if !budgetReleased(w.Done()) || !w.Claim() {
		t.Fatal("copy never woke")
	}
	if n, err := s.WriteChunk(st, buf.B, buf, false); n != 1 || err != nil || other.Used() != 2048 {
		t.Fatal(n, err, other.Used())
	}
	s.EndWaitWrite(st)
}

func TestGapAccountingSteady(t *testing.T) {
	s := capacityMP()
	st := s.newStream(true, true)
	const size = 128 * blockSize
	s.SetSendBuffer(st, size)
	if n, err := s.Write(st, make([]byte, size), false); n != size || err != nil {
		t.Fatal(n, err)
	}
	defer st.snd.q.drop()
	q := &st.snd.q
	g := &s.mp.gaps
	n := testing.AllocsPerRun(256, func() {
		g.mark(q, blockSize, size)
		g.mark(q, blockSize, size)
		if g.bytes != size-blockSize {
			panic("gap")
		}
		g.release(q, size)
		if g.bytes != 0 {
			panic("release")
		}
	})
	if n != 0 {
		t.Fatal(n)
	}
}

func TestSegmentOffsets(t *testing.T) {
	var q sendQ
	defer q.drop()
	q.write([]byte("abc"))
	q.write([]byte("de"))
	blk, _ := q.writableTail()
	if blk == nil {
		t.Fatal("missing writable tail")
	}
	blk.ref()
	copy(blk.b[blk.n:], "fg")
	q.commitTail(blk, 2)
	q.prepend([]byte("01"), nil)
	check := func(want string) {
		t.Helper()
		if q.end != uint64(len(want)) {
			t.Fatalf("end %d, want %d", q.end, len(want))
		}
		for off := q.base; off < q.end; off++ {
			p, _ := q.peek(off, 2)
			if len(p) == 0 || len(p) > 2 || string(p) != want[off:off+uint64(len(p))] {
				t.Fatalf("offset %d returned %q in %q", off, p, want)
			}
		}
		if p, _ := q.peek(q.end, 1); len(p) != 0 {
			t.Fatalf("read past end: %q", p)
		}
	}
	check("01abcdefg")
	q.release(4)
	q.write([]byte("h"))
	check("01abcdefgh")
	q.release(q.end)
	q.write([]byte("i"))
	check("01abcdefghi")
}

func TestGapChargesSharedSegments(t *testing.T) {
	var g gapCharges
	var a, b sendQ
	buf := NewBuf(make([]byte, 64))
	defer buf.Unref()
	defer a.drop()
	defer b.drop()
	// Repeated views in one queue and another direction all pin one root.
	for range 8 {
		a.writeRef(buf.B[:8], buf)
	}
	b.writeRef(buf.B[:16], buf)
	check := func(refs int) {
		t.Helper()
		want := uint64(0)
		if refs != 0 {
			want = 64
		}
		if g.bytes != want || g.refs[pin{rb: buf}] != refs {
			t.Fatalf("gap: %d bytes, %v, want %d references", g.bytes, g.refs, refs)
		}
	}
	release := func(q *sendQ, off uint64) { g.release(q, off); q.release(off) }
	g.mark(&a, 11, 19)
	g.mark(&a, 9, 17)
	g.mark(&a, 11, 19)
	g.mark(&b, 2, 3)
	check(3)
	release(&a, 16)
	check(2)
	release(&a, 18)
	check(2)
	release(&a, 19)
	check(1)
	g.mark(&a, 59, 62)
	release(&a, 56)
	// Force compaction of the queue window with a marked segment.
	a.writeRef(buf.B[:8], buf)
	g.mark(&a, 63, 70)
	check(3)
	release(&a, 64)
	check(2)
	release(&b, 16)
	check(1)
	g.release(&a, ^uint64(0))
	check(0)
	if len(g.refs) != 0 {
		t.Fatal("root retained after final release")
	}
}

func TestWriteIndexPriceAndRetry(t *testing.T) {
	s := capacitySession()
	b := NewBudget(1 << 20)
	s.cfg.Budget = b
	s.sendMemory = newBudgetAllowance(b, 0)
	st := s.newStream(true, true)
	q := &st.snd.q
	defer q.drop()
	root := newBacking(s.sendMemory, 1)
	if root == nil {
		t.Fatal("no backing")
	}
	defer root.Unref()
	for range inlineSegments - 1 {
		if n, err := s.WriteChunk(st, root.B, root, false); n != 1 || err != nil {
			t.Fatal(n, err)
		}
	}
	index := q.indexGrowth(1)
	b.SetLimit(b.Used() + index - 1)
	if index == 0 {
		t.Fatal("index setup")
	}
	var wait WriteWait
	if n, err := wait.Write(s, st, root.B, root, nil); n != 0 || err != nil || wait.need != index {
		t.Fatal(n, err, wait)
	}
	w := wait.Register(s, st, nil, false)
	defer w.Cancel()
	b.SetLimit(b.Limit() + 1)
	if !w.Claim() {
		t.Fatal("missing index offer")
	}
	if n, err := wait.Write(s, st, root.B, root, nil); n != 1 || err != nil || b.Used() != b.Limit() {
		t.Fatal(n, err, b.Snapshot())
	}
}

func TestTemporaryIndexPeak(t *testing.T) {
	s := capacitySession()
	b := NewBudget(sendBlockCharge)
	s.cfg.Budget = b
	s.sendMemory = newBudgetAllowance(b, 0)
	st := s.newStream(true, true)
	root := newBacking(s.sendMemory, 1)
	if root == nil {
		t.Fatal("no backing")
	}
	defer root.Unref()
	defer st.snd.q.drop()
	for range inlineSegments - 1 {
		if n, err := s.WriteChunk(st, root.B, root, false); n != 1 || err != nil {
			t.Fatal(n, err)
		}
	}
	var wait WriteWait
	if n, err := wait.Writable(s, st); n != 0 || err != nil || wait.need <= b.Limit() || wait.minimum != sendBlockCharge {
		t.Fatal(n, err, wait)
	}
	w := wait.Register(s, st, nil, true)
	defer w.Cancel()
	early := w.Ready()
	b.SetLimit(b.Limit() - 1)
	if early || !w.Ready() || w.Claim() {
		t.Fatal("wrong minimum after shrink")
	}
}

func TestLogicalBypass(t *testing.T) {
	s := capacitySession()
	s.cfg.SendBuffer = 4 * smallHeld
	old, young, filler := s.newStream(true, true), s.newStream(true, true), s.newStream(true, true)
	young.snd.q.end, filler.snd.q.end = smallHeld, smallHeld+1
	s.syncUnsent(young)
	s.syncUnsent(filler)
	var w WriteWait
	const need = 2 * smallHeld
	if n, _, err := s.prefix(old, need, need, pin{}, true, &w); n != 0 || err != nil || w.Register(s, old, nil, false) != nil {
		t.Fatal(n, err, w)
	}
	if ok, err := s.TryWriteAll(young, []byte{1}); !ok || err != nil {
		t.Fatal("first bypass", ok, err)
	}
	defer young.snd.q.drop()
	if ok, err := s.TryWriteAll(young, []byte{2}); ok || err != nil || s.directionRoom(young) == 0 {
		t.Fatal("second bypass", ok, err)
	}
	other := s.newStream(true, true)
	if s.queueRoom(other) != smallHeld {
		t.Fatal("independent floor blocked")
	}
	s.EndWaitWrite(old)
	if ok, err := s.TryWriteAll(young, []byte{3}); !ok || err != nil {
		t.Fatal("cancel failed to release shared room", ok, err)
	}
}

func TestBatchCursorFunding(t *testing.T) {
	s := capacitySession()
	b := NewBudget(1 << 20)
	s.cfg.Budget = b
	s.sendMemory = newBudgetAllowance(b, 0)
	st := s.newStream(true, true)
	q := &st.snd.q
	defer q.drop()
	root := newBacking(s.sendMemory, 1)
	if root == nil {
		t.Fatal("no backing")
	}
	defer root.Unref()
	for range inlineSegments - 1 {
		if n, err := s.WriteChunk(st, root.B, root, false); n != 1 || err != nil {
			t.Fatal(n, err)
		}
	}
	index := q.indexGrowth(1)
	charged := b.TryCharge(1 << 16)
	b.SetLimit(b.Used() + index - 1)
	if index == 0 || !charged {
		t.Fatal(index)
	}
	defer b.Release(1 << 16)
	batch := Batch{segs: []bseg{{ext: root.B, pin: pin{rb: root, raw: true}}, {ext: []byte{2}}}, n: 2}
	var cur BatchCursor
	var wait WriteWait
	var old *BudgetWait
	for i, cost := range []uint64{index, uint64(q.budget.blockPlan().charge)} {
		if err := s.WriteBatch(st, &batch, &cur, &wait); err != nil || cur.Written != i || wait.need != cost {
			t.Fatal(i, err, cur, wait, cost)
		}
		old = wait.Register(s, st, old, false)
		b.SetLimit(b.Used() + cost)
		if !old.Claim() {
			t.Fatal(i, b.Snapshot())
		}
	}
	defer old.Recycle()
	if err := s.WriteBatch(st, &batch, &cur, &wait); err != nil || cur.Written != 2 || st.snd.appWritten != inlineSegments+1 {
		t.Fatal(err, cur, st.snd.appWritten)
	}
}

func (q *sendQ) write(p []byte) { q.writeBlocks(p, false) }
func (q *sendQ) writeBlocks(p []byte, all bool) int {
	minimum := 1
	if all {
		minimum = len(p)
	}
	n := q.copyPrefix(len(p), minimum, true)
	q.appendCopy(p[:n])
	return n
}
