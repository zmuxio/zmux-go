package core

import (
	"testing"
)

// fullSession returns a session whose budget has room bytes left.
func fullSession(t *testing.T, room uint64) (*Session, *Budget) {
	t.Helper()
	cfg := DefaultConfig()
	cfg.Budget = NewBudget(64 << 20)
	s := admitBudgetSession(t, cfg)
	cfg.Budget.SetLimit(cfg.Budget.Used() + room)
	return s, cfg.Budget
}

func (s *Session) workspaceUsed() int64 { return s.sendMemory.floor - s.sendMemory.available.Load() }

func mustWrite(t *testing.T, s *Session, st *Stream, n, want int) {
	t.Helper()
	if got, err := s.Write(st, make([]byte, n), false); got != want || err != nil {
		t.Fatalf("write of %d took %d, want %d, %v", n, got, want, err)
	}
}

// With room the budget pays for the whole write. Without it the write ends
// at the stream credit, and so does the use of the workspace.
func TestWriteBeyondCreditSparesWorkspace(t *testing.T) {
	s, b := fullSession(t, 1<<20)
	st := creditStream(s, 1000)
	defer st.snd.q.drop()
	before := b.Used()
	mustWrite(t, s, st, 100, 100)
	if s.workspaceUsed() != sendBlockCharge || b.Used() != before {
		t.Fatalf("within the credit: workspace %d, used %d", s.workspaceUsed(), b.Used()-before)
	}
	// Nothing beyond the credit joins the block of the workspace.
	mustWrite(t, s, st, 2000, 2000)
	if s.workspaceUsed() != sendBlockCharge || b.Used() != before+sendBlockCharge {
		t.Fatalf("beyond the credit: workspace %d, used %d", s.workspaceUsed(), b.Used()-before)
	}
	st.snd.q.release(100)
	if s.workspaceUsed() != 0 {
		t.Fatal("unsent bytes hold the workspace", s.workspaceUsed())
	}

	b.SetLimit(0)
	other := creditStream(s, 1000)
	defer other.snd.q.drop()
	if ok, err := s.TryWriteAll(other, make([]byte, 1001)); ok || err != nil {
		t.Fatal("whole write beyond the credit", ok, err)
	}
	mustWrite(t, s, other, 2000, 1000)
	mustWrite(t, s, other, 1, 0)
	other.snd.maxData += 10
	v, err := s.WriteSpace(other, 100)
	if len(v) != 10 || err != nil {
		t.Fatal("reservation beyond the credit", len(v), err)
	}
	if err := s.CommitWrite(other, 10); err != nil {
		t.Fatal(err)
	}
	if s.workspaceUsed() != sendBlockCharge {
		t.Fatal("workspace", s.workspaceUsed())
	}
}

// A writer without credit waits for credit or for shared room. It takes no
// turn, so the writers of the workspace and other sessions go first.
func TestWriterWithoutCreditWaits(t *testing.T) {
	s, b := fullSession(t, 0)
	st := creditStream(s, 0)
	defer st.snd.q.drop()
	st.SetSignals(nil, NewSignal(), nil)
	w := waitCopy(s, st)
	defer w.Cancel()
	if b.waiters != nil || b.consumers != 0 || w.Ready() {
		t.Fatalf("waits in the turn order: %+v", b.Snapshot())
	}
	st.wsig.Funding = w
	s.onSendCredit(st, 100)
	if !st.wsig.queued || s.SendRoom(st) != 100 {
		t.Fatal("credit did not wake the writer", s.SendRoom(st))
	}
	b.SetLimit(b.Used() + sendBlockCharge)
	if !w.Ready() || s.SendRoom(st) != blockSize {
		t.Fatal("room did not wake the writer", s.SendRoom(st))
	}
	st.wsig.Funding = nil
}

// The credit of a stream shows with its identifier. A writer that needs it
// asks for the opening frame.
func TestWriterOpensForCredit(t *testing.T) {
	s, _ := fullSession(t, 0)
	s.exchange = awaitingLocal
	s.peer.MaxStreamDataBidiRem = 1000
	st, err := s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	st.SetSignals(nil, NewSignal(), nil)
	mustWrite(t, s, st, 2000, 0)
	if st.idSet || !st.openWant {
		t.Fatal("no opening requested")
	}
	st.wsig.queued = false
	s.loc[0].limit = 1
	if !s.allocID(st) || !st.wsig.queued {
		t.Fatal("the opening did not wake the writer")
	}
	mustWrite(t, s, st, 2000, 1000-int(st.snd.preLen))
	st.snd.q.drop()
	st.releaseIndex()
}

// Early streams learn the final credit with the peer's parameters.
func TestAdoptedCreditWakesWriter(t *testing.T) {
	s, _ := fullSession(t, 0)
	st := creditStream(s, 0)
	st.local, st.id = true, 0
	s.streams[0] = st
	st.SetSignals(nil, NewSignal(), nil)
	mustWrite(t, s, st, 1, 0)
	s.peer.MaxStreamDataBidiRem = 10
	s.earlyAdopt()
	if !st.wsig.queued {
		t.Fatal("lost credit")
	}
	mustWrite(t, s, st, 20, 10)
	st.snd.q.drop()
	delete(s.streams, 0)
}

// A table that lists bytes beyond the credit moves out of the workspace.
func TestIndexBeyondCreditLeavesWorkspace(t *testing.T) {
	s, _ := fullSession(t, 1<<20)
	const views = 2 * inlineSegments
	st := creditStream(s, views)
	defer st.snd.q.drop()
	root := newBacking(s.sendMemory.beyond, 100)
	defer root.Unref()
	for i := range views {
		if n, err := s.WriteChunk(st, root.B[i:i+1], root, false); n != 1 || err != nil {
			t.Fatal(i, n, err)
		}
	}
	if s.workspaceUsed() == 0 {
		t.Fatal("no table in the workspace")
	}
	mustWrite(t, s, st, 1, 1)
	if s.workspaceUsed() != 0 {
		t.Fatal("the table still holds", s.workspaceUsed())
	}
	st.snd.q.release(views)
	if st.snd.q.end-st.snd.q.base != 1 || s.workspaceUsed() != 0 {
		t.Fatal("trimmed into the workspace", s.workspaceUsed())
	}
}

// The same holds if the bytes only extend a block of the shared budget,
// and for the table that a capsule needs.
func TestSharedBytesLeaveNoWorkspaceTable(t *testing.T) {
	s, _ := fullSession(t, 1<<20)
	root := newBacking(s.sendMemory.beyond, 100)
	defer root.Unref()
	fill := func(views int, credit uint64) *Stream {
		st := creditStream(s, credit)
		for i := range views {
			if n, err := s.WriteChunk(st, root.B[i:i+1], root, false); n != 1 || err != nil {
				t.Fatal(i, n, err)
			}
		}
		return st
	}
	st := fill(fifoPage-2, 0)
	defer st.snd.q.drop()
	mustWrite(t, s, st, 1, 1)
	st.snd.maxData = 1 << 20
	p, err := s.ReserveWritePrefix(st, 3*blockSize, 3*blockSize)
	if err != nil {
		t.Fatal(err)
	}
	if p.Len() != 3*blockSize {
		t.Fatal("reservation", p.Len())
	}
	if err := s.CommitWrite(st, 1); err != nil {
		t.Fatal(err)
	}
	if s.workspaceUsed() == 0 || st.snd.q.tail.budget != s.sendMemory.beyond {
		t.Fatal("no table in the workspace")
	}
	st.snd.maxData = st.snd.q.end
	mustWrite(t, s, st, 1, 1)
	if s.workspaceUsed() != 0 {
		t.Fatal("the table still holds", s.workspaceUsed())
	}

	other := fill(inlineSegments-1, inlineSegments-1)
	defer other.snd.q.drop()
	s.EnablePacketStream(other, 1<<10)
	pq := other.optional().pkt
	buf := s.packetCapsule(DatagramRequest{Stream: other, Payload: make([]byte, 100)})
	s.dgState()
	pq.q = append(pq.q, capsuleEntry{buf: buf, n: 100, deadline: Never})
	pq.queued = 100
	s.dispatchCapsules(pq)
	if len(pq.q) != 0 || len(other.snd.q.arr) <= inlineSegments || s.workspaceUsed() != 0 {
		t.Fatal("table for a capsule", len(pq.q), s.workspaceUsed())
	}
}

// The workspace never pays for a buffer that its owner can keep, and a
// full budget lends no view beyond the credit.
func TestViewsSpareWorkspace(t *testing.T) {
	s, b := fullSession(t, 1<<20)
	st := creditStream(s, 1000)
	defer st.snd.q.drop()
	root := NewBuf(make([]byte, 4000))
	defer root.Unref()
	if n, err := s.WriteChunk(st, root.B[:500], root, false); n != 500 || err != nil || root.Refs() != 2 || s.workspaceUsed() != 0 {
		t.Fatal("adopted root", n, err, root.Refs(), s.workspaceUsed())
	}
	b.SetLimit(0)
	if n, err := s.WriteChunk(st, root.B, root, false); n != 500 || err != nil || root.Refs() != 3 {
		t.Fatal("view beyond the credit", n, err, root.Refs())
	}
	var w WriteWait
	if n, err := w.Write(s, st, root.B, root, nil); n != 0 || err != nil || w.need != sendBlockCharge {
		t.Fatal("wait for a view", n, err, w.need)
	}
	fresh := NewBuf(make([]byte, 100))
	defer fresh.Unref()
	other := creditStream(s, 1000)
	defer other.snd.q.drop()
	if n, err := s.WriteChunk(other, fresh.B, fresh, false); n != 100 || err != nil || fresh.Refs() != 1 {
		t.Fatal("adopted without room", n, err, fresh.Refs())
	}
}

// A reservation is contiguous whichever memory pays for it.
func TestWriteSpaceAcrossCredit(t *testing.T) {
	s, _ := fullSession(t, 1<<20)
	st := creditStream(s, 100)
	defer st.snd.q.drop()
	mustWrite(t, s, st, 100, 100)
	for _, credit := range []uint64{0, blockSize, 0, 4 * blockSize} {
		st.snd.maxData = st.snd.q.end + credit
		v, err := s.WriteSpace(st, 1<<20)
		if err != nil || len(v) == 0 || st.snd.res.next != nil {
			t.Fatal(credit, len(v), err)
		}
		if err := s.CommitWrite(st, 100); err != nil {
			t.Fatal(err)
		}
		// The state that a failed write leaves.
		if err := s.shortage(st, 1, 1, pin{}, nil); err != nil {
			t.Fatal(err)
		}
	}
}

// Other bytes wait behind a capsule that was paid within the credit.
func TestCapsuleKeepsItsCredit(t *testing.T) {
	s, _ := fullSession(t, 1<<20)
	st := creditStream(s, 1000)
	s.EnablePacketStream(st, 100)
	pq := st.optional().pkt
	buf := s.packetCapsule(DatagramRequest{Stream: st, Payload: make([]byte, 100)})
	if buf == nil || s.workspaceUsed() == 0 {
		t.Fatal("capsule within the credit")
	}
	s.dgState()
	pq.q = append(pq.q, capsuleEntry{buf: buf, n: 100, deadline: Never})
	s.dg.capsuleCount++
	s.dg.capsuleBytes += 100
	mustWrite(t, s, st, 2000, 0)
	next := s.packetCapsule(DatagramRequest{Stream: st, Payload: make([]byte, 100)})
	if next == nil || next.memory.Load() != s.sendMemory.beyond {
		t.Fatal("capsule behind another")
	}
	next.Unref()
	st.SetSignals(nil, NewSignal(), nil)
	s.removeCapsule(pq, 0)
	if !st.wsig.queued || s.workspaceUsed() != 0 {
		t.Fatal("removal did not wake the writer")
	}
	mustWrite(t, s, st, 2000, 2000)
	st.snd.q.drop()
}

// Bytes in the workspace are in one of its blocks only: they never exceed
// what the peer allows, whatever the order of writes, credit and releases.
func TestWorkspaceHoldsOnlyCredit(t *testing.T) {
	s, b := fullSession(t, 256<<10)
	limit := b.Limit()
	st := creditStream(s, 0)
	defer st.snd.q.drop()
	q := &st.snd.q
	seed := uint64(1)
	rnd := func(n uint64) uint64 { seed = seed*6364136223846793005 + 1442695040888963407; return (seed >> 33) % n }
	for i := range 20000 {
		switch rnd(6) {
		case 0:
			st.snd.maxData += rnd(20000)
		case 1:
			q.release(q.base + rnd(min(q.end, max(st.snd.maxData, q.base))-q.base+1))
			st.snd.sent = q.base
			s.syncUnsent(st)
		case 2:
			b.SetLimit(limit * rnd(2))
		case 3:
			if v, _ := s.WriteSpace(st, int(rnd(30000))+1); v != nil {
				_ = s.CommitWrite(st, int(rnd(uint64(len(v)+1))))
			}
		case 4:
			root := NewBuf(make([]byte, rnd(5000)+1))
			_, _ = s.WriteChunk(st, root.B, root, false)
			root.Unref()
		default:
			_, _ = s.Write(st, make([]byte, rnd(30000)+1), false)
		}
		if q.sendSegments == nil {
			if s.workspaceUsed() != 0 {
				t.Fatal(i, "empty queue holds", s.workspaceUsed())
			}
			continue
		}
		var blocks int64
		for _, sg := range q.segs {
			if (sg.blk != nil && sg.blk.budget == s.sendMemory || sg.rb != nil && sg.rb.memory.Load() == s.sendMemory) && sg.end > st.snd.maxData {
				t.Fatalf("step %d: workspace holds bytes up to %d, credit %d", i, sg.end, st.snd.maxData)
			}
			if sg.blk != nil && sg.blk.budget == s.sendMemory {
				blocks += sendBlockCharge
			}
		}
		if len(q.arr) > inlineSegments && q.paid == s.sendMemory {
			if q.end > st.snd.maxData {
				t.Fatalf("step %d: workspace holds the table of bytes beyond the credit", i)
			}
			blocks += int64(indexBytes(len(q.arr)))
		}
		if s.workspaceUsed() != blocks {
			t.Fatalf("step %d: workspace %d, want %d", i, s.workspaceUsed(), blocks)
		}
	}
}
