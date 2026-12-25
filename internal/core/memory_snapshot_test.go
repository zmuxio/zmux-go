package core

import (
	"math"
	"testing"
	"testing/synctest"
)

func TestSnapshotCommitment(t *testing.T) {
	cfg := DefaultConfig()
	b := NewBudget(UnlimitedBudget)
	cfg.Budget = b
	s := admitBudgetSession(t, cfg)
	check := func() {
		t.Helper()
		s.PublishMemory()
		v, w := s.Memory(), b.Snapshot()
		if v != w.SessionMemory || v.Committed != b.Used() || v.Committed != v.LiveUniqueBacking+v.UnfulfilledCreditReserve+v.MetadataReserve+v.UnspentProgressWorkspace || v.Overflow {
			t.Fatalf("session %+v host %+v", v, w)
		}
	}
	check()
	st := s.newStream(true, true)
	p, err := s.WriteSpace(st, 4096)
	if err != nil || len(p) == 0 {
		t.Fatal(err)
	}
	check()
	if err = s.CommitWrite(st, 1024); err != nil {
		t.Fatal(err)
	}
	check()
	t.Logf("commit=%d live=%d credit=%d metadata=%d workspace=%d send=%d", b.Used(), s.Memory().LiveUniqueBacking, s.Memory().UnfulfilledCreditReserve, s.Memory().MetadataReserve, s.Memory().UnspentProgressWorkspace, s.Memory().SendBuffered)
	if !s.RaiseIncomingStreams(maxStreamCount, maxStreamCount) || !b.Snapshot().Overflow || s.Memory().Committed != math.MaxInt64 {
		t.Fatal("wide grant")
	}
	st.snd.q.drop()
	s.finishClose()
	check()
	if b.Used() != 0 {
		t.Fatal("residual commitment")
	}
}

func TestSnapshotAsyncBacking(t *testing.T) {
	cfg := DefaultConfig()
	b := NewBudget(24 << 20)
	cfg.Budget = b
	s := admitBudgetSession(t, cfg)
	cut := func() SessionMemory {
		t.Helper()
		s.PublishMemory()
		a, c := s.Memory(), b.Snapshot()
		if a != c.SessionMemory {
			t.Fatalf("inconsistent session %+v budget %+v", a, c)
		}
		return a
	}
	st := s.newStream(true, true)
	defer st.snd.q.drop()
	st.snd.preLen = 3
	st.snd.q.prepend([]byte{1, 2, 3}, nil)
	s.syncUnsent(st)
	if a := cut(); a.PreambleUnsent != 3 || a.SendBuffered != 0 {
		t.Fatal(a)
	}
	s.advanceFlight(st, 3)
	st.idSet, st.snd.maxData = true, 1<<20
	buf := s.packetCapsule(DatagramRequest{Stream: st, Payload: []byte{1, 2, 3}})
	if buf == nil {
		t.Fatal("capsule allocation failed")
	}
	n := uint64(cap(buf.B))
	if a := cut(); a.PreambleUnsent != 0 || a.CapsuleBacking != n || a.WorkspaceInUse != n+uint64(capsuleCost) {
		t.Fatal(a)
	}
	rb := recvBuf{memory: &s.conn.rx}
	input := NewBuf(make([]byte, receiveLoanFloor+1))
	rb.insert(0, input, 0, len(input.B))
	input.Unref()
	_, v, err := rb.consume(0, nil, len(input.B), true)
	if err != nil {
		t.Fatal(err)
	}
	old := cut()
	if old.Loaned != uint64(cap(input.B)) {
		t.Fatal(old)
	}
	done := make(chan struct{})
	go func() { v.Buf.ReturnView(); buf.Unref(); close(done) }()
	<-done
	if a := cut(); a.CapsuleBacking != 0 || a.Loaned != 0 || a.Generation <= old.Generation {
		t.Fatal(a)
	}
}

func TestSnapshotWideSlots(t *testing.T) {
	b := NewBudget(UnlimitedBudget)
	var sessions []*Session
	for i := range 9 {
		cfg := DefaultConfig()
		cfg.Budget = b
		s := admitBudgetSession(t, cfg)
		if !s.RaiseIncomingStreams(maxStreamCount, maxStreamCount) {
			t.Fatal("slot grant")
		}
		sessions = append(sessions, s)
		if v := b.Snapshot(); !v.Overflow || v.MetadataReserve != math.MaxInt64 || v.LiveUniqueBacking != 0 {
			t.Fatalf("grant %d: %+v", i, v)
		}
	}
	for _, s := range sessions {
		s.finishClose()
	}
	if v := b.Snapshot(); v.Committed != 0 || v.MetadataReserve != 0 || v.Overflow {
		t.Fatal(v)
	}
}

func TestSnapshotWaitsForLogicalCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := DefaultConfig()
		c.Budget = NewBudget(24 << 20)
		s := admitBudgetSession(t, c)
		st := s.newStream(true, true)
		s.BeginMemory()
		if n, err := s.Write(st, []byte{1}, false); n != 1 || err != nil {
			t.Fatal(n, err)
		}
		observed := make(chan MemorySnapshot, 1)
		go func() { observed <- c.Budget.Snapshot() }()
		if c.Budget.cut.TryLock() || len(observed) != 0 {
			t.Fatal("observed physical backing before logical commit")
		}
		s.CommitMemory(nil)
		if v := <-observed; v.SendBuffered != 1 || v.LiveUniqueBacking != sendBlockCharge || v.SessionMemory != s.Memory() {
			t.Fatal(v)
		}
		s.BeginMemory()
		st.snd.q.drop()
		s.finishClose()
		s.CommitMemory(nil)
		if v := c.Budget.Snapshot(); v.Committed != 0 || v.SendBuffered != 0 {
			t.Fatal(v)
		}
	})
}

func TestSnapshotReleaseOrder(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Budget = NewBudget(24 << 20)
	s := admitBudgetSession(t, cfg)
	defer s.finishClose()
	st := creditStream(s, 1<<20)
	buf := s.packetCapsule(DatagramRequest{Stream: st, Payload: []byte("test")})
	if buf == nil {
		t.Fatal("capsule allocation failed")
	}
	committed := cfg.Budget.Snapshot()
	started, finish, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	buf.Free = func(*Buf) { close(started); <-finish }
	go func() { buf.Unref(); close(done) }()
	<-started
	during := cfg.Budget.Snapshot()
	close(finish)
	<-done
	after := cfg.Budget.Snapshot()
	if committed != during || during.CapsuleBacking == 0 || after.CapsuleBacking != 0 || after.Generation <= during.Generation {
		t.Fatal(committed, during, after)
	}
}
