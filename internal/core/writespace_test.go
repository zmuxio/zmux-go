package core

import (
	"bytes"
	"runtime"
	"testing"

	"github.com/zmuxio/zmux-go/internal/israce"
)

// lentSession is a session with one stream whose credit never runs out.
func lentSession(t *testing.T) (*Session, *Pipe, *Stream) {
	t.Helper()
	s, p := channelSession(t, nil, false)
	s.peerMaxRecord = 16 << 10
	s.peer.MaxStreamDataBidiRem = 1 << 62
	s.loc[0].limit = 10
	s.conn.sendMax = 1 << 62
	st, err := s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	return s, p, st
}

// fillLent writes total bytes of val through WriteSpace and CommitWrite in
// steps of at most step bytes, as ReadFrom does with a reader.
func fillLent(t *testing.T, s *Session, st *Stream, total, step int, val byte) {
	t.Helper()
	for total > 0 {
		buf, err := s.WriteSpace(st, min(step, total))
		if err != nil || len(buf) == 0 {
			t.Fatalf("WriteSpace: %d, %v", len(buf), err)
		}
		for i := range buf {
			buf[i] = val
		}
		if err := s.CommitWrite(st, len(buf)); err != nil {
			t.Fatal(err)
		}
		total -= len(buf)
	}
}

// drainLent sends everything queued and returns the stream bytes.
func drainLent(t *testing.T, s *Session, p *Pipe, b *Batch, out []byte) []byte {
	t.Helper()
	now := Time(Second)
	for s.PollTransmit(p.id, 0, b, DefaultBatch, now) {
		for _, r := range recordData(t, b) {
			out = append(out, make([]byte, r)...)
		}
		s.WriteDone(b, b.Len(), nil, now)
	}
	return out
}

func TestWriteSpaceData(t *testing.T) {
	s, p, st := lentSession(t)
	// Partial steps leave tail room both above and below minLend.
	fillLent(t, s, st, 3000, 1000, 'a')
	fillLent(t, s, st, 40000, 7777, 'b')
	if _, err := s.Write(st, bytes.Repeat([]byte{'c'}, 500), false); err != nil {
		t.Fatal(err)
	}
	fillLent(t, s, st, 20000, 16<<10, 'd')
	want := append(append(append(bytes.Repeat([]byte{'a'}, 3000), bytes.Repeat([]byte{'b'}, 40000)...),
		bytes.Repeat([]byte{'c'}, 500)...), bytes.Repeat([]byte{'d'}, 20000)...)
	q := &st.snd.q
	if q.end-q.base != uint64(len(want)) {
		t.Fatalf("queued %d, want %d", q.end-q.base, len(want))
	}
	var got []byte
	for off := q.base; off < q.end; {
		b, _ := q.peek(off, 1<<20)
		got = append(got, b...)
		off += uint64(len(b))
	}
	if !bytes.Equal(got, want) {
		t.Fatal("queued bytes differ")
	}
	if a := s.stats.AppBytesWritten; a != uint64(len(want)) {
		t.Fatalf("AppBytesWritten %d", a)
	}
	b := GetBatch()
	defer PutBatch(b)
	drainLent(t, s, p, b, nil)
}

// A loan whose tail is released meanwhile still lands after it.
func TestWriteSpaceTailReleased(t *testing.T) {
	s, p, st := lentSession(t)
	fillLent(t, s, st, 100, 100, 'a')
	buf, err := s.WriteSpace(st, 1<<20)
	if err != nil || len(buf) != blockSize-100 {
		t.Fatalf("WriteSpace: %d, %v", len(buf), err)
	}
	b := GetBatch()
	defer PutBatch(b)
	drainLent(t, s, p, b, nil) // sends and releases the 100 bytes
	if st.snd.q.sendSegments != nil {
		t.Fatal("tail kept after release")
	}
	copy(buf, "xyz")
	if err := s.CommitWrite(st, 3); err != nil {
		t.Fatal(err)
	}
	if got, _ := st.snd.q.peek(st.snd.q.base, 10); string(got) != "xyz" {
		t.Fatalf("queued %q", got)
	}
}

// A reset during a loan discards its bytes and returns the block.
func TestWriteSpaceReset(t *testing.T) {
	s, _, st := lentSession(t)
	fillLent(t, s, st, 100, 100, 'a')
	if _, err := s.WriteSpace(st, 1<<20); err != nil {
		t.Fatal(err)
	}
	blk := st.snd.res
	s.Reset(st, 1)
	if err := s.CommitWrite(st, 10); err == nil {
		t.Fatal("CommitWrite after reset succeeded")
	}
	if r := blk.refs.Load(); r > 1 {
		t.Fatalf("block refs %d after the loan", r)
	}
}

// The send buffer bounds a loan, and a full buffer lends nothing.
func TestWriteSpaceRoom(t *testing.T) {
	s, _, st := lentSession(t)
	s.SetSendBuffer(st, 20000)
	fillLent(t, s, st, 20000, 1<<20, 'a')
	buf, err := s.WriteSpace(st, 1<<20)
	if err != nil || len(buf) != 0 {
		t.Fatalf("WriteSpace on a full buffer: %d, %v", len(buf), err)
	}
}

func TestReserveWritePrefix(t *testing.T) {
	s, _, st := lentSession(t)
	budget := NewBudget(3 * sendBlockCharge)
	s.cfg.Budget = budget
	s.sendMemory = newBudgetAllowance(budget, 0)
	st.snd.q.budget = s.sendMemory
	for _, minimum := range []int{1, 74} {
		got, blocks := prefixForBlocks(100, minimum, 9, 2, 32)
		want, wantBlocks := 73, 2
		if minimum > want {
			want, wantBlocks = 0, 0
		}
		if got != want || blocks != wantBlocks {
			t.Fatalf("minimum %d: grant %d bytes in %d blocks", minimum, got, blocks)
		}
	}

	const tail, want = 9, 9 + 2*blockSize
	fillLent(t, s, st, blockSize-tail, blockSize, 'a')
	p, err := s.ReserveWritePrefix(st, 3*blockSize, want+1)
	if err != nil {
		t.Fatal(err)
	}
	if p.Len() != 0 || budget.Used() != sendBlockCharge || s.conn.leased != 0 {
		t.Fatalf("short request: grant %d, used %d, leased %d", p.Len(), budget.Used(), s.conn.leased)
	}
	p, err = s.ReserveWritePrefix(st, 3*blockSize, 1)
	if err != nil {
		t.Fatal(err)
	}
	if p.Len() != want || budget.Used() != 3*sendBlockCharge || s.conn.leased != want {
		t.Fatalf("grant %d, used %d, leased %d", p.Len(), budget.Used(), s.conn.leased)
	}
	var sizes []int
	for b := range p.Buffers {
		sizes = append(sizes, len(b))
		b[0] = 'b'
	}
	if len(sizes) != 3 || sizes[0] != tail || sizes[1] != blockSize || sizes[2] != blockSize {
		t.Fatalf("reservation spans %v", sizes)
	}
	if err := s.CommitWrite(st, tail+1); err != nil {
		t.Fatal(err)
	}
	if st.unsent() != blockSize+1 || s.conn.leased != 0 || budget.Used() != 2*sendBlockCharge {
		t.Fatalf("commit: queued %d, leased %d, used %d", st.unsent(), s.conn.leased, budget.Used())
	}
	st.snd.q.drop()
	if budget.Used() != 0 {
		t.Fatalf("release left %d bytes charged", budget.Used())
	}
}

func TestWriteQuoteIgnoresSharedBacking(t *testing.T) {
	s, _, st := lentSession(t)
	budget := NewBudget(sendBlockCharge)
	s.cfg.Budget = budget
	s.sendMemory = newBudgetAllowance(budget, 0)
	st.snd.q.budget = s.sendMemory
	root := NewBuf(make([]byte, sendBlockCharge))
	defer root.Unref()
	defer st.snd.q.drop()
	if !root.charge(s.sendMemory) {
		t.Fatal("could not fund the shared root")
	}
	if room, err := s.WritableRoom(st); err != nil || room != 0 {
		t.Fatalf("ordinary copy quote = %d, %v", room, err)
	}
	if n, err := s.WriteChunk(st, root.B[:1], root, false); err != nil || n != 1 {
		t.Fatalf("shared write = %d, %v", n, err)
	}
	if budget.Used() != sendBlockCharge {
		t.Fatal("the shared root was charged twice")
	}
}

// Filling in place allocates nothing once warm, nor does Write: the
// queue reuses its segment array. The bound leaves room for the block
// pool's own bookkeeping (sync.Pool grows its per-P lists now and then).
func TestWriteSpaceNoAlloc(t *testing.T) {
	if israce.On {
		t.Skip("the race detector allocates")
	}
	// Keep the warm-up and the measured fills on the same pool shard.
	old := runtime.GOMAXPROCS(1)
	t.Cleanup(func() { runtime.GOMAXPROCS(old) })
	s, p, st := lentSession(t)
	b := GetBatch()
	defer PutBatch(b)
	out := make([]byte, 0, 1<<20)
	const total = 256 << 10
	src := make([]byte, 32<<10)
	mallocs := func(fill func()) uint64 {
		var n uint64
		var ms runtime.MemStats
		for range 20 {
			out = drainLent(t, s, p, b, out[:0])
			runtime.ReadMemStats(&ms)
			before := ms.Mallocs
			fill()
			runtime.ReadMemStats(&ms)
			n += ms.Mallocs - before
		}
		return n
	}
	lent := func() { fillLent(t, s, st, total, 32<<10, 0) }
	write := func() {
		for left := total; left > 0; left -= len(src) {
			if _, err := s.Write(st, src, false); err != nil {
				t.Fatal(err)
			}
		}
	}
	mallocs(lent) // warm the pools
	mallocs(write)
	l, w := mallocs(lent), mallocs(write)
	t.Logf("256 KiB x 20: WriteSpace %d, Write %d allocations", l, w)
	if l >= 20 || w >= 20 {
		t.Fatalf("256 KiB x 20: WriteSpace %d, Write %d allocations", l, w)
	}
}

func TestSendIndexReplacementAndLoan(t *testing.T) {
	s := capacitySession()
	b := NewBudget(1 << 24)
	s.cfg.Budget = b
	s.sendMemory = newBudgetAllowance(b, 0)
	st := s.newStream(true, true)
	q := &st.snd.q
	s.SetSendBuffer(st, 64*blockSize)
	const blocks = fifoPage - 1
	payload := make([]byte, blocks*blockSize)
	if n, err := s.Write(st, payload, false); n != len(payload) || err != nil {
		t.Fatal(n, err)
	}
	old := indexBytes(len(q.arr))
	if old == 0 || b.Used() != blocks*sendBlockCharge+old {
		t.Fatal("unfunded index", b.Used())
	}
	cost := q.indexGrowth(1)
	limit := b.Used() + cost + sendBlockCharge
	b.SetLimit(limit - 1)
	if n, err := s.Write(st, []byte{1}, false); n != 0 || err != nil || b.Used() != blocks*sendBlockCharge+old {
		t.Fatal("old index erroneously available", n, err)
	}
	b.SetLimit(limit)
	prefix, err := s.ReserveWritePrefix(st, blockSize, blockSize)
	if err != nil || prefix.Len() != blockSize || b.Used() != limit-old {
		t.Fatal("replacement", err, b.Used())
	}
	// ACK may consume the entire original queue before the loan commits.
	q.release(q.end)
	if b.Used() != cost+sendBlockCharge {
		t.Fatal("lost loan coverage")
	}
	if err := s.CommitWrite(st, 1); err != nil {
		t.Fatal(err)
	}
	if b.Used() != sendBlockCharge {
		t.Fatal("small prefix retained high water", b.Used())
	}
	q.drop()
	if b.Used() != 0 {
		t.Fatal("index leak")
	}
}

// skipUnderRace is for long tests on one goroutine, where the race detector
// finds nothing and takes many times as long.
func skipUnderRace(t *testing.T) {
	t.Helper()
	if israce.On {
		t.Skip("one goroutine: runs without the race detector")
	}
}
