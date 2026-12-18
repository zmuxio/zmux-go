package core

import (
	"errors"
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

func TestRecvRangesBounded(t *testing.T) {
	const window = 256 << 10
	for parity := range 2 {
		cfg := DefaultConfig()
		cfg.Local.InitialMaxData = window
		cfg.Budget = NewBudget(8 << 20)
		s := admitBudgetSession(t, cfg)
		s.exchange = awaitingLocal
		s.feat.Multipath = true
		used := cfg.Budget.Used()
		if !cfg.Budget.SetLimit(used) {
			t.Fatal("freeze")
		}
		for pass := range 2 {
			for i := window - 2 + (parity ^ pass); i >= 0; i -= 2 {
				f := wire.Frame{Kind: wire.KindStream, StreamID: 1, Offset: uint64(i), Data: []byte{byte(i)}, Fin: i == window-1}
				if err := onStreamTest(s, &f); err != nil {
					t.Fatalf("offset %d: %v", i, err)
				}
				if i%pageSize == parity {
					f.Data = []byte{99}
					if err := onStreamTest(s, &f); err != nil {
						t.Fatal(err)
					}
				}
			}
			m := &s.conn.rx
			t.Logf("parity %d pass %d queued %d page metadata %d commitment %d", parity, pass, m.queued, m.pageMeta, cfg.Budget.Used())
			if m.queued+m.liveMetadata() > 2*window || cfg.Budget.Used() != used {
				t.Fatal("sparse storage exceeded funding")
			}
		}
		st := s.streams[1]
		var dst [137]byte
		for i := 0; i < window; {
			n, fin, err := s.Read(st, dst[:])
			if err != nil || n == 0 || fin != (i+n == window) {
				t.Fatalf("offset %d read %d fin %v: %v", i, n, fin, err)
			}
			for _, v := range dst[:n] {
				if v != byte(i) {
					t.Fatalf("offset %d got %x", i, v)
				}
				i++
			}
		}
		if s.conn.rx.queued != 0 || s.conn.rx.pageMeta != 0 || st.rcv.arrived.sparse != nil {
			t.Fatal("pages retained")
		}
	}
}

func TestRecvCompactionKeepsSparseStreamsReadable(t *testing.T) {
	s, _ := statsMP()
	s.cfg.ConnWindowCap = 1 << 30
	s.conn.adv = 1 << 30
	const streams, capacity = 64, 128 << 10
	roots := make([]*Buf, streams)
	for i := range streams {
		id := uint64(4*i + 1)
		st := s.newStream(true, false)
		st.id, st.idSet = id, true
		st.rcv.adv, st.rcv.window = 1<<20, 1<<20
		s.streams[id] = st
		b := NewBuf(make([]byte, capacity))
		b.B[0] = byte(i)
		f := &wire.Frame{Kind: wire.KindStream, StreamID: id, Data: b.B[:1]}
		if _, err := s.onStream(f, Input{First: b.Span(0, 1)}); err != nil {
			t.Fatal(err)
		}
		b.Unref()
		roots[i] = b
	}
	m := &s.conn.rx
	if m.live != streams || m.queued-m.live > 1<<20+capacity {
		t.Fatalf("retained %d bytes for %d byte views", m.queued, m.live)
	}
	var got [1]byte
	for i := range streams {
		st := s.streams[uint64(4*i+1)]
		n, _, err := s.Read(st, got[:])
		if err != nil || n != 1 || got[0] != byte(i) {
			t.Fatalf("stream %d: %d %v %x", i, n, err, got)
		}
		if roots[i].Refs() != 0 {
			t.Fatalf("root %d: %d references", i, roots[i].Refs())
		}
	}
	if m.queued != 0 || m.account.bytes.Load() != 0 || m.nodes != 0 {
		t.Fatalf("after reads: %d queued, %d resident, %d pieces", m.queued, m.account.bytes.Load(), m.nodes)
	}
}

func TestReceiveLoansShareBackingAndFailBeforeConsume(t *testing.T) {
	m := recvMemory{account: &recvAccount{loanCap: 256}}
	a, b := NewBuf(make([]byte, 256)), NewBuf(make([]byte, 256))
	rb := recvBuf{memory: &m}
	rb.insert(0, a, 0, 16)
	rb.insert(16, a, 24, 16)
	rb.insert(32, b, 0, 16)
	a.Unref()
	b.Unref()

	if a.Refs() != 1 || b.Refs() != 1 || m.queued != 512 {
		t.Fatalf("receive ownership: %d + %d references, %d bytes", a.Refs(), b.Refs(), m.queued)
	}
	for i := range 2 {
		n, view, err := rb.consume(uint64(i*16), nil, 16, true)
		if err != nil {
			t.Fatal(err)
		}
		d, root := view.Bytes(), view.Buf
		if root != a || n != 16 || cap(d) != n {
			t.Fatalf("unexpected view %d: %d bytes", i, n)
		}
	}
	if m.account.loaned.Load() != 256 || a.Refs() != 2 {
		t.Fatalf("shared loan charged %d with %d references", m.account.loaned.Load(), a.Refs())
	}

	a.ReturnView()
	if n, _, err := rb.consume(32, nil, 16, true); n != 0 || !errors.Is(err, ErrReceiveLoanLimit) || rb.buffered() != 16 {
		t.Fatalf("loan consumed data: %d %v, %d remaining", n, err, rb.buffered())
	}
	var dst [16]byte
	if n, _, err := rb.consume(32, dst[:], len(dst), false); n != len(dst) || err != nil {
		t.Fatalf("ordinary read: %d %v", n, err)
	}
	a.ReturnView()
	if m.account.loaned.Load() != 0 || m.account.bytes.Load() != 0 {
		t.Fatalf("after release: %d loaned, %d resident", m.account.loaned.Load(), m.account.bytes.Load())
	}
}

func TestReceiveQueueAllocations(t *testing.T) {
	for _, size := range []int{1, 4095, 4096, 4097, 16 << 10} {
		m := recvMemory{}
		rb := recvBuf{memory: &m}
		b := NewBuf(make([]byte, size))
		dst := make([]byte, size)
		n := testing.AllocsPerRun(100, func() {
			const offset = 0
			rb.insert(offset, b, 0, size)
			if n, _, err := rb.consume(offset, dst, len(dst), false); err != nil || n != size {
				panic("failed to consume receive interval")
			}
		})
		b.Unref()
		if n != 0 {
			t.Errorf("payload %d: %g allocations per record", size, n)
		}
	}
}

func TestCompactPagesShareCapacityAndMoveOnce(t *testing.T) {
	var m recvMemory
	var queues [8]recvBuf
	for i := range queues {
		q := &queues[i]
		q.memory = &m
		source := NewBuf(make([]byte, 4096))
		source.B[0] = byte(i)
		q.insert(0, source, 0, 1)
		source.Unref()
	}
	m.compact(nil)
	if m.queued != compactSlot || m.live != uint64(len(queues)) || m.compacted != m.live || len(m.roots) != 1 {
		t.Fatalf("%d bytes in %d roots, %d live bytes, %d bytes copied", m.queued, len(m.roots), m.live, m.compacted)
	}
	m.compact(nil)
	if m.compacted != uint64(len(queues)) {
		t.Fatalf("copied %d bytes after a second pressure pass", m.compacted)
	}
	var dst [1]byte
	for i := range queues {
		n, _, err := queues[i].consume(0, dst[:], 1, false)
		if n != 1 || err != nil || dst[0] != byte(i) {
			t.Fatalf("queue %d returned %v (%d, %v)", i, dst, n, err)
		}
	}
	if m.queued != 0 || m.account.bytes.Load() != 0 {
		t.Fatal("a compact page stayed charged after its last range")
	}
}

// TestCompactionAllocatesNothingOnceWarm: copied-out pieces go to pooled
// size-class blocks and reuse the interval nodes and roots, so a steady
// compaction cycle allocates nothing. AllocsPerRun's own first call warms
// the pools, so the count does not depend on earlier tests.
func TestCompactionAllocatesNothingOnceWarm(t *testing.T) {
	var m recvMemory
	var queues [8]recvBuf
	for i := range queues {
		queues[i].memory = &m
	}
	var dst [1]byte
	n := testing.AllocsPerRun(100, func() {
		for i := range queues {
			source := GetRecvBuf(4096)
			source.B[0] = byte(i)
			queues[i].insert(0, source, 0, 1)
			source.Unref()
		}
		before := m.compacted
		m.compact(nil)
		if m.compacted != before+uint64(len(queues)) {
			panic("compaction did not copy the sparse pieces")
		}
		for i := range queues {
			if n, _, err := queues[i].consume(0, dst[:], 1, false); n != 1 || err != nil || dst[0] != byte(i) {
				panic("compacted piece unreadable")
			}
		}
	})
	if n != 0 {
		t.Fatalf("%g allocations per compaction cycle", n)
	}
}

func TestPackedSparseRedemption(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Budget = NewBudget(16 << 20)
	cfg.Local.InitialMaxData = MinConnWindow
	s := admitBudgetSession(t, cfg)
	if !s.RaiseIncomingStreams(1024, 16) {
		t.Fatal("slot grant")
	}
	publishReceiveCredit(s)
	b := cfg.Budget
	used := b.Used()
	b.SetLimit(used)
	s.exchange = awaitingLocal
	s.feat.Multipath = true
	for id := uint64(1); id < 4096; id += 4 {
		for off := uint64(15); ; off -= 2 {
			f := wire.Frame{Kind: wire.KindStream, StreamID: id, Offset: off, Data: []byte{byte(off)}}
			if err := onStreamTest(s, &f); err != nil {
				t.Fatalf("stream %d byte %d: %v", id, off, err)
			}
			if off == 1 {
				break
			}
		}
	}
	cut := s.Memory()
	t.Logf("used=%d live=%d metadata=%d", used, cut.LiveUniqueBacking, cut.MetadataReserve)
	if cut.Committed != used || !b.Pressure() || cut.LiveUniqueBacking+cut.UnfulfilledCreditReserve+cut.MetadataReserve+cut.UnspentProgressWorkspace != used {
		t.Fatal(cut)
	}
	s.finishClose()
	if b.Used() != 0 {
		t.Fatal("refund", b.Used())
	}
}

func TestOneBytePerStreamRedemption(t *testing.T) {
	const n = MinConnWindow
	cfg := DefaultConfig()
	cfg.Budget = NewBudget(24 << 20)
	cfg.Local.InitialMaxData = n
	s := admitBudgetSession(t, cfg)
	if !s.RaiseIncomingStreams(n, 16) {
		t.Fatal("slots")
	}
	publishReceiveCredit(s)
	b := cfg.Budget
	used := b.Used()
	if !b.SetLimit(used) {
		t.Fatal("freeze")
	}
	s.exchange = awaitingLocal
	for i := range n {
		f := wire.Frame{Kind: wire.KindStream, StreamID: uint64(4*i + 1), Data: []byte{byte(i)}}
		if err := onStreamTest(s, &f); err != nil {
			t.Fatalf("stream %d: %v", i, err)
		}
	}
	m := &s.conn.rx
	t.Logf("streams=%d queued=%d metadata=%d used=%d", n, m.queued, m.pageMeta, b.Used())
	if m.queued+m.liveMetadata() > 2*n || b.Used() != used || m.live != n {
		t.Fatal(s.Memory())
	}
	var dst [1]byte
	for i := range n {
		st := s.streams[uint64(4*i+1)]
		if got, _, err := s.Read(st, dst[:]); got != 1 || err != nil || dst[0] != byte(i) {
			t.Fatal(i, got, err, dst)
		}
	}
	if m.queued != 0 || m.liveMetadata() != 0 || m.partial != nil {
		t.Fatal("slabs retained")
	}
	s.finishClose()
	if b.Used() != 0 {
		t.Fatal(b.Used())
	}
}

func TestPackedLoanIsolation(t *testing.T) {
	s := admitBudgetSession(t, DefaultConfig())
	defer s.finishClose()
	rb := recvBuf{memory: &s.conn.rx}
	b := NewBuf([]byte("oneXtwo"))
	defer b.Unref()
	rb.insert(0, b, 0, 3)
	_, v, err := rb.consume(0, nil, 3, true)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Buf.ReturnView()
	rb.insert(3, b, 4, 3)
	defer rb.clear()
	if string(v.Bytes()) != "one" {
		t.Fatal("borrowed run mutated")
	}
}

func TestReceiptRunsPromoteAndRefund(t *testing.T) {
	s := admitBudgetSession(t, DefaultConfig())
	defer s.finishClose()
	m := &s.conn.rx
	var r receivedRanges
	const n = 512 << 10
	check := func(lo, hi, want uint64) {
		t.Helper()
		if r.covered(lo, hi) != hi-lo-want || r.add(lo, hi, m) != want || r.covered(lo, hi) != hi-lo {
			t.Fatal(lo, hi, want, r.total(), r.prefix())
		}
	}
	check(n/2, n, n/2)
	check(n/3, n*2/3, n/2-n/3)
	if m.pageMeta >= pageSize || r.sparse.pages != nil {
		t.Fatal("contiguous tail expanded to bitmaps", m.pageMeta)
	}
	check(0, n/3, n/3)
	if r.prefix() != n || r.sparse != nil || m.receiptSpare == nil {
		t.Fatal(r)
	}
	s.trimPeak()
	if m.pageMeta != 0 {
		t.Fatal("cached receipt charges", m.pageMeta)
	}
	for i := uint64(1); i <= 600; i++ {
		check(n+i*2+100, n+i*2+101, 1)
	}
	if r.sparse.pages == nil {
		t.Fatal("no bitmap promotion")
	}
	check(n, n+1536, 936)
	if r.prefix() != n+1536 || m.pageMeta != 0 {
		t.Fatal(r, m.pageMeta)
	}
}

// Cross a bitmap word and a slab class on many streams before filling
// any hole. Each direction has to fit its span even with no free grant.
func TestPackedWordBoundaries(t *testing.T) {
	for _, width := range []int{33, 65, 128, 257, 1024, 1025, 2049, 4097} {
		n := min(2048, (2<<20)/width)
		cfg := DefaultConfig()
		cfg.Local.InitialMaxData = uint64(width * n)
		cfg.Budget = NewBudget(24 << 20)
		s := admitBudgetSession(t, cfg)
		if !s.RaiseIncomingStreams(uint64(n), 16) {
			t.Fatal("slots")
		}
		publishReceiveCredit(s)
		s.exchange, s.feat.Multipath = awaitingLocal, true
		used := cfg.Budget.Used()
		if !cfg.Budget.SetLimit(used) {
			t.Fatal("freeze")
		}
		for pass := range 2 {
			for id := range n {
				for off := width - 1 - pass; off >= 0; off -= 2 {
					f := wire.Frame{Kind: wire.KindStream, StreamID: uint64(4*id + 1), Offset: uint64(off), Data: []byte{byte(off)}}
					if err := onStreamTest(s, &f); err != nil {
						t.Fatal(width, id, off, err)
					}
				}
			}
			m := &s.conn.rx
			t.Logf("width=%d pass=%d payload=%d descriptors=%d cost=%d", width, pass, m.queued, m.pageMeta, used)
			if cfg.Budget.Used() != used {
				t.Fatal("additional grant")
			}
		}
		for id := range n {
			st := s.streams[uint64(4*id+1)]
			var data [93]byte
			for pos := 0; pos < width; {
				count, _, err := s.Read(st, data[:])
				if err != nil || count == 0 {
					t.Fatal(width, id, pos, count, err)
				}
				for _, b := range data[:count] {
					if b != byte(pos) {
						t.Fatal(width, id, pos, b)
					}
					pos++
				}
			}
		}
		s.finishClose()
		if cfg.Budget.Used() != 0 {
			t.Fatal("refund")
		}
	}
}

// Leave just one survivor in every original slab, then leave only the
// last byte of every survivor. Neither order may strand partial slabs.
func TestFragmentSlabWorstOrder(t *testing.T) {
	for _, width := range []int{1, 33, 65, 257, 1024} {
		cfg := DefaultConfig()
		cfg.Budget = NewBudget(24 << 20)
		s := admitBudgetSession(t, cfg)
		m := &s.conn.rx
		if !cfg.Budget.SetLimit(cfg.Budget.Used()) {
			t.Fatal("freeze")
		}
		cell := cellWidth(width)
		count := slabCells(cell)
		slots := make([]recvBuf, count*32)
		src := NewBuf(make([]byte, width))
		for i := range slots {
			src.B[width-1] = byte(i)
			q := &slots[i]
			q.memory = m
			if q.insert(0, src, 0, width) != uint64(width) {
				t.Fatal(width, i)
			}
		}
		src.Unref()
		for offset := range count - 1 {
			for i := offset; i < len(slots); i += count {
				slots[i].clear()
			}
			left := 32 * (count - offset - 1)
			if m.queued != uint64((left+count-1)/count*count*cell) {
				t.Fatal(width, left, m.queued)
			}
		}
		for i := count - 1; i < len(slots); i += count {
			if slots[i].discard(uint64(width-1)) != uint64(width-1) {
				t.Fatal("trim")
			}
		}
		if m.queued != pageSize || m.pageMeta != uint64(slabCharge) {
			t.Fatal(width, m.queued, m.pageMeta)
		}
		for i := count - 1; i < len(slots); i += count {
			var dst [1]byte
			n, _, err := slots[i].consume(uint64(width-1), dst[:], 1, false)
			if n != 1 || err != nil || dst[0] != byte(i) {
				t.Fatal(width, i, n, err)
			}
		}
		if m.partial != nil || m.queued != 0 || m.pageMeta != 0 {
			t.Fatal("residual")
		}
		s.finishClose()
	}
}

func TestFragmentSlabPeak(t *testing.T) {
	var last, holes, peak int
	for n := 1; n <= packedLimit; n++ {
		width := cellWidth(n)
		if width == last {
			continue
		}
		last = width
		count := slabCells(width)
		cell := width + 8*((width-1)/64)
		full := count*cell + int(slabCharge)
		if full > receiveCreditCost*count*n {
			t.Fatal("underfunded class", n, width, count, full)
		}
		holes += full - cell // one live cell, plus all overhead and unused cells
		peak = max(peak, full)
	}
	t.Logf("slab=%d holes=%d destination=%d record=%d peak=%d", slabCharge, holes, peak, RecvBlockSize, holes+peak+RecvBlockSize)
	if holes+peak+RecvBlockSize > receiveWorkingSpace {
		t.Fatal("workspace")
	}
}

func TestPackedLoanOwnership(t *testing.T) {
	for _, n := range []int{pageSize, pageSize / 2} {
		cfg := DefaultConfig()
		cfg.Budget = NewBudget(8 << 20)
		s := admitBudgetSession(t, cfg)
		m := &s.conn.rx
		q := recvBuf{memory: m}
		src := NewBuf(make([]byte, pageSize))
		src.B[0] = 1
		q.insert(0, src, 0, pageSize)
		owner := q.front(0, pageSize).Buf
		m.account.loanCap = int64(n - 1)
		if _, _, err := q.consume(0, nil, n, true); !errors.Is(err, ErrReceiveLoanLimit) || owner.Refs() != 1 || q.buffered() != pageSize {
			t.Fatalf("denied loan of %d changed ownership: %v", n, err)
		}
		m.account.loanCap = int64(n)
		got, loan, err := q.consume(0, nil, n, true)
		if err != nil {
			t.Fatalf("loan of %d: %v", n, err)
		}
		if got != n || (loan.Buf == owner) != (n == pageSize) {
			t.Fatalf("loan of %d: got %d, original backing %v", n, got, loan.Buf == owner)
		}
		q.clear()
		src.B[0] = 2
		q.insert(0, src, 0, pageSize)
		src.Unref()
		q.clear()
		s.finishClose()
		if loan.Bytes()[0] != 1 || m.account.bytes.Load() != int64(n) {
			t.Fatal("loan changed across reuse or close")
		}
		loan.Buf.ReturnView()
		if cfg.Budget.Used() != 0 || m.account.bytes.Load() != 0 {
			t.Fatal("loan not refunded")
		}
	}
}
