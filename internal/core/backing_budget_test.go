package core

import (
	"bytes"
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

func TestBackingBudgetKeepsJoinAndWriteSpace(t *testing.T) {
	const window = MinConnWindow + 64
	const limit = receiveWorkingSpace + receiveLoanFloor + joinFlightSpace + uint64(historyFloor) + sendWorkingSpace + openWorkingSpace + receiveCreditCost*window
	budget := NewBudget(limit)
	cfg := DefaultConfig()
	cfg.Budget = budget
	cfg.Local.Has |= wire.HasMultipath
	cfg.Local.MaxStreamsBidi, cfg.Local.MaxStreamsUni = 0, 0
	cfg.StagedUni = false
	if err := cfg.ReserveReceive(); err != nil || cfg.Local.InitialMaxData != window {
		t.Fatalf("advertised window %d, error %v", cfg.Local.InitialMaxData, err)
	}
	s := New(cfg, 0)
	st := creditStream(s, 1<<20)
	s.conn.rx.live = 32
	s.conn.recv = s.conn.adv
	s.conn.rel = 32
	if credit := s.nextReceiveCredit(); credit != window {
		t.Fatalf("advanced MAX_DATA across fillable holes to %d", credit)
	}
	s.conn.settled = 16
	if credit := s.nextReceiveCredit(); credit != window+16 {
		t.Fatalf("MAX_DATA after consumption = %d", credit)
	}
	s.growConnWindow(window*2, nil)
	if s.conn.win != window {
		t.Fatal("receive growth consumed a competing reservation")
	}
	var flight, extra ReaderFlight
	if !flight.Attach(s, joinFlightSpace) || extra.Attach(s, 1) {
		t.Fatal("Join reservation unavailable or overcommitted")
	}
	flight.Release()
	if n, err := s.Write(st, make([]byte, smallHeld+1), false); n != smallHeld || err != nil {
		t.Fatalf("write took %d bytes, error %v", n, err)
	}
	st.snd.q.drop()
	space, err := s.WriteSpace(st, blockSize)
	if err != nil || len(space) != blockSize {
		t.Fatalf("direct write space %d, error %v", len(space), err)
	}
	if err := s.CommitWrite(st, 0); err != nil {
		t.Fatal(err)
	}
	if used := budget.Used(); used != limit {
		t.Fatalf("used %d, want %d", used, limit)
	}
	s.finishClose()
	if used := budget.Used(); used != 0 {
		t.Fatalf("close retained %d bytes", used)
	}
}

func TestBackingBudgetSendLimitRoundsDownToPhysicalBlocks(t *testing.T) {
	const limit = 128 << 20
	const held = 0
	cfg := DefaultConfig()
	cfg.Budget = NewBudget(limit)
	defer cfg.Budget.SetLimit(UnlimitedBudget)
	s := New(cfg, 0)
	s.sendMemory = newBudgetAllowance(cfg.Budget, 0)
	st := s.newStream(true, true)

	if !cfg.Budget.TryCharge(limit - (sendBlockCharge - 1)) {
		t.Fatal("could not set up a sub-block budget remainder")
	}
	if got := s.SendRoom(st); got != held {
		t.Fatalf("send-buffer limit %d with no room for a backing, want %d", got, held)
	}
	if !cfg.Budget.Release(1) {
		t.Fatal("could not return the last byte of a block")
	}
	if got := s.SendRoom(st); got != held+blockSize {
		t.Fatalf("send-buffer limit %d with room for one backing, want %d", got, held+blockSize)
	}
}

func TestBackingChargeFollowsOutstandingLoan(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Budget = NewBudget(1 << 24)
	if err := cfg.ReserveReceive(); err != nil {
		t.Fatal(err)
	}
	s := New(cfg, 0)
	st := s.newStream(true, false)
	st.id, st.idSet, st.accepted = 1, true, true
	st.rcv.finKnown, st.rcv.final, st.rcv.state = true, 4096, recvDataRecvd
	st.snd.state = sendDataRecvd
	s.streams[1] = st
	b := NewBuf(make([]byte, 4096))
	if n := st.rcv.buf.insert(0, b, 0, len(b.B)); n != 4096 {
		t.Fatalf("inserted %d", n)
	}
	b.Unref()
	s.bufAdd(4096)
	s.Shutdown(0, nil)
	v, _, err := s.ReadChunk(st, 4096)
	if err != nil || v.Buf != b {
		t.Fatalf("loan %+v, error %v", v, err)
	}
	if !st.discarded || cfg.Budget.Snapshot().Loaned != 4096 {
		t.Fatal("last loan must retire the stream but retain its backing")
	}
	s.Settle()
	if !s.isClosing() {
		t.Fatal("shutdown waited for the handle")
	}
	s.finishClose()
	if used := cfg.Budget.Used(); used != 4096+pieceCost {
		t.Fatalf("loan holds %d bytes after close", used)
	}
	before := cfg.Budget.Snapshot()
	v.Buf.ReturnView()
	after := cfg.Budget.Snapshot()
	if before.Generation+1 != after.Generation || before.Loaned != 4096 || after.Loaned != 0 || after.LiveUniqueBacking != 0 {
		t.Fatalf("final return split over multiple generations: %+v -> %+v", before, after)
	}
	if used := cfg.Budget.Used(); used != 0 {
		t.Fatalf("release retained %d bytes", used)
	}
}

func TestBackingBudgetRetainsDatagramsOwnedByClosedStream(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Budget = NewBudget(1 << 24)
	if err := cfg.ReserveReceive(); err != nil {
		t.Fatal(err)
	}
	s := New(cfg, 0)
	s.state = StateActive
	st := s.newStream(true, false)
	st.id, st.idSet = 1, true
	s.streams[1] = st
	b := NewBuf(make([]byte, 4096))
	b.B[0] = 42
	e, ok := s.retainReceivedDatagram(1, b.B[:1], b)
	b.Unref()
	if !ok || !s.queueDatagram(st, e) {
		t.Fatal("datagram was refused")
	}
	s.finishClose()
	if used := cfg.Budget.Used(); used != 4096 {
		t.Fatalf("queued datagram holds %d bytes after close", used)
	}
	item, ok := s.TakeSpliceDatagram(st, len(b.B), SpliceReadBudget{Remaining: cap(b.B)})
	cx, data, owner := item.Context, item.Data, item.Backing
	if !ok || cx != 1 || len(data) != 1 || data[0] != 42 || owner != b {
		t.Fatalf("received context %d, data %v, owner %p, ok %t", cx, data, owner, ok)
	}
	item.Lease.Release()
	owner.Unref()
	if used := cfg.Budget.Used(); used != 0 {
		t.Fatalf("release retained %d bytes", used)
	}
}

func TestReceiveBackingCompactsAtTwoToOne(t *testing.T) {
	m := &recvMemory{}
	q := &recvBuf{memory: m}
	for i := range 8 {
		b := GetRecvBuf(1024)
		for j := range 512 {
			b.B[j] = byte(i)
		}
		q.insert(uint64(i*512), b, 0, 512)
		b.Unref()
	}
	m.compact(nil)
	if m.compacted != 0 || m.queued != 2*m.live {
		t.Fatalf("at two-to-one: queued %d, logical %d, copied %d", m.queued, m.live, m.compacted)
	}
	q.discard(2 * 512 / 3)
	m.compact(nil)
	if m.compacted == 0 || m.queued > 2*m.live {
		t.Fatalf("after compaction: queued %d, logical %d, copied %d", m.queued, m.live, m.compacted)
	}
	data := make([]byte, 4096-2*512/3)
	if got, _, err := q.consume(2*512/3, data, len(data), false); got != len(data) || err != nil {
		t.Fatalf("consume took %d, error %v", got, err)
	}
	for i, got := range data {
		if want := byte((i + 2*512/3) / 512); got != want {
			t.Fatalf("byte %d = %d, want %d", i, got, want)
		}
	}
}

func TestBudgetLimitAndChargeAreOneLedgerCommit(t *testing.T) {
	budget := NewBudget(100)
	defer budget.SetLimit(UnlimitedBudget)
	if !budget.TryCharge(20) {
		t.Fatal("initial charge")
	}
	start := make(chan struct{})
	charged, lowered := make(chan bool, 1), make(chan struct{})
	go func() {
		<-start
		charged <- budget.TryCharge(40)
	}()
	go func() {
		<-start
		budget.SetLimit(50)
		close(lowered)
	}()
	close(start)
	added := <-charged
	<-lowered
	// The charge came before the lower limit or found no room under it.
	want := uint64(20)
	if added {
		want = 60
	}
	if budget.Used() != want || budget.Limit() != 50 || budget.Pressure() != added || budget.TryCharge(31) {
		t.Fatalf("charge %t, used %d, limit %d, pressure %t", added, budget.Used(), budget.Limit(), budget.Pressure())
	}
}

// Every byte comes in its own carrier buffer. A descriptor per frame
// would exhaust even the workspace before this advertised window fills.
func TestFundedCreditTinyFrames(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Local.InitialMaxData = MinConnWindow
	cfg.Budget = NewBudget(8 << 20)
	s := admitBudgetSession(t, cfg)
	s.exchange = awaitingLocal
	used := cfg.Budget.Used()
	cfg.Budget.SetLimit(used)
	for i := range MinConnWindow {
		f := wire.Frame{Kind: wire.KindStream, StreamID: 1, Offset: uint64(i), Data: []byte{byte(i)}}
		if err := onStreamTest(s, &f); err != nil {
			t.Fatalf("byte %d within initial credit: %v", i, err)
		}
	}
	m := &s.conn.rx
	if m.queued+m.liveMetadata() > receiveCreditCost*MinConnWindow || cfg.Budget.Used() != used {
		t.Fatalf("queued %d, metadata %d, used %d", m.queued, m.liveMetadata(), cfg.Budget.Used())
	}
	dst := make([]byte, MinConnWindow)
	if n, _, err := s.Read(s.streams[1], dst); err != nil || n != len(dst) {
		t.Fatalf("read %d: %v", n, err)
	}
	for i, b := range dst {
		if b != byte(i) {
			t.Fatalf("byte %d: %d", i, b)
		}
	}
}

// A peer-created direction has no send history yet. At zero headroom
// its first byte, FIN and a replacement copy must all reach the peer
// and the last ACK must return the working space for another direction.
func TestFundedFirstReplyAfterLoss(t *testing.T) {
	for _, size := range []int{1, 48 << 10} {
		cfg := cwMPConfigs()
		for i := range cfg {
			cfg[i].Budget = NewBudget(24 << 20)
			cfg[i].Redundancy = false
			if err := cfg[i].ReserveReceive(); err != nil {
				t.Fatal(err)
			}
		}
		m := newCWSim(t, cfg, CarrierInfo{Framing: FramingRecords}, 20*Millisecond)
		m.seed([2]uint64{1, 2})
		m.established()
		m.join()
		m.run(500*Millisecond, func() bool { return false })
		for _, s := range m.end {
			b := s.cfg.Budget
			b.SetLimit(b.Used())
			if !b.Exhausted() {
				t.Fatal("freeze")
			}
		}
		client, server := m.end[0], m.end[1]
		for turn := range 2 {
			st, err := client.TryOpen(true, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			if n, err := client.Write(st, []byte{byte(turn)}, true); err != nil || n != 1 {
				t.Fatal("open", n, err)
			}
			request := cwReader{m: m, i: 1}
			if !m.run(Second, func() bool { request.read(); return len(request.got) != 0 }) || !bytes.Equal(request.got, []byte{byte(turn)}) {
				t.Fatal("request")
			}
			reply := cwPayload(size, byte(turn))
			if n, err := server.Write(request.st, reply, true); err != nil || n != size {
				t.Fatal("reply", n, err)
			}
			m.flush(1)
			if turn == 0 {
				id, ok := m.dataPipe(1)
				if !ok {
					t.Fatal("no first reply in flight")
				}
				m.fail(id)
			}
			var got []byte
			var fin bool
			buf := make([]byte, size)
			if !m.run(3*Second, func() bool {
				if !fin {
					n, end, err := client.Read(st, buf)
					if err != nil {
						t.Fatal(err)
					}
					got = append(got, buf[:n]...)
					fin = end
				}
				return fin && server.mp.retained == 0 && server.unsent == 0
			}) || !bytes.Equal(got, reply) {
				t.Fatalf("size=%d turn=%d got=%d fin=%v server=%+v", size, turn, len(got), fin, server.Memory())
			}
		}
		for _, s := range m.end {
			s.finishClose()
			if v := s.cfg.Budget.Snapshot(); v.Committed != 0 {
				t.Fatalf("close: %+v", v)
			}
		}
	}
}

func TestBudgetLazyAttribution(t *testing.T) {
	b := NewBudget(100)
	a := newBudgetAllowance(b, 0)
	if !a.adjust(100) || a.adjustBacking(1, true, 1) || !a.adjust(-100) {
		t.Fatal("ordinary grant or packet rejection")
	}
	if b.notifications != nil || a.packets != nil || b.Snapshot().Sequence != 2 {
		t.Fatal("unobserved pressure lost an edge or allocated optional state")
	}
	change := b.Changed()
	if !a.adjustBacking(100, true, 10) {
		t.Fatal("capsule not admitted")
	}
	select {
	case <-change:
	default:
		t.Fatal("missing pressure wake")
	}
	if m := b.Snapshot(); m.Sequence != 3 || m.CapsuleBacking != 90 || m.DatagramMetadata != 10 {
		t.Fatalf("wrong attribution: %+v", m)
	}
	if !a.adjustBacking(-100, true, -10) || b.Used() != 0 {
		t.Fatal("capsule charge retained")
	}
}
