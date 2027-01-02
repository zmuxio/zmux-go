package core

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// A normal receive view and multiple splice groups can share a root. The
// external pin ledger counts the allocation once through the last release.
func TestSpliceLeaseSharesReceivePin(t *testing.T) {
	a := &recvAccount{loanCap: 256}
	root := NewBuf(make([]byte, 2, 256))
	root.account.Store(a)
	a.bytes.Store(256)
	if !root.borrow() {
		t.Fatal("ordinary view refused")
	}
	first, second := a.spliceLease(root), a.spliceLease(root)
	if first == nil || second == nil ||
		a.loaned.Load() != 256 || a.leases.Load() != 3 {
		t.Fatalf("charges: bytes=%d views=%d", a.loaned.Load(), a.leases.Load())
	}
	root.ReturnView()
	first.Release()
	root.Unref()
	if root.Refs() != 1 || a.loaned.Load() != 256 || a.leases.Load() != 1 {
		t.Fatal("remaining group lost its pin")
	}
	second.Release()
	if root.Refs() != 0 || a.loaned.Load() != 0 || a.leases.Load() != 0 || a.bytes.Load() != 0 {
		t.Fatal("last release left a charge")
	}
	root.Reuse()
	root.account.Store(a)
	a.bytes.Store(256)
	next := a.spliceLease(root)
	if next == nil || a.loaned.Load() != 256 {
		t.Fatal("reused allocation inherited old pins")
	}
	next.Release()
	root.Unref()
}

func TestSpliceDatagramCopyReservesQueueAndReceiveMemory(t *testing.T) {
	const rootBytes = 64
	payload := []byte("data")
	const queued = rootBytes + uint64(receiveEntryCost)
	memory := NewBudget(queued + uint64(len(payload)))
	defer memory.SetLimit(UnlimitedBudget)
	s := New(DefaultConfig(), 0)
	s.state = StateActive
	s.datagramMemory = newBudgetAllowance(memory, 0)
	st := s.newStream(true, false)
	b := NewBuf(make([]byte, rootBytes))
	defer b.Unref()
	copy(b.B, payload)
	e, ok := s.retainReceivedDatagram(7, b.B[:len(payload)], b)
	if !ok || !s.queueDatagram(st, e) {
		t.Fatal("failed to queue source datagram")
	}
	budget := SpliceReadBudget{Remaining: len(payload), ForQueue: true, QueueRemaining: len(payload) - 1}
	if _, ok := s.TakeSpliceDatagram(st, len(payload), budget); ok || len(st.dg.q) != 1 || memory.Used() != queued {
		t.Fatal("copy consumed a datagram without queue room")
	}
	s.conn.rx.account.loanCap = 1
	budget.QueueRemaining++
	if !s.datagramMemory.adjust(1) {
		t.Fatal("failed to reserve the last byte needed for a copy")
	}
	if _, ok := s.TakeSpliceDatagram(st, len(payload), budget); ok || len(st.dg.q) != 1 || memory.Used() != queued+1 {
		t.Fatal("copy consumed a datagram without receive memory")
	}
	s.datagramMemory.adjust(-1)
	in, ok := s.TakeSpliceDatagram(st, len(payload), budget)
	if !ok || in.Backing == nil || in.Backing == b || in.Lease != nil || in.Copied != len(payload) ||
		!bytes.Equal(in.Data, payload) || memory.Used() != rootBytes+uint64(len(payload)) || len(st.dg.q) != 0 {
		t.Fatalf("copy result %+v, received=%t used=%d", in, ok, memory.Used())
	}
	in.Backing.Unref()
	if memory.Used() != rootBytes {
		t.Fatalf("copy retained %d bytes", memory.Used()-rootBytes)
	}
}

func TestSpliceDatagramCountsTransferOncePerReceiveLifetime(t *testing.T) {
	s := New(DefaultConfig(), 0)
	s.state = StateActive
	st := s.newStream(true, false)
	b := NewBuf(make([]byte, 2, 64))
	defer b.Unref()
	capacity := uint64(cap(b.B))
	queue := func(n int) {
		t.Helper()
		for range n {
			e, ok := s.retainReceivedDatagram(0, b.B, b)
			if !ok || !s.queueDatagram(st, e) {
				t.Fatal("failed to queue source datagram")
			}
		}
	}
	take := func(total uint64, remaining int) {
		t.Helper()
		in, ok := s.TakeSpliceDatagram(st, len(b.B), SpliceReadBudget{Remaining: cap(b.B)})
		if !ok || in.Lease == nil || in.Backing != b {
			t.Fatal("failed to borrow queued root")
		}
		state := s.SpliceReceiveState(st, b)
		if state.Transferred != total || state.Queued != remaining || state.Held != 0 || state.OwnsRoot || !state.SpliceOwnsRoot {
			t.Fatalf("state while borrowed %+v", state)
		}
		in.Lease.Release()
		in.Backing.Unref()
	}
	queue(2)
	take(capacity, 1)
	if state := s.SpliceReceiveState(st, b); state.Held != capacity || !state.OwnsRoot || state.SpliceOwnsRoot {
		t.Fatalf("state after release %+v", state)
	}
	take(capacity, 0)
	queue(1)
	take(2*capacity, 0)
}

func TestSpliceReceiveStateWithOnlyDatagramSendState(t *testing.T) {
	s := New(DefaultConfig(), 0)
	st := s.newStream(true, true)
	s.dgState()
	if got := s.SpliceReceiveState(st, nil); got != (SpliceReceiveState{}) {
		t.Fatalf("send-only state %+v", got)
	}
}

// A departure leaves the timer of its deadline alone, which spares every
// read a scan. The timer then finds nothing to drop and takes the next
// deadline of the queue, or none.
func TestDatagramExpiryAfterDeparture(t *testing.T) {
	s := New(DefaultConfig(), 0)
	s.state = StateActive
	st := s.newStream(true, false)
	for _, e := range []receivedDgram{{context: 1, expires: 100}, {context: 2}, {context: 3, expires: 200}, {context: 4}} {
		if !s.queueDatagram(st, e) {
			t.Fatal("failed to queue source datagram")
		}
	}
	if cx, _, ok := s.RecvStreamDatagram(st); !ok || cx != 1 {
		t.Fatal("wrong head")
	}
	s.HandleTimeout(100)
	if len(st.dg.q) != 3 || st.dg.expiry.at != 200 {
		t.Fatalf("%d queued, next expiry %v", len(st.dg.q), st.dg.expiry.at)
	}
	s.HandleTimeout(200)
	if len(st.dg.q) != 2 || st.dg.expired != 1 || st.dg.expiry.index != 0 {
		t.Fatalf("%d queued, %d expired", len(st.dg.q), st.dg.expired)
	}
}

func TestSpliceGroupCopiesCountOnlyAtCommit(t *testing.T) {
	s, _, _ := quietWriterPipes()
	s.feat.Family = true
	s.peerMaxDgram, s.gates.MaxDatagram = 100, 100
	s.loc[0].limit = 1
	st := s.newStream(true, true)
	const initial = 5
	copied := uint64(initial)
	req := DatagramRequest{Stream: st, At: s.now, PayloadCopied: &copied}
	items := []DatagramGroupMember{{Payload: []byte("abc"), Queued: true}, {Payload: []byte("defg"), Queued: true}}
	s.cfg.DatagramSendBytes = sendCharge(2, 6) // the group's 7 payload bytes do not fit
	class, err := s.AdmitDatagramGroup(req, items)
	if !errors.Is(err, DatagramDroppedError{Reason: DatagramDropQueueOverflow}) || class != DatagramRefused ||
		copied != initial || s.dg.sendCount != 0 || items[0].Queued || items[1].Queued {
		t.Fatalf("refusal class=%v err=%v copied=%d queue=%d items=%+v", class, err, copied, s.dg.sendCount, items)
	}
	s.cfg.DatagramSendBytes = sendCharge(2, 7)
	class, err = s.AdmitDatagramGroup(req, items)
	if err != nil || class != DatagramQueued || copied != initial+7 || !items[0].Queued || !items[1].Queued {
		t.Fatalf("commit class=%v err=%v copied=%d items=%+v", class, err, copied, items)
	}
	f := s.dg.flows[st]
	if s.dg.sendCount != 2 || f == nil || len(f.queue) != 2 || string(f.queue[0].data.payload) != "abc" || string(f.queue[1].data.payload) != "defg" {
		t.Fatal("committed group missing or out of order")
	}
	s.closeDatagramSends()
}

func TestSpliceGroupLateRoutePublishesNothing(t *testing.T) {
	s, p := channelSession(t, &testChannel{max: 1200}, true)
	s.SetNow(1)
	p.sh = &pipeShape{s: s, p: p}
	p.sh.native.ready = 100
	copied := uint64(0)
	req := DatagramRequest{At: s.now, PayloadCopied: &copied,
		Options: DatagramOptions{Carrier: DatagramRequireNative, DeadlineMode: DatagramDeadlineAt, Deadline: 50}}
	items := []DatagramGroupMember{{Payload: []byte("a")}, {Payload: []byte("bc")}}
	class, err := s.AdmitDatagramGroup(req, items)
	if class != DatagramRefused || !errors.Is(err, DatagramDroppedError{Reason: DatagramDropDeadline}) ||
		copied != 0 || s.dg.sendCount != 0 || len(s.dg.flows) != 0 || items[0].Queued || items[1].Queued {
		t.Fatalf("late route class=%v err=%v copied=%d queue=%d items=%+v", class, err, copied, s.dg.sendCount, items)
	}
}

func TestSpliceGroupUsesSharedReplicaBudgetAtDispatch(t *testing.T) {
	s, primary, replica := quietWriterPipes()
	s.feat.Family = true
	s.peerMaxDgram, s.gates.MaxDatagram = 65535, 65535
	s.cfg.ReplicaPercent = 100
	lane := replica.out.lanes[0]
	lane.writing = true
	primary.out.lanes[0].info.FateDomain, lane.info.FateDomain = "a", "b"
	req := DatagramRequest{At: s.now, Options: DatagramOptions{Copy: DatagramAdaptive, Urgent: true, HasUrgent: true}}
	items := []DatagramGroupMember{{Payload: []byte("a")}, {Payload: []byte("bc")}}
	if class, err := s.AdmitDatagramGroup(req, items); class != DatagramQueued || err != nil {
		t.Fatalf("admission class=%v err=%v", class, err)
	}
	if frames := drainRequested(t, s, primary); !slices.Contains(frames, wire.KindDatagram) || replica.datagramCopies.n != len(items) {
		t.Fatalf("origins %v and copies %d", frames, replica.datagramCopies.n)
	}
	// Revoke the shared permission after originals commit, before the copy writer runs.
	s.cfg.ReplicaPercent = 0
	lane.writing = false
	s.wakeDatagramCopy(replica)
	if frames := drainRequested(t, s, replica); slices.Contains(frames, wire.KindDatagram) ||
		s.dg.copyCount != 0 || s.stats.DatagramCopyBudgetDropped != uint64(len(items)) {
		t.Fatalf("replica frames %v, queued %d, budget drops %d", frames, s.dg.copyCount, s.stats.DatagramCopyBudgetDropped)
	}
}

// Options can change while a host limiter is preparing a group. Revalidate
// the class, including the whole remaining sequence space, before publication.
func TestSpliceGroupRechecksClassAndSequence(t *testing.T) {
	s, _, _ := quietWriterPipes()
	s.feat.Family = true
	s.peerMaxDgram, s.gates.MaxDatagram = 7, 7
	st := s.newStream(true, true)
	req := DatagramRequest{Stream: st, At: s.now, Representation: DatagramOrCapsule}
	items := []DatagramGroupMember{{Payload: []byte("a")}, {Payload: []byte("0123456789")}}
	class, err := s.SpliceDatagramClass(req, items)
	if err != nil || class != DatagramCapsule {
		t.Fatalf("initial class %v %v", class, err)
	}
	if err := s.SetDatagramOptions(st, DatagramOptions{Carrier: DatagramRequireNative}); err != nil {
		t.Fatal(err)
	}
	class, err = s.AdmitDatagramGroup(req, items)
	if err == nil || class != DatagramRefused || st.idSet {
		t.Fatalf("strict-native revalidation %v %v", class, err)
	}
	if err := s.SetDatagramOptions(st, DatagramOptions{}); err != nil {
		t.Fatal(err)
	}
	d := s.dgState()
	d.nextSequence = datagramSequenceSpace - 1
	class, err = s.AdmitDatagramGroup(req, items)
	if !errors.Is(err, DatagramDroppedError{Reason: DatagramDropSequenceExhausted}) || class != DatagramRefused || st.idSet || d.sendCount != 0 {
		t.Fatalf("partial sequence space: %v %v", class, err)
	}
	req.Representation = CapsuleOnly
	class, err = s.AdmitDatagramGroup(req, items)
	if err != nil || class != DatagramCapsule || d.sendCount != 0 {
		t.Fatalf("capsules use no datagram sequence numbers: %v %v", class, err)
	}
}

// A splice converts a stream datagram to a capsule by the limit the carrier
// can actually send (M03): over TLS a record holds at most 16382 bytes, so
// a payload under max_datagram_frame_size but above the record bound is
// converted rather than dropped.
func TestSpliceCapsuleDecisionUsesCarrierLimit(t *testing.T) {
	for _, tc := range []struct {
		name string
		tls  bool
	}{{"tcp", false}, {"tls", true}} {
		t.Run(tc.name, func(t *testing.T) {
			s, p := channelSession(t, nil, false)
			p.out.lanes[0].info.TLS = tc.tls
			st := s.newStream(true, false)
			limit := s.streamDatagramLimit(st, 0)
			s.refreshDatagramCeiling()
			if want := s.DatagramCeiling(st, 0); limit <= 0 || limit > want+7 {
				t.Fatalf("limit %d, stream max %d", limit, want)
			}
			if tc.tls && limit >= wire.DefaultMaxRecordSize {
				t.Fatalf("TLS limit %d not below the record bound", limit)
			}
			size := wire.DefaultMaxRecordSize + 100 // < max_datagram_frame_size
			if got := s.canUseCapsule(st, 0, size, false, s.now+1, s.now); got != tc.tls {
				t.Fatalf("capsule for %d bytes: %v, want %v", size, got, tc.tls)
			}
			if s.canUseCapsule(st, 0, limit, false, s.now+1, s.now) {
				t.Fatal("a datagram at the limit was converted")
			}
		})
	}
}

// Under DatagramOrCapsule no size is refused: what no datagram can carry
// goes as a capsule, also before the stream has its identifier and before
// the session knows the peer's limits.
func TestOversizedPacketBecomesCapsule(t *testing.T) {
	for _, established := range []bool{true, false} {
		s, p := channelSession(t, nil, false)
		p.out.lanes[0].info.TLS = true
		s.loc[0].next, s.loc[1].next = 1<<20, 1<<20 // a wide flow identifier
		if !established {
			s.state, s.exchange = StateEstablishing, 0
		}
		st := s.newStream(true, false)
		capsules := 0
		for size := wire.MaxRecordSize - 64; size < wire.MaxRecordSize+64; size++ {
			r := DatagramRequest{Stream: st, Representation: DatagramOrCapsule}
			_, result, err := s.planDatagram(r, size)
			if err != nil {
				t.Fatalf("established %v, %d bytes: %v", established, size, err)
			}
			if result == DatagramCapsule {
				capsules++
			} else if capsules != 0 {
				t.Fatalf("established %v: %d bytes go as a datagram, fewer as a capsule", established, size)
			}
			r.Representation = DatagramOnly
			if _, _, err = s.planDatagram(r, size); (err != nil) != (result == DatagramCapsule) {
				t.Fatalf("established %v, %d bytes: datagram only %v, preferred %v", established, size, err, result)
			}
		}
		if capsules == 0 {
			t.Fatalf("established %v: no capsule", established)
		}
	}
}

func TestSplicePeekFullBudget(t *testing.T) {
	cfg := DefaultConfig()
	b := NewBudget(32 << 20)
	cfg.Budget = b
	s := admitBudgetSession(t, cfg)
	s.exchange = awaitingLocal
	data := bytes.Repeat([]byte{2}, 16<<10)
	if err := onStreamTest(s, &wire.Frame{Kind: wire.KindStream, StreamID: 1, Data: data}); err != nil {
		t.Fatal(err)
	}
	src := s.streams[1]
	dst := capacitySession()
	dst.cfg.Budget = b
	dst.sendMemory = newBudgetAllowance(b, 0)
	out := dst.newStream(true, true)
	defer out.snd.q.drop()
	b.SetLimit(b.Used())
	if n, err := dst.WritableRoom(out); n != 0 || err != nil {
		t.Fatal(n, err)
	}
	v, copied := s.PeekSplice(src, 0, len(data), RecvBlockSize)
	if copied || v.Len() != len(data) {
		t.Fatal(copied, v.Len())
	}
	v.Buf.ReleaseLoan()
	if s.Readable(src) != uint64(len(data)) || s.CommitSplice(src, 1, 1) {
		t.Fatal("peek consumed input")
	}
	v, copied = s.PeekSplice(src, 0, len(data), RecvBlockSize)
	if copied || v.Len() != len(data) {
		t.Fatal(copied, v.Len())
	}
	defer v.Buf.ReleaseLoan()
	dst.SetSendBuffer(out, 16<<10)
	if n, err := dst.WriteChunk(out, v.Bytes()[:57], v.Buf, false); n != 57 || err != nil || !s.CommitSplice(src, 0, n) {
		t.Fatal(n, err)
	}
	if s.CommitSplice(src, 0, 1) || s.SpliceReadState(src).Offset != 57 || s.Readable(src) != uint64(len(data)-57) {
		t.Fatal("stale prefix")
	}
	if out.snd.q.segs[0].rb != v.Buf {
		t.Fatal("same-domain prefix copied")
	}
}

func TestSplicePackedPeek(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Budget = NewBudget(16 << 20)
	s := admitBudgetSession(t, cfg)
	s.exchange = awaitingLocal
	if err := onStreamTest(s, &wire.Frame{Kind: wire.KindStream, StreamID: 1, Data: []byte("abc")}); err != nil {
		t.Fatal(err)
	}
	st := s.streams[1]
	v, copied := s.PeekSplice(st, 0, 3, 2)
	if !copied || string(v.Bytes()) != "ab" || cap(v.Buf.B) != 2 {
		t.Fatal(copied, v)
	}
	v.Buf.Unref()
	var buf [3]byte
	if n, _, err := s.Read(st, buf[:]); n != 3 || string(buf[:]) != "abc" || err != nil {
		t.Fatal(n, err)
	}
}

func TestDatagramGroupSingleOffer(t *testing.T) {
	s, _, _ := quietWriterPipes()
	s.feat.Family = true
	s.peerMaxDgram, s.gates.MaxDatagram = 100, 100
	s.loc[0].limit = 1
	st := s.newStream(true, true)
	b := NewBudget(1 << 20)
	s.cfg.Budget = b
	s.datagramMemory = newBudgetAllowance(b, 0)
	held := uint64(1 << 16)
	charged := b.TryCharge(held)
	b.SetLimit(held)
	if !charged {
		t.Fatal(b.Snapshot())
	}
	items := []DatagramGroupMember{{Payload: []byte("a")}, {Payload: []byte("bc")}}
	var wait *BudgetWait
	r := DatagramRequest{Stream: st, At: s.now, Funding: &wait}
	if class, err := s.AdmitDatagramGroup(r, items); class != DatagramRefused || !errors.Is(err, ErrMemoryBudget) || wait == nil || st.idSet || b.Used() != held || s.dg.sendCount != 0 {
		t.Fatal(class, err, b.Snapshot())
	}
	if n := s.SessionStats().PacketResourceRefusals; n != 0 {
		t.Fatalf("%d waiting datagrams counted as refused", n)
	}
	r.Funding = nil
	if _, err := s.AdmitDatagramGroup(r, items); !errors.Is(err, ErrMemoryBudget) || s.SessionStats().PacketResourceRefusals != 2 {
		t.Fatal(err, s.SessionStats().PacketResourceRefusals)
	}
	r.Funding = &wait
	need := wait.need
	b.Release(need - 1)
	if wait.Ready() {
		t.Fatal("partial offer")
	}
	b.Release(1)
	if !wait.Ready() {
		t.Fatal("missing whole offer")
	}
	r.BeginFunding()
	class, err := s.AdmitDatagramGroup(r, items)
	r.EndFunding()
	if err != nil || class != DatagramQueued || b.Used() != held || s.dg.sendCount != 2 || wait != nil {
		t.Fatal(class, err, b.Snapshot())
	}
	s.closeDatagramSends()
	b.Release(held - need)
	if b.Used() != 0 {
		t.Fatal(b.Snapshot())
	}
}

func TestSpliceResetBeforeCommit(t *testing.T) {
	for _, prefix := range []uint64{0, 2} {
		t.Run(fmt.Sprintf("prefix %d", prefix), func(t *testing.T) {
			s := admitBudgetSession(t, DefaultConfig())
			s.exchange = awaitingLocal
			if err := onStreamTest(s, &wire.Frame{Kind: wire.KindStream, StreamID: 1, Data: []byte("hello")}); err != nil {
				t.Fatal(err)
			}
			st := s.streams[1]
			v, copied := s.PeekSplice(st, 0, 5, RecvBlockSize)
			if v.Len() != 5 {
				t.Fatal("expected five bytes")
			}
			if copied {
				defer v.Buf.Unref()
			} else {
				defer v.Buf.ReleaseLoan()
			}

			// The target accepted all five bytes before the source reset.
			if _, err := s.onReset(&wire.Frame{StreamID: 1, Code: 77, FinalSize: 5, Reliable: prefix}, prefix != 0); err != nil {
				t.Fatal(err)
			}
			if !s.CommitSplice(st, 0, v.Len()) {
				t.Error("accepted write reported as lost")
			}
			r := s.SpliceReadState(st)
			if !r.End || r.Offset != prefix || r.Reset == nil || r.Reset.Code != 77 || s.Err() != nil {
				t.Errorf("%+v, session %v", r, s.Err())
			}
		})
	}
}
