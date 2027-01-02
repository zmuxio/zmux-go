package core

import (
	"bytes"
	"errors"
	"strconv"
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// Feed the receive path without running a reader. Measure actual queue
// contents independently of the gauge so a missed queue fails the test.
func TestDatagramReceiveAcrossStreams(t *testing.T) {
	cfg := DefaultConfig()
	if err := cfg.ReserveReceive(); err != nil {
		t.Fatal(err)
	}
	s, _ := channelSessionWithConfig(t, cfg, nil, false)
	defer s.finishClose()
	p := make([]byte, 16<<10)
	var held uint64
	for i := range 120 {
		st := s.newStream(true, false)
		st.id, st.idSet = uint64(4*i+1), true
		s.streams[st.id] = st
		for j := range 32 {
			e, ok := s.retainReceivedDatagram(uint64(j), p, nil)
			if !ok {
				t.Fatal("backing refused")
			}
			s.queueDatagram(st, e)
		}
	}
	for _, st := range s.streams {
		for _, e := range st.dg.q {
			held += uint64(len(e.data))
		}
	}
	t.Logf("held=%d backing=%d drops=%d", held, s.datagramMemory.charged(), s.stats.DatagramsDroppedRecv)
	used := recvCharge(s.dg.recvEntries, held)
	if cfg.DgramRecvSize-used >= recvCharge(1, 16<<10) || used != s.dg.recvSize || s.datagramMemory.charged() != used {
		t.Fatal("receive budget mismatch")
	}
}

func TestDatagramReceiveEviction(t *testing.T) {
	cfg := DefaultConfig()
	cfg.DgramRecvSize = recvCharge(2, 10)
	if err := cfg.ReserveReceive(); err != nil {
		t.Fatal(err)
	}
	s, _ := channelSessionWithConfig(t, cfg, nil, false)
	defer s.finishClose()
	st := s.newStream(true, false)
	entry := func(n int) receivedDgram {
		e, ok := s.retainReceivedDatagram(0, make([]byte, n), nil)
		if !ok {
			t.Fatal("charge failed")
		}
		return e
	}
	s.queueDatagram(st, entry(6))
	s.queueDatagram(nil, entry(4))
	s.queueDatagram(nil, entry(2))
	if st.dg.size != recvCharge(1, 6) || s.dg.session.size != recvCharge(1, 2) {
		t.Fatal("arrival lost the tie break")
	}
	if s.queueDatagram(nil, entry(int(cfg.DgramRecvSize)+1)) || s.dg.recvSize != recvCharge(2, 8) {
		t.Fatal("oversize evicted existing data")
	}
	st.discarded = true
	s.endStreamDgrams(st)
	s.stageReceive(s.newStream(true, false), 0, 0, entry(5), 0, false)
	pending := s.TakeLimitedDatagrams(nil)
	if len(pending) != 1 || s.dg.recvSize != recvCharge(2, 7) || st.dg.size != 0 {
		t.Fatal("ended flow escaped eviction")
	}
	s.advanceDatagramWindow(1)
	s.stageReceive(nil, 9, 1, entry(4), Time(Second), true)
	if s.dg.recvSize != recvCharge(2, 6) || s.DeliverDatagram(pending[0], false) {
		t.Fatal("evicted limiter ticket still live")
	}
	p := pendingHead(&s.dg.held)
	if p == nil {
		t.Fatal("missing held datagram")
	}
	s.dropHeld(p)
	if p, ok := s.RecvDatagram(); !ok || len(p) != 2 || s.datagramMemory.charged() != 0 {
		t.Fatal("backing leaked")
	}
}

func TestSessionCapsuleProtection(t *testing.T) {
	s, st := packetSession(t, 3000)
	s.cfg.DatagramSendBytes = sendCharge(1, 1000)
	s.feat.Preamble = true
	tryPacket(t, s, st, CapsuleOnly, 1000)
	if _, err := s.PinID(st); err != nil {
		t.Fatal(err)
	}
	st.snd.sent = st.snd.q.end - 1
	s.syncUnsent(st)
	if s.datagramSendRoom() != sendCharge(0, 999) || s.makePacketRoom(nil, 1000) {
		t.Fatal("committed capsule was evictable")
	}
	st.snd.sent = st.snd.q.end
	s.syncUnsent(st)
	if s.datagramSendRoom() != sendCharge(1, 1000) {
		t.Fatal("sent capsule still counted")
	}
}

func TestDatagramBackingOwnership(t *testing.T) {
	cfg := DefaultConfig()
	if err := cfg.ReserveReceive(); err != nil {
		t.Fatal(err)
	}
	ch := &testChannel{max: 1500, id: 400, hasID: true}
	s, p := channelSessionWithConfig(t, cfg, ch, true)
	payload := bytes.Repeat([]byte{42}, 1200)
	e, ok := s.retainReceivedDatagram(0, payload, nil)
	if !ok || !s.queueDatagram(nil, e) {
		t.Fatal("missing input")
	}
	got, ok := s.RecvDatagram()
	if !ok || &got[0] != &e.data[0] || &got[0] == &payload[0] || s.datagramMemory.charged() != 0 {
		t.Fatal("private input did not transfer")
	}
	if err := s.TrySendDatagram(nil, 0, payload, DatagramOptions{}, s.Now()); err != nil {
		t.Fatal(err)
	}
	held := s.datagramMemory.charged()
	want := wire.AppendChannelDatagram(nil, true, ch.id, append([]byte{0, 0}, payload...))
	payload[0] = 0
	out, _ := s.PollChannel(p.id, ch.use(), nil, s.now)
	if len(out) != 1 || !bytes.Equal(out[0].Frame, want) || out[0].backing == nil || held != s.datagramMemory.charged() {
		t.Fatal("native frame changed or double charged")
	}
	s.finishClose()
	if cfg.Budget.Used() != held {
		t.Fatalf("receipt holds %d, want %d", cfg.Budget.Used(), held)
	}
	s.ChannelDone(out, s.now)
	s.ChannelDone(out, s.now)
	if cfg.Budget.Used() != 0 {
		t.Fatal("receipt backing leaked")
	}
}

func TestPacketSessionProtectedBytes(t *testing.T) {
	s, st := packetSession(t, 1<<20)
	defer s.finishClose()
	s.cfg.DatagramSendBytes = sendCharge(4, 1500)
	tryPacket(t, s, st, CapsuleOnly, 1000)
	_, wait, err := s.SendPacket(DatagramRequest{
		Stream: st, Payload: make([]byte, 100), At: s.now, Representation: CapsuleOnly,
	}, true)
	if err != nil || wait == nil {
		t.Fatalf("blocking capsule: %v, %v", wait, err)
	}
	if err := s.TrySendDatagram(nil, 0, make([]byte, 100), DatagramOptions{}, s.Now()); err != nil {
		t.Fatal(err)
	}
	tryPacket(t, s, st, CapsuleOnly, 200)
	// Even dropping both eligible entries would leave too little.
	const large = 401 + 2*sendEntryCost - sendEntryCost
	err = s.TrySendDatagram(nil, 0, make([]byte, large), DatagramOptions{}, s.Now())
	if !errors.Is(err, DatagramDroppedError{Reason: DatagramDropQueueOverflow}) ||
		s.dg.sendBytes != 100 || s.dg.capsuleBytes != 1300 || s.PacketStats(st).DroppedOverflow != 0 {
		t.Fatalf("refusal changed existing entries: %v, %+v", err, s.PacketStats(st))
	}
	// The same new payload as a Z3 datagram must displace both entries.
	if f := tryPacket(t, s, st, DatagramOrCapsule, large); f != PacketDatagram ||
		s.dg.sendBytes != large || s.dg.capsuleBytes != 1100 || s.datagramSendRoom() != -1 ||
		s.stats.DatagramSendDrops.QueueOverflow != 2 || s.PacketStats(st).DroppedOverflow != 1 {
		t.Fatalf("datagram form %v, remaining %d, %+v", f, s.datagramSendRoom(), s.PacketStats(st))
	}
	if f := tryPacket(t, s, st, CapsuleOnly, large); f != PacketCapsuleQueued ||
		s.dg.sendCount != 0 || s.dg.capsuleBytes != 1100+large || s.PacketStats(st).DroppedOverflow != 2 {
		t.Fatalf("capsule form %v, remaining %d, %+v", f, s.datagramSendRoom(), s.PacketStats(st))
	}
	if !s.CancelCapsule(st, wait) || s.datagramSendRoom() != sendCharge(1, 100)-1 {
		t.Fatal("blocking entry lost or charged incorrectly")
	}
}

func TestPacketSessionProtectedSlots(t *testing.T) {
	s, st := packetSession(t, 3000)
	defer s.finishClose()
	s.cfg.DgramSendQ = 1
	tryPacket(t, s, st, CapsuleOnly, 1000)
	tryPacket(t, s, st, CapsuleOnly, 20)
	if err := s.TrySendDatagram(nil, 0, []byte{0}, DatagramOptions{}, s.Now()); !errors.Is(err, DatagramDroppedError{Reason: DatagramDropQueueOverflow}) ||
		s.dg.capsuleCount != 2 || s.datagramSendSlots() != -1 {
		t.Fatalf("protected slot: %v, %d capsules", err, s.dg.capsuleCount)
	}
	tryPacket(t, s, st, DatagramOrCapsule, 20)
	if s.dg.capsuleCount != 1 || s.dg.sendCount != 1 || s.datagramSendSlots() > 0 || s.PacketStats(st).DroppedOverflow != 1 {
		t.Fatalf("protected slot lost or stale original retained: %+v", s.PacketStats(st))
	}
}

func TestPacketSessionStreamBeforeGlobalOrder(t *testing.T) {
	s, st := packetSession(t, uint64(sendCharge(2, 1200)))
	defer s.finishClose()
	s.cfg.DatagramSendBytes = sendCharge(3, 1300)
	tryPacket(t, s, st, CapsuleOnly, 1000)
	if err := s.TrySendDatagram(nil, 0, make([]byte, 100), DatagramOptions{}, s.Now()); err != nil {
		t.Fatal(err)
	}
	tryPacket(t, s, st, CapsuleOnly, 200)
	// Stream eviction alone makes enough room at session scope.
	tryPacket(t, s, st, DatagramOrCapsule, 100)
	if s.dg.capsuleCount != 1 || s.dg.sendCount != 2 || s.dg.flows[nil] == nil || s.datagramSendRoom() != 100 {
		t.Fatalf("wrong eviction order: %d bytes left", s.datagramSendRoom())
	}
}

func TestLimiterSharesDestination(t *testing.T) {
	cfg := DefaultConfig()
	cfg.DgramRecvSize = recvCharge(3, 13)
	s, _ := channelSessionWithConfig(t, cfg, nil, false)
	defer s.finishClose()
	a, b := s.newStream(true, false), s.newStream(true, false)
	s.queueDatagram(a, receivedDgram{data: make([]byte, 4)})
	s.queueDatagram(b, receivedDgram{data: make([]byte, 6)})
	s.stageReceive(a, 0, 0, receivedDgram{data: make([]byte, 4)}, 0, false)
	if len(a.dg.q) != 0 || b.dg.size != recvCharge(1, 6) || s.dg.recvSize != recvCharge(2, 10) {
		t.Fatal("evicted wrong destination")
	}
	order, at := a.dg.order, s.now
	s.SetNow(s.now.Add(Millisecond))
	p := s.TakeLimitedDatagrams(nil)
	if len(p) != 1 || !s.DeliverDatagram(p[0], false) || a.dg.order != order || a.dg.at[0] != at {
		t.Fatal("limiter changed ordering")
	}
}

func TestReceiveDescriptorCharge(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Budget = NewBudget(UnlimitedBudget)
	s := admitBudgetSession(t, cfg)
	defer s.finishClose()
	// The pending and ready entries each include one receivedDgram.
	if strconv.IntSize == 64 && receiveEntryCost != 352 {
		t.Fatalf("descriptor charge %d", receiveEntryCost)
	}
	e, ok := s.retainReceivedDatagram(0, nil, nil)
	if !ok || s.datagramMemory.charged() != uint64(receiveEntryCost) {
		t.Fatal("empty datagram must pay exactly one descriptor")
	}
	s.unaccountReceivedDatagram(e)
	if s.datagramMemory.charged() != 0 {
		t.Fatal("descriptor was not refunded")
	}
}

func TestEmptyReceiveDescriptorLimit(t *testing.T) {
	cfg := DefaultConfig()
	const limit = 100
	cfg.DgramRecvSize = recvCharge(limit, 0)
	cfg.Budget = NewBudget(UnlimitedBudget)
	s := admitBudgetSession(t, cfg)
	st := s.newStream(true, false)
	for range 2 * limit {
		e, ok := s.retainReceivedDatagram(0, nil, nil)
		if !ok || !s.queueDatagram(st, e) {
			t.Fatal("early refusal")
		}
	}
	if len(st.dg.q) != limit || s.stats.DatagramsDroppedRecv != limit || s.datagramMemory.charged() != cfg.DgramRecvSize {
		t.Fatalf("%d empty datagrams held, %d dropped", len(st.dg.q), s.stats.DatagramsDroppedRecv)
	}
	for len(st.dg.q) > 0 {
		s.RecvStreamDatagram(st)
	}
	if s.datagramMemory.charged() != 0 {
		t.Fatal("leaked descriptors")
	}
}

func TestDatagramFundingStates(t *testing.T) {
	cfg := DefaultConfig()
	b := NewBudget(24 << 20)
	cfg.Budget = b
	cfg.DatagramSendBytes = sendCharge(2, 8)
	if err := cfg.ReserveReceive(); err != nil {
		t.Fatal(err)
	}
	s, _ := channelSessionWithConfig(t, cfg, nil, false)
	defer s.finishClose()
	used := b.Used()
	sig := NewSignal()
	var wait *BudgetWait
	var deadline Time
	r := DatagramRequest{Payload: []byte("hello"), Wait: sig, WaitDeadline: &deadline, Funding: &wait}
	b.SetLimit(used)
	if result, err := s.AdmitDatagram(r); !errors.Is(err, ErrMemoryBudget) || result != DatagramRefused || wait != nil {
		t.Fatal("impossible", result, err)
	}
	b.SetLimit(used + 4096)
	if !b.TryCharge(4096) {
		t.Fatal("competing charge")
	}
	if result, err := s.AdmitDatagram(r); err != nil || result != DatagramWaiting || wait == nil {
		t.Fatal("temporary", result, err)
	}
	wait.Cancel()
	if b.waiters != nil {
		t.Fatal("cancelled waiter retained")
	}
	if result, err := s.AdmitDatagram(r); err != nil || result != DatagramWaiting {
		t.Fatal(result, err)
	}
	b.Release(4096)
	if !budgetReleased(wait.Done()) {
		t.Fatal("no release")
	}
	claimed := wait
	if !claimed.Claim() {
		t.Fatal("claim")
	}
	wait = nil
	if result, err := s.AdmitDatagram(r); err != nil || result != DatagramQueued {
		t.Fatal(result, err)
	}
	claimed.Cancel()
	if result, err := s.AdmitDatagram(r); err != nil || result != DatagramWaiting || wait != nil || s.dg.sendCount != 1 || s.stats.DatagramsDroppedSend != 0 {
		t.Fatal("logical wait evicted an entry", result, err)
	}
	s.CancelDatagramSendWait(sig)
	s.Close(0, nil)
	s.finishClose()
	if result, err := s.AdmitDatagram(r); err == nil || result != DatagramRefused || wait != nil {
		t.Fatal("terminal", result, err)
	}
	if b.Used() != 0 {
		t.Fatal(b.Used())
	}
}

func TestDatagramOldestFittingWake(t *testing.T) {
	s := New(DefaultConfig(), 0)
	d := s.dgState()
	d.sendBytes = s.cfg.DatagramSendBytes - sendCharge(2, 4)
	d.sendCount = 1
	big, small := NewSignal(), NewSignal()
	d.sendW = []datagramWait{{big, nil, 5}, {small, nil, 4}}
	s.wakeSendRoom(1)
	if len(d.sendW) != 1 || d.sendW[0].sig != big || !small.queued || big.queued {
		t.Fatal("wrong waiter")
	}
	d.sendBytes--
	s.CancelDatagramSendWait(small)
	if len(d.sendW) != 0 || !big.queued {
		t.Fatal("room not passed on")
	}
}
