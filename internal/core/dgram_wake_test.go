package core

import "testing"

// TestDiscardWakesDatagramWaiter: discarding a stream whose datagram queue
// is empty (never allocated) still wakes its datagram waiter, which then
// sees the flow's end.
func TestDiscardWakesDatagramWaiter(t *testing.T) {
	s := New(DefaultConfig(), 0)
	st, err := s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	st.idSet, st.local = true, true
	d := NewSignal()
	st.SetSignals(nil, nil, d)
	st.snd.state, st.rcv.state = sendDataRecvd, recvDataRead

	s.TakeWakes(nil)
	s.maybeDiscard(st)
	if !st.discarded {
		t.Fatal("stream not discarded")
	}
	woke := false
	for _, w := range s.TakeWakes(nil) {
		woke = woke || w == d
	}
	if !woke {
		t.Fatal("datagram waiter not woken on discard")
	}
	if end, err := s.StreamDatagramsEnded(st); !end || err != nil {
		t.Fatalf("StreamDatagramsEnded = %v, %v", end, err)
	}
}

// TestStopWakesDatagramWaiter: stopping the receiving part wakes the
// stream's datagram waiter.
func TestStopWakesDatagramWaiter(t *testing.T) {
	s := New(DefaultConfig(), 0)
	st, err := s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	d := NewSignal()
	st.SetSignals(nil, nil, d)
	s.TakeWakes(nil)
	s.stopRecv(st, 5)
	woke := false
	for _, w := range s.TakeWakes(nil) {
		woke = woke || w == d
	}
	if !woke {
		t.Fatal("datagram waiter not woken on stop")
	}
}

func TestDatagramFlowCancelOffer(t *testing.T) {
	s, _, _ := quietWriterPipes()
	s.feat.Family = true
	s.peerMaxDgram, s.gates.MaxDatagram = 100, 100
	s.loc[0].limit = 1
	b := NewBudget(1 << 16)
	s.cfg.Budget = b
	s.datagramMemory = newBudgetAllowance(b, 0)
	if !b.TryCharge(b.Limit()) {
		t.Fatal("setup")
	}
	var wait *BudgetWait
	var deadline Time
	st := s.newStream(true, true)
	sig := NewSignal()
	r := DatagramRequest{Stream: st, Payload: []byte("abc"), At: s.now, Wait: sig, WaitDeadline: &deadline, Funding: &wait}
	r.BeginFunding()
	result, err := s.AdmitDatagram(r)
	r.EndFunding()
	if result != DatagramWaiting || err != nil || wait == nil || sig.Funding != wait || st.idSet {
		t.Fatal(result, err)
	}
	defer wait.Recycle()
	s.wakeSendRoom(1)
	if sig.queued {
		t.Fatal("unrelated queue wake")
	}
	b.Release(b.Limit())
	if !wait.Ready() || b.Snapshot().OfferedBytes == 0 {
		t.Fatal("missing offer")
	}
	s.Release(st)
	if !sig.queued || len(s.dg.sendW) != 0 || b.Used() != 0 {
		t.Fatal("flow kept offer", b.Snapshot())
	}
}
