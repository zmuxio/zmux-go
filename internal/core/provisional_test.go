package core

import "testing"

func TestCancelUnopenedEndsReceiveAndWakesCapacity(t *testing.T) {
	s := New(DefaultConfig(), 0)
	st, err := s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	read, capacity := NewSignal(), NewSignal()
	st.SetSignals(read, capacity, nil)
	s.WatchSendCredit(st, capacity, 1)
	if s.CapacityReady(st, 1) {
		t.Fatal("unestablished stream unexpectedly has capacity")
	}
	s.Reset(st, 91)
	wakes := s.TakeWakes(nil)
	seenRead, seenCapacity := false, false
	for _, w := range wakes {
		seenRead = seenRead || w == read
		seenCapacity = seenCapacity || w == capacity
	}
	if !seenRead || !seenCapacity {
		t.Fatalf("cancelled provisional waiter not woken: read=%v capacity=%v", seenRead, seenCapacity)
	}
	view, fin, err := s.ReadChunk(st, 1)
	if err != nil {
		t.Fatal(err)
	}
	if view.Buf != nil {
		view.Buf.ReturnView()
		t.Fatal("unopened receive returned a loan")
	}
	if !fin {
		t.Fatal("unopened receive did not end")
	}
	if st.idSet || s.ctlHead != nil || s.SendCapacity(st) != 0 {
		t.Fatal("cancelled stream emitted control or retained capacity")
	}
}

func TestCloseWakesProvisionalObservers(t *testing.T) {
	s := New(DefaultConfig(), 0)
	st, err := s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	read, write := NewSignal(), NewSignal()
	st.SetSignals(read, write, nil)
	s.Close(0, nil)
	wakes := s.TakeWakes(nil)
	seenRead, seenWrite := false, false
	for _, w := range wakes {
		seenRead = seenRead || w == read
		seenWrite = seenWrite || w == write
	}
	if !seenRead || !seenWrite {
		t.Fatal("session close missed provisional observers")
	}
}

func TestShutdownRetainsUnemittedStreamsAndRefusesOpeners(t *testing.T) {
	s := New(DefaultConfig(), 0)
	st, err := s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	wait := NewSignal()
	s.WaitOpen(true, wait)
	s.Shutdown(0, nil)
	if s.isClosing() {
		t.Fatal("shutdown discarded an already opened provisional stream")
	}
	if _, err = s.TryOpen(true, nil, nil); err == nil {
		t.Fatal("shutdown allowed a new stream")
	}
	found := false
	for _, w := range s.TakeWakes(nil) {
		found = found || w == wait
	}
	if !found {
		t.Fatal("shutdown failed to wake an already blocked opener")
	}
	s.Release(st)
	s.Settle()
	if !s.isClosing() {
		t.Fatal("releasing the last provisional stream did not finish shutdown")
	}
}
