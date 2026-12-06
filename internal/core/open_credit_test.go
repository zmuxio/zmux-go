package core

import (
	"errors"
	"testing"
)

// The peer's stream limit counts identifiers ever opened: a local stream
// discarded before the peer raises the limit frees no credit, and a stream
// reserved before then is not pinned beyond the limit.
func TestOpenCreditCountsIdentifiersEverOpened(t *testing.T) {
	s, _ := statsMP()
	s.peerSeen, s.bootSetup = true, true
	s.loc[0].limit = 2
	var open []*Stream
	for range 2 {
		st, err := s.OpenStream(true)
		if err != nil {
			t.Fatal(err)
		}
		open = append(open, st)
	}
	if _, err := s.OpenStream(true); !errors.Is(err, ErrStreamLimit) {
		t.Fatalf("third open err=%v, want ErrStreamLimit", err)
	}
	for _, st := range open {
		if _, err := s.PinID(st); err != nil {
			t.Fatal(err)
		}
	}
	if s.loc[0].next != 2 || s.loc[0].reserved != 0 {
		t.Fatalf("next=%d reserved=%d", s.loc[0].next, s.loc[0].reserved)
	}
	for _, st := range open {
		st.snd.state, st.rcv.state = sendDataRecvd, recvDataRead
		st.releasedS, st.releasedR = true, true
		s.maybeDiscard(st)
		if !st.discarded {
			t.Fatal("stream not discarded")
		}
	}
	if _, err := s.OpenStream(true); !errors.Is(err, ErrStreamLimit) {
		t.Fatalf("open after local discard err=%v, want ErrStreamLimit", err)
	}
	s.loc[0].limit = 3
	st, err := s.OpenStream(true)
	if err != nil {
		t.Fatal(err)
	}
	if id, err := s.PinID(st); err != nil || id>>2 != 2 {
		t.Fatalf("pinned id=%d err=%v", id, err)
	}
}
