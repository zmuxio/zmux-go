package core

import (
	"slices"
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

func TestReliableResetWaitsForStreamCredit(t *testing.T) {
	s, p := channelSession(t, nil, false)
	s.exchange, s.state = awaitingLocal, StateEstablishing
	s.peer.Has |= wire.HasResetAt
	s.feat.Preamble = true
	s.conn.sendMax, s.peer.MaxStreamDataBidiRem = 1024, 1024
	st, err := s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	s.parametersWritten()
	if _, err := s.Write(st, []byte("prefix"), false); err != nil {
		t.Fatal(err)
	}
	s.SetReliableBoundary(st)
	if _, err := s.Write(st, []byte("tail"), false); err != nil {
		t.Fatal(err)
	}
	s.Reset(st, 9)
	frames := pollKinds(t, s, p, 2)
	if st.idSet || s.stats.StreamsOpenedLocal != 0 || slices.Contains(frames, wire.KindStream) || !slices.Contains(frames, wire.KindStreamsBlocked) {
		t.Fatalf("before MAX_STREAMS: allocated=%v opened=%d frames=%v", st.idSet, s.stats.StreamsOpenedLocal, frames)
	}
	s.loc[0].limit = 1
	frames = pollKinds(t, s, p, 3)
	if !slices.Contains(frames, wire.KindResetStreamAt) || st.snd.sent != st.snd.preLen+6 || st.snd.resetCode != 9 || s.stats.StreamsOpenedLocal != 1 {
		t.Fatalf("after MAX_STREAMS: sent=%d frames=%v", st.snd.sent, frames)
	}
}

func TestProvisionalDatagramOpeningOrder(t *testing.T) {
	s, p := channelSession(t, nil, false)
	s.exchange, s.state = awaitingLocal, StateEstablishing
	s.loc[0].limit = 2
	s.conn.sendMax, s.peer.MaxStreamDataBidiRem = 1024, 1024
	for _, u := range []uint8{3, 0} {
		st, err := s.TryOpen(true, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		s.SetPriority(st, u, false)
		if err := s.TrySendDatagram(st, 0, []byte("hello"), DatagramOptions{}, s.Now()); err != nil {
			t.Fatal(err)
		}
	}
	s.parametersWritten()
	fs := pollStream(t, s, p)
	if len(fs) != 2 || fs[0].StreamID != 0 || fs[1].StreamID != 4 {
		t.Fatalf("opening frames %+v", fs)
	}
}

func TestConnectionBlockedDoesNotAllocateID(t *testing.T) {
	for _, pre := range []bool{true, false} {
		s, p := channelSession(t, nil, false)
		s.feat.Preamble = pre
		s.loc[0].limit = 1
		s.peer.MaxStreamDataBidiRem = 1024
		st, err := s.TryOpen(true, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Write(st, []byte("data"), false); err != nil {
			t.Fatal(err)
		}
		s.pend.maxData = true
		frames := pollKinds(t, s, p, 2)
		s.Reset(st, 9)
		if st.idSet || s.stats.StreamsOpenedLocal != 0 || !st.cancelled || !slices.Contains(frames, wire.KindDataBlocked) {
			t.Errorf("preamble=%v allocated=%v cancelled=%v frames=%v", pre, st.idSet, st.cancelled, frames)
		}
	}
}
