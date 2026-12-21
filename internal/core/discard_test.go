package core

import (
	"errors"
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

func TestDiscardAfterPeerStopAndReset(t *testing.T) {
	for _, ackFirst := range []bool{false, true} {
		s := capacitySession()
		s.feat.Multipath, s.feat.Priority = true, true
		s.rem[0].limit = 1
		id := streamID(0, true, s.role == RoleInitiator)
		st, err := s.lookupStream(id, true)
		if err != nil {
			t.Fatal(err)
		}
		s.onStopSending(st, 9)
		if _, e := s.onReset(&wire.Frame{StreamID: id, Code: 7}, false); e != nil {
			t.Fatal(e)
		}
		ack := func() { st.snd.resetSent = true; s.acked(&frameDesc{kind: dReset, id: id}) }
		if ackFirst {
			ack()
		}
		if st.discarded || s.rem[0].discarded != 0 {
			t.Fatal("lost unaccepted stream")
		}
		if got, ok := s.TryAccept(true); !ok || got != st {
			t.Fatal("missing accept")
		}
		if !s.queueDatagram(st, receivedDgram{data: []byte{42}}) {
			t.Fatal("queue refused")
		}
		if _, _, e := s.Read(st, nil); e == nil || !errors.Is(e, st.rcv.errState) {
			t.Fatalf("reset: %v", e)
		}
		if st.discarded != ackFirst {
			t.Fatal("discard did not follow reset acknowledgement")
		}
		checkRetainedStream(t, s, st)
		if !ackFirst {
			ack()
		}
		checkRetainedStream(t, s, st)
		if _, d, ok := s.RecvStreamDatagram(st); !ok || len(d) != 1 || d[0] != 42 {
			t.Fatal("lost queued datagram")
		}
		s.Release(st)
		if !st.discarded || st.inCtl || s.rem[0].discarded != 1 || s.streams[id] != nil {
			t.Fatal("stream still indexed or credit returned twice")
		}
	}
}

func checkRetainedStream(t *testing.T, s *Session, st *Stream) {
	t.Helper()
	if _, _, err := s.Read(st, nil); !errors.Is(err, st.rcv.errState) || !errors.Is(s.Finish(st), st.snd.errState) {
		t.Fatal("terminal errors changed")
	}
	if end, err := s.StreamDatagramsEnded(st); !end || err != nil {
		t.Fatal("datagrams still open")
	}
	opts := DatagramOptions{Copy: DatagramSingle}
	if err := s.SetDatagramOptions(st, opts); err != nil || s.DatagramOptions(st, DatagramOptions{}).Copy != opts.Copy {
		t.Fatal("datagram options", err)
	}
	if err := s.SetPacketEgressPolicy(st, &PacketEgressPolicy{}); err != nil || !s.HasPacketEgressPolicy(st) {
		t.Fatal("packet policy", err)
	}
	if err := s.SetPeerPriority(st, 2, true); err != nil {
		t.Fatal(err)
	}
	if u, i, ok := s.PeerPriority(st); !ok || !i || u != 2 {
		t.Fatal("peer priority")
	}
	if err := s.SetReceiveWindow(st, 1<<30, 0); err != nil {
		t.Fatal(err)
	}
	if w, _ := s.ReceiveWindow(st); w != 1<<30 {
		t.Fatal("window")
	}
	s.SetSendBuffer(st, 1<<20)
	s.SetPriority(st, 1, false)
	s.SetStreamPolicy(st, 1, false)
	on := true
	s.SetRedundant(st, &on)
	if u, i := s.Priority(st); i || u != 1 || s.SendBuffer(st) != 1<<20 || !*s.Redundant(st) {
		t.Fatal("send settings")
	}
	if p, ok := s.StreamPolicy(st); !ok || p != 1 {
		t.Fatal("stream policy")
	}
}

func TestDiscardPreservesAcknowledgedBytes(t *testing.T) {
	s := capacityMP()
	s.feat.Multipath = true
	s.loc[1].limit = 1
	st, err := s.TryOpen(false, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.PinID(st); err != nil {
		t.Fatal(err)
	}
	st.snd.mpState().acked.add(0, st.snd.preLen+17)
	st.snd.finWr = true
	s.sendTerminal(st, sendDataRecvd)
	if !st.discarded || s.StreamInfo(st).BytesAcknowledged != 17 {
		t.Fatalf("after ACK: %+v", s.StreamInfo(st))
	}
}

func TestDiscardWaitsForReliablePrefix(t *testing.T) {
	s := capacityMP()
	s.feat.Multipath = true
	s.loc[1].limit = 1
	st, err := s.TryOpen(false, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	id, err := s.PinID(st)
	if err != nil {
		t.Fatal(err)
	}
	st.snd.reset, st.snd.resetSent, st.snd.resetRel = true, true, 7
	s.acked(&frameDesc{kind: dReset, id: id})
	if st.discarded || st.sendDone() {
		t.Fatal("reset ACK abandoned the reliable prefix")
	}
	s.acked(&frameDesc{kind: dStream, id: id, n: 7})
	if !st.discarded {
		t.Fatal("last prefix ACK did not retire stream")
	}
}
