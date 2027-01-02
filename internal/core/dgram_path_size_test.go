package core

import (
	"errors"
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// sizePaths is a session of a QUIC-like pipe, whose channel has a hard limit
// of 1415 and takes 1243 now, and a pipe without a channel.
func sizePaths(t *testing.T) (s *Session, native, plain *Pipe) {
	t.Helper()
	s, plain, native, _ = adaptiveDatagramPaths(t)
	s.pipes = s.pipes[:2]
	plain.out.lanes[0].info.Channel = false
	plain.chUse = ChannelUse{}
	setChannel(s, native, 1243)
	return s, native, plain
}

func setChannel(s *Session, p *Pipe, room int) []ChannelOut {
	out, _ := s.PollChannel(p.id, ChannelUse{Limit: 1415, Room: room}, nil, s.now)
	return out
}

func trySize(s *Session, n int, carrier uint8) error {
	return s.TrySendDatagram(nil, 0, make([]byte, n), DatagramOptions{Carrier: carrier}, s.now)
}

// written sends what the record writers of the pipes have to send.
func written(t *testing.T, s *Session) (n int) {
	t.Helper()
	b := GetBatch()
	defer PutBatch(b)
	for _, p := range s.pipes {
		b.reset()
		var w recWriter
		w.init(b, FramingBytes, 65535, DefaultBatch)
		for {
			if sent, _ := s.writeDatagram(&w, p, 7, 7); !sent {
				break
			}
		}
		w.end()
		for _, record := range batchFrames(t, b) {
			for _, kind := range record {
				if kind == wire.KindDatagram {
					n++
				}
			}
		}
	}
	return n
}

func TestDatagramAboveChannelRoomUsesRecords(t *testing.T) {
	s, native, _ := sizePaths(t)
	if err := trySize(s, 1280, 0); err != nil {
		t.Fatal(err)
	}
	if out := setChannel(s, native, 1243); len(out) != 0 || written(t, s) != 1 || s.dg.sendCount != 0 {
		t.Fatalf("%d on the channel, %d still queued", len(out), s.dg.sendCount)
	}
	var large *DatagramTooLargeError
	if err := trySize(s, 1280, DatagramRequireNative); !errors.As(err, &large) || large.Max >= 1243 {
		t.Fatal(err)
	}
	if err := trySize(s, large.Max, DatagramRequireNative); err != nil {
		t.Fatal(err)
	}
	if out := setChannel(s, native, 1243); len(out) != 1 {
		t.Fatal("the largest native datagram stays queued")
	}
}

// The larger channel of two takes what the smaller one does not.
func TestDatagramSelectsChannelBySize(t *testing.T) {
	s, a, b, _ := adaptiveDatagramPaths(t)
	s.pipes = s.pipes[:2]
	setChannel(s, a, 1000)
	setChannel(s, b, 1300)
	if err := trySize(s, 1200, 0); err != nil {
		t.Fatal(err)
	}
	if out := setChannel(s, a, 1000); len(out) != 0 || written(t, s) != 0 {
		t.Fatal("sent on the smaller channel or in a record")
	}
	if out := setChannel(s, b, 1300); len(out) != 1 {
		t.Fatal("not sent on the larger channel")
	}
	var large *DatagramTooLargeError
	if err := trySize(s, 1350, DatagramRequireNative); !errors.As(err, &large) || large.Max <= 1200 || large.Max >= 1300 {
		t.Fatal(err)
	}
}

// Queued datagrams follow a smaller channel and the loss of its pipe: into
// records if they may, otherwise out of the queue under a reason.
func TestQueuedDatagramOutgrowsPath(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(*Session, *Pipe)
		drops  DatagramDrops
	}{
		"smaller room": {func(s *Session, p *Pipe) { setChannel(s, p, 900) }, DatagramDrops{TooLarge: 2}},
		"pipe lost":    {func(s *Session, p *Pipe) { s.PipeWriteFailed(p.id, 0, errors.New("lost"), nil, s.now) }, DatagramDrops{NoNativePath: 2}},
	} {
		t.Run(name, func(t *testing.T) {
			s, native, _ := sizePaths(t)
			s.feat.Multipath = true
			setChannel(s, native, 0)
			for _, carrier := range []uint8{DatagramRequireNative, 0, DatagramRequireNative, 0} {
				if err := trySize(s, 1200, carrier); err != nil {
					t.Fatal(err)
				}
			}
			if written(t, s) != 0 || s.dg.sendCount != 4 {
				t.Fatal("a full channel gave its datagrams away")
			}
			tc.change(s, native)
			n := written(t, s)
			if st := s.SessionStats(); n != 2 || s.dg.sendCount != 0 || st.DatagramSendDrops != tc.drops || st.DatagramsDroppedSend != 2 {
				t.Fatalf("%d sent, %d queued, drops %+v of %d", n, s.dg.sendCount, st.DatagramSendDrops, st.DatagramsDroppedSend)
			}
		})
	}
}

// The room stays below the last one in use after a pause of the channel.
func TestChannelRoomReturnsSmaller(t *testing.T) {
	s, native, _ := sizePaths(t)
	if err := trySize(s, 1200, 0); err != nil {
		t.Fatal(err)
	}
	setChannel(s, native, 0)
	if out := setChannel(s, native, 900); len(out) != 0 || written(t, s) != 1 {
		t.Fatal("the datagram still waits for the former room")
	}
}

// A full channel keeps its datagrams from the record lane of another pipe,
// whichever comes first and whichever the peer prefers. Closing the session
// drops them under a reason.
func TestFullChannelKeepsDatagrams(t *testing.T) {
	for i := range 6 {
		s, native, plain := sizePaths(t)
		if i%2 == 1 {
			s.pipes[0], s.pipes[1] = s.pipes[1], s.pipes[0]
		}
		native.mp.peerPrio, plain.mp.peerPrio = uint64(i/2%2), uint64(i/4)
		setChannel(s, native, 0)
		for _, n := range []int{1200, 100} {
			if err := trySize(s, n, 0); err != nil {
				t.Fatal(err)
			}
		}
		if n := written(t, s); n != 0 || s.dg.sendCount != 2 {
			t.Fatalf("case %d: %d in records, %d queued", i, n, s.dg.sendCount)
		}
		if i%3 == 0 {
			if out := setChannel(s, native, 1243); len(out) != 2 {
				t.Fatalf("case %d: %d on the channel", i, len(out))
			}
			continue
		}
		s.Close(0, nil)
		s.finishClose()
		if st := s.SessionStats(); st.DatagramSendDrops != (DatagramDrops{FlowClosed: 2}) || st.DatagramsDroppedSend != 2 {
			t.Fatalf("case %d: drops %+v", i, st.DatagramSendDrops)
		}
	}
}
