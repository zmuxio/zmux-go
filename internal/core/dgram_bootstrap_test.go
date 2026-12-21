package core

import (
	"bytes"
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

func TestProvisionalDatagramEncoding(t *testing.T) {
	for _, native := range []bool{false, true} {
		ch := &testChannel{id: 64, hasID: true, max: 1200}
		s, p := channelSession(t, ch, native)
		s.exchange, s.state = awaitingLocal, StateEstablishing
		s.feat.Family = native
		payload := []byte("opaque")
		if err := s.TrySendDatagram(nil, 0, payload, DatagramOptions{}, s.Now()); err != nil {
			t.Fatal(err)
		}
		if f := s.dg.flows[nil]; f.route.pipe != nil || p.datagramRecords != 0 {
			t.Fatal("routed provisional datagram")
		}
		s.parametersWritten()
		if native {
			out, ok := s.PollChannel(p.id, ch.use(), nil, s.now)
			want := wire.AppendChannelDatagram(nil, true, ch.id, append([]byte{0, 0}, payload...))
			if !ok || len(out) != 1 || !bytes.Equal(out[0].Frame, want) {
				t.Fatalf("channel frames %v, want %x", out, want)
			}
			s.ChannelDone(out, s.now)
		} else {
			o := s.dg.flows[nil].queue[0]
			if v := s.datagramData(&o); len(v.head) != 0 || !bytes.Equal(v.payload, payload) {
				t.Fatal("plain datagram retained the flow prefix")
			}
			if n := datagramFrames(t, s, p); n != 1 {
				t.Fatalf("plain frames %d", n)
			}
		}
	}
}
