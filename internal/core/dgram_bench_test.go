package core

import "testing"

// BenchmarkDatagramNative exercises a complete native submission with a
// live ledger, round-robin over peer streams. Reuse the driver's output slice.
func BenchmarkDatagramNative(b *testing.B) {
	cfg := DefaultConfig()
	if err := cfg.ReserveReceive(); err != nil {
		b.Fatal(err)
	}
	ch := &testChannel{max: 1500, hasID: true}
	s, p := channelSessionWithConfig(b, cfg, ch, true)
	defer s.finishClose()
	var streams [120]*Stream
	for i := range streams {
		st := s.newStream(true, false)
		st.id, st.idSet, st.opened = uint64(4*i+1), true, true
		streams[i] = st
		s.streams[st.id] = st
	}
	payload := make([]byte, 1200)
	var out []ChannelOut
	b.ReportAllocs()
	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for i := range b.N {
		if err := s.TrySendDatagram(streams[i%len(streams)], 0, payload, DatagramOptions{}, s.Now()); err != nil {
			b.Fatal(err)
		}
		out, _ = s.PollChannel(p.id, ch.use(), out[:0], s.now)
		if len(out) != 1 {
			b.Fatal("no output")
		}
		s.ChannelDone(out, s.now)
	}
}

// BenchmarkDatagramReceive includes transfer of a private copy to the caller.
func BenchmarkDatagramReceive(b *testing.B) {
	cfg := DefaultConfig()
	if err := cfg.ReserveReceive(); err != nil {
		b.Fatal(err)
	}
	s, _ := channelSessionWithConfig(b, cfg, nil, false)
	defer s.finishClose()
	st := s.newStream(true, false)
	payload := make([]byte, 1200)
	b.ReportAllocs()
	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for range b.N {
		e, ok := s.retainReceivedDatagram(1, payload, nil)
		if !ok || !s.queueDatagram(st, e) {
			b.Fatal("refused")
		}
		if _, p, ok := s.RecvStreamDatagram(st); !ok || len(p) != len(payload) {
			b.Fatal("missing")
		}
	}
}
