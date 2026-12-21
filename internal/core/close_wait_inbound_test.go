package core

import "testing"

// Once every inbound lane has ended no PIPE_ACK can arrive, so a close
// waiting for coverage stops waiting at once instead of at its bound. The
// clock does not move.
func TestCloseWaitEndsWithTheLastInboundLane(t *testing.T) {
	m := newCWSim(t, cwConfigs(), CarrierInfo{Lanes: true}, 20*Millisecond)
	m.established()
	s := m.end[0]
	for round := range 2 {
		st, err := s.TryOpen(true, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		st.urgency = 3
		if _, err := s.Write(st, cwPayload(16<<10, byte(round)), true); err != nil {
			t.Fatal(err)
		}
		m.run(200*Millisecond, func() bool { return false })
	}
	st, err := s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	st.urgency = 3
	if _, err := s.Write(st, cwPayload(16<<10, 9), true); err != nil {
		t.Fatal(err)
	}
	m.flush(0)
	s.Close(0x11, nil)
	if !s.closeFr.waitLanes {
		t.Fatal("CONNECTION_CLOSE does not wait")
	}
	for _, p := range s.pipes {
		if p.in == nil {
			continue
		}
		for _, l := range p.in.lanes {
			s.PipeEnded(p.id, l.lane, true, false, nil, nil, m.now)
		}
	}
	if s.closeFr.waitLanes {
		t.Fatal("the close still waits with every inbound lane ended")
	}
	m.flush(0)
	if !m.closeSent(0) {
		t.Fatal("CONNECTION_CLOSE was not written without the clock moving")
	}
}
