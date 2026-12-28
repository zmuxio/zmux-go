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

// With no prior close or graceful removal, EOF fails both directions
// of the last pipe pair while the close still waits for coverage.
func TestCloseLastPipeEOFWhileWaitingForAck(t *testing.T) {
	m := waitingForPipeAck(t)
	s := m.end[0]
	s.PipeEnded(0, 0, true, false, nil, nil, m.now)
	if s.state != StateClosed {
		t.Fatalf("after unexpected EOF: %v, want CLOSED", s.state)
	}
}

func TestCloseLastWriteFailedWhileWaitingForAck(t *testing.T) {
	m := waitingForPipeAck(t)
	s := m.end[0]
	s.PipeWriteFailed(0, 0, errCWDead, nil, m.now)
	if s.state != StateClosed {
		t.Fatalf("after write failure during coverage wait: %v, want CLOSED", s.state)
	}
}

func waitingForPipeAck(t *testing.T) *cwSim {
	t.Helper()
	m := newCWSim(t, cwMPConfigs(), CarrierInfo{HalfClose: true}, 20*Millisecond)
	m.established()
	s := m.end[0]
	st, err := s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(st, cwPayload(32, 1), true); err != nil {
		t.Fatal(err)
	}
	b := GetBatch()
	defer PutBatch(b)
	if !s.PollTransmit(0, 0, b, DefaultBatch, m.now) {
		t.Fatal("missing data")
	}
	s.WriteDone(b, b.Len(), nil, m.now)
	s.Close(0, nil)
	if !s.closeFr.waitLanes || !s.transportLive() {
		t.Fatal("not waiting for coverage")
	}
	return m
}

func TestCloseFailedReply(t *testing.T) {
	for _, tc := range []struct {
		name           string
		mp, half, join bool
	}{
		{name: "single"},
		{name: "single/half", half: true},
		{name: "multipath", mp: true},
		{name: "multipath/half", mp: true, half: true},
		{name: "two pipes", mp: true, half: true, join: true},
	} {
		for _, report := range []string{"PipeWriteFailed", "WriteDone"} {
			t.Run(tc.name+"/"+report, func(t *testing.T) {
				cfg := cwConfigs()
				if tc.mp {
					cfg = cwMPConfigs()
				}
				info := CarrierInfo{HalfClose: tc.half}
				if tc.join {
					info.Framing = FramingRecords
				}
				m := newCWSim(t, cfg, info, 20*Millisecond)
				m.seed([2]uint64{1, 2})
				m.established()
				pipes := []uint64{0}
				if tc.join {
					pipes = append(pipes, m.join())
				}
				m.run(200*Millisecond, func() bool { return false })
				s := m.end[0]
				m.end[1].Close(0, nil)
				m.flush(1)
				m.now = m.now.Add(m.delay)
				m.deliver(0)
				if s.feat.Multipath != tc.mp || s.state != StateClosing {
					t.Fatal("expected peer close")
				}
				var replies []*Batch
				for _, id := range pipes {
					b := GetBatch()
					t.Cleanup(func() { PutBatch(b) })
					if !s.pipe(id).in.ccRead || !s.PollTransmit(id, 0, b, DefaultBatch, m.now) || !b.Shutdown {
						t.Fatalf("missing close exchange on pipe %d", id)
					}
					replies = append(replies, b)
				}
				if s.closeFr.pending || s.transportLive() || s.CloseHandedOff() {
					t.Fatal("expected queued replies awaiting their write results")
				}
				for i, b := range replies {
					if report == "WriteDone" {
						s.WriteDone(b, 0, errCWDead, m.now)
					} else {
						s.PipeWriteFailed(b.Pipe, 0, errCWDead, nil, m.now)
					}
					if i+1 < len(replies) && (s.state != StateClosing || !s.pipe(b.Pipe).in.closed) {
						t.Fatal("only the failed carrier should close while another reply is outstanding")
					}
				}
				if s.state != StateClosed {
					t.Fatalf("after reply failure: %v, want CLOSED", s.state)
				}
			})
		}
	}
}
