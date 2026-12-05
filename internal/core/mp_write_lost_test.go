package core

import (
	"errors"
	"testing"
)

// The only carrier's write failed while it may still read: ending lane 0
// gracefully while another inbound lane stays open must not forget the
// outbound failure.
func TestWriteLostSurvivesLaneZeroEnd(t *testing.T) {
	m := newCWSim(t, cwMPConfigs(), CarrierInfo{Lanes: true}, 20*Millisecond)
	m.established()
	s := m.end[0]
	if !s.feat.Multipath || !s.feat.LanesIn || len(s.pipes) != 1 {
		t.Fatalf("multipath %v, lanes in %v, pipes %d", s.feat.Multipath, s.feat.LanesIn, len(s.pipes))
	}
	if !s.AcceptLane(m.conn[1], 0, 1, m.info) {
		t.Fatal("lane 1 of pipe 0 refused")
	}
	s.PipeWriteFailed(0, 0, errors.New("write failed"), nil, m.now)
	if s.timers.writeLost == Never {
		t.Fatal("no bounded wait after the write failure")
	}
	s.PipeEnded(0, 0, true, false, nil, nil, m.now)
	if p := s.pipe(0); s.timers.writeLost == Never && p != nil && p.mp != nil && p.mp.out != OutFailed {
		t.Fatalf("outbound failure forgotten: out %v, state %v", p.mp.out, s.state)
	}
}
