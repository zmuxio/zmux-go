package core

import "testing"

func snapshotOf(t testing.TB, s *Session, id uint64) PipeSnapshot {
	t.Helper()
	var p PipeSnapshot
	if !s.PipeReadings(id, s.now, &p) {
		t.Fatalf("no pipe %d", id)
	}
	return p
}

func detailsOf(t testing.TB, s *Session, id uint64) PipeDetails {
	t.Helper()
	d, ok := s.View(s.now).Details(id)
	if !ok {
		t.Fatalf("no pipe %d", id)
	}
	return d
}

// carrierLosses are the newest losses the peer reported, one of a carrier.
func (s *Session) carrierLosses() map[any]PeerPhysicalLoss {
	m := make(map[any]PeerPhysicalLoss)
	for _, p := range s.pipes {
		if loss := s.peerLoss(p); loss.Sequence != 0 {
			m[lossScope(p)] = loss
		}
	}
	return m
}
