package core

import (
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// In a multipath session the peer closes on the first CONNECTION_CLOSE it
// reads and discards what arrives afterwards, so an application close waits
// while data written on any lane is unacknowledged.
func TestMultipathCloseWaitsForLaneData(t *testing.T) {
	cfg := DefaultConfig()

	s := New(cfg, 0)
	info := CarrierInfo{Lanes: true}
	p := s.AttachBootstrap(info, info, nil)
	s.exchange = exchanged
	s.state = StateActive
	s.feat = Features{PipeAck: true, LanesOut: true, LanesIn: true, Multipath: true}
	p.out.lanes = append(p.out.lanes, &outLane{lane: 1, info: info, confirmed: true, pos: 10, elicitPos: 10})
	s.Close(0x10, nil)
	if !s.closeFr.waitLanes {
		t.Fatal("CONNECTION_CLOSE does not wait for 10 unacknowledged bytes on lane 1")
	}
}

func TestCloseProgress(t *testing.T) {
	for _, tc := range []struct {
		name       string
		acks       []int
		limit, end int
		covered    bool
	}{
		{"late", []int{600}, 0, 600, true},
		{"progress", []int{1500, 3000, 4500, 6000}, 0, 6000, true},
		{"stalled", nil, 0, 2000, false},
		{"partial then stalled", []int{1200}, 0, 3200, false},
		{"idle cap", []int{1500, 3000, 4500}, 0, 5000, false},
		{"caller", []int{600}, 900, 900, false},
		{"future caller", []int{1500, 2400}, 2700, 2700, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.IdleTimeout = 5 * Second
			if tc.covered {
				cfg.IdleTimeout = 10 * Second
			}
			s := New(cfg, 0)
			info := CarrierInfo{Lanes: true}
			p := s.AttachBootstrap(info, info, nil)
			s.exchange, s.state = exchanged, StateActive
			s.feat = Features{PipeAck: true, LanesOut: true, LanesIn: true}
			s.ack = newAckState(s)
			p.rtt().has, p.rtt().smoothed = true, 10*Millisecond
			l := &outLane{lane: 1, info: info, confirmed: true, pos: 10, elicitPos: 10}
			p.out.lanes = append(p.out.lanes, l)
			s.Close(16, nil)
			if tc.limit > 0 {
				s.LimitLaneWait(Time(tc.limit) * Time(Millisecond))
			}
			check := func(at Time, wait bool) {
				t.Helper()
				s.HandleTimeout(at)
				if s.state != StateClosing || s.closeFr.waitLanes != wait || !s.closeFr.pending {
					t.Fatalf("at %d ns: state=%v wait=%v pending=%v", at, s.state, s.closeFr.waitLanes, s.closeFr.pending)
				}
			}
			for _, ms := range tc.acks {
				check(Time(ms)*Time(Millisecond), true)
				l.acked++
				if tc.covered && ms == tc.end {
					l.acked = l.elicitPos
				}
				s.lanesAcked(p, l)
			}
			if !tc.covered {
				check(Time(tc.end)*Time(Millisecond)-1, true)
			}
			check(Time(tc.end)*Time(Millisecond), false)
		})
	}
}

func TestReadDrainProgress(t *testing.T) {
	s, st := drainSession(t, true)
	s.ack = newAckState(s)
	p := s.pipes[0]
	p.out = &outDir{}
	p.rtt().has, p.rtt().smoothed = true, 10*Millisecond
	s.drain.on = true
	s.closeWith(peerCloseError(&wire.Frame{App: true, Code: 16}), nil)
	other, ok := s.TryAccept(true)
	if !ok {
		t.Fatal("missing queued stream")
	}
	s.Stop(other, 0)
	if s.lingerTimeout() != 250*Millisecond {
		t.Fatal("expected short carrier linger")
	}
	s.HandleTimeout(s.now.Add(250 * Millisecond))
	if !s.drain.carriersDone || s.state != StateClosing {
		t.Fatal("carrier linger did not end independently of reads")
	}
	for i, b := range []byte("unread") {
		s.HandleTimeout(s.now.Add(1100 * Millisecond))
		var buf [1]byte
		if n, _, err := s.Read(st, buf[:]); n != 1 || buf[0] != b {
			t.Fatalf("byte %d: read %d, %v", i, n, err)
		}
	}
	if s.state != StateClosed {
		t.Fatal("last read did not end drain")
	}
}
