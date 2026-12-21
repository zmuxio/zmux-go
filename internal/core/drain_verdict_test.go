package core

import (
	"errors"
	"io"
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

func TestDrainWriteVerdict(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		short, expire, peerFirst bool
		want                     DrainOutcome
	}{
		{"write first", false, false, false, DrainHandedOff},
		{"close first", false, false, true, DrainHandedOff},
		{"failed before close", true, false, false, DrainUnknown},
		{"partial", true, false, true, DrainUnknown},
		{"expiry", false, true, true, DrainUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newCWSim(t, cwConfigs(), CarrierInfo{}, Millisecond)
			m.established()
			s := m.end[0]
			st, err := s.TryOpen(false, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = s.Write(st, []byte("reply"), true); err != nil {
				t.Fatal(err)
			}
			b := GetBatch()
			defer PutBatch(b)
			if !s.PollTransmit(0, 0, b, DefaultBatch, m.now) || !s.pipe(0).out.lane(0).streamWrite {
				t.Fatal("no reliable batch")
			}
			peerClose := func() { s.onClose(&wire.Frame{App: true}) }
			if tc.peerFirst {
				peerClose()
			}
			if s.DrainOutcome() != DrainPending {
				t.Fatal("published before write")
			}
			if tc.expire {
				s.EndClose()
			}
			n := b.Len()
			if tc.short {
				n--
				err = io.ErrShortWrite
			}
			s.WriteDone(b, n, err, m.now)
			if !tc.peerFirst {
				peerClose()
			}
			if !errors.Is(s.DrainCause(), err) {
				t.Fatalf("lost carrier cause: %v", s.DrainCause())
			}
			s.EndClose()
			if got := s.DrainOutcome(); got != tc.want {
				t.Fatalf("got %v want %v", got, tc.want)
			}
		})
	}
}

func TestUnsentDrain(t *testing.T) {
	for _, code := range []uint64{0, 19} {
		m := newCWSim(t, cwConfigs(), CarrierInfo{}, Millisecond)
		m.established()
		s := m.end[0]
		st, err := s.TryOpen(true, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = s.Write(st, []byte{1}, true); err != nil {
			t.Fatal(err)
		}
		s.onClose(&wire.Frame{App: true, Code: code})
		if s.DrainOutcome() != DrainIncomplete {
			t.Fatal(s.DrainOutcome())
		}
		s.EndClose()
		if s.DrainOutcome() != DrainIncomplete {
			t.Fatal(s.DrainOutcome())
		}
	}
}

func TestCloseFrameOutsideDrain(t *testing.T) {
	m := newCWSim(t, cwConfigs(), CarrierInfo{}, Millisecond)
	m.established()
	s := m.end[0]
	s.onClose(&wire.Frame{App: true})
	b := GetBatch()
	defer PutBatch(b)
	if !s.PollTransmit(0, 0, b, DefaultBatch, m.now) || !s.pipes[0].out.lane(0).closeSent {
		t.Fatal("no close batch")
	}
	s.WriteDone(b, 0, io.ErrClosedPipe, m.now)
	s.EndClose()
	if s.DrainOutcome() != DrainHandedOff || s.DrainCause() != nil {
		t.Fatal(s.DrainOutcome(), s.DrainCause())
	}
}

func TestDrainRetransmission(t *testing.T) {
	for _, payload := range []string{"", "pending"} {
		for _, retry := range []bool{false, true} {
			x := newPrefixReplay(t)
			s := x.sim.end[0]
			if _, err := s.Write(x.st, []byte(payload), true); err != nil {
				t.Fatal(err)
			}
			x.put(x.source, nil)
			s.makeSuspect(x.source)
			if !x.st.snd.mps.finResend {
				t.Fatal("failed path lost no FIN")
			}
			want := DrainIncomplete
			if retry {
				x.put(x.alt, nil)
				want = DrainHandedOff
			}
			s.onClose(&wire.Frame{App: true})
			s.EndClose()
			if s.DrainOutcome() != want {
				t.Fatalf("payload %q retry %v: outcome %v", payload, retry, s.DrainOutcome())
			}
		}
	}
}

func TestDrainPeerFailureCutoff(t *testing.T) {
	for _, first := range []bool{false, true} {
		m := newCWSim(t, cwConfigs(), CarrierInfo{Framing: FramingRecords}, Millisecond)
		m.established()
		s := m.end[0]
		s.Close(0, nil)
		b := GetBatch()
		if !s.PollTransmit(0, 0, b, DefaultBatch, m.now) {
			t.Fatal("missing close")
		}
		peer := func(code uint64) {
			receiveMessageTest(s, 0, 0, wire.AppendClose(nil, true, code, 0, []byte("refusal")), m.now)
		}
		if first {
			peer(17)
		}
		s.WriteDone(b, b.Len(), nil, m.now)
		PutBatch(b)
		if !first {
			peer(17)
		}
		s.EndClose()
		peer(19)
		if e := s.Err(); !e.Remote || e.Code != 17 || e.Reason != "refusal" || s.CleanClose() || s.DrainOutcome() != DrainHandedOff {
			t.Fatalf("peer first %v: %v, drain %v", first, e, s.DrainOutcome())
		}
	}
}

func TestDrainLostReliableResetPrefix(t *testing.T) {
	x := newPrefixReplay(t)
	s := x.sim.end[0]
	x.put(x.source, []byte("reliable"))
	s.SetReliableBoundary(x.st)
	s.Reset(x.st, 1)
	s.makeSuspect(x.source)
	if x.st.snd.resetRel == 0 || x.st.snd.mps.resend.len() == 0 {
		t.Fatal("no reliable prefix pending")
	}
	s.onClose(&wire.Frame{App: true})
	s.EndClose()
	if s.DrainOutcome() != DrainIncomplete {
		t.Fatal("lost reset prefix counted as handed off")
	}
}
