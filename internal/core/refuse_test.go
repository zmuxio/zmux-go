package core

import (
	"errors"
	"io"
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

func TestRefuseClosesWithConnectionRefused(t *testing.T) {
	s := capacitySession()
	s.Refuse("memory budget")
	if e := s.Err(); e == nil || e.Kind != CloseTransport || e.Code != wire.ConnectionRefused {
		t.Fatalf("err %+v", e)
	}
}

func TestBootstrapWriteFailureLetsRefusalReadFinish(t *testing.T) {
	for _, end := range []string{"refusal", "eof", "timeout"} {
		t.Run(end, func(t *testing.T) {
			m := newCWSim(t, cwMPConfigs(), CarrierInfo{Framing: FramingRecords}, Millisecond)
			m.established()
			s := m.end[0]
			if !s.feat.Multipath || s.pipes[0].in.lane(0).recs != 1 {
				t.Fatal("expected a multipath bootstrap with only the peer's first record")
			}
			if end == "refusal" {
				padding := NewBuf([]byte{byte(wire.TypePadding)})
				defer padding.Unref()
				if got := s.ReceiveMessage(0, 0, padding.Span(0, 1), m.now); got != RecordValid {
					t.Fatalf("record before refusal: %v", got)
				}
			}
			s.PipeWriteFailed(0, 0, io.ErrClosedPipe, nil, m.now)
			if err := s.Err(); err != nil {
				t.Fatalf("write failure ended the bootstrap before the read: %v", err)
			}

			want := ClosePipesLost
			switch end {
			case "refusal":
				b := NewBuf(wire.AppendClose(nil, false, wire.ConnectionRefused, 0, []byte("DRAIN")))
				defer b.Unref()
				s.ReceiveMessage(0, 0, b.Span(0, len(b.B)), m.now)
				want = CloseTransport
			case "eof":
				s.PipeEnded(0, 0, true, false, io.EOF, nil, m.now)
			case "timeout":
				s.HandleTimeout(m.now.Add(s.lingerTimeout()))
			}
			err := s.Err()
			if err == nil || err.Kind != want {
				t.Fatalf("session error %v, want kind %v", err, want)
			}
			if end == "refusal" {
				if !err.Remote || err.Code != wire.ConnectionRefused || err.Reason != "DRAIN" {
					t.Fatalf("refusal: %+v", err)
				}
			} else if !errors.Is(err.Cause, io.ErrClosedPipe) {
				t.Fatalf("loss did not preserve the write error: %+v", err)
			}
		})
	}
}
