package zmuxh3

import (
	"errors"
	"io"
	"testing"

	"github.com/quic-go/quic-go"
	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/internal/carrierstats"
)

type failedStream struct {
	*recordedWTWriter
	cause error
}

func (s failedStream) Read([]byte) (int, error)  { return 0, s.cause }
func (s failedStream) Write([]byte) (int, error) { return 0, s.cause }

func TestConnectionFaultAcrossCarriers(t *testing.T) {
	state := quicState{qc: new(quic.Conn)}
	for _, err := range []error{&quic.TransportError{}, &quic.StreamError{}, io.EOF} {
		s := failedStream{cause: err}
		b := carrierBody{ReadCloser: io.NopCloser(s), quicState: state}
		w := wtWriter[failedStream]{s: s, state: state}
		_, readErr := b.Read(make([]byte, 1))
		_, writeErr := w.Write([]byte{1})
		for _, got := range []error{readErr, writeErr} {
			f, ok := errors.AsType[*zmux.CarrierFaultError](got)
			_, physical := errors.AsType[*quic.TransportError](err)
			if !errors.Is(got, err) || ok != physical || ok && (f.Generation != 1 || f.CarrierID != zmux.CarrierID(carrierstats.Cached(state.CarrierSampler()).ID)) {
				t.Errorf("cause %T got %T", err, got)
			}
		}
	}
}
