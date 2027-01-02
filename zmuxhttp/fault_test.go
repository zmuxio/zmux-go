package zmuxhttp

import (
	"errors"
	"io"
	"net/http"
	"testing"

	"github.com/zmuxio/zmux-go"
)

type faultResponse struct {
	http.ResponseWriter
	id zmux.CarrierID
}

func (f faultResponse) CarrierError(err error) error {
	return &zmux.CarrierFaultError{Cause: err, CarrierID: f.id, Generation: 1}
}
func (faultResponse) Write([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }
func (faultResponse) Read([]byte) (int, error)  { return 0, io.ErrUnexpectedEOF }

func TestConnectionFaultOnHTTPServer(t *testing.T) {
	f := faultResponse{id: zmux.NewCarrierID()}
	w := &httpRespWriter{w: f, conn: f, written: true}
	r := &httpReqBody{b: io.NopCloser(f), provider: w}
	_, readErr := r.Read(make([]byte, 1))
	_, writeErr := w.Write([]byte{1})
	_, batchErr := w.WriteBuffers([][]byte{{1}})
	for _, err := range []error{readErr, writeErr, batchErr} {
		if fault, ok := errors.AsType[*zmux.CarrierFaultError](err); !ok || fault.CarrierID != f.id || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("unattributed error %v", err)
		}
	}
}
