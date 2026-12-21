package zmuxhttp

import (
	"crypto/tls"
	"testing"

	"github.com/zmuxio/zmux-go/adapter"
)

type stater struct{ alpn string }

func (s stater) ConnectionState() tls.ConnectionState {
	return tls.ConnectionState{NegotiatedProtocol: s.alpn}
}

// TestCarrierSocketShared: only an HTTP/1.1 connection is a carrier's
// own socket; an HTTP/2 one (or one not yet known) carries other streams,
// so the driver sets no low-water mark on it and reads no unsent count.
func TestCarrierSocketShared(t *testing.T) {
	if !(&httpRespWriter{close: false}).CarrierSocketShared() {
		t.Error("HTTP/2 response carrier not shared")
	}
	if (&httpRespWriter{close: true}).CarrierSocketShared() {
		t.Error("HTTP/1.1 response carrier shared")
	}
	for _, c := range []struct {
		alpn   string
		shared bool
	}{{"h2", true}, {"http/1.1", false}} {
		w := &httpReqWriter{call: &httpCall{}}
		b := &httpUpBody{}
		var cs adapter.ConnectionStater = stater{c.alpn}
		b.conn.Store(&cs)
		w.call.cur.Store(b)
		if got := w.CarrierSocketShared(); got != c.shared {
			t.Errorf("ALPN %q: shared %v", c.alpn, got)
		}
	}
	if !(&httpReqWriter{call: &httpCall{}}).CarrierSocketShared() {
		t.Error("a request carrier without a known connection not shared")
	}
}
